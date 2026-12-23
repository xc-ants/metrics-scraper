package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	v1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	metrics "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

type containerSpec struct {
	Name          string
	Resources     v1.ResourceRequirements
	RestartPolicy string
}
type object struct {
	mirrorUID string
	Metadata  meta.ObjectMeta
	Spec      struct {
		Containers, InitContainers []containerSpec
		NodeName                   string
		HostNetwork                bool
		HostPath, Local, NFS       *struct{}
		CSI                        *struct{ Driver string }
		VolumeMode                 string
		Volumes                    []struct {
			Name                  string
			PersistentVolumeClaim *struct{ ClaimName string }
		}
		Overhead, Capacity v1.ResourceList
		Resources          v1.ResourceRequirements
		Replicas           *int
		Suspend            *bool
		VolumeName         string
	}
	Status struct {
		Capacity, Allocatable, Hard, Used                                                                                                                    v1.ResourceList
		ContainerStatuses                                                                                                                                    []v1.ContainerStatus
		Conditions                                                                                                                                           []struct{ Type, Status string }
		Phase                                                                                                                                                string
		ReadyReplicas, AvailableReplicas, UpdatedReplicas, DesiredNumberScheduled, CurrentNumberScheduled, NumberReady, NumberUnavailable, Succeeded, Failed int
		Active                                                                                                                                               json.RawMessage
		LastScheduleTime, LastSuccessfulTime                                                                                                                 *time.Time
	}
	Kind string
}

func (o object) ref(cluster string) Resource {
	return Resource{Cluster: cluster, Kind: o.Kind, Namespace: o.Metadata.Namespace, Name: o.Metadata.Name, UID: string(o.Metadata.UID)}
}
func point(r Resource, name, source string, at time.Time, v float64) Sample {
	return Sample{Key: Key{Resource: r, Metric: name}, Source: source, Quality: c.OK, ObservedMS: at.UnixMilli(), ReceivedMS: time.Now().UnixMilli(), Value: &v}
}
func scoped(ns string) string {
	if ns == "" {
		return ""
	}
	return "/namespaces/" + url.PathEscape(ns)
}
func (e *Engine) jobs() ([]job, error) {
	cfg := e.config()
	jobs := []job{{"maintenance", "maintenance", e.maintenance}, {"scraper", "scraper", e.self}, {"aggregate", "cluster", e.aggregate}}
	add := func(ns, kind, path string) {
		id := "resources/" + kind + "/" + ns
		jobs = append(jobs, job{id, group(kind), func(ctx context.Context) error { return e.resources(ctx, id, kind, path) }})
	}
	if e.scope.ClusterWide {
		add("", "Node", "/api/v1/nodes")
		add("", "Namespace", "/api/v1/namespaces")
		add("", "PV", "/api/v1/persistentvolumes")
		jobs = append(jobs, job{"metrics/Node", "node", e.nodes})
	}
	for _, namespace := range cfg.Namespaces {
		ns := namespace
		p := scoped(ns)
		for kind, plural := range map[string]string{"Pod": "pods", "PVC": "persistentvolumeclaims", "ResourceQuota": "resourcequotas"} {
			add(ns, kind, "/api/v1"+p+"/"+plural)
		}
		for _, kind := range []string{"Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"} {
			add(ns, kind, "/apis/apps/v1"+p+"/"+strings.ToLower(kind)+"s")
		}
		for _, kind := range []string{"Job", "CronJob"} {
			add(ns, kind, "/apis/batch/v1"+p+"/"+strings.ToLower(kind)+"s")
		}
		jobs = append(jobs, job{"metrics/Pod/" + ns, "pod", func(ctx context.Context) error { return e.pods(ctx, ns) }})
	}
	return e.extensions(jobs)
}
func (e *Engine) resources(ctx context.Context, id, kind, path string) error {
	start := time.Now()
	items, version, err := e.refresh(ctx, id, kind, path)
	e.mu.Lock()
	st := e.states[id]
	st.RefreshMS = time.Since(start).Milliseconds()
	st.ResourceStage = "refresh"
	if err != nil {
		e.states[id] = st
		e.mu.Unlock()
		return err
	}
	st.LastCacheSync = time.Now().UTC()
	st.ResourceStage = "process_and_write"
	e.states[id] = st
	e.cache[id] = items
	e.versions[id] = version
	e.mu.Unlock()
	now := time.Now()
	var rows []Sample
	for _, o := range items {
		if len(rows) >= 1500 {
			if err := e.write(ctx, rows); err != nil {
				return err
			}
			rows = rows[:0]
		}
		r := o.ref(e.scope.Cluster)
		add := func(k string, v float64) { rows = append(rows, point(r, k, "kubernetes", now, v)) }
		st := o.Status
		switch kind {
		case "Node", "Pod":
			ready := 0.
			for _, cond := range st.Conditions {
				if cond.Type == "Ready" && cond.Status == "True" {
					ready = 1
				}
			}
			add("status.ready", ready)
			if kind == "Node" {
				for key, res := range map[string]v1.ResourceList{"capacity": st.Capacity, "allocatable": st.Allocatable} {
					if q, ok := res[v1.ResourceCPU]; ok {
						add("cpu."+key+"_cores", q.AsApproximateFloat64())
					}
					if q, ok := res[v1.ResourceMemory]; ok {
						add("memory."+key+"_bytes", float64(q.Value()))
					}
				}
				if q, ok := st.Capacity[v1.ResourcePods]; ok {
					add("pods.capacity", float64(q.Value()))
				}
			} else {
				for _, phase := range []string{"Running", "Pending", "Failed", "Succeeded"} {
					add("status."+strings.ToLower(phase), boolean(st.Phase == phase))
				}
				var restarts int32
				for _, v := range st.ContainerStatuses {
					restarts += v.RestartCount
					rows = append(rows, point(container(r, o, v.Name), "container.restarts_total", "kubernetes", now, float64(v.RestartCount)))
				}
				add("container.restarts_total", float64(restarts))
				for _, v := range o.Spec.Containers {
					for k, value := range requirements(v.Resources) {
						rows = append(rows, point(container(r, o, v.Name), k, "kubernetes", now, value))
					}
				}
				for k, v := range podResources(o) {
					add(k, v)
				}
			}
		case "PV", "PVC":
			add("volume.bound", boolean(st.Phase == "Bound"))
			caps := st.Capacity
			if kind == "PV" {
				caps = o.Spec.Capacity
			}
			if q, ok := caps[v1.ResourceStorage]; ok {
				add("storage.capacity_bytes", float64(q.Value()))
			}
			if q, ok := o.Spec.Resources.Requests[v1.ResourceStorage]; ok {
				add("storage.requested_bytes", float64(q.Value()))
			}
		case "ResourceQuota":
			for suffix, res := range map[string]v1.ResourceList{"hard": st.Hard, "used": st.Used} {
				for _, name := range []string{"cpu", "memory"} {
					if q, ok := res[v1.ResourceName("requests."+name)]; ok {
						add("quota."+name+"_"+suffix, q.AsApproximateFloat64())
					}
				}
			}
		case "Deployment", "ReplicaSet", "StatefulSet":
			if o.Spec.Replicas != nil {
				add("replicas.desired", float64(*o.Spec.Replicas))
			}
			add("replicas.ready", float64(st.ReadyReplicas))
			add("replicas.available", float64(st.AvailableReplicas))
			if kind != "ReplicaSet" {
				add("replicas.updated", float64(st.UpdatedReplicas))
			}
		case "DaemonSet":
			add("replicas.desired", float64(st.DesiredNumberScheduled))
			add("replicas.scheduled", float64(st.CurrentNumberScheduled))
			add("replicas.ready", float64(st.NumberReady))
			add("replicas.unavailable", float64(st.NumberUnavailable))
		case "Job":
			var active int
			if len(st.Active) > 0 {
				if err := json.Unmarshal(st.Active, &active); err != nil {
					return err
				}
			}
			add("replicas.active", float64(active))
			add("job.succeeded", float64(st.Succeeded))
			add("job.failed", float64(st.Failed))
		case "CronJob":
			var active []v1.ObjectReference
			if len(st.Active) > 0 {
				if err := json.Unmarshal(st.Active, &active); err != nil {
					return err
				}
			}
			add("replicas.active", float64(len(active)))
			add("cron.suspended", boolean(o.Spec.Suspend != nil && *o.Spec.Suspend))
			if st.LastScheduleTime != nil {
				add("cron.last_schedule_seconds", float64(st.LastScheduleTime.Unix()))
			}
			if st.LastSuccessfulTime != nil {
				add("cron.last_success_seconds", float64(st.LastSuccessfulTime.Unix()))
			}
		}
	}
	return e.write(ctx, rows)
}
func boolean(v bool) float64 {
	if v {
		return 1
	}
	return 0
}
func container(p Resource, o object, name string) Resource {
	p.Kind = "Container"
	p.Container = name
	for _, v := range o.Status.ContainerStatuses {
		if v.Name == name {
			p.Instance = v.ContainerID
		}
	}
	return p
}
func requirements(rr v1.ResourceRequirements) map[string]float64 {
	m := map[string]float64{}
	for what, res := range map[string]v1.ResourceList{"requests": rr.Requests, "limits": rr.Limits} {
		if q, ok := res[v1.ResourceCPU]; ok {
			m["cpu."+what+"_cores"] = q.AsApproximateFloat64()
		}
		if q, ok := res[v1.ResourceMemory]; ok {
			m["memory."+what+"_bytes"] = float64(q.Value())
		}
	}
	return m
}
func podResources(o object) map[string]float64 {
	out := map[string]float64{}
	counts := map[string]int{}
	for _, v := range o.Spec.Containers {
		for k, x := range requirements(v.Resources) {
			out[k] += x
			counts[k]++
		}
	}
	running := map[string]float64{}
	peak := map[string]float64{}
	required := len(o.Spec.Containers)
	for _, v := range o.Spec.InitContainers {
		values := requirements(v.Resources)
		if v.RestartPolicy == "Always" {
			required++
		}
		for k, x := range values {
			if running[k]+x > peak[k] {
				peak[k] = running[k] + x
			}
			if v.RestartPolicy == "Always" {
				running[k] += x
				counts[k]++
			}
		}
	}
	for k, x := range running {
		out[k] += x
	}
	for k, x := range peak {
		if x > out[k] {
			out[k] = x
		}
	}
	for k := range out {
		if strings.Contains(k, "limits") && counts[k] != required {
			delete(out, k)
			continue
		}
		if strings.HasPrefix(k, "cpu") {
			out[k] += o.Spec.Overhead.Cpu().AsApproximateFloat64()
		} else {
			out[k] += o.Spec.Overhead.Memory().AsApproximateFloat64()
		}
	}
	return out
}

// A completed list/watch remains usable even if sample persistence subsequently fails.
func (s status) stale(interval time.Duration) bool {
	if s.State == "permissionDenied" {
		return true
	}
	if !s.LastCacheSync.IsZero() {
		return time.Since(s.LastCacheSync) > 2*interval
	}
	return s.Failures > 0 && time.Since(s.LastSuccess) > 2*interval
}
func (e *Engine) snapshot() map[string]object {
	e.mu.RLock()
	defer e.mu.RUnlock()
	m := map[string]object{}
	for id, items := range e.cache {
		if st := e.states[id]; len(items) > 0 && st.stale(e.config().Policies[group(items[0].Kind)].Interval) {
			continue
		}
		for _, v := range items {
			m[string(v.Metadata.UID)] = v
		}
	}
	return m
}
func owners(o object, all map[string]object, cluster string) []Resource {
	var refs []Resource
	for len(refs) < 8 {
		parent := meta.GetControllerOf(&o.Metadata)
		if parent == nil {
			break
		}
		next, ok := all[string(parent.UID)]
		if !ok || next.Metadata.Namespace != o.Metadata.Namespace || next.Kind != parent.Kind {
			break
		}
		refs = append(refs, next.ref(cluster))
		o = next
	}
	return refs
}
func index(all map[string]object, kind string) map[string]object {
	m := map[string]object{}
	for _, o := range all {
		if o.Kind == kind {
			m[o.Metadata.Namespace+"/"+o.Metadata.Name] = o
		}
	}
	return m
}
func (e *Engine) write(ctx context.Context, rows []Sample) error {
	if len(rows) > 100000 {
		return c.ErrBudget
	}
	for len(rows) > 0 {
		n := len(rows)
		if n > 2000 {
			n = 2000
		}
		if err := e.db.Write(ctx, rows[:n]); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}
func (e *Engine) nodes(ctx context.Context) error {
	var list metrics.NodeMetricsList
	if err := e.fetch(ctx, "/apis/metrics.k8s.io/v1beta1/nodes", &list); err != nil {
		return err
	}
	idx := index(e.snapshot(), "Node")
	var rows []Sample
	for _, v := range list.Items {
		o, ok := idx["/"+v.Name]
		if !ok || !matches(o, v.ObjectMeta, v.Timestamp.Time) {
			continue
		}
		r := o.ref(e.scope.Cluster)
		rows = append(rows, usage(r, v.Usage, v.Timestamp.Time, v.Window.Duration, nil)...)
	}
	if len(list.Items) > 0 && len(rows) == 0 {
		return errors.New("node cache not synchronized")
	}
	return e.write(ctx, rows)
}
func matches(o object, m meta.ObjectMeta, t time.Time) bool {
	return (m.UID == "" || m.UID == o.Metadata.UID) && !t.Before(o.Metadata.CreationTimestamp.Time) && !t.After(time.Now().Add(time.Minute))
}
func usage(r Resource, res v1.ResourceList, at time.Time, window time.Duration, refs []Resource) []Sample {
	var out []Sample
	for name, k := range map[v1.ResourceName]string{v1.ResourceCPU: "cpu.usage_cores", v1.ResourceMemory: "memory.working_set_bytes"} {
		q, ok := res[name]
		if !ok {
			continue
		}
		s := point(r, k, "metrics-server", at, q.AsApproximateFloat64())
		s.WindowMS = window.Milliseconds()
		s.Owners = refs
		out = append(out, s)
	}
	return out
}
func (e *Engine) pods(ctx context.Context, ns string) error {
	var list metrics.PodMetricsList
	if err := e.fetch(ctx, "/apis/metrics.k8s.io/v1beta1"+scoped(ns)+"/pods", &list); err != nil {
		return err
	}
	all := e.snapshot()
	idx := index(all, "Pod")
	var rows []Sample
	for _, v := range list.Items {
		o, ok := idx[v.Namespace+"/"+v.Name]
		if !ok || ns != "" && ns != v.Namespace || !matches(o, v.ObjectMeta, v.Timestamp.Time) {
			continue
		}
		r := o.ref(e.scope.Cluster)
		refs := owners(o, all, r.Cluster)
		sums := v1.ResourceList{}
		counts := map[v1.ResourceName]int{}
		for _, item := range v.Containers {
			if atomic.LoadInt32(&e.pressure) == 0 {
				rows = append(rows, usage(container(r, o, item.Name), item.Usage, v.Timestamp.Time, v.Window.Duration, refs)...)
			}
			for k, q := range item.Usage {
				x := sums[k]
				x.Add(q)
				sums[k] = x
				counts[k]++
			}
		}
		for k, n := range counts {
			if n < len(v.Containers) {
				delete(sums, k)
			}
		}
		rows = append(rows, usage(r, sums, v.Timestamp.Time, v.Window.Duration, refs)...)
	}
	if len(list.Items) > 0 && len(rows) == 0 {
		return fmt.Errorf("pod cache not synchronized")
	}
	return e.write(ctx, rows)
}
