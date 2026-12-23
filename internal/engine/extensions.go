package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"k8s.io/client-go/rest"
)

func (e *Engine) extensions(jobs []job) ([]job, error) {
	cfg := e.config()
	for _, source := range []string{"apiserver", "etcd", "nodeExporter", "ksm"} {
		name := source
		if cfg.Collectors[name] == "disabled" {
			continue
		}
		targets := cfg.Endpoints[name]
		if len(targets) == 0 {
			if name == "apiserver" {
				r := Resource{Cluster: cfg.Cluster, Kind: "APIServer", Name: "service", UID: "service"}
				jobs = append(jobs, job{name, "apiserver", func(ctx context.Context) error { return e.prom(ctx, e.api, e.host+"/metrics", name, r) }})
			} else {
				e.record(name, c.ErrNoSample, time.Now().UTC())
			}
			continue
		}
		for _, target := range targets {
			ep := target
			if ep.Service != "" {
				j, err := e.discoveryJob(name, ep)
				if err != nil {
					return nil, err
				}
				jobs = append(jobs, j)
				continue
			}
			rc := &rest.Config{Host: ep.URL, TLSClientConfig: rest.TLSClientConfig{CAFile: ep.CA, CertFile: ep.Cert, KeyFile: ep.Key}, BearerTokenFile: ep.TokenFile}
			client, err := rest.HTTPClientFor(rc)
			if err != nil {
				if cfg.Collectors[name] == "enabled" {
					return nil, err
				}
				e.record(name+"/"+ep.Name, err, time.Now().UTC())
				continue
			}
			client = &http.Client{Transport: client.Transport, Timeout: client.Timeout, CheckRedirect: noRedirect}
			kind := map[string]string{"apiserver": "APIServer", "etcd": "Etcd", "nodeExporter": "Node", "ksm": "Namespace"}[name]
			jobs = append(jobs, job{name + "/" + ep.Name, group(kind), func(ctx context.Context) error {
				r := Resource{Cluster: cfg.Cluster, Kind: kind, Name: ep.Name, UID: ep.Name}
				if kind == "Node" {
					o, ok := index(e.snapshot(), "Node")["/"+ep.Name]
					if !ok {
						return c.ErrNoSample
					}
					r = o.ref(cfg.Cluster)
				}
				return e.prom(ctx, client, ep.URL, name, r)
			}})
		}
	}
	return jobs, nil
}

type fsStats struct {
	Time                                     time.Time
	CapacityBytes, UsedBytes, AvailableBytes *uint64
}
type ioStats struct{ RxBytes, TxBytes, RxErrors, TxErrors, RxDropped, TxDropped *uint64 }
type summaryStats struct {
	CPU *struct {
		Time           time.Time
		UsageNanoCores *uint64
	}
	Memory *struct {
		Time            time.Time
		WorkingSetBytes *uint64
	}
	Network *struct {
		Time       time.Time
		Interfaces []networkInterface
		ioStats
	}
	Fs *fsStats
}
type summaryPod struct {
	summaryStats
	PodRef     struct{ Name, Namespace, UID string }
	Ephemeral  *fsStats `json:"ephemeral-storage"`
	Containers []struct {
		Name string
		summaryStats
		Rootfs *fsStats
	}
	Volume []struct {
		Name string
		fsStats
		PVCRef *struct{ Name, Namespace string }
	}
}

func (e *Engine) summary(ctx context.Context, path string, node Resource, all map[string]object) error {
	var data struct {
		Node summaryStats
		Pods []summaryPod
	}
	if err := e.fetch(ctx, path, &data); err != nil {
		return err
	}
	now := time.Now().UTC()
	cfg := e.config()
	var rows []Sample
	add := func(r Resource, k string, at time.Time, v float64) {
		estimated := at.IsZero()
		if estimated {
			at = now
		}
		p := point(r, k, "kubelet", at, v)
		p.EstimatedTime = estimated
		rows = append(rows, p)
	}
	disk := func(r Resource, f *fsStats) {
		if f == nil {
			return
		}
		for k, v := range map[string]*uint64{"capacity": f.CapacityBytes, "used": f.UsedBytes, "available": f.AvailableBytes} {
			if v != nil {
				add(r, "storage."+k+"_bytes", f.Time, float64(*v))
			}
		}
	}
	apply := func(r Resource, s summaryStats) {
		gap := 2 * cfg.Policies[group(r.Kind)].Interval
		fallback := func(k string, at time.Time, v float64) {
			latest, err := e.db.Latest(ctx, Key{Resource: r, Metric: k})
			if err == nil && latest.Source == "metrics-server" && now.Sub(time.UnixMilli(latest.ObservedMS)) <= gap {
				return
			}
			add(r, k, at, v)
		}
		if s.CPU != nil && s.CPU.UsageNanoCores != nil {
			fallback("cpu.usage_cores", s.CPU.Time, float64(*s.CPU.UsageNanoCores)/1e9)
		}
		if s.Memory != nil && s.Memory.WorkingSetBytes != nil {
			fallback("memory.working_set_bytes", s.Memory.Time, float64(*s.Memory.WorkingSetBytes))
		}
		disk(r, s.Fs)
		if n := s.Network; n != nil && r.Kind != "Container" {
			for k, counter := range networkCounters(n.ioStats, n.Interfaces) {
				v := counter.value
				if v == nil {
					continue
				}
				add(r, "network."+k+"_total", n.Time, float64(*v))
				at := n.Time
				if at.IsZero() {
					at = now
				}
				if strings.HasSuffix(k, "bytes") {
					if rate, ok := e.rate("kubelet/"+r.UID+"/"+k+"/"+counter.source, at, float64(*v), gap); ok {
						rows = append(rows, point(r, "network."+k+"_per_second", "derived", at, rate))
					}
				}
			}
		}
	}
	apply(node, data.Node)
	e.mu.RLock()
	traffic := e.podTraffic[node.UID]
	e.mu.RUnlock()
	primary := map[string]map[string]bool{}
	volumes := index(all, "PVC")
	pvs := index(all, "PV")
	seen := map[string]bool{}
	missing := map[string]object{}
	mirrors := map[string]object{}
	for _, o := range all {
		if o.Kind != "Pod" || o.Spec.NodeName != node.Name || o.Status.Phase != "Running" {
			continue
		}
		if o.mirrorUID != "" {
			mirrors[o.mirrorUID] = o
		}
		for _, vol := range o.Spec.Volumes {
			if ref := vol.PersistentVolumeClaim; ref != nil {
				key := o.Metadata.Namespace + "/" + ref.ClaimName
				if pvc, ok := volumes[key]; ok {
					missing[key] = pvc
				}
			}
		}
	}
	for _, p := range data.Pods {
		o, ok := all[p.PodRef.UID]
		if !ok {
			o, ok = mirrors[p.PodRef.UID]
		}
		if o.Spec.NodeName != "" && o.Spec.NodeName != node.Name {
			continue
		}
		if !ok || o.Kind != "Pod" || o.Metadata.Namespace != p.PodRef.Namespace || o.Metadata.Name != p.PodRef.Name {
			continue
		}
		r := o.ref(node.Cluster)
		if o.Spec.HostNetwork {
			p.Network = nil
		}
		if n := p.Network; n != nil {
			primary[r.UID] = map[string]bool{}
			for k := range networkCounters(n.ioStats, n.Interfaces) {
				primary[r.UID][k] = true
			}
		}
		apply(r, p.summaryStats)
		disk(r, p.Ephemeral)
		for _, v := range p.Containers {
			cr := container(r, o, v.Name)
			apply(cr, v.summaryStats)
			disk(cr, v.Rootfs)
		}
		claims := map[string]string{}
		for _, vol := range o.Spec.Volumes {
			if ref := vol.PersistentVolumeClaim; ref != nil {
				key := o.Metadata.Namespace + "/" + ref.ClaimName
				claims[vol.Name] = key

			}
		}
		for _, v := range p.Volume {
			key := claims[v.Name]
			if v.PVCRef != nil {
				if ns := v.PVCRef.Namespace; ns != "" && ns != o.Metadata.Namespace {
					continue
				}
				key = o.Metadata.Namespace + "/" + v.PVCRef.Name
			}
			pvc, ok := volumes[key]
			if !ok || seen[key] {
				continue
			}
			if v.UsedBytes != nil {
				seen[key] = true
			} else {
				missing[key] = pvc
			}
			disk(pvc.ref(node.Cluster), &v.fsStats)
			if pv, ok := pvs["/"+pvc.Spec.VolumeName]; ok {
				disk(pv.ref(node.Cluster), &v.fsStats)
			}
		}
	}
	if cfg.Collectors["cadvisor"] != "disabled" {
		rows = append(rows, e.trafficFallback(traffic, primary, all, node, now, 2*cfg.Policies["node"].Interval)...)
	}
	if len(rows) == 0 {
		return c.ErrNoSample
	}
	if err := e.write(ctx, rows); err != nil {
		return err
	}
	for key := range seen {
		delete(missing, key)
	}
	if len(missing) > 0 && strings.HasSuffix(path, "/stats/summary") {
		// A missing volume endpoint must not invalidate the successful node sample.
		fallback, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		start := time.Now().UTC()
		raw, err := get(fallback, e.api, e.host+strings.TrimSuffix(path, "/stats/summary")+"/metrics")
		e.record("volumeStats/"+node.Name+"/"+node.UID, err, start)
		var extra []Sample
		if err == nil {
			extra = volumeSamples(raw, missing, pvs, node.Cluster, time.Now().UTC())
			for _, s := range extra {
				if s.Key.Resource.Kind == "PVC" {
					delete(missing, s.Key.Resource.Namespace+"/"+s.Key.Resource.Name)
				}
			}
		}
		if len(missing) > 0 {
			extra = append(extra, hostPathSamples("/config/hostpath-usage.json", missing, pvs, node, now)...)
		}
		if len(extra) > 0 {
			return e.write(ctx, extra)
		}
	}
	return nil
}

func (e *Engine) prom(ctx context.Context, client *http.Client, address, name string, r Resource) error {
	raw, err := get(ctx, client, address)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return errors.New("empty metrics")
	}
	rows, err := e.parseMetrics(raw, name, r, time.Now().UTC())
	if err != nil {
		return fmt.Errorf("%s parse: %w", name, err)
	}
	if len(rows) == 0 {
		if name == "cadvisor" && rows != nil {
			return nil
		}
		return c.ErrNoSample
	}
	return e.write(ctx, rows)
}

func (e *Engine) nodeJobs() map[string]job {
	cfg := e.config()
	out := map[string]job{}
	e.mu.RLock()
	for _, targets := range e.discovered {
		for key, j := range targets {
			out[key] = j
		}
	}
	e.mu.RUnlock()
	for _, source := range []string{"kubelet", "cadvisor"} {
		name := source
		if cfg.Collectors[name] == "disabled" {
			continue
		}
		e.mu.RLock()
		nodes := e.cache["resources/Node/"]
		e.mu.RUnlock()
		for _, o := range nodes {
			r := o.ref(cfg.Cluster)
			base := "/api/v1/nodes/" + url.PathEscape(r.Name) + "/proxy"
			id := name + "/" + r.Name + "/" + r.UID
			out[id] = job{id, "node", func(ctx context.Context) error {
				if name == "kubelet" {
					return e.summary(ctx, base+"/stats/summary", r, e.snapshot())
				}
				return e.prom(ctx, e.api, e.host+base+"/metrics/cadvisor", name, r)
			}}
		}
	}
	return out
}

// Each discovered target has its own deadline and backoff. All share the
// global collector semaphore; a removed node cancels outstanding requests.
func (e *Engine) discover(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	active := map[string]context.CancelFunc{}
	timer := time.NewTicker(5 * time.Second)
	defer timer.Stop()
	for {
		targets := e.nodeJobs()
		for id, stop := range active {
			if _, ok := targets[id]; !ok {
				stop()
				delete(active, id)
			}
		}
		for id, j := range targets {
			if _, ok := active[id]; ok {
				continue
			}
			if len(active) >= 4096 {
				e.record("discovery", c.ErrBudget, time.Now())
				break
			}
			child, stop := context.WithCancel(ctx)
			active[id] = stop
			wg.Add(1)
			go func(j job) { defer wg.Done(); e.loop(child, j) }(j)
		}
		select {
		case <-ctx.Done():
			for _, stop := range active {
				stop()
			}
			return
		case <-timer.C:
		}
	}
}
