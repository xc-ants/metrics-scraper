package engine

import (
	"context"
	"math"
	"sort"
	"strings"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

type counter struct {
	at time.Time
	v  float64
}

func (e *Engine) rate(id string, now time.Time, v float64, maxGap time.Duration) (float64, bool) {
	value, reason := e.rateReason(id, now, v, maxGap)
	return value, reason == "ok"
}
func (e *Engine) rateReason(id string, now time.Time, v float64, maxGap time.Duration) (float64, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	prev, ok := e.counters[id]
	if ok && !now.After(prev.at) {
		return 0, "out_of_order"
	}
	if !ok && len(e.counters) >= 50000 {
		return 0, "counter_budget"
	}
	e.counters[id] = counter{now, v}
	elapsed := now.Sub(prev.at)
	if !ok {
		return 0, "first_sample"
	}
	if v < prev.v {
		return 0, "counter_reset"
	}
	if elapsed > maxGap {
		return 0, "sample_gap"
	}
	return (v - prev.v) / elapsed.Seconds(), "ok"
}
func quantile(buckets map[float64]float64, q float64) (float64, bool) {
	total := buckets[math.Inf(1)]
	if total <= 0 || len(buckets) < 2 || q <= 0 || q >= 1 {
		return 0, false
	}
	bounds := make([]float64, 0, len(buckets))
	for x := range buckets {
		bounds = append(bounds, x)
	}
	sort.Float64s(bounds)
	last := 0.
	for _, x := range bounds {
		if buckets[x] < last {
			return 0, false
		}
		last = buckets[x]
	}
	a, n := 0., 0.
	for _, x := range bounds {
		if math.IsInf(x, 1) {
			return a, true
		}
		if buckets[x] >= q*total {
			return a + (x-a)*(q*total-n)/(buckets[x]-n), true
		}
		a, n = x, buckets[x]
	}
	return 0, false
}
func ratios(r Resource, values map[string]float64, now time.Time) []Sample {
	var out []Sample
	for _, f := range [][3]string{
		{"cpu.usage_cores", "cpu.capacity_cores", "cpu.capacity_ratio"}, {"cpu.usage_cores", "cpu.allocatable_cores", "cpu.allocatable_ratio"},
		{"memory.working_set_bytes", "memory.capacity_bytes", "memory.capacity_ratio"}, {"memory.working_set_bytes", "memory.allocatable_bytes", "memory.allocatable_ratio"},
		{"cpu.usage_cores", "cpu.requests_cores", "cpu.request_ratio"}, {"cpu.usage_cores", "cpu.limits_cores", "cpu.limit_ratio"},
		{"memory.working_set_bytes", "memory.requests_bytes", "memory.request_ratio"}, {"memory.working_set_bytes", "memory.limits_bytes", "memory.limit_ratio"},
		{"storage.used_bytes", "storage.capacity_bytes", "storage.used_ratio"},
	} {
		if _, ok := c.DefinitionFor(f[2], r.Kind); !ok {
			continue
		}
		a, ok := values[f[0]]
		b := values[f[1]]
		if r.Kind == "Cluster" && strings.Contains(f[2], "request_ratio") {
			a, ok = values[f[1]]
			b = values[strings.Replace(f[1], "requests", "allocatable", 1)]
		}
		if ok && b > 0 {
			out = append(out, point(r, f[2], "derived", now, a/b))
		}
	}
	return out
}
func (e *Engine) aggregate(ctx context.Context) error {
	all := e.snapshot()
	cfg := e.config()
	now := time.Now().UTC()
	current, err := e.db.Snapshot(ctx, func(k Key) bool {
		switch k.Resource.Kind {
		case "Pod", "Container", "Node", "PVC", "PV":
			return !strings.HasSuffix(k.Metric, "_ratio")
		}
		return false
	})
	if err != nil {
		return err
	}
	vals := map[Resource]map[string]float64{}
	for _, v := range current {
		r := v.Key.Resource
		if _, ok := all[r.UID]; !ok || v.Quality != c.OK || now.Sub(time.UnixMilli(v.ObservedMS)) > 2*cfg.Policies[group(r.Kind)].Interval {
			continue
		}
		if vals[r] == nil {
			vals[r] = map[string]float64{}
		}
		vals[r][v.Key.Metric] = *v.Value
	}
	var rows []Sample
	for r, m := range vals {
		rows = append(rows, ratios(r, m, now)...)
	}
	cluster := Resource{Cluster: cfg.Cluster, Kind: "Cluster", Name: cfg.Cluster, UID: cfg.Cluster}
	spaces := map[string]Resource{}
	for _, o := range all {
		if o.Kind == "Namespace" {
			spaces[o.Metadata.Name] = o.ref(cfg.Cluster)
		}
	}
	namespace := func(ns string) Resource {
		if r, ok := spaces[ns]; ok {
			return r
		}
		return Resource{Cluster: cfg.Cluster, Kind: "Namespace", Name: ns, UID: "scope:" + ns}
	}
	totals := map[Resource]map[string]float64{}
	valid := map[Resource]map[string]int{}
	expected := map[Resource]int{}
	networkExpected := map[Resource]int{}
	sum := func(r Resource, k string, v float64) {
		if totals[r] == nil {
			totals[r] = map[string]float64{}
			valid[r] = map[string]int{}
		}
		totals[r][k] += v
		valid[r][k]++
	}
	nodes := 0
	for _, o := range all {
		r := o.ref(cfg.Cluster)
		m := vals[r]
		switch r.Kind {
		case "Pod":
			if o.Status.Phase == "Succeeded" || o.Status.Phase == "Failed" {
				continue
			}
			groups := append(owners(o, all, cfg.Cluster), namespace(r.Namespace))
			if e.scope.ClusterWide {
				groups = append(groups, cluster)
			}
			for _, dst := range groups {
				expected[dst]++
				separateNetwork := !o.Spec.HostNetwork && o.Status.Phase == "Running"
				if separateNetwork {
					networkExpected[dst]++
				}
				if dst.Kind == "Namespace" || dst.Kind == "Cluster" {
					sum(dst, "pods.count", 1)
					if v, ok := m["status.ready"]; ok {
						sum(dst, "pods.ready", v)
					}
				}
				for k, v := range m {
					if !separateNetwork && strings.HasPrefix(k, "network.") {
						continue
					}
					if dst.Kind == "Cluster" && (k == "cpu.usage_cores" || k == "memory.working_set_bytes") {
						continue
					}
					if _, ok := c.DefinitionFor(k, dst.Kind); ok && k != "status.ready" && !strings.HasPrefix(k, "storage.") {
						sum(dst, k, v)
					}
				}
			}
		case "Node":
			nodes++
			sum(cluster, "nodes.count", 1)
			for k, v := range m {
				if k == "status.ready" {
					sum(cluster, "nodes.ready", v)
					continue
				}
				if strings.HasPrefix(k, "cpu.") || strings.HasPrefix(k, "memory.") || strings.HasPrefix(k, "storage.") {
					sum(cluster, k, v)
				}
			}
		case "Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob", "ReplicaSet":
			if len(owners(o, all, cfg.Cluster)) == 0 {
				sum(namespace(r.Namespace), "workloads.count", 1)
				if e.scope.ClusterWide {
					sum(cluster, "workloads.count", 1)
				}
			}
		}
	}
	for r, m := range totals {
		complete := map[string]float64{}
		for k, v := range m {
			n, want := valid[r][k], expected[r]
			if strings.HasPrefix(k, "network.") {
				want = networkExpected[r]
			}
			if r.Kind == "Cluster" && (strings.Contains(k, "capacity") || strings.Contains(k, "allocatable") || strings.Contains(k, "usage_cores") || strings.Contains(k, "working_set") || strings.HasPrefix(k, "nodes.") || strings.HasPrefix(k, "storage.")) {
				want = nodes
			}
			if k == "workloads.count" {
				want = n
			}
			s := point(r, k, "derived", now, v)
			s.Valid = &n
			s.Expected = &want
			if n < want {
				s.Quality = c.Partial
				s.Reason = "incomplete coverage"
			} else {
				complete[k] = v
			}
			rows = append(rows, s)
		}
		rows = append(rows, ratios(r, complete, now)...)
	}
	return e.write(ctx, rows)
}
