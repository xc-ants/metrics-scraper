package engine

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	dashboard "github.com/kubernetes-sigs/dashboard-metrics-scraper/pkg/api/dashboard"
	"k8s.io/apimachinery/pkg/types"
)

func match(r, actual Resource) bool {
	return r.Kind == actual.Kind && r.Name == actual.Name && r.Namespace == actual.Namespace && r.Container == actual.Container && (r.UID == "" || r.UID == actual.UID) && (r.Instance == "" || r.Instance == actual.Instance)
}
func windows(q c.Query) int64 {
	if q.Start == nil {
		return 1
	}
	return 1 + (q.End.UnixMilli()-q.Start.UnixMilli()-1)/(q.StepSeconds*1000)
}
func (e *Engine) Execute(ctx context.Context, scope c.Scope, req c.Request, l c.Limits) (c.Response, error) {
	var resp c.Response
	if err := req.Check(scope, l); err != nil {
		return resp, err
	}
	budget := e.config().Budget
	left, scan := l.Points, budget.MaxScan
	plans := make([][]Key, len(req.Queries))
	resources := make([]Resource, len(req.Queries))
	for i, q := range req.Queries {
		resources[i] = q.Resource
	}
	keys, err := e.db.Find(ctx, scope, resources, func(k Key) bool {
		for _, q := range req.Queries {
			if match(q.Resource, k.Resource) {
				for _, name := range q.Metrics {
					if name == k.Metric {
						return true
					}
				}
			}
		}
		return false
	}, l.Points)
	if err != nil {
		return resp, err
	}
	for i, q := range req.Queries {
		for _, name := range q.Metrics {
			found := false
			for _, k := range keys {
				if k.Metric == name && match(q.Resource, k.Resource) {
					left -= windows(q)
					if left < 0 {
						return resp, c.ErrBudget
					}
					plans[i] = append(plans[i], k)
					found = true
				}
			}
			if !found {
				left -= windows(q)
				if left < 0 {
					return resp, c.ErrBudget
				}
				plans[i] = append(plans[i], Key{Resource: q.Resource, Metric: name})
			}
		}
	}
	for i, q := range req.Queries {
		result := c.Result{ID: q.ID, Status: c.OK}
		for _, k := range plans[i] {
			if err := ctx.Err(); err != nil {
				return c.Response{}, err
			}
			if scan <= 0 {
				return c.Response{}, c.ErrBudget
			}
			d, _ := c.DefinitionFor(k.Metric, k.Resource.Kind)
			series := c.Series{Resource: k.Resource, Metric: k.Metric, Unit: d.Unit, Points: []c.Point{}}
			if k.Labels != "" {
				if err := json.Unmarshal([]byte(k.Labels), &series.Labels); err != nil {
					return c.Response{}, err
				}
			}
			var rows []Sample
			var err error
			if k.Resource.Cluster != "" && k.Resource.UID != "" {
				if q.Start == nil {
					var latest Sample
					latest, err = e.db.Latest(ctx, k)
					if err == nil {
						rows = []Sample{latest}
					} else if errors.Is(err, c.ErrNoSample) {
						err = nil
					}
				} else {
					rows, err = e.db.Range(ctx, k, q.Start.UnixMilli(), q.End.UnixMilli(), int(scan))
				}
			}
			if err != nil {
				if errors.Is(err, c.ErrBudget) {
					return c.Response{}, err
				}
				_, body := c.PublicError(err, q.ID)
				result.Error = &body
				result.Status = c.Failed
				break
			}
			scan -= int64(len(rows))
			now := time.Now().UTC()
			if q.Start != nil {
				now = q.Start.UTC()
			}
			pos := 0
			for n := int64(0); n < windows(q); n++ {
				p := c.Point{Time: now, Quality: c.Missing, Reason: "no_sample"}
				next := now
				if q.Start != nil {
					next = now.Add(time.Duration(q.StepSeconds) * time.Second)
				}
				from := pos
				for pos < len(rows) && (q.Start == nil || rows[pos].ObservedMS < next.UnixMilli()) {
					pos++
				}
				if q.Start == nil && pos == from {
					p.Quality, p.Reason = e.absence(k, d)
				}
				if pos > from {
					v := rows[pos-1]
					p.Value = v.Value
					p.Source = v.Source
					p.Quality = v.Quality
					p.Reason = v.Reason
					p.Valid = v.Valid
					p.Expected = v.Expected
					if q.Start == nil {
						p.Time = time.UnixMilli(v.ObservedMS).UTC()
						if time.Since(p.Time) > 2*e.config().Policies[group(k.Resource.Kind)].Interval {
							if p.Value == nil {
								p.Quality, p.Reason = e.absence(k, d)
							} else {
								p.Quality = c.Stale
								p.Reason = "expired"
							}
						}
					}
				}
				if p.Quality != c.OK {
					result.Status = c.Partial
				}
				series.Points = append(series.Points, p)
				now = next
			}
			result.Series = append(result.Series, series)
		}
		resp.Results = append(resp.Results, result)
	}
	return resp, nil
}
func (e *Engine) legacy(ctx context.Context, path string) (dashboard.SidecarMetricResultList, error) {
	var out dashboard.SidecarMetricResultList
	parts := strings.Split(strings.TrimPrefix(path, "/api/v1/dashboard/"), "/")
	r := Resource{Cluster: e.scope.Cluster}
	var names, metric string
	switch {
	case len(parts) == 5 && parts[0] == "nodes" && parts[2] == "metrics":
		r.Kind = "Node"
		names = parts[1]
		metric = parts[3]
	case len(parts) == 7 && parts[0] == "namespaces" && parts[2] == "pod-list" && parts[4] == "metrics":
		r.Kind = "Pod"
		r.Namespace = parts[1]
		names = parts[3]
		metric = parts[5]
	default:
		return out, c.ErrInvalid
	}
	if !e.scope.Allows(r) {
		return out, c.ErrForbidden
	}
	cfg := e.config()
	left := cfg.Budget.MaxPoints
	scan := cfg.Budget.MaxScan
	if strings.Count(names, ",") >= cfg.Budget.MaxQueries {
		return out, c.ErrBudget
	}
	name := "memory.working_set_bytes"
	factor := 1.
	if metric == "cpu" {
		name = "cpu.usage_cores"
		factor = 1000
	}
	start := time.Now().Add(-cfg.Policies[group(r.Kind)].Retention).UnixMilli()
	end := time.Now().UnixMilli() + 1
	for _, id := range strings.Split(names, ",") {
		if left <= 0 || scan <= 0 {
			return out, c.ErrBudget
		}
		r.Name = id
		old, bound, err := e.db.BeforeCutover(ctx, Key{Resource: r, Metric: name}, start, end, int(left))
		if err != nil {
			return out, err
		}
		type value struct {
			at int64
			v  float64
		}
		byMinute := map[int64]value{}
		for _, p := range old {
			byMinute[p.TimeMS/60000] = value{p.TimeMS, p.Value}
		}
		scan -= int64(len(old))
		keys, err := e.db.Find(ctx, e.scope, []Resource{r}, func(k Key) bool { return match(r, k.Resource) && k.Metric == name }, left)
		if err != nil {
			return out, err
		}
		for _, k := range keys {
			if bound >= end {
				break
			}
			if scan <= 0 {
				return out, c.ErrBudget
			}
			rows, err := e.db.Range(ctx, k, bound, end, int(scan))
			if err != nil {
				return out, err
			}
			scan -= int64(len(rows))
			selected, err := c.LegacyMinutes(rows)
			if err != nil {
				return out, err
			}
			for _, v := range selected {
				minute := v.ObservedMS / 60000
				if v.ObservedMS > byMinute[minute].at {
					byMinute[minute] = value{v.ObservedMS, math.Ceil(*v.Value * factor)}
				}
			}
		}
		if len(byMinute) == 0 {
			continue
		}
		left -= int64(len(byMinute))
		if left < 0 {
			return out, c.ErrBudget
		}
		item := dashboard.SidecarMetric{DataPoints: dashboard.DataPoints{}, MetricName: metric, UIDs: []types.UID{types.UID(id)}}
		for _, v := range byMinute {
			item.MetricPoints = append(item.MetricPoints, dashboard.MetricPoint{Timestamp: time.UnixMilli(v.at).UTC().Truncate(time.Second), Value: uint64(v.v)})
		}
		sort.Slice(item.MetricPoints, func(i, j int) bool { return item.MetricPoints[i].Timestamp.Before(item.MetricPoints[j].Timestamp) })
		out.Items = append(out.Items, item)
	}
	return out, nil
}
func (e *Engine) ready() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, ns := range e.config().Namespaces {
		id := "resources/Pod/" + ns
		st := e.states[id]
		if _, ok := e.cache[id]; !ok || st.stale(e.config().Policies["pod"].Interval) {
			return false
		}
	}
	if e.scope.ClusterWide {
		st := e.states["resources/Node/"]
		if _, ok := e.cache["resources/Node/"]; !ok || st.stale(e.config().Policies["node"].Interval) {
			return false
		}
	}
	return true
}
func (e *Engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if path == "/healthz" || path == "/readyz" {
		if path == "/readyz" && !e.ready() {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	requestID := strconv.FormatUint(atomic.AddUint64(&e.queries, 1), 10)
	start := time.Now()
	defer func() { atomic.AddUint64(&e.queryNS, uint64(time.Since(start))) }()
	fail := func(err error) {
		code, body := c.PublicError(err, requestID)
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(body)
	}
	auth := r.Header.Get("X-Scraper-Token")
	if auth == "" && strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		auth = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	}
	digest := sha256.Sum256([]byte(auth))
	if subtle.ConstantTimeCompare(digest[:], e.secret[:]) != 1 {
		// Consume small rejected requests before closing HTTP/1 connections so
		// clients receive the 401 even when headers and body arrive separately.
		if r.ContentLength > 0 && r.ContentLength <= 4096 && r.Header.Get("Expect") == "" {
			_, _ = io.CopyN(io.Discard, r.Body, r.ContentLength)
		}
		fail(c.ErrUnauthenticated)
		return
	}
	select {
	case e.querySlots <- struct{}{}:
		defer func() { <-e.querySlots }()
	default:
		fail(c.ErrBusy)
		return
	}
	b := e.config().Budget
	ctx, cancel := context.WithTimeout(r.Context(), b.Timeout)
	defer cancel()
	var body any
	var err error
	if r.Method != "GET" && path != "/api/v2/query" && path != "/api/v2/query/batch" {
		w.WriteHeader(405)
		return
	}
	switch path {
	case "/api/v2/query", "/api/v2/query/batch":
		if r.Method != "POST" {
			w.WriteHeader(405)
			return
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		var req c.Request
		single := path == "/api/v2/query"
		if single {
			var q c.Query
			err = dec.Decode(&q)
			req.Queries = []c.Query{q}
		} else {
			err = dec.Decode(&req)
		}
		if err == nil {
			if tail := dec.Decode(new(any)); tail != io.EOF {
				err = tail
				if err == nil {
					err = c.ErrInvalid
				}
			}
		}
		if err != nil {
			var large *http.MaxBytesError
			if errors.As(err, &large) {
				fail(c.ErrBody)
			} else {
				fail(c.ErrInvalid)
			}
			return
		}
		limits := b.QueryLimits()
		if atomic.LoadInt32(&e.pressure) > 0 {
			limits.Points = limits.Points/2 + 1
		}
		var response c.Response
		response, err = e.Execute(ctx, e.scope, req, limits)
		if err == nil {
			if single {
				body = response.Results[0]
			} else {
				body = response
			}
		}
	case "/api/v2/metrics":
		body = c.Catalog()
	case "/api/v2/resources":
		q := r.URL.Query()
		offset, limit := 0, 100
		if q.Get("offset") != "" {
			offset, err = strconv.Atoi(q.Get("offset"))
			if err != nil || offset < 0 {
				fail(c.ErrInvalid)
				return
			}
		}
		if q.Get("limit") != "" {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil || limit < 1 || limit > 500 {
				fail(c.ErrInvalid)
				return
			}
		}
		if ns := q.Get("namespace"); ns != "" && !e.scope.ClusterWide && !e.scope.Namespaces[ns] {
			fail(c.ErrForbidden)
			return
		}
		keys, x := e.db.Keys(ctx, e.scope, func(k Key) bool {
			v := k.Resource
			return (q.Get("kind") == "" || q.Get("kind") == v.Kind) && (q.Get("namespace") == "" || q.Get("namespace") == v.Namespace) && (q.Get("name") == "" || q.Get("name") == v.Name)
		}, b.MaxSeries)
		if x != nil {
			fail(x)
			return
		}
		seen := map[Resource]bool{}
		items := []Resource{}
		for _, k := range keys {
			if !seen[k.Resource] {
				seen[k.Resource] = true
				items = append(items, k.Resource)
			}
		}
		sort.Slice(items, func(i, j int) bool { return fmt.Sprint(items[i]) < fmt.Sprint(items[j]) })
		total := len(items)
		if offset > total {
			offset = total
		}
		if offset+limit > total {
			limit = total - offset
		}
		payload := map[string]any{"items": items[offset : offset+limit], "total": total}
		if q.Get("kind") == "APIServer" && e.scope.ClusterWide {
			payload["supportsEtcdTrends"] = true
			payload["collectorStatus"] = e.collectorStatus()
		}
		body = payload
	case "/api/v2/diagnostics", "/api/v2/events", "/metrics":
		stats, x := e.db.Stats(ctx)
		if x != nil {
			fail(x)
			return
		}
		if path == "/metrics" {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			for op, t := range e.db.Timings() {
				fmt.Fprintf(w, `scraper_storage_operations_total{operation="%s"} %d
scraper_storage_duration_seconds_total{operation="%s"} %f
scraper_storage_duration_seconds_max{operation="%s"} %f
scraper_storage_slow_operations_total{operation="%s"} %d
`, op, t.Calls, op, float64(t.TotalUS)/1e6, op, float64(t.MaxUS)/1e6, op, t.SlowCalls)
			}
			fmt.Fprintf(w, "scraper_series %d\nscraper_points %d\nscraper_storage_bytes %d\nscraper_evictions_total %d\nscraper_rejected_total %d\nscraper_queries_total %d\nscraper_collection_errors_total %d\n", stats.Series, stats.Points, stats.Bytes, stats.Evicted, stats.Rejected, atomic.LoadUint64(&e.queries), atomic.LoadUint64(&e.failures))
			return
		}
		e.mu.RLock()
		if path == "/api/v2/events" {
			body = append([]event{}, e.events...)
		} else {
			states := map[string]status{}
			for k, v := range e.states {
				states[k] = v
			}
			reports := map[string]deviceReport{}
			for name, v := range e.deviceReports {
				if time.Since(v.At) <= 2*e.config().Policies["node"].Interval {
					reports[name] = v
				}
			}
			body = map[string]any{"storageTimings": e.db.Timings(), "diskDevices": reports, "jobs": states, "storage": stats, "collectors": e.config().Collectors, "pressure": atomic.LoadInt32(&e.pressure)}
		}
		e.mu.RUnlock()
	default:
		if !strings.HasPrefix(path, "/api/v1/dashboard/") {
			w.WriteHeader(404)
			return
		}
		body, err = e.legacy(ctx, path)
	}
	if err != nil {
		fail(err)
		return
	}
	data, err := json.Marshal(body)
	if err != nil {
		fail(err)
		return
	}
	if len(data) > 16<<20 {
		fail(c.ErrBudget)
		return
	}
	w.Write(data)
}

// Historical gaps must not inherit the current collector state.
func (e *Engine) absence(k Key, d c.Definition) (c.Quality, string) {
	cfg := e.config()
	var collector string
	switch {
	case k.Resource.Kind == "Etcd":
		collector = "etcd"
	case k.Resource.Kind == "APIServer":
		collector = "apiserver"
	case (k.Resource.Kind == "PVC" || k.Resource.Kind == "PV") && (k.Metric == "storage.used_bytes" || k.Metric == "storage.used_ratio"):
		collector = "kubelet"
	case k.Resource.Kind == "Container" && (strings.HasPrefix(k.Metric, "cpu.throttled") || k.Metric == "cpu.periods_total"):
		collector = "cadvisor"
	case strings.HasPrefix(k.Metric, "network."):
		collector = "kubelet"
	case strings.HasPrefix(k.Metric, "disk.") && (k.Resource.Kind == "Container" || cfg.Collectors["nodeExporter"] == "disabled" || len(cfg.Endpoints["nodeExporter"]) == 0):
		collector = "cadvisor"
	case strings.HasPrefix(k.Metric, "disk.") || strings.HasPrefix(k.Metric, "load."):
		collector = "nodeExporter"
	case len(d.Sources) == 1:
		collector = d.Sources[0]
	}
	if state, ok := cfg.Collectors[collector]; ok {
		if state == "disabled" {
			return c.Unsupported, "collector_disabled"
		}
		e.mu.RLock()
		defer e.mu.RUnlock()
		if k.Resource.Kind == "PVC" && collector == "kubelet" {
			return e.volumeAbsenceLocked(k.Resource)
		}
		if k.Resource.Kind == "Pod" || k.Resource.Kind == "Container" {
			for id, items := range e.cache {
				if !strings.HasPrefix(id, "resources/Pod/") {
					continue
				}
				for _, o := range items {
					if string(o.Metadata.UID) != k.Resource.UID {
						continue
					}
					if o.Status.Phase != "" && o.Status.Phase != "Running" {
						return c.Missing, "pod_not_running"
					}
					if o.Spec.HostNetwork && strings.HasPrefix(k.Metric, "network.") {
						return c.Unsupported, "host_network_shared"
					}
					if k.Resource.Kind == "Container" {
						for _, st := range o.Status.ContainerStatuses {
							if st.Name == k.Resource.Container && (st.State.Waiting != nil || st.State.Terminated != nil) {
								return c.Missing, "container_not_running"
							}
						}
						if collector == "cadvisor" || collector == "kubelet" {
							for _, node := range e.cache["resources/Node/"] {
								if node.Metadata.Name != o.Spec.NodeName {
									continue
								}
								st := e.states[collector+"/"+o.Spec.NodeName+"/"+string(node.Metadata.UID)]
								switch st.State {
								case "permissionDenied", "degraded", "budget", "timeout":
									return c.Failed, st.State
								case "unsupported":
									return c.Unsupported, "endpoint_unavailable"
								}
							}
						}
						if collector == "cadvisor" && strings.HasPrefix(k.Metric, "disk.") && k.Resource.Instance != "" {
							for _, node := range e.cache["resources/Node/"] {
								if node.Metadata.Name != o.Spec.NodeName {
									continue
								}
								snap, ok := e.podTraffic[string(node.Metadata.UID)]
								if !ok || time.Since(snap.at) > 2*cfg.Policies["node"].Interval {
									return c.Missing, "cadvisor_snapshot_unavailable"
								}
								if !snap.visible[k.Resource] {
									return c.Missing, "cadvisor_container_not_observed"
								}
								return c.Missing, "cadvisor_disk_counters_not_exposed"
							}
						}
						if collector == "cadvisor" && strings.HasPrefix(k.Metric, "cpu.") && k.Resource.Instance != "" {
							for _, spec := range o.Spec.Containers {
								if spec.Name == k.Resource.Container && spec.Resources.Limits.Cpu().IsZero() && o.Spec.Resources.Limits.Cpu().IsZero() {
									return c.Missing, "cpu_limit_not_configured"
								}
							}
						}
					}
				}
			}
		}
		stateKey := collector
		if k.Resource.Kind == "Node" && k.Resource.UID != "" && (collector == "kubelet" || collector == "cadvisor") {
			stateKey += "/" + k.Resource.Name + "/" + k.Resource.UID
		}
		if st, ok := e.states[stateKey]; ok {
			switch st.State {
			case "permissionDenied", "timeout", "degraded":
				return c.Failed, st.State
			case "unsupported":
				return c.Unsupported, "endpoint_unavailable"
			}
		}
	}
	switch {
	case k.Resource.Kind == "Container" && k.Resource.Instance == "":
		return c.Missing, "container_instance_unavailable"
	case collector == "cadvisor" && strings.HasPrefix(k.Metric, "cpu."):
		return c.Missing, "cfs_sample_unavailable"
	case collector == "cadvisor" && strings.HasPrefix(k.Metric, "disk."):
		if k.Resource.Kind == "Container" {
			return c.Missing, "cadvisor_fs_and_blkio_unavailable"
		}
		return c.Missing, "disk_sample_unavailable"
	case collector == "kubelet" && (k.Resource.Kind == "PVC" || k.Resource.Kind == "PV"):
		return c.Missing, "volume_stats_unavailable"
	case collector == "kubelet" && strings.HasPrefix(k.Metric, "network."):
		return c.Missing, "network_sample_unavailable"
	}
	return c.Missing, "no_sample"
}
