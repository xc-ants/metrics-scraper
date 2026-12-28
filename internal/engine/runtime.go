package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/storage"
	"k8s.io/client-go/rest"
)

type Resource = c.Resource
type Sample = c.Sample
type Key = c.Key
type status struct {
	LastCacheSync            time.Time
	RefreshMS                int64
	ResourceStage            string
	LastError                string `json:"LastError,omitempty"`
	State                    string
	LastSuccess, LastAttempt time.Time
	Failures, Skipped        int
	DurationMS               int64
}
type event struct {
	Reason     string `json:"Reason,omitempty"`
	At         time.Time
	Job, State string
}
type job struct {
	name, group string
	run         func(context.Context) error
}
type Engine struct {
	discovered                            map[string]map[string]job
	exporterNodes                         map[string]bool
	deviceReports                         map[string]deviceReport
	podTraffic                            map[string]trafficSnapshot
	versions                              map[string]string
	cfg                                   atomic.Value
	db                                    *storage.Store
	api                                   *http.Client
	host                                  string
	secret                                [32]byte
	scope                                 c.Scope
	mu                                    sync.RWMutex
	states                                map[string]status
	events                                []event
	cache                                 map[string][]object
	counters                              map[string]counter
	querySlots, collectSlots              chan struct{}
	queries, failures, queryNS, collectNS uint64
	pressure                              int32
	lastPrune                             time.Time // Owned by the single maintenance loop.
	reload                                func() (config.Config, error)
}

func (e *Engine) config() config.Config { return e.cfg.Load().(config.Config) }
func newEngine(ctx context.Context, cfg config.Config, rc *rest.Config) (*Engine, error) {
	if cfg.TokenFile == "" {
		return nil, errors.New("tokenFile is required for enhanced APIs")
	}
	token, err := os.ReadFile(cfg.TokenFile)
	if err != nil {
		return nil, err
	}
	secret := strings.TrimSpace(string(token))
	if len(secret) < 32 || len(secret) > 4096 {
		return nil, errors.New("expected 32-4096 byte API token")
	}
	if rc.Insecure {
		return nil, errors.New("insecure Kubernetes TLS is not supported")
	}
	client, err := rest.HTTPClientFor(rc)
	if err != nil {
		return nil, err
	}
	client = &http.Client{Transport: client.Transport, Timeout: client.Timeout, CheckRedirect: noRedirect}
	db, err := storage.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	scope := c.Scope{Subject: "platform", Cluster: cfg.Cluster, Namespaces: map[string]bool{}}
	for _, ns := range cfg.Namespaces {
		if ns == "" {
			scope.ClusterWide = true
		} else {
			scope.Namespaces[ns] = true
		}
	}
	e := &Engine{versions: map[string]string{}, api: client, host: strings.TrimRight(rc.Host, "/"), db: db, scope: scope, secret: sha256.Sum256([]byte(secret)), states: map[string]status{}, cache: map[string][]object{}, counters: map[string]counter{}, querySlots: make(chan struct{}, cfg.Budget.MaxConcurrent), collectSlots: make(chan struct{}, 8)}
	e.cfg.Store(cfg)
	return e, nil
}
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

var denied = errors.New("permission denied")

func get(ctx context.Context, client *http.Client, address string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 401, 403:
		return nil, denied
	case 404:
		return nil, c.ErrNoSample
	case 200:
	default:
		return nil, upstreamStatus(resp.StatusCode)
	}
	const max = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if len(raw) > max {
		return nil, c.ErrBudget
	}
	return raw, err
}
func (e *Engine) fetch(ctx context.Context, path string, v any) error {
	data, err := get(ctx, e.api, e.host+path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}
func group(kind string) string {
	switch kind {
	case "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "CronJob":
		return "workload"
	case "PV", "PVC":
		return "pvc"
	case "ResourceQuota":
		return "namespace"
	}
	return strings.ToLower(kind)
}
func (e *Engine) record(name string, err error, start time.Time) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.states[name]
	old := s.State
	s.LastError = safeReason(err)
	s.LastAttempt = start
	s.DurationMS = time.Since(start).Milliseconds()
	if err == nil {
		s.State = "available"
		s.Failures = 0
		s.LastSuccess = time.Now().UTC()
		if s.ResourceStage != "" {
			s.ResourceStage = "complete"
		}
	} else {
		s.Failures++
		atomic.AddUint64(&e.failures, 1)
		switch {
		case errors.Is(err, denied):
			s.State = "permissionDenied"
		case errors.Is(err, c.ErrNoSample):
			s.State = "unsupported"
		case errors.Is(err, context.DeadlineExceeded):
			s.State = "timeout"
		case errors.Is(err, c.ErrBudget):
			s.State = "budget"
		default:
			s.State = "degraded"
		}
	}
	if old != s.State || s.LastError != e.states[name].LastError {
		e.events = append(e.events, event{s.LastError, time.Now().UTC(), name, s.State})
		for len(e.events) > 128 || len(e.events) > 0 && time.Since(e.events[0].At) > 24*time.Hour {
			e.events = e.events[1:]
		}
	}
	e.states[name] = s
	return s.Failures
}
func (e *Engine) loop(ctx context.Context, j job) {
	for ctx.Err() == nil {
		cfg := e.config()
		interval := cfg.Policies[j.group].Interval
		if j.group == "maintenance" {
			interval = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case e.collectSlots <- struct{}{}:
		}
		start := time.Now().UTC()
		critical := j.name == "metrics/Node" || strings.HasPrefix(j.name, "metrics/Pod/") || strings.HasPrefix(j.name, "resources/Pod/") || j.name == "resources/Node/"
		timeout := cfg.Budget.CollectionTimeout
		switch {
		case critical:
			timeout = cfg.Budget.ResourceTimeout
		case j.name == "aggregate":
			timeout = cfg.Budget.AggregateTimeout
			critical = true
		case j.group == "maintenance":
			timeout = cfg.Budget.MaintenanceTimeout
		}
		if timeout <= 0 {
			timeout = cfg.Budget.Timeout
		}
		run, cancel := context.WithTimeout(ctx, timeout)
		err := j.run(run)
		if err == nil {
			err = run.Err()
		}
		cancel()
		<-e.collectSlots
		if ctx.Err() != nil {
			return
		}
		elapsed := time.Since(start)
		atomic.AddUint64(&e.collectNS, uint64(elapsed))
		failures := e.record(j.name, err, start)
		if elapsed >= interval {
			e.mu.Lock()
			s := e.states[j.name]
			s.Skipped += int(elapsed / interval)
			e.states[j.name] = s
			e.mu.Unlock()
		}
		delay := interval - elapsed%interval
		if failures > 0 && !critical && j.group != "maintenance" {
			if failures > 5 {
				failures = 5
			}
			delay = interval
			for n := 1; n < failures && delay < 5*time.Minute; n++ {
				delay *= 2
			}
			if delay > 5*time.Minute {
				delay = 5 * time.Minute
			}
			delay += time.Duration(rand.Int63n(int64(delay/5 + 1)))
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
func (e *Engine) maintenance(ctx context.Context) error {
	if e.reload != nil {
		start := time.Now().UTC()
		next, err := e.reload()
		if err == nil {
			err = e.apply(ctx, next)
		}
		e.record("config", err, start)
	}
	cfg := e.config()
	cuts := map[string]int64{}
	now := time.Now()
	e.mu.Lock()
	for key, v := range e.deviceReports {
		if now.Sub(v.At) > 10*time.Minute {
			delete(e.deviceReports, key)
		}
	}
	for key, v := range e.podTraffic {
		if now.Sub(v.at) > 10*time.Minute {
			delete(e.podTraffic, key)
		}
	}
	for key, v := range e.counters {
		if now.Sub(v.at) > 30*time.Minute {
			delete(e.counters, key)
		}
	}
	for key, v := range e.states {
		if _, cached := e.cache[key]; !cached && now.Sub(v.LastAttempt) > 30*time.Minute {
			delete(e.states, key)
		}
	}
	e.mu.Unlock()
	for _, d := range c.Catalog() {
		for _, kind := range d.Resources {
			cuts[kind] = now.Add(-cfg.Policies[group(kind)].Retention).UnixMilli()
		}
	}
	if atomic.LoadInt32(&e.pressure) >= 2 {
		for _, kind := range []string{"Container", "Pod", "APIServer", "Etcd"} {
			cuts[kind] = now.Add(-cfg.Policies[group(kind)].Retention / 2).UnixMilli()
		}
	}
	// Reload configuration every tick but avoid repeatedly scanning the same series.
	if now.Sub(e.lastPrune) >= 30*time.Second {
		if err := e.db.Prune(ctx, cuts); err != nil {
			return err
		}
		e.lastPrune = now
	}
	st, err := e.db.Stats(ctx)
	if err != nil {
		return err
	}
	b := cfg.Budget
	load := 100 * float64(st.Bytes) / float64(b.MaxBytes)
	for _, p := range []float64{float64(st.Points) / float64(b.MaxSamples), float64(st.Series) / float64(b.MaxSeries)} {
		if 100*p > load {
			load = 100 * p
		}
	}
	switch {
	case load >= float64(b.Critical):
		atomic.StoreInt32(&e.pressure, 2)
	case load >= float64(b.High):
		atomic.StoreInt32(&e.pressure, 1)
	case load < float64(b.Recovery):
		atomic.StoreInt32(&e.pressure, 0)
	}
	return nil
}
func (e *Engine) apply(ctx context.Context, next config.Config) error {
	old := e.config()
	if reflect.DeepEqual(old, next) {
		return nil
	}
	compare := old
	compare.Budget = next.Budget
	compare.Policies = next.Policies
	if !reflect.DeepEqual(compare, next) || old.Budget.MaxConcurrent != next.Budget.MaxConcurrent {
		return errors.New("restart required")
	}
	for k, p := range old.Policies {
		if next.Policies[k].Retention < p.Retention {
			return errors.New("shorter retention requires restart")
		}
	}
	if err := e.db.SetBudget(ctx, next.Budget); err != nil {
		return err
	}
	e.cfg.Store(next)
	return nil
}
func (e *Engine) self(ctx context.Context) error {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	r := Resource{Cluster: e.scope.Cluster, Kind: "Scraper", Name: "self", UID: "self"}
	var rows []Sample
	values := map[string]float64{
		"goroutines":            float64(runtime.NumGoroutine()),
		"heap_bytes":            float64(m.HeapAlloc),
		"gc_total":              float64(m.NumGC),
		"queries_total":         float64(atomic.LoadUint64(&e.queries)),
		"errors_total":          float64(atomic.LoadUint64(&e.failures)),
		"query_seconds_total":   float64(atomic.LoadUint64(&e.queryNS)) / 1e9,
		"collect_seconds_total": float64(atomic.LoadUint64(&e.collectNS)) / 1e9,
	}
	samples := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	metrics.Read(samples)
	if samples[0].Value.Kind() == metrics.KindFloat64 {
		values["gc_cpu_seconds_total"] = samples[0].Value.Float64()
	}
	if cpu, ok := processCPU(); ok {
		values["cpu_seconds_total"] = cpu
	}
	for name, v := range values {
		rows = append(rows, point(r, "scraper."+name, "self", time.Now(), v))
	}
	return e.db.Write(ctx, rows)
}

func Run(ctx context.Context, cfg config.Config, rc *rest.Config, reload func() (config.Config, error)) error {
	e, err := newEngine(ctx, cfg, rc)
	if err != nil {
		return err
	}
	defer e.db.Close()
	defer e.api.CloseIdleConnections()
	e.reload = reload
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs, err := e.jobs()
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); e.discover(ctx) }()
	for _, j := range jobs {
		wg.Add(1)
		go func(j job) { defer wg.Done(); e.loop(ctx, j) }(j)
	}
	srv := &http.Server{Addr: cfg.Listen, Handler: e, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16384}
	done := make(chan error, 1)
	go func() {
		if cfg.TLSCert != "" {
			done <- srv.ListenAndServeTLS(cfg.TLSCert, cfg.TLSKey)
		} else {
			done <- srv.ListenAndServe()
		}
	}()
	select {
	case <-ctx.Done():
	case err = <-done:
	}
	cancel()
	stop, finish := context.WithTimeout(context.Background(), 5*time.Second)
	defer finish()
	if srv.Shutdown(stop) != nil {
		srv.Close()
	}
	wg.Wait()
	return err
}

type upstreamStatus int

func (s upstreamStatus) Error() string { return fmt.Sprintf("upstream status %d", s) }

// Never publish arbitrary error strings: URLs, tokens and response bodies may contain secrets.
func safeReason(err error) string {
	if err == nil {
		return ""
	}
	var code upstreamStatus
	var syntax *json.SyntaxError
	var field *json.UnmarshalTypeError
	var conn net.Error
	switch {
	case errors.As(err, &code):
		return code.Error()
	case errors.Is(err, denied):
		return "upstream_access_denied"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, c.ErrNoSample):
		return "endpoint_or_sample_missing"
	case errors.Is(err, c.ErrBudget):
		return "budget_exceeded"
	case errors.Is(err, c.ErrInvalid):
		return "invalid_sample_or_argument"
	case errors.As(err, &syntax):
		return "invalid_upstream_json"
	case errors.As(err, &field):
		return "upstream_json_type_mismatch"
	case errors.As(err, &conn):
		return "network_error"
	}
	switch err.Error() {
	case "node cache not synchronized", "pod cache not synchronized", "empty metrics", "invalid resource list", "restart required", "shorter retention requires restart":
		return err.Error()
	}
	return "collector_error"
}
