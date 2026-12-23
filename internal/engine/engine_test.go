package engine

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"github.com/spf13/pflag"
	"k8s.io/client-go/rest"
)

const token = "12345678901234567890123456789012"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func conf(t *testing.T, backend string) config.Config {
	f := pflag.NewFlagSet("test", pflag.ContinueOnError)
	config.Register(f, "")
	must(t, f.Parse([]string{"--mode=standard", "--storage=" + backend}))
	cfg, err := config.Resolve(f, "")
	must(t, err)
	dir := t.TempDir()
	cfg.TokenFile = filepath.Join(dir, "token")
	cfg.DBFile = filepath.Join(dir, "db")
	must(t, os.WriteFile(cfg.TokenFile, []byte(token), 0600))
	return cfg
}
func fixture(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		now := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
		switch r.URL.Path {
		case "/api/v1/nodes":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"node-a","uid":"uid-node"},"status":{"capacity":{"cpu":"3","memory":"2Gi","pods":"110"},"allocatable":{"cpu":"2"},"conditions":[{"type":"Ready","status":"True"}]}}]}`)
		case "/api/v1/pods":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"web","namespace":"demo","uid":"uid-web","ownerReferences":[{"kind":"ReplicaSet","name":"rs","uid":"rs","controller":true}]},"spec":{"containers":[{"name":"app","resources":{"requests":{"cpu":"100m"},"limits":{"cpu":"1"}}},{"name":"sidecar","resources":{"requests":{"cpu":"100m"}}}]},"status":{"phase":"Running","containerStatuses":[{"name":"app","containerID":"instance","restartCount":2}],"conditions":[{"type":"Ready","status":"True"}]}}]}`)
		case "/apis/apps/v1/replicasets":
			fmt.Fprint(w, `{"items":[{"metadata":{"namespace":"demo","name":"rs","uid":"rs","ownerReferences":[{"kind":"Deployment","name":"app","uid":"deployment","controller":true}]},"spec":{"replicas":1},"status":{"readyReplicas":1}}]}`)
		case "/apis/apps/v1/deployments":
			fmt.Fprint(w, `{"items":[{"metadata":{"namespace":"demo","name":"app","uid":"deployment"},"spec":{"replicas":1},"status":{"availableReplicas":1,"readyReplicas":1}}]}`)
		case "/api/v1/namespaces":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"demo","uid":"namespace"}}]}`)
		case "/api/v1/persistentvolumeclaims":
			fmt.Fprint(w, `{"items":[{"metadata":{"namespace":"demo","name":"disk","uid":"claim"},"status":{"phase":"Bound","capacity":{"storage":"1Gi"}}}]}`)
		case "/api/v1/nodes/node-a/proxy/stats/summary":
			fmt.Fprint(w, `{"node":{"network":{"rxBytes":1234,"txBytes":4321},"fs":{"capacityBytes":100,"usedBytes":60}},"pods":[{"podRef":{"name":"web","namespace":"demo","uid":"uid-web"},"ephemeral-storage":{"usedBytes":42},"volume":[{"pvcRef":{"namespace":"demo","name":"disk"},"usedBytes":256}]}]}`)
		case "/api/v1/nodes/node-a/proxy/metrics/cadvisor":
			fmt.Fprintln(w, `container_cpu_cfs_throttled_seconds_total{namespace="demo",pod="web",container="app"} 7`)
		case "/apis/metrics.k8s.io/v1beta1/pods", "/apis/metrics.k8s.io/v1beta1/nodes":
			data, err := os.ReadFile("../../testdata/" + filepath.Base(r.URL.Path) + ".json")
			if err != nil {
				t.Error(err)
			}
			fmt.Fprint(w, strings.ReplaceAll(string(data), "2026-01-01T00:00:00Z", now))
		case "/deny":
			w.WriteHeader(403)
		case "/missing":
			w.WriteHeader(404)
		default:
			fmt.Fprint(w, `{"items":[]}`)
		}
	}
}
func instance(t *testing.T, backend string) *Engine {
	upstream := httptest.NewServer(fixture(t))
	t.Cleanup(upstream.Close)
	cfg := conf(t, backend)
	cfg.Collectors["kubelet"] = "enabled"
	cfg.Collectors["cadvisor"] = "enabled"
	e, err := newEngine(context.Background(), cfg, &rest.Config{Host: upstream.URL})
	must(t, err)
	t.Cleanup(func() { e.db.Close(); e.api.CloseIdleConnections() })
	return e
}
func populate(t *testing.T, e *Engine) {
	jobs, err := e.jobs()
	must(t, err)
	for _, j := range jobs {
		if strings.HasPrefix(j.name, "resources/") {
			must(t, j.run(context.Background()))
		}
	}
	for _, j := range jobs {
		if !strings.HasPrefix(j.name, "resources/") && j.name != "aggregate" {
			must(t, j.run(context.Background()))
		}
	}
	for _, j := range e.nodeJobs() {
		must(t, j.run(context.Background()))
	}
	must(t, e.aggregate(context.Background()))
}
func request(t *testing.T, e *Engine, path, body string, code int) string {
	t.Helper()
	method := "GET"
	if body != "" {
		method = "POST"
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if code != 401 {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	e.ServeHTTP(w, req)
	if w.Code != code {
		t.Fatalf("%s: got %d want %d %s", path, w.Code, code, w.Body.String())
	}
	return w.Body.String()
}

const podQuery = `{"id":"p","resource":{"kind":"Pod","name":"web","namespace":"demo"},"metrics":["cpu.usage_cores","memory.working_set_bytes"]}`

func TestPipeline(t *testing.T) {
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			e := instance(t, backend)
			request(t, e, "/healthz", "", 200)
			request(t, e, "/readyz", "", 503)
			populate(t, e)
			request(t, e, "/readyz", "", 200)
			for _, p := range []string{"/api/v2/metrics", "/api/v2/resources?limit=1", "/api/v2/diagnostics", "/api/v2/events", "/metrics", "/api/v1/dashboard/namespaces/demo/pod-list/web/metrics/cpu/all"} {
				request(t, e, p, "", 401)
				body := request(t, e, p, "", 200)
				if strings.Contains(body, token) {
					t.Fatal("secret exposed")
				}
			}
			body := request(t, e, "/api/v1/dashboard/namespaces/demo/pod-list/web/metrics/cpu/all", "", 200)
			if !strings.Contains(body, `"value":200`) {
				t.Fatal(body)
			}
			request(t, e, "/api/v2/query", podQuery, 401)
			body = request(t, e, "/api/v2/query", podQuery, 200)
			var res c.Result
			must(t, json.Unmarshal([]byte(body), &res))
			if res.Status != c.OK || len(res.Series) != 2 || *res.Series[0].Points[0].Value != 0.2 || *res.Series[1].Points[0].Value != 50331648 {
				t.Fatal(body)
			}
			for _, tc := range []struct {
				kind, name, ns, metric string
				want                   float64
			}{
				{"Deployment", "app", "demo", "cpu.usage_cores", .2}, {"Node", "node-a", "", "cpu.capacity_ratio", .25}, {"Cluster", "local", "", "nodes.ready", 1}, {"Namespace", "demo", "", "pods.count", 1}, {"PVC", "disk", "demo", "storage.used_bytes", 256}, {"Pod", "web", "demo", "cpu.request_ratio", 1}, {"Node", "node-a", "", "network.receive_bytes_total", 1234},
			} {
				q := c.Query{ID: "q", Resource: Resource{Kind: tc.kind, Name: tc.name, Namespace: tc.ns}, Metrics: []string{tc.metric}}
				data, _ := json.Marshal(q)
				body = request(t, e, "/api/v2/query", string(data), 200)
				must(t, json.Unmarshal([]byte(body), &res))
				if len(res.Series) != 1 || res.Series[0].Points[0].Value == nil || math.Abs(*res.Series[0].Points[0].Value-tc.want) > 1e-6 {
					t.Fatal(tc, body)
				}
			}
			var q c.Query
			must(t, json.Unmarshal([]byte(podQuery), &q))
			start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
			end := start.Add(90 * time.Second)
			q.Start = &start
			q.End = &end
			q.StepSeconds = 30
			q.Reducer = "last"
			raw, _ := json.Marshal(q)
			body = request(t, e, "/api/v2/query", string(raw), 200)
			must(t, json.Unmarshal([]byte(body), &res))
			if len(res.Series[0].Points) != 3 || res.Series[0].Points[0].Value != nil {
				t.Fatal(body)
			}
			request(t, e, "/api/v2/query/batch", `{"queries":[`+podQuery+`]}`, 200)
			request(t, e, "/api/v2/query/batch", `{"queries":[`+podQuery+","+podQuery+`]}`, 400)
			request(t, e, "/api/v2/query", "{}", 400)
			request(t, e, "/api/v2/query", podQuery+" {}", 400)
			request(t, e, "/api/v2/query", strings.Replace(podQuery, "cpu.usage_cores", "unknown", 1), 400)
			request(t, e, "/api/v2/resources?offset=-1", "", 400)
			request(t, e, "/absent", "", 404)
			e.scope.ClusterWide = false
			e.scope.Namespaces["demo"] = true
			request(t, e, "/api/v2/query", strings.Replace(podQuery, "demo", "private", 1), 403)
			request(t, e, "/api/v1/dashboard/nodes/node-a/metrics/cpu/all", "", 403)
			request(t, e, "/api/v2/resources?namespace=private", "", 403)
		})
	}
}
func TestRates(t *testing.T) {
	e := instance(t, "memory")
	at := time.Now()
	r := Resource{Kind: "APIServer", Name: "api", Cluster: "local", UID: "api"}
	text := func(n int) []byte {
		return []byte(fmt.Sprintf("apiserver_request_total{code=\"200\"} %d\napiserver_request_total{code=\"500\"} %d\napiserver_request_duration_seconds_bucket{le=\"1\"} %d\napiserver_request_duration_seconds_bucket{le=\"2\"} %d\napiserver_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", 9*n, n, 9*n, 10*n, 10*n))
	}
	_, err := e.parseMetrics(text(1), "apiserver", r, at)
	must(t, err)
	rows, err := e.parseMetrics(text(2), "apiserver", r, at.Add(10*time.Second))
	must(t, err)
	values := map[string]float64{}
	for _, v := range rows {
		must(t, v.Validate())
		values[v.Key.Metric] = *v.Value
	}
	if values["apiserver.requests_per_second"] != 1 || values["apiserver.error_5xx_ratio"] != .1 || math.Abs(values["apiserver.latency_p95_seconds"]-1.5) > 1e-6 {
		t.Fatal(values)
	}
	if _, ok := e.rate("reset", at, 5, time.Minute); ok {
		t.Fatal()
	}
	if _, ok := e.rate("reset", at.Add(time.Second), 1, time.Minute); ok {
		t.Fatal()
	}
	for _, source := range []string{"etcd", "nodeExporter"} {
		r.Kind = "Etcd"
		if source == "nodeExporter" {
			r.Kind = "Node"
		}
		rows, err = e.parseMetrics([]byte("etcd_server_has_leader 1\netcd_mvcc_db_total_size_in_bytes 400\nnode_load1 3\n"), source, r, at)
		must(t, err)
		if len(rows) == 0 {
			t.Fatal(source)
		}
		for _, v := range rows {
			must(t, v.Validate())
		}
	}
}
func TestScheduler(t *testing.T) {
	e := instance(t, "memory")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	cfg := e.config()
	cfg.Budget.Timeout = 10 * time.Millisecond
	cfg.Policies["pod"] = config.Policy{Interval: 5 * time.Millisecond, Retention: time.Hour}
	e.cfg.Store(cfg)
	var active int32
	e.loop(ctx, job{"slow", "pod", func(ctx context.Context) error {
		if atomic.AddInt32(&active, 1) > 1 {
			t.Error("overlap")
		}
		defer atomic.AddInt32(&active, -1)
		<-ctx.Done()
		return ctx.Err()
	}})
	if e.states["slow"].Failures < 1 || e.states["slow"].Skipped == 0 {
		t.Fatal(e.states)
	}
	for i := 0; i < 150; i++ {
		e.record("x", denied, time.Now())
		e.record("x", nil, time.Now())
	}
	if len(e.events) != 128 {
		t.Fatal(len(e.events))
	}
	if err := e.fetch(context.Background(), "/deny", nil); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if err := e.fetch(context.Background(), "/missing", nil); !errors.Is(err, c.ErrNoSample) {
		t.Fatal(err)
	}
	cfg.Cluster = "other"
	if e.apply(context.Background(), cfg) == nil {
		t.Fatal("changed identity")
	}
	cfg = e.config()
	cfg.Budget.MaxPoints = 100
	must(t, e.apply(context.Background(), cfg))
	if e.config().Budget.MaxPoints != 100 {
		t.Fatal("reload")
	}
}
func TestActualServer(t *testing.T) {
	upstream := httptest.NewServer(fixture(t))
	defer upstream.Close()
	cfg := conf(t, "memory")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	cfg.Listen = ln.Addr().String()
	ln.Close()
	for k, p := range cfg.Policies {
		p.Interval = time.Second
		cfg.Policies[k] = p
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exit := make(chan error, 1)
	go func() {
		exit <- Run(ctx, cfg, &rest.Config{Host: upstream.URL}, func() (config.Config, error) { return cfg, nil })
	}()
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	ok := false
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); {
		req, err := http.NewRequest("POST", "http://"+cfg.Listen+"/api/v2/query", strings.NewReader(podQuery))
		must(t, err)
		req.Header.Set("X-Scraper-Token", token)
		resp, err := client.Do(req)
		if err == nil {
			var result c.Result
			err = json.NewDecoder(resp.Body).Decode(&result)
			resp.Body.Close()
			if err == nil && result.Status == c.OK {
				ok = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-exit:
		must(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("shutdown timeout")
	}
	if !ok {
		t.Fatal("no complete live result")
	}
}
func TestWatchAndReload(t *testing.T) {
	ctx := context.Background()
	e := instance(t, "memory")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "" {
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"4"},"items":[{"metadata":{"uid":"old","name":"web","namespace":"demo"}}]}`)
			return
		}
		fmt.Fprintln(w, `{"type":"DELETED","object":{"metadata":{"uid":"old","resourceVersion":"5"}}}`)
		fmt.Fprintln(w, `{"type":"ADDED","object":{"metadata":{"uid":"new","namespace":"demo","name":"web","resourceVersion":"6"}}}`)
		fmt.Fprintln(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"7"}}}`)
	}))
	defer server.Close()
	e.host = server.URL
	for i := 0; i < 2; i++ {
		must(t, e.resources(ctx, "pods", "Pod", "/pods"))
	}
	if e.versions["pods"] != "7" || len(e.cache["pods"]) != 1 || e.cache["pods"][0].Metadata.UID != "new" {
		t.Fatal(e.cache)
	}
	cfg := e.config()
	e.reload = func() (config.Config, error) { return config.Config{}, errors.New("bad file") }
	must(t, e.maintenance(ctx))
	if e.config().Cluster != cfg.Cluster || e.states["config"].Failures != 1 {
		t.Fatal("unsafe reload")
	}
	cfg.Budget.MaxSeries = 20
	cfg.Budget.High = 2
	cfg.Budget.Critical = 3
	cfg.Budget.Recovery = 1
	must(t, e.apply(ctx, cfg))
	must(t, e.maintenance(ctx))
	if e.pressure != 2 {
		t.Fatal("pressure not detected")
	}
	must(t, e.maintenance(ctx))
}
func TestExtraSources(t *testing.T) {
	e := instance(t, "sqlite")
	populate(t, e)
	ctx := context.Background()
	cfg := e.config()
	cfg.Collectors["apiserver"] = "auto"
	cfg.Collectors["ksm"] = "auto"
	cfg.Endpoints = map[string][]config.Endpoint{"ksm": {{Name: "test", URL: "https://example.invalid/metrics"}}}
	e.cfg.Store(cfg)
	jobs, err := e.jobs()
	must(t, err)
	if len(jobs) < 12 {
		t.Fatal(len(jobs))
	}
	at := time.Now()
	rows, err := e.parseMetrics([]byte("kube_pod_status_ready{namespace=\"demo\",pod=\"web\",condition=\"true\"} 1\n"), "ksm", Resource{Cluster: "local", Kind: "Namespace"}, at)
	must(t, err)
	if len(rows) != 1 || rows[0].Source != "ksm" {
		t.Fatal(rows)
	}
	must(t, e.write(ctx, rows))
	if _, ok := quantile(map[float64]float64{1: 3, math.Inf(1): 2}, .95); ok {
		t.Fatal("invalid cumulative buckets")
	}
	if _, err = newEngine(ctx, cfg, &rest.Config{Host: "https://example.invalid", TLSClientConfig: rest.TLSClientConfig{Insecure: true}}); err == nil {
		t.Fatal("insecure client")
	}
	cfg.TokenFile = ""
	if _, err = newEngine(ctx, cfg, &rest.Config{}); err == nil {
		t.Fatal("no token")
	}
}
func TestSourcePolicyAndRequests(t *testing.T) {
	var o object
	must(t, json.Unmarshal([]byte(`{"spec":{"containers":[{"name":"main","resources":{"requests":{"cpu":"500m"},"limits":{"cpu":"1"}}}],"initContainers":[{"name":"side","restartPolicy":"Always","resources":{"requests":{"cpu":"100m"}}},{"name":"init","resources":{"requests":{"cpu":"1"}}}],"overhead":{"cpu":"50m"}}}`), &o))
	values := podResources(o)
	if math.Abs(values["cpu.requests_cores"]-1.15) > 1e-8 {
		t.Fatal(values)
	}
	if _, ok := values["cpu.limits_cores"]; ok {
		t.Fatal("partial limit")
	}
	e := instance(t, "memory")
	k := Key{Resource: Resource{Kind: "Etcd"}, Metric: "etcd.requests_total"}
	if q, _ := e.absence(k, c.Definition{}); q != c.Unsupported {
		t.Fatal(q)
	}
	k.Resource.Kind = "Node"
	k.Metric = "network.receive_bytes_total"
	e.record("kubelet", denied, time.Now())
	if q, _ := e.absence(k, c.Definition{}); q != c.Failed {
		t.Fatal(q)
	}
	if _, ok := quantile(map[float64]float64{}, .5); ok {
		t.Fatal("empty buckets")
	}
	if noRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("redirect")
	}
}
func TestNamespaced(t *testing.T) {
	cfg := conf(t, "memory")
	cfg.Namespaces = []string{"demo"}
	upstream := httptest.NewServer(fixture(t))
	defer upstream.Close()
	e, err := newEngine(context.Background(), cfg, &rest.Config{Host: upstream.URL})
	must(t, err)
	defer e.db.Close()
	jobs, err := e.jobs()
	must(t, err)
	for _, j := range jobs {
		if strings.Contains(j.name, "Node") || strings.Contains(j.name, "/PV/") {
			t.Fatal(j.name)
		}
	}
	request(t, e, "/api/v2/query", `{"id":"e","resource":{"kind":"Node","name":"node-a"},"metrics":["cpu.usage_cores"]}`, 403)
	request(t, e, "/api/v2/query/batch", `{"queries":[`+podQuery+","+strings.Replace(strings.Replace(podQuery, "demo", "other", 1), `"p"`, `"x"`, 1)+`]}`, 403)
	request(t, e, "/api/v2/query", `{"id":"p","resource":{"kind":"Namespace","name":"demo"},"metrics":["pods.count"]}`, 200)
	req := httptest.NewRequest("GET", "/api/v2/query", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	if rec.Code != 405 {
		t.Fatal(rec.Code)
	}
}
func TestAdditionalObjects(t *testing.T) {
	e := instance(t, "memory")
	ctx := context.Background()
	for _, tc := range []struct {
		kind, spec, status, metric string
		expected                   float64
	}{
		{"CronJob", `{"suspend":true}`, `{"active":[{"name":"run"}],"lastScheduleTime":"2026-01-01T00:00:00Z","lastSuccessfulTime":"2026-01-01T01:00:00Z"}`, "replicas.active", 1},
		{"Job", "{}", `{"active":2,"succeeded":4,"failed":1}`, "job.succeeded", 4},
		{"DaemonSet", "{}", `{"numberReady":3,"desiredNumberScheduled":5,"currentNumberScheduled":4,"numberUnavailable":2}`, "replicas.unavailable", 2},
		{"StatefulSet", `{"replicas":5}`, `{"updatedReplicas":4}`, "replicas.updated", 4},
		{"ResourceQuota", "{}", `{"hard":{"requests.cpu":"5","requests.memory":"1Gi"},"used":{"requests.cpu":"750m","requests.memory":"2Mi"}}`, "quota.cpu_used", .75},
		{"PV", `{"capacity":{"storage":"2Gi"}}`, `{"phase":"Bound"}`, "storage.capacity_bytes", 2147483648},
		{"PVC", `{"resources":{"requests":{"storage":"2Gi"}}}`, `{"phase":"Bound"}`, "storage.requested_bytes", 2147483648},
	} {
		ns := "demo"
		if tc.kind == "PV" {
			ns = ""
		}
		body := fmt.Sprintf(`{"items":[{"metadata":{"name":"resource","namespace":%q,"uid":%q},"spec":%s,"status":%s}]}`, ns, tc.kind, tc.spec, tc.status)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) }))
		e.host = server.URL
		err := e.resources(ctx, tc.kind, tc.kind, "/list")
		server.Close()
		must(t, err)
		k := Key{Resource: Resource{Kind: tc.kind, Name: "resource", Namespace: ns, Cluster: "local", UID: tc.kind}, Metric: tc.metric}
		sample, err := e.db.Latest(ctx, k)
		must(t, err)
		if *sample.Value != tc.expected {
			t.Fatal(tc, sample)
		}
	}
}
func TestExtensionTLS(t *testing.T) {
	ctx := context.Background()
	e := instance(t, "memory")
	populate(t, e)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("unexpected credential forwarding")
		}
		fmt.Fprintln(w, "node_load1 3.25\napiserver_current_inflight_requests 2\netcd_server_is_leader 1\netcd_server_proposals_pending 4\netcd_server_proposals_failed_total 1\ngrpc_server_handled_total 2")
	}))
	defer server.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	must(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600))
	cfg := e.config()
	cfg.Endpoints = map[string][]config.Endpoint{}
	for _, name := range []string{"apiserver", "nodeExporter"} {
		cfg.Collectors[name] = "enabled"
		cfg.Endpoints[name] = []config.Endpoint{{Name: "node-a", URL: server.URL, CA: ca}}
	}
	cfg.Collectors["ksm"] = "auto"
	e.cfg.Store(cfg)
	jobs, err := e.extensions(nil)
	must(t, err)
	if len(jobs) != 2 {
		t.Fatal(len(jobs))
	}
	for _, j := range jobs {
		must(t, j.run(ctx))
	}
	v, err := e.db.Latest(ctx, Key{Resource: Resource{Cluster: "local", Kind: "Node", UID: "uid-node", Name: "node-a"}, Metric: "load.1"})
	must(t, err)
	if *v.Value != 3.25 {
		t.Fatal(v)
	}
	cfg.Endpoints["nodeExporter"][0].CA = ca + ".missing"
	if _, err = e.extensions(nil); err == nil {
		t.Fatal("missing CA")
	}
	cfg.Collectors["nodeExporter"] = "auto"
	_, err = e.extensions(nil)
	must(t, err)
}
func TestCounterDiscontinuity(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	r := Resource{Cluster: "local", Kind: "Etcd", Name: "m", UID: "m"}
	now := time.Now()
	for i := 1; i <= 2; i++ {
		text := fmt.Sprintf("etcd_server_is_leader 1\netcd_server_proposals_pending 2\netcd_server_proposals_failed_total 1\ngrpc_server_handled_total %d\n", i)
		for _, prefix := range []string{"grpc_server_handling_seconds_bucket", "etcd_disk_wal_fsync_duration_seconds_bucket"} {
			text += fmt.Sprintf("%s{le=\"1\"} %d\n%s{le=\"+Inf\"} %d\n", prefix, i, prefix, i)
		}
		rows, err := e.parseMetrics([]byte(text), "etcd", r, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		must(t, e.write(context.Background(), rows))
	}
	v, err := e.db.Latest(context.Background(), Key{Resource: r, Metric: "etcd.wal_p95_seconds"})
	must(t, err)
	if math.Abs(*v.Value-.95) > 1e-6 {
		t.Fatal(v)
	}
	r.Kind = "Node"
	for i := 1; i <= 2; i++ {
		text := fmt.Sprintf("container_cpu_cfs_periods_total{namespace=\"demo\",pod=\"web\",container=\"app\"} %d\ncontainer_cpu_cfs_throttled_periods_total{namespace=\"demo\",pod=\"web\",container=\"app\"} %d\n", 10*i, i)
		rows, err := e.parseMetrics([]byte(text), "cadvisor", r, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		if i == 2 && len(rows) != 3 {
			t.Fatal(rows)
		}
	}
}
func TestHTTPBudgetAndFreshness(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	request(t, e, "/api/v2/resources?limit=1000", "", 400)
	request(t, e, "/api/v2/resources?offset=9999999", "", 200)
	request(t, e, "/api/v2/query", `{"id":"`+strings.Repeat("x", 1<<20)+`"}`, 413)
	request(t, e, "/metrics", "{}", 405)
	request(t, e, "/api/v1/dashboard/wrong", "", 400)
	request(t, e, "/api/v1/dashboard/nodes/node-a/metrics/memory/all", "", 200)
	for i := 0; i < cap(e.querySlots); i++ {
		e.querySlots <- struct{}{}
	}
	request(t, e, "/api/v2/query", podQuery, 429)
	for len(e.querySlots) > 0 {
		<-e.querySlots
	}
	cfg := e.config()
	cfg.Budget.MaxPoints = 2
	cfg.Budget.MaxQueries = 1
	must(t, e.apply(context.Background(), cfg))
	request(t, e, "/api/v1/dashboard/nodes/a,b/metrics/cpu/all", "", 422)
	request(t, e, "/api/v2/query/batch", `{"queries":[`+podQuery+","+podQuery+`]}`, 422)
	old := Resource{Cluster: "local", Kind: "Pod", Name: "old", Namespace: "demo", UID: "old"}
	must(t, e.write(context.Background(), []Sample{point(old, "cpu.usage_cores", "metrics-server", time.Now().Add(-5*time.Minute), .1)}))
	out := request(t, e, "/api/v2/query", strings.Replace(podQuery, "web", "old", 1), 200)
	if !strings.Contains(out, `"quality":"stale"`) {
		t.Fatal(out)
	}
	e.record("resources/Node/", denied, time.Now())
	request(t, e, "/readyz", "", 503)
	e.record("resources/Pod/", denied, time.Now())
	request(t, e, "/readyz", "", 503)
	atomic.StoreInt32(&e.pressure, 1)
	request(t, e, "/api/v2/query", podQuery, 200)
	e.db.Close()
	request(t, e, "/api/v2/resources", "", 503)
	request(t, e, "/api/v2/diagnostics", "", 503)
	request(t, e, "/api/v2/query", podQuery, 503)
}
func TestUnavailableTargets(t *testing.T) {
	ctx := context.Background()
	e := instance(t, "memory")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/error":
			w.WriteHeader(500)
		case "/empty":
			return
		case "/bad":
			fmt.Fprint(w, "[]")
		case "/bad-list":
			fmt.Fprint(w, "{}")
		case "/wrong":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"obj"}}]}`)
		case "/stats":
			fmt.Fprint(w, `{"node":{"cpu":{"usageNanoCores":100000000},"memory":{"workingSetBytes":4096},"network":{"rxBytes":1024,"txBytes":2048}}}`)
		}
	}))
	defer server.Close()
	e.host = server.URL
	r := Resource{Cluster: "local", Kind: "Node", Name: "n", UID: "n"}
	for _, path := range []string{"/error", "/empty", "/bad"} {
		if err := e.prom(ctx, e.api, e.host+path, "nodeExporter", r); err == nil {
			t.Fatal(path)
		}
	}
	for _, path := range []string{"/bad", "/bad-list", "/wrong"} {
		if err := e.resources(ctx, "test", "Pod", path); err == nil {
			t.Fatal(path)
		}
	}
	must(t, e.summary(ctx, "/stats", r, nil))
	time.Sleep(5 * time.Millisecond)
	must(t, e.summary(ctx, "/stats", r, nil))
	p, err := e.db.Latest(ctx, Key{Resource: r, Metric: "cpu.usage_cores"})
	must(t, err)
	if *p.Value != .1 || !p.EstimatedTime {
		t.Fatal(p)
	}
	e.record("nodeExporter", c.ErrNoSample, time.Now())
	e.record("storage", c.ErrBudget, time.Now())
	e.record("error", errors.New("synthetic"), time.Now())
	cfg := e.config()
	cfg.Collectors["apiserver"] = "auto"
	e.cfg.Store(cfg)
	jobs, err := e.extensions(nil)
	must(t, err)
	if len(jobs) == 0 || jobs[0].run(ctx) == nil {
		t.Fatal("unavailable target accepted")
	}
}

func TestDiskThroughput(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	r := Resource{Cluster: "local", Kind: "Node", Name: "node-a", UID: "uid-node"}
	now := time.Now()
	for i, n := range []int{10, 20, 1} {
		raw := fmt.Sprintf("container_fs_reads_bytes_total{id=\"/\",device=\"a\"} %d\ncontainer_fs_reads_bytes_total{id=\"/\",device=\"b\"} %d\ncontainer_fs_writes_bytes_total{namespace=\"demo\",pod=\"web\",container=\"app\"} %d\n", n, 100+i*2, n)
		rows, err := e.parseMetrics([]byte(raw), "cadvisor", r, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		must(t, e.write(context.Background(), rows))
		got := map[string]float64{}
		for _, row := range rows {
			if strings.HasSuffix(row.Key.Metric, "_per_second") {
				if row.Quality == c.OK {
					got[row.Key.Resource.Kind+"/"+row.Key.Metric] = *row.Value
				} else if i == 2 && row.Key.Resource.Kind == "Node" {
					if row.Quality != c.Partial || *row.Valid != 1 || *row.Expected != 2 || *row.Value != 2 {
						t.Fatal(row)
					}
				} else if row.Quality != c.Missing || row.Value != nil {
					t.Fatal(row)
				}
			}
		}
		if i == 1 {
			if len(got) != 2 || got["Node/disk.read_bytes_per_second"] != 12 || got["Container/disk.write_bytes_per_second"] != 10 {
				t.Fatal(got)
			}
		} else if len(got) != 0 {
			t.Fatal(got)
		}
	}
}

func TestResourceSyncIndependentOfWrite(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	id := "resources/Pod/"
	e.record(id, context.DeadlineExceeded, time.Now())
	if !e.ready() || e.states[id].LastCacheSync.IsZero() {
		t.Fatal("fresh metadata rejected", e.states[id], e.states["resources/Node/"], e.config().Policies["pod"], e.config().Namespaces)
	}
	st := e.states[id]
	st.LastCacheSync = time.Now().Add(-3 * e.config().Policies["pod"].Interval)
	e.states[id] = st
	if e.ready() {
		t.Fatal("expired metadata accepted")
	}
	for _, o := range e.cache[id] {
		if _, ok := e.snapshot()[string(o.Metadata.UID)]; ok {
			t.Fatal("stale pod in snapshot")
		}
	}
}
func TestSlowPodJob(t *testing.T) {
	e := instance(t, "memory")
	cfg := e.config()
	cfg.Budget.Timeout = 10 * time.Millisecond
	cfg.Budget.ResourceTimeout = time.Second
	e.cfg.Store(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	e.loop(ctx, job{"resources/Pod/", "pod", func(run context.Context) error {
		select {
		case <-run.Done():
			return run.Err()
		case <-time.After(40 * time.Millisecond):
			return nil
		}
	}})
	if e.states["resources/Pod/"].LastSuccess.IsZero() {
		t.Fatal(e.states)
	}
}
