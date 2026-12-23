package engine

import (
	"context"
	"fmt"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	v1 "k8s.io/api/core/v1"
	"math"
	"strings"
	"testing"
	"time"
)

func TestRC8APIServerEtcd(t *testing.T) {
	e := instance(t, "memory")
	at := time.Now().UTC().Add(-10 * time.Second)
	cfg := e.config()
	cfg.Collectors["apiserver"] = "enabled"
	e.cfg.Store(cfg)
	r := Resource{Kind: "APIServer", UID: "service", Name: "service", Cluster: "local"}
	for i := 1; i <= 2; i++ {
		raw := fmt.Sprintf(`etcd_request_duration_seconds_count{operation="get"} %d
etcd_request_duration_seconds_count{operation="put"} %d
etcd_request_duration_seconds_bucket{operation="get",le="0.1"} %d
etcd_request_duration_seconds_bucket{operation="get",le="+Inf"} %d
apiserver_request_total{verb="GET",code="200"} %d
`, i*4, i*6, i*4, i*4, i*12)
		rows, err := e.parseMetrics([]byte(raw), "apiserver", r, at.Add(time.Duration(i)*time.Second))
		must(t, err)
		got := map[string]float64{}
		for _, s := range rows {
			got[s.Key.Metric] = *s.Value
		}
		if i == 1 && len(got) != 1 {
			t.Fatal(got)
		}
		if i == 2 && (got["apiserver.etcd_requests_per_second"] != 10 || math.Abs(got["apiserver.etcd_latency_p95_seconds"]-.095) > 1e-7 || got["apiserver.requests_per_second"] != 12) {
			t.Fatal(got)
		}
		must(t, e.write(context.Background(), rows))
	}
	meta := request(t, e, "/api/v2/resources?kind=APIServer", "", 200)
	if !strings.Contains(meta, `"supportsEtcdTrends":true`) || !strings.Contains(meta, `"collectorStatus"`) {
		t.Fatal(meta)
	}
	q := fmt.Sprintf(`{"queries":[{"id":"APIServer","resource":{"cluster":"local","kind":"APIServer","uid":"service","name":"service"},"metrics":["apiserver.etcd_requests_per_second","apiserver.etcd_latency_p95_seconds"],"start":%q,"end":%q,"stepSeconds":30,"reducer":"last"}]}`, at.Add(-time.Minute).Format(time.RFC3339), at.Add(10*time.Second).Format(time.RFC3339))
	got := request(t, e, "/api/v2/query/batch", q, 200)
	if !strings.Contains(got, `"value":10`) || !strings.Contains(got, `"value":0.095`) {
		t.Fatal(got)
	}
}
func TestRC8ServiceTargets(t *testing.T) {
	ep := config.Endpoint{Namespace: "monitoring", Service: "exporter", PortName: "https"}
	var list v1.Endpoints
	list.Name = ep.Service
	list.Namespace = ep.Namespace
	node := "node-a"
	addr := v1.EndpointAddress{IP: "10.0.0.9", NodeName: &node, TargetRef: &v1.ObjectReference{Kind: "Pod", Namespace: ep.Namespace}}
	bad := addr
	bad.IP = "127.0.0.1"
	list.Subsets = []v1.EndpointSubset{{Addresses: []v1.EndpointAddress{bad, addr}, Ports: []v1.EndpointPort{{Name: "https", Protocol: v1.ProtocolTCP, Port: 9100}}}}
	if got := serviceTargets(&list, ep, "nodeExporter"); len(got) != 1 || got[node] != "https://10.0.0.9:9100/metrics" {
		t.Fatal(got)
	}
	if got := serviceTargets(&list, ep, "ksm"); got["exporter"] == "" {
		t.Fatal(got)
	}
	list.Subsets[0].NotReadyAddresses = list.Subsets[0].Addresses
	list.Subsets[0].Addresses = nil
	if len(serviceTargets(&list, ep, "ksm")) != 0 {
		t.Fatal("not ready endpoint selected")
	}
}
