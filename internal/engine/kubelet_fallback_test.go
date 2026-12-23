package engine

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"
)

func TestInterfacesFallback(t *testing.T) {
	var s summaryStats
	must(t, json.Unmarshal([]byte(`{"network":{"txBytes":42,"interfaces":[{"name":"lo","rxBytes":900},{"name":"cali123","rxBytes":900},{"name":"ens33","rxBytes":5,"txBytes":8},{"name":"eth1","rxBytes":10},{"name":"eth1","rxBytes":10}]}}`), &s))
	n := s.Network
	m := networkCounters(n.ioStats, n.Interfaces)
	if *m["receive_bytes"].value != 15 || *m["transmit_bytes"].value != 42 || m["receive_errors"].value != nil {
		t.Fatal(m)
	}
	if m["receive_bytes"].source == networkCounters(n.ioStats, n.Interfaces[:3])["receive_bytes"].source {
		t.Fatal("interface change lost")
	}
}
func TestVolumeMetricsFallback(t *testing.T) {
	var pvc object
	must(t, json.Unmarshal([]byte(`{"kind":"PVC","metadata":{"uid":"disk","name":"data","namespace":"demo"}}`), &pvc))
	raw := []byte(`kubelet_volume_stats_used_bytes{namespace="other",persistentvolumeclaim="data"} 400
kubelet_volume_stats_used_bytes{namespace="demo",persistentvolumeclaim="data"} NaN
kubelet_volume_stats_used_bytes{persistentvolumeclaim="data",namespace="demo"} 1.024e3
kubelet_volume_stats_used_bytes{namespace="demo",persistentvolumeclaim="data"} 1024
`)
	rows := volumeSamples(raw, map[string]object{"demo/data": pvc}, nil, "local", time.Now())
	if len(rows) != 1 || *rows[0].Value != 1024 || rows[0].Key.Resource.UID != "disk" {
		t.Fatal(rows)
	}
}
func TestAPILatencyStreams(t *testing.T) {
	e := instance(t, "memory")
	now := time.Now()
	for i := 1; i <= 2; i++ {
		raw := fmt.Sprintf(`apiserver_request_duration_seconds_bucket{verb="WATCH",le="1"} 0
apiserver_request_duration_seconds_bucket{verb="WATCH",le="+Inf"} %d
apiserver_request_duration_seconds_bucket{verb="GET",le="1"} %d
apiserver_request_duration_seconds_bucket{verb="GET",le="+Inf"} %d
apiserver_request_total{verb="WATCH",code="200"} %d
`, 100*i, i, i, 100*i)
		rows, err := e.parseMetrics([]byte(raw), "apiserver", Resource{Kind: "APIServer", UID: "service", Name: "service", Cluster: "local"}, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		if i == 2 {
			got := map[string]float64{}
			for _, s := range rows {
				got[s.Key.Metric] += *s.Value
			}
			if math.Abs(got["apiserver.latency_p95_seconds"]-.95) > 1e-6 || got["apiserver.requests_per_second"] != 100 || got["apiserver.request_duration_seconds_bucket"] != 204 {
				t.Fatal(got)
			}
		}
	}
}
