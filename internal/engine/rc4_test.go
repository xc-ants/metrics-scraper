package engine

import (
	"context"
	"encoding/json"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"testing"
	"time"
)

func TestSharedNetworkAndVolumes(t *testing.T) {
	e := instance(t, "memory")
	obj := func(raw string) object { var o object; must(t, json.Unmarshal([]byte(raw), &o)); return o }
	pod := obj(`{"kind":"Pod","metadata":{"namespace":"demo","uid":"web","name":"web"},"spec":{"nodeName":"n","containers":[{"name":"app"}],"hostNetwork":true,"volumes":[{"persistentVolumeClaim":{"claimName":"data"}}]},"status":{"phase":"Running"}}`)
	pvc := obj(`{"kind":"PVC","metadata":{"namespace":"demo","uid":"pvc","name":"data"},"spec":{"volumeName":"pv"},"status":{"phase":"Bound"}}`)
	pv := obj(`{"kind":"PV","metadata":{"name":"pv","uid":"pv"},"spec":{"csi":{"driver":"example"}}}`)
	node := obj(`{"kind":"Node","metadata":{"name":"n","uid":"node"}}`)
	e.cache["resources/Pod/"] = []object{pod}
	e.cache["resources/PVC/"] = []object{pvc}
	e.cache["resources/PV/"] = []object{pv}
	e.cache["resources/Node/"] = []object{node}
	check := func(r Resource, metric string, want c.Quality, reason string) {
		t.Helper()
		q, why := e.absence(Key{Resource: r, Metric: metric}, c.Definition{})
		if q != want || why != reason {
			t.Fatal(q, why)
		}
	}
	check(pod.ref("local"), "network.receive_bytes_total", c.Unsupported, "host_network_shared")
	cr := container(pod.ref("local"), pod, "app")
	cr.Instance = "x"
	check(cr, "cpu.throttled_ratio", c.Missing, "cpu_limit_not_configured")
	check(pvc.ref("local"), "storage.used_bytes", c.Missing, "csi_stats_unavailable")
	e.record("volumeStats/n/node", denied, time.Now())
	check(pvc.ref("local"), "storage.used_bytes", c.Failed, "volumeStats_permissionDenied")
	e.cache["resources/Pod/"] = nil
	check(pvc.ref("local"), "storage.used_bytes", c.Missing, "no_running_pod_reference")
}
func TestStableDeviceAndIdleCFS(t *testing.T) {
	e := instance(t, "sqlite")
	populate(t, e)
	r := Resource{Kind: "Node", Cluster: "local", UID: "uid-node", Name: "node-a"}
	now := time.Now()
	for i, raw := range []string{`container_fs_reads_bytes_total{device="a",id="/"} 7`, `container_fs_reads_bytes_total{id="/",device="a"} 17`} {
		raw += "\n" + `container_cpu_cfs_periods_total{namespace="demo",pod="web",container="app"} 10
container_cpu_cfs_throttled_periods_total{namespace="demo",pod="web",container="app"} 2`
		rows, err := e.parseMetrics([]byte(raw), "cadvisor", r, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		must(t, e.write(context.Background(), rows))
		if i == 0 {
			continue
		}
		found := 0
		for _, s := range rows {
			switch s.Key.Metric {
			case "disk.read_bytes_per_second":
				if s.Quality != c.OK || *s.Value != 10 {
					t.Fatal(s)
				}
				found++
			case "cpu.throttled_ratio":
				v, err := e.db.Latest(context.Background(), s.Key)
				must(t, err)
				if v.Value != nil || v.Quality != c.Missing || v.Reason != "no_new_cpu_periods" {
					t.Fatal(v)
				}
				found++
			}
		}
		if found != 2 {
			t.Fatal(found)
		}
	}
}
