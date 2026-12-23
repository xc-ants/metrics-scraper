package engine

import (
	"errors"
	"fmt"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"strings"
	"testing"
	"time"
)

func TestSingleDiskLayer(t *testing.T) {
	e := instance(t, "memory")
	r := Resource{Cluster: "local", Kind: "Node", Name: "node-a", UID: "uid-node"}
	at := time.Now()
	for i := 0; i < 2; i++ {
		raw := fmt.Sprintf(`container_fs_reads_bytes_total{id="/",device=""} %d
container_fs_reads_bytes_total{id="/",device="/dev/mapper/logical"} 900
container_fs_reads_bytes_total{id="/",device="/dev/sda1"} 900
container_fs_reads_bytes_total{id="/",device="/dev/sda"} %d
container_fs_reads_bytes_total{id="/",device="sda"} %d`, 90-i, 100+i*20, 100+i*20)
		rows, err := e.parseMetrics([]byte(raw), "cadvisor", r, at.Add(time.Duration(i)*time.Second))
		must(t, err)
		if len(rows) != 2 || e.deviceReports[r.Name].Ignored != 3 {
			t.Fatal(rows, e.deviceReports)
		}
		for _, s := range rows {
			if s.Key.Metric == "disk.read_bytes_total" && *s.Value != float64(100+i*20) {
				t.Fatal(s)
			}
			if i == 1 && s.Key.Metric == "disk.read_bytes_per_second" && (s.Quality != c.OK || *s.Value != 20) {
				t.Fatal(s)
			}
		}
	}
	if got := selectedDevices(map[string]float64{"mapper/data": 4, "": 3}); len(got) != 1 || got[0] != "mapper/data" {
		t.Fatal(got)
	}
}
func TestSafeStorageDiagnostics(t *testing.T) {
	e := instance(t, "sqlite")
	populate(t, e)
	e.record("example", errors.New("https://secret.invalid/?token=unsafe"), time.Now())
	e.record("upstream", upstreamStatus(502), time.Now())
	for _, path := range []string{"/api/v2/diagnostics", "/api/v2/events"} {
		out := request(t, e, path, "", 200)
		if strings.Contains(out, "unsafe") || !strings.Contains(out, "upstream status 502") || !strings.Contains(out, "collector_error") {
			t.Fatal(path)
		}
	}
	if !strings.Contains(request(t, e, "/api/v2/diagnostics", "", 200), "storageTimings") || !strings.Contains(request(t, e, "/metrics", "", 200), `scraper_storage_operations_total{operation="snapshot"}`) {
		t.Fatal("timings missing")
	}
	e.record("example", nil, time.Now())
	if e.states["example"].LastError != "" {
		t.Fatal("stale failure")
	}
}
func TestContainerDiskReasons(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	pod := e.cache["resources/Pod/"][0]
	pod.Spec.NodeName = "node-a"
	e.cache["resources/Pod/"] = []object{pod}
	r := container(pod.ref("local"), pod, "app")
	k := Key{Resource: r, Metric: "disk.read_bytes_per_second"}
	snap := trafficSnapshot{at: time.Now(), visible: map[Resource]bool{}}
	e.podTraffic["uid-node"] = snap
	if _, why := e.absence(k, c.Definition{}); why != "cadvisor_container_not_observed" {
		t.Fatal(why)
	}
	snap.visible[r] = true
	if _, why := e.absence(k, c.Definition{}); why != "cadvisor_disk_counters_not_exposed" {
		t.Fatal(why)
	}
}
