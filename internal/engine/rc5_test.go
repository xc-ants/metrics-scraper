package engine

import (
	"context"
	"encoding/json"
	"fmt"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"os"
	"strings"
	"testing"
	"time"
)

func TestDeviceFallback(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	r := Resource{Cluster: "local", Kind: "Node", Name: "node-a", UID: "uid-node"}
	now := time.Now()
	for i := 0; i < 2; i++ {
		raw := fmt.Sprintf(`container_fs_reads_bytes_total{id="/",device="a"} %d
container_fs_reads_bytes_total{id="/",device="b"} %d
container_blkio_device_usage_total{namespace="demo",pod="web",container="app",device="a",operation="Read"} %d
container_blkio_device_usage_total{namespace="demo",pod="web",container="app",device="a",operation="Write"} 300
container_fs_writes_bytes_total{namespace="demo",pod="web",container="app",device="a"} 20
`, 100+i, 50-i, 30+2*i)
		rows, err := e.parseMetrics([]byte(raw), "cadvisor", r, now.Add(time.Duration(i)*time.Second))
		must(t, err)
		must(t, e.write(context.Background(), rows))
		if i == 0 {
			continue
		}
		found := 0
		for _, s := range rows {
			if s.Key.Resource.Kind != "Container" {
				continue
			}
			switch s.Key.Metric {
			case "disk.read_bytes_per_second":
				if s.Value == nil || *s.Value != 2 {
					t.Fatal(s)
				}
				found++
			case "disk.write_bytes_total":
				if *s.Value != 20 {
					t.Fatal(s)
				}
				found++
			}
		}
		if found != 2 || e.deviceReports[r.Name].Devices[1].State != "counter_reset" {
			t.Fatal(found, e.deviceReports)
		}
	}
}

func TestSandboxFallback(t *testing.T) {
	e := instance(t, "memory")
	populate(t, e)
	node := Resource{Cluster: "local", Kind: "Node", Name: "node-a", UID: "uid-node"}
	p := e.cache["resources/Pod/"][0]
	p.Spec.NodeName = node.Name
	p.Metadata.Annotations = map[string]string{"kubernetes.io/config.mirror": strings.Repeat("a", 32), "kubernetes.io/config.source": "file"}
	must(t, e.clean(&p, "Pod"))
	if p.mirrorUID == "" || p.Metadata.Annotations != nil {
		t.Fatal("mirror identity")
	}
	e.cache["resources/Pod/"] = []object{p}
	now := time.Now()
	for i := 0; i < 2; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		raw := fmt.Sprintf(`container_network_receive_bytes_total{namespace="demo",pod="web",container="POD",interface="eth0",id="/pod%s"} %d
container_network_receive_bytes_total{namespace="demo",pod="web",container="POD",interface="lo"} 1000`, p.mirrorUID, 20+i*5)
		_, err := e.parseMetrics([]byte(raw), "cadvisor", node, at)
		must(t, err)
		snap := e.podTraffic[node.UID]
		all := e.snapshot()
		rows := e.trafficFallback(snap, nil, all, node, at, time.Minute)
		if len(rows) != i+1 || *rows[0].Value != float64(20+i*5) || i == 1 && *rows[1].Value != 5 {
			t.Fatal(rows)
		}
		must(t, e.write(context.Background(), rows))
		snap.at = at.Add(time.Millisecond)
		if len(e.trafficFallback(snap, map[string]map[string]bool{"uid-web": {"receive_bytes": true}}, all, node, snap.at, time.Minute)) != 0 {
			t.Fatal("primary overridden")
		}
		p.Spec.HostNetwork = true
		all["uid-web"] = p
		if len(e.trafficFallback(snap, nil, all, node, snap.at, time.Minute)) != 0 {
			t.Fatal("host network")
		}
	}
}

func TestHostPathInput(t *testing.T) {
	now := time.Now().UTC()
	var pvc, pv object
	must(t, json.Unmarshal([]byte(`{"kind":"PVC","metadata":{"uid":"c","namespace":"demo","name":"data"},"status":{"phase":"Bound"},"spec":{"volumeName":"disk"}}`), &pvc))
	must(t, json.Unmarshal([]byte(`{"kind":"PV","metadata":{"uid":"v","name":"disk"},"spec":{"hostPath":{"path":"/ignored"}}}`), &pv))
	file := t.TempDir() + "/input"
	n := uint64(1024)
	reading := usageReading{"demo", "data", "c", "v", "node", now, &n}
	raw, err := json.Marshal([]usageReading{reading, reading})
	must(t, err)
	must(t, os.WriteFile(file, raw, 0600))
	read := func(uid string, at time.Time) []Sample {
		return hostPathSamples(file, map[string]object{"demo/data": pvc}, map[string]object{"/disk": pv}, Resource{Cluster: "local", UID: uid}, at)
	}
	rows := read("node", now)
	if len(rows) != 2 || len(read("wrong", now)) != 0 || len(read("node", now.Add(6*time.Minute))) != 0 {
		t.Fatal(rows)
	}
	for _, s := range rows {
		if s.Quality != c.OK || *s.Value != 1024 {
			t.Fatal(s)
		}
		must(t, s.Validate())
	}
}
