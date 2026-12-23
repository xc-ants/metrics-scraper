package engine

import (
	"regexp"
	"sort"
	"strings"
	"time"
)

type deviceSample struct {
	Device string  `json:"device"`
	Metric string  `json:"metric"`
	Bytes  float64 `json:"bytes"`
	State  string  `json:"state"`
}
type deviceReport struct {
	Ignored int `json:"ignored"`
	uid     string
	At      time.Time      `json:"at"`
	Source  string         `json:"source"`
	Devices []deviceSample `json:"devices"`
}
type trafficSnapshot struct {
	at      time.Time
	values  map[string]map[string]float64
	visible map[Resource]bool
}

// Only sandbox counters represent the Pod. Do not sum application containers.
func captureTraffic(dst map[string]map[string]float64, pod object, name string, labels map[string]string, v float64) {
	nic := labels["interface"]
	if nic == "" || nic == "lo" || len(nic) > 64 {
		return
	}
	uid := string(pod.Metadata.UID)
	id := strings.ReplaceAll(labels["id"], "_", "-")
	if strings.Contains(id, "pod") && !strings.Contains(id, uid) && (pod.mirrorUID == "" || !strings.Contains(id, pod.mirrorUID)) {
		return
	}
	direction := strings.TrimSuffix(strings.TrimPrefix(name, "container_network_"), "_total")
	if dst[uid] == nil {
		dst[uid] = map[string]float64{}
	}
	key := direction + "/" + nic
	if old, ok := dst[uid][key]; !ok || v > old {
		dst[uid][key] = v
	}
}

func (e *Engine) trafficFallback(t trafficSnapshot, primary map[string]map[string]bool, all map[string]object, node Resource, now time.Time, gap time.Duration) []Sample {
	if t.at.IsZero() || now.Sub(t.at) > gap || t.at.After(now) {
		return nil
	}
	var out []Sample
	for uid, values := range t.values {
		pod, ok := all[uid]
		if !ok || pod.Kind != "Pod" || pod.Spec.HostNetwork || pod.Spec.NodeName != node.Name || pod.Status.Phase != "Running" {
			continue
		}
		r := pod.ref(node.Cluster)
		for _, dir := range []string{"receive_bytes", "transmit_bytes"} {
			if primary[uid][dir] {
				continue
			}
			var total float64
			var names []string
			for key, v := range values {
				if strings.HasPrefix(key, dir+"/") {
					total += v
					names = append(names, key)
				}
			}
			if len(names) == 0 {
				continue
			}
			sort.Strings(names)
			rate, why := e.rateReason("cadvisor-network/"+uid+"/"+strings.Join(names, ","), t.at, total, gap)
			if why == "out_of_order" {
				continue
			}
			out = append(out, point(r, "network."+dir+"_total", "cadvisor", t.at, total))
			if why == "ok" {
				out = append(out, point(r, "network."+dir+"_per_second", "derived", t.at, rate))
			}
		}
	}
	return out
}

var wholeDrive = regexp.MustCompile(`^((sd|hd|vd|xvd)[a-z]+|nvme[0-9]+n[0-9]+|mmcblk[0-9]+)$`)

// Prefer a single block layer. Without a topology map we cannot attribute
// logical devices to individual disks. Keep logical-only hosts supported.
func selectedDevices(values map[string]float64) []string {
	var named, physical []string
	for dev := range values {
		if dev == "" {
			continue
		}
		named = append(named, dev)
		if wholeDrive.MatchString(dev) {
			physical = append(physical, dev)
		}
	}
	if len(physical) > 0 {
		named = physical
	}
	if len(named) == 0 && len(values) > 0 {
		return []string{""}
	}
	sort.Strings(named)
	return named
}
