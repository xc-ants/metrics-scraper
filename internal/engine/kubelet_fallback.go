package engine

import (
	"bufio"
	"bytes"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

type networkInterface struct {
	Name string
	ioStats
}
type networkCounter struct {
	value  *uint64
	source string
}

func (s ioStats) fields() map[string]*uint64 {
	return map[string]*uint64{"receive_bytes": s.RxBytes, "transmit_bytes": s.TxBytes, "receive_errors": s.RxErrors, "transmit_errors": s.TxErrors, "receive_drops": s.RxDropped, "transmit_drops": s.TxDropped}
}

// Prefer the kubelet default. Keep interface changes out of rate deltas.
func networkCounters(primary ioStats, interfaces []networkInterface) map[string]networkCounter {
	out := map[string]networkCounter{}
	for k, v := range primary.fields() {
		if v != nil {
			out[k] = networkCounter{v, "default"}
		}
	}
	totals := map[string]uint64{}
	names := map[string][]string{}
	seen := map[string]bool{}
	for _, nic := range interfaces {
		name := nic.Name
		if name == "" || name == "lo" || seen[name] {
			continue
		}
		virtual := false
		for _, prefix := range []string{"veth", "cali", "cni", "flannel", "docker", "br-", "vxlan", "tunl", "kube-ipvs", "lxc", "cilium"} {
			if strings.HasPrefix(name, prefix) {
				virtual = true
				break
			}
		}
		if virtual {
			continue
		}
		seen[name] = true
		for k, v := range nic.fields() {
			if v != nil && out[k].value == nil {
				totals[k] += *v
				names[k] = append(names[k], name)
			}
		}
	}
	for k, v := range totals {
		sort.Strings(names[k])
		sum := v
		out[k] = networkCounter{&sum, "interfaces:" + strings.Join(names[k], ",")}
	}
	return out
}

func volumeSamples(raw []byte, claims, pvs map[string]object, cluster string, at time.Time) []Sample {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 4096), 256<<10)
	var rows []Sample
	seen := map[string]bool{}
	for sc.Scan() {
		if !bytes.HasPrefix(sc.Bytes(), []byte("kubelet_volume_stats_used_bytes{")) {
			continue
		}
		m := metricLine.FindStringSubmatch(sc.Text())
		if m == nil {
			continue
		}
		labels := map[string]string{}
		for _, pair := range labelPair.FindAllStringSubmatch(m[2], 64) {
			labels[pair[1]] = pair[2]
		}
		k := labels["namespace"] + "/" + labels["persistentvolumeclaim"]
		pvc, ok := claims[k]
		if !ok || seen[k] {
			continue
		}
		v, err := strconv.ParseFloat(m[3], 64)
		if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		seen[k] = true
		add := func(o object) {
			s := point(o.ref(cluster), "storage.used_bytes", "kubelet", at, v)
			s.EstimatedTime = true
			rows = append(rows, s)
		}
		add(pvc)
		if pv, ok := pvs["/"+pvc.Spec.VolumeName]; ok {
			add(pv)
		}
	}
	return rows
}
