package engine

import (
	"bufio"
	"bytes"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

var metricLine = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z_:0-9]*)(?:\{(.*)\})?[ \t]+([^ \t]+)(?:[ \t]+[0-9]+)?$`)
var labelPair = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"`)

func (e *Engine) parseMetrics(raw []byte, source string, r Resource, at time.Time) ([]Sample, error) {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 4096), 256<<10)
	totals := map[Key]float64{}
	add := func(res Resource, k string, v float64) { totals[Key{Resource: res, Metric: k}] += v }
	var pods, nodes map[string]object
	if source == "cadvisor" || source == "ksm" {
		all := e.snapshot()
		pods = index(all, "Pod")
		nodes = index(all, "Node")
	}
	buckets := map[string]map[float64]float64{}
	bad := map[string]bool{}
	counts := map[string]map[float64]int{}
	rawBuckets := map[float64]float64{}
	rateIncomplete := false
	var etcdRate float64
	var etcdSeen, etcdGap bool
	rates := map[string]float64{}
	throttled := map[Resource]map[string]float64{}
	diskRates := map[Key]float64{}
	valid, expected := map[Key]int{}, map[Key]int{}
	diskSeen := map[string]bool{}
	devices := map[Key]map[string]float64{}
	visible := map[Resource]bool{}
	report := deviceReport{At: at, Source: source}
	traffic := map[string]map[string]float64{}
	block := map[Key]map[string]float64{}
	cfg := e.config()
	rootDisk := source == "cadvisor" && r.Kind == "Node" && r.UID != ""
	if cfg.Collectors["nodeExporter"] != "disabled" {
		for _, ep := range cfg.Endpoints["nodeExporter"] {
			if ep.Service != "" {
				e.mu.RLock()
				if e.exporterNodes[r.Name] {
					rootDisk = false
				}
				e.mu.RUnlock()
			}
			if ep.Name == r.Name {
				rootDisk = false
				break
			}
		}
	}
	gap := 2 * cfg.Policies[group(r.Kind)].Interval
	count := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		count++
		if count > 100000 {
			return nil, c.ErrBudget
		}
		m := metricLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		name := m[1]
		v, err := strconv.ParseFloat(m[3], 64)
		if err != nil || math.IsInf(v, 0) || math.IsNaN(v) || v < 0 {
			continue
		}
		labels := map[string]string{}
		for _, pair := range labelPair.FindAllStringSubmatch(m[2], 64) {
			labels[pair[1]] = pair[2]
		}
		rate := func(extra string) (float64, bool) {
			if len(m[2]) > 1024 {
				return 0, false
			}
			return e.rate(source+"/"+r.UID+"/"+name+"/"+extra+"/"+m[2], at, v, gap)
		}
		disk := func(res Resource, metric string) {
			key := Key{Resource: res, Metric: metric}
			if devices[key] == nil {
				devices[key] = map[string]float64{}
			}
			device := strings.TrimPrefix(labels["device"], "/dev/")
			if old, ok := devices[key][device]; !ok || v > old {
				devices[key][device] = v
			}
		}
		hist := func(prefix string) {
			bound, err := strconv.ParseFloat(labels["le"], 64)
			if err != nil || math.IsNaN(bound) || bound < 0 {
				return
			}
			if prefix == "apiserver.latency" {
				rawBuckets[bound] += v
				// Keep all requests in the raw histogram and QPS, but exclude streams from latency.
				switch strings.ToUpper(labels["verb"]) {
				case "WATCH", "WATCHLIST", "CONNECT", "PROXY":
					return
				}
				switch labels["subresource"] {
				case "exec", "attach", "portforward", "proxy":
					return
				}
			}
			if counts[prefix] == nil {
				counts[prefix] = map[float64]int{}
			}
			counts[prefix][bound]++
			delta, ok := rate("")
			if !ok {
				bad[prefix] = true
				return
			}
			if buckets[prefix] == nil {
				buckets[prefix] = map[float64]float64{}
			}
			buckets[prefix][bound] += delta
		}
		switch source {
		case "apiserver":
			switch name {
			case "etcd_request_duration_seconds_count":
				etcdSeen = true
				if delta, ok := rate(""); ok {
					etcdRate += delta
				} else {
					etcdGap = true
				}
			case "etcd_request_duration_seconds_bucket":
				hist("apiserver.etcd_latency")
			case "apiserver_request_total":
				add(r, "apiserver.requests_total", v)
				category := ""
				if code := labels["code"]; len(code) == 3 && (code[0] == '4' || code[0] == '5') {
					category = code[:1] + "xx"
					add(r, "apiserver.responses_"+category+"_total", v)
				}
				if delta, ok := rate(""); !ok {
					rateIncomplete = true
				} else {
					rates["apiserver.requests_per_second"] += delta
					if category != "" {
						rates["apiserver.responses_"+category+"_per_second"] += delta
					}
				}
			case "apiserver_current_inflight_requests":
				add(r, "apiserver.inflight", v)
			case "apiserver_request_duration_seconds_bucket":
				hist("apiserver.latency")
			}
		case "etcd":
			switch name {
			case "grpc_server_handled_total":
				add(r, "etcd.requests_total", v)
				if delta, ok := rate(""); !ok {
					rateIncomplete = true
				} else {
					rates["etcd.requests_per_second"] += delta
				}
			case "grpc_server_handling_seconds_bucket":
				hist("etcd.latency")
			case "etcd_disk_wal_fsync_duration_seconds_bucket":
				hist("etcd.wal")
			case "etcd_server_has_leader":
				add(r, "etcd.has_leader", v)
			case "etcd_server_is_leader":
				add(r, "etcd.is_leader", v)
			case "etcd_mvcc_db_total_size_in_bytes":
				add(r, "etcd.db_bytes", v)
			case "etcd_server_proposals_failed_total":
				add(r, "etcd.proposals_failed_total", v)
			case "etcd_server_proposals_pending":
				add(r, "etcd.proposals_pending", v)
			}
		case "nodeExporter":
			if k := map[string]string{"node_load1": "load.1", "node_load5": "load.5", "node_load15": "load.15", "node_disk_read_bytes_total": "disk.read_bytes_total", "node_disk_written_bytes_total": "disk.write_bytes_total"}[name]; k != "" {
				if strings.HasPrefix(k, "disk.") {
					disk(r, k)
				} else {
					add(r, k, v)
				}
			}
		case "cadvisor":
			if rootDisk && labels["id"] == "/" && labels["pod"] == "" && labels["container"] == "" {
				switch name {
				case "container_fs_reads_bytes_total":
					disk(r, "disk.read_bytes_total")
				case "container_fs_writes_bytes_total":
					disk(r, "disk.write_bytes_total")
				}
				continue
			}
			cn := labels["container"]
			if cn == "" || cn == "POD" {
				if name == "container_network_receive_bytes_total" || name == "container_network_transmit_bytes_total" {
					pod, ok := pods[labels["namespace"]+"/"+labels["pod"]]
					if ok && !pod.Spec.HostNetwork && pod.Spec.NodeName == r.Name && pod.Status.Phase == "Running" {
						captureTraffic(traffic, pod, name, labels, v)
					}
				}
				continue
			}
			pod, ok := pods[labels["namespace"]+"/"+labels["pod"]]
			if !ok {
				continue
			}
			cr := container(pod.ref(r.Cluster), pod, cn)
			if pod.Spec.NodeName != "" && pod.Spec.NodeName != r.Name {
				continue
			}
			if _, id, ok := strings.Cut(cr.Instance, "://"); ok && len(id) == 64 && len(labels["id"]) >= 64 && !strings.Contains(labels["id"], id) {
				continue
			}
			if cr.Instance != "" {
				visible[cr] = true
			}
			if name == "container_blkio_device_usage_total" && cr.Instance != "" {
				op := strings.ToLower(labels["operation"])
				if op == "read" || op == "write" {
					key := Key{Resource: cr, Metric: "disk." + op + "_bytes_total"}
					if block[key] == nil {
						block[key] = map[string]float64{}
					}
					block[key][strings.TrimPrefix(labels["device"], "/dev/")] = v
				}
				continue
			}
			k := map[string]string{"container_fs_reads_bytes_total": "disk.read_bytes_total", "container_fs_writes_bytes_total": "disk.write_bytes_total", "container_cpu_cfs_throttled_seconds_total": "cpu.throttled_seconds_total", "container_cpu_cfs_periods_total": "cpu.periods_total", "container_cpu_cfs_throttled_periods_total": "cpu.throttled_periods_total"}[name]
			if k == "" {
				continue
			}
			if strings.HasPrefix(k, "disk.") {
				disk(cr, k)
				continue
			}
			add(cr, k, v)
			if strings.HasSuffix(k, "periods_total") && cr.Instance != "" {
				if throttled[cr] == nil {
					throttled[cr] = map[string]float64{}
				}
				if delta, ok := e.rate("cfs/"+cr.UID+"/"+cr.Container+"/"+cr.Instance+"/"+k, at, v, gap); ok {
					throttled[cr][k] += delta
				}
			}
		case "ksm":
			if name == "kube_pod_status_ready" && labels["condition"] == "true" {
				if o, ok := pods[labels["namespace"]+"/"+labels["pod"]]; ok && (labels["uid"] == "" || labels["uid"] == string(o.Metadata.UID)) {
					add(o.ref(r.Cluster), "status.ready", v)
				}
			}
			if name == "kube_node_status_condition" && labels["condition"] == "Ready" && labels["status"] == "true" {
				if o, ok := nodes["/"+labels["node"]]; ok {
					add(o.ref(r.Cluster), "status.ready", v)
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	var rows []Sample
	for k, values := range devices {
		res := k.Resource
		rateKey := Key{Resource: res, Metric: strings.TrimSuffix(k.Metric, "_total") + "_per_second"}
		selected := selectedDevices(values)
		for _, dev := range selected {
			value := values[dev]
			id := strings.Join([]string{source, r.UID, res.UID, res.Container, res.Instance, k.Metric, dev}, "/")
			diskSeen[id] = true
			add(res, k.Metric, value)
			if res.UID == "" || res.Kind == "Container" && res.Instance == "" {
				continue
			}
			expected[rateKey]++
			delta, reason := e.rateReason(id, at, value, gap)
			if res.Kind == "Node" && len(report.Devices) < 128 && len(dev) <= 128 {
				report.Devices = append(report.Devices, deviceSample{dev, k.Metric, value, reason})
			}
			if reason == "ok" {
				valid[rateKey]++
				diskRates[rateKey] += delta
			}
		}
		if res.Kind == "Node" {
			report.Ignored += len(values) - len(selected)
		}
	}
	if source == "cadvisor" || source == "nodeExporter" {
		e.mu.Lock()
		if e.deviceReports == nil {
			e.deviceReports = map[string]deviceReport{}
		}
		if e.podTraffic == nil {
			e.podTraffic = map[string]trafficSnapshot{}
		}
		if previous, exists := e.deviceReports[r.Name]; (rootDisk || source == "nodeExporter") && (exists || len(e.deviceReports) < 4096) {
			if previous.Source == source && previous.uid == r.UID && at.Sub(previous.At) <= gap {
				for _, old := range previous.Devices {
					if old.State == "absent" || len(report.Devices) >= 128 || old.Device == "" && len(devices[Key{Resource: r, Metric: old.Metric}]) > 0 {
						continue
					}
					id := strings.Join([]string{source, r.UID, r.UID, "", "", old.Metric, old.Device}, "/")
					if !diskSeen[id] {
						old.State = "absent"
						report.Devices = append(report.Devices, old)
						expected[Key{Resource: r, Metric: strings.TrimSuffix(old.Metric, "_total") + "_per_second"}]++
					}
				}
			}
			report.uid = r.UID
			e.deviceReports[r.Name] = report
		}
		if source == "cadvisor" && (len(e.podTraffic) < 4096 || !e.podTraffic[r.UID].at.IsZero()) {
			e.podTraffic[r.UID] = trafficSnapshot{at, traffic, visible}
		}
		e.mu.Unlock()
	}
	for key, devices := range block {
		if _, ok := totals[key]; ok {
			continue
		}
		rateKey := Key{Resource: key.Resource, Metric: strings.TrimSuffix(key.Metric, "_total") + "_per_second"}
		for _, device := range selectedDevices(devices) {
			v := devices[device]
			totals[key] += v
			expected[rateKey]++
			id := strings.Join([]string{"blkio", r.UID, key.Resource.UID, key.Resource.Instance, key.Metric, device}, "/")
			if delta, ok := e.rate(id, at, v, gap); ok {
				diskRates[rateKey] += delta
				valid[rateKey]++
			}
		}
	}
	for k, total := range expected {
		s := point(k.Resource, k.Metric, "derived", at, diskRates[k])
		n := valid[k]
		if n == 0 {
			s.Value = nil
			s.Quality = c.Missing
			s.Reason = "disk_delta_unavailable"
		} else if n < total {
			count := total
			s.Quality = c.Partial
			s.Reason = "disk_devices_incomplete"
			s.Valid = &n
			s.Expected = &count
		}
		rows = append(rows, s)
	}
	for k, v := range totals {
		if source == "ksm" {
			e.mu.RLock()
			st := e.states["resources/"+k.Resource.Kind+"/"]
			e.mu.RUnlock()
			if !st.LastSuccess.IsZero() && at.Sub(st.LastSuccess) <= gap {
				continue
			}
		}
		rows = append(rows, point(k.Resource, k.Metric, source, at, v))
	}
	for bound, v := range rawBuckets {
		row := point(r, "apiserver.request_duration_seconds_bucket", "apiserver", at, v)
		row.Key.Labels = `{"le":"` + strconv.FormatFloat(bound, 'g', -1, 64) + `"}`
		rows = append(rows, row)
	}
	if etcdSeen && !etcdGap {
		rows = append(rows, point(r, "apiserver.etcd_requests_per_second", "derived", at, etcdRate))
	}
	if rateIncomplete {
		rates = nil
	}
	for key, v := range rates {
		rows = append(rows, point(r, key, "derived", at, v))
	}
	if total := rates["apiserver.requests_per_second"]; total > 0 {
		for _, kind := range []string{"4xx", "5xx"} {
			rows = append(rows, point(r, "apiserver.error_"+kind+"_ratio", "derived", at, rates["apiserver.responses_"+kind+"_per_second"]/total))
		}
	}
	for name, b := range buckets {
		for _, n := range counts[name] {
			if n != counts[name][math.Inf(1)] {
				bad[name] = true
			}
		}
		if bad[name] {
			continue
		}
		for _, q := range []int{50, 95, 99} {
			if (name == "etcd.wal" || name == "apiserver.etcd_latency") && q != 95 || name == "etcd.latency" && q == 50 {
				continue
			}
			if v, ok := quantile(b, float64(q)/100); ok {
				rows = append(rows, point(r, name+"_p"+strconv.Itoa(q)+"_seconds", "derived", at, v))
			}
		}
	}
	for cr, m := range throttled {
		n, nOK := m["cpu.throttled_periods_total"]
		total, tOK := m["cpu.periods_total"]
		s := point(cr, "cpu.throttled_ratio", "derived", at, 0)
		switch {
		case !nOK || !tOK || n > total:
			s.Value = nil
			s.Quality = c.Missing
			s.Reason = "cfs_delta_unavailable"
		case total == 0:
			s.Value = nil
			s.Quality = c.Missing
			s.Reason = "no_new_cpu_periods"
		default:
			*s.Value = n / total
		}
		rows = append(rows, s)
	}
	if len(rows) == 0 && len(traffic) > 0 {
		return []Sample{}, nil
	}
	return rows, nil
}
