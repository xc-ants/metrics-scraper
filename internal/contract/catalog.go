package contract

import "strings"

func (s Scope) Allows(r Resource) bool {
	if r.Cluster != "" && r.Cluster != s.Cluster {
		return false
	}
	if s.ClusterWide {
		return true
	}
	if r.Kind == "Namespace" {
		return s.Namespaces[r.Name]
	}
	return r.Namespace != "" && s.Namespaces[r.Namespace]
}
func KnownKind(kind string) bool {
	for _, d := range definitions {
		if contains(d.Resources, kind) {
			return true
		}
	}
	return false
}
func DefinitionFor(metric, kind string) (Definition, bool) { return lookup(metric, kind) }

func extend(base []Definition) []Definition {
	const workloads = "Deployment StatefulSet DaemonSet ReplicaSet Job CronJob"
	const groups = "Cluster Namespace " + workloads
	const compute = "Node Pod Container " + groups
	for i := range base {
		switch base[i].Name {
		case "cpu.usage_cores", "memory.working_set_bytes":
			base[i].Resources = strings.Fields(compute)
			base[i].Sources = append(base[i].Sources, "derived")
		case "cpu.capacity_ratio":
			base[i].Resources = []string{"Node", "Cluster"}
		case "network.receive_bytes_total":
			base[i].Sources = append(base[i].Sources, "cadvisor")
		case "network.receive_bytes_per_second":
			base[i].Resources = append(base[i].Resources, strings.Fields(groups)...)
		}
	}
	add := func(kinds, source, unit, names string) {
		for _, name := range strings.Fields(names) {
			typ := "Gauge"
			if strings.HasSuffix(name, "_total") {
				typ = "Counter"
			}
			base = append(base, Definition{Name: name, Kind: typ, Unit: unit, Field: name, Formula: "see source mapping", Resources: strings.Fields(kinds), Sources: strings.Fields(source)})
		}
	}
	add("Node Cluster", "kubernetes derived", "core", "cpu.capacity_cores cpu.allocatable_cores")
	add("Node Cluster", "kubernetes derived", "byte", "memory.capacity_bytes memory.allocatable_bytes")
	add("Node Cluster", "derived", "ratio", "cpu.allocatable_ratio memory.capacity_ratio memory.allocatable_ratio")
	add("Pod Container "+groups, "kubernetes derived", "core", "cpu.requests_cores cpu.limits_cores")
	add("Pod Container "+groups, "kubernetes derived", "byte", "memory.requests_bytes memory.limits_bytes")
	add("Pod Container "+groups, "derived", "ratio", "cpu.request_ratio cpu.limit_ratio memory.request_ratio memory.limit_ratio")
	add("Pod Node "+workloads, "kubernetes ksm", "count", "status.ready")
	add("Pod Container", "kubernetes ksm", "count", "container.restarts_total")
	add("Pod", "kubernetes", "count", "status.running status.pending status.failed status.succeeded")
	add("Node", "kubernetes", "count", "pods.capacity")
	add("Cluster Namespace", "derived", "count", "pods.count pods.ready workloads.count")
	add("Cluster", "derived", "count", "nodes.count nodes.ready")
	add(workloads, "kubernetes ksm", "count", "replicas.desired replicas.ready replicas.available replicas.updated replicas.unavailable replicas.scheduled replicas.active job.succeeded job.failed cron.suspended")
	add("CronJob", "kubernetes", "s", "cron.last_schedule_seconds cron.last_success_seconds")
	add("ResourceQuota", "kubernetes", "core", "quota.cpu_hard quota.cpu_used")
	add("ResourceQuota", "kubernetes", "byte", "quota.memory_hard quota.memory_used")
	add("Node Pod Container PVC Cluster PV", "kubelet kubernetes derived", "byte", "storage.capacity_bytes storage.available_bytes")
	add("Node Pod Container PVC Cluster PV", "kubelet kubernetes derived hostpath", "byte", "storage.used_bytes")
	add("Node Pod Container PVC Cluster PV", "derived", "ratio", "storage.used_ratio")
	add("PVC PV", "kubernetes", "count", "volume.bound")
	add("PVC", "kubernetes", "byte", "storage.requested_bytes")
	add("Pod Node", "kubelet", "count", "network.receive_errors_total network.transmit_errors_total network.receive_drops_total network.transmit_drops_total")
	add("Pod Node", "kubelet cadvisor", "byte", "network.transmit_bytes_total")
	add("Pod Node "+groups, "derived", "byte/s", "network.transmit_bytes_per_second")
	add("Node", "nodeExporter", "count", "load.1 load.5 load.15")
	add("Node Container", "derived", "byte/s", "disk.read_bytes_per_second disk.write_bytes_per_second")
	add("Node Container", "nodeExporter cadvisor", "byte", "disk.read_bytes_total disk.write_bytes_total")
	add("Container", "cadvisor", "s", "cpu.throttled_seconds_total")
	add("Container", "cadvisor", "count", "cpu.periods_total cpu.throttled_periods_total")
	add("Container", "derived", "ratio", "cpu.throttled_ratio")
	add("APIServer", "apiserver", "count", "apiserver.inflight apiserver.requests_total apiserver.responses_4xx_total apiserver.responses_5xx_total")
	add("APIServer", "derived", "request/s", "apiserver.etcd_requests_per_second apiserver.requests_per_second apiserver.responses_4xx_per_second apiserver.responses_5xx_per_second")
	add("APIServer", "derived", "ratio", "apiserver.error_4xx_ratio apiserver.error_5xx_ratio")
	add("APIServer", "derived", "s", "apiserver.etcd_latency_p95_seconds apiserver.latency_p50_seconds apiserver.latency_p99_seconds")
	add("Etcd", "etcd", "count", "etcd.has_leader etcd.is_leader etcd.proposals_pending etcd.proposals_failed_total etcd.requests_total")
	add("Etcd", "etcd", "byte", "etcd.db_bytes")
	add("Etcd", "derived", "request/s", "etcd.requests_per_second")
	add("Etcd", "derived", "s", "etcd.latency_p95_seconds etcd.latency_p99_seconds etcd.wal_p95_seconds")
	add("Scraper", "self", "count", "scraper.goroutines scraper.gc_total scraper.queries_total scraper.errors_total")
	add("Scraper", "self", "byte", "scraper.heap_bytes")
	add("Scraper", "self", "s", "scraper.cpu_seconds_total scraper.gc_cpu_seconds_total scraper.query_seconds_total scraper.collect_seconds_total")
	return base
}
