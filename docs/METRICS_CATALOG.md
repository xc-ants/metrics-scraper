# V2 指标字典

代码入口为 internal/contract/model.go 的 Catalog。[完整注册表](metrics.json) 包含 103 个名称。以下七项示例说明输入和计算契约。注册只代表支持该查询，能否取得观测取决于集群、权限与来源。

| 名称 | 类别及单位 | 资源及来源 | 字段、维度与测试向量 |
|---|---|---|---|
| cpu.usage_cores | Gauge core | Node、Pod、Container，metrics-server 优先，kubelet 备用 | usage.cpu，125m + 75m = 0.2 core，按容器聚合，不再求导 |
| memory.working_set_bytes | Gauge byte | 同上 | usage.memory，32Mi + 16Mi = 50331648 byte，禁止 RSS 替换 |
| cpu.capacity_ratio | Gauge ratio | Node，派生 | 同节点用量 / status.capacity.cpu，0.75 / 3 = 0.25，零容量返回 missing |
| network.receive_bytes_total | Counter byte | Pod、Node，kubelet | rxBytes，按 interface 隔离，不叠加共享流量 |
| network.receive_bytes_per_second | Gauge byte/s | Pod、Node，派生 | 相同 interface 两点 100→400，30 秒得 10 byte/s，重置后断开 |
| apiserver.request_duration_seconds_bucket | Histogram count | APIServer，apiserver | apiserver_request_duration_seconds_bucket，每个 le 桶独立累计，保留 verb，实例由资源标识区分 |
| apiserver.latency_p95_seconds | Gauge s | APIServer，派生 | 同窗口各实例先求桶速率，按 le 合并再插值。边界 1、2、+Inf 对应累计 90、100、100，P95 为 1.5 s |

资源策略沿用任务书第 5 节。Node 30s/6h，Pod 30s/1h，Container 30s/30m，APIServer 15s/24h。按来源窗口取 Gauge，速率使用最近两次有效观测的实际间隔。初始过期阈值取两倍周期，超出阈值禁止差分。该阈值为待校准的设计值。无标签声明时禁止额外维度。

ok 表示有效观测。partial 要求有效值、原因和有效数，预期数未知可省略。stale 仅保留原时间和值。missing、unsupported、error 必须带原因且值为 null。有效零值保留。来源切换及重复时间不能延长新鲜度。3h 展示需要单独配置 Pod 保留并验证容量。


## 来源与限制

| 类型 | 采集口径 |
|---|---|
| Node、Pod、Container | metrics.k8s.io/v1beta1，CPU 转核、内存转字节。按 UID 或创建时间与缓存核对。kubelet Summary 只为缺失或过期主源补充等价用量 |
| 归属与请求 | 核心、apps/v1、batch/v1 列表与分段 Watch。按 controller UID 追踪至多 8 层。请求考虑普通容器之和、可重启 init、初始化峰值和 overhead，部分容器无限额时不输出完整 limits |
| 聚合 | 集群用量取 Node，命名空间和工作负载取未终止 Pod。有效数少于预期数时标记 partial。聚合采样读取新鲜快照，不能把相邻的 Gauge 值再求和 |
| 存储与网络 | Summary 的 fs、ephemeral-storage、volume、network，使用实际暴露的字段。卷按声明身份去重，共享卷跨节点的同时观测以时间序列去重。网络取默认接口，不能保证每个环境有丢包统计 |
| cAdvisor | container_cpu_cfs_* 和 container_fs_*，按容器实例计算节流比率。设备计数求和，未区分设备层级，需结合节点拓扑复核 |
| APIServer | apiserver_request_total、apiserver_current_inflight_requests、apiserver_request_duration_seconds_bucket。先按原序列差分，再在同一目标聚合。分位数需要正观测数、有效累计桶和 +Inf |
| etcd | grpc_server_handled_total、grpc_server_handling_seconds_bucket、etcd_disk_wal_fsync_duration_seconds_bucket、etcd_server_*、etcd_mvcc_db_total_size_in_bytes。按成员输出，端点状态与 Leader 信号不能替代一致性健康检查 |
| KSM、node-exporter | KSM 提供 Pod 和 Node 就绪回退。node_load1/5/15 与 node_disk_*_bytes_total 按节点输出。配置固定的独立 HTTPS 地址 |
| Scraper | 进程累计 CPU 秒、Go 堆、GC、Goroutine、请求和采集累计耗时。按采集周期计算时间差后才能转换 CPU 速率 |

Prometheus 输入支持常见文本行格式，未实现完整 OpenMetrics 协商。计数器重置、首次观测和长间隔会中断速率。采集状态由 diagnostics 单独返回，缺少分母或桶时不会生成零值。
