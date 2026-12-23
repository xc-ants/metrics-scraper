# V2 配置说明

三种模式均已接入运行时。standard 和 enhanced 实际启动时必须在配置中设置 tokenFile 并提供令牌文件。没有新增参数时仍使用原版 SQLite 入口。

在源码仓库根目录使用编译出的程序验证配置，成功时输出有效 YAML，失败返回非零状态。检查模式不访问 Kubernetes、不打开数据库。输出包含本地路径，请勿将其发布到公开日志。

~~~sh
metrics-scraper --check-config
metrics-scraper --mode=standard --storage=memory --check-config
metrics-scraper --config=configs/enhanced.yaml --check-config
metrics-scraper --config=configs/enhanced.yaml --metric-resolution=1m --check-config
~~~

[示例](../configs/enhanced.yaml) 将采集限制在 demo，Pod 保留 3h，其他策略继承增强默认值。示例预算仅供测试，实际保留时间取决于数据量与后端容量。

## 配置合并

只接受单份 YAML 映射，最大 1 MiB，拒绝未知字段、重复键、null 和别名。显式 CLI 优先于文件，之后是模式默认值。时间使用 Go duration，如 30s、15m、3h。布尔值可显式覆盖为 false。通过 --config 启动时每 5 秒重新校验文件。

| 文件字段 | CLI | 默认与限制 |
|---|---|---|
| mode | --mode | legacy、standard、enhanced，默认 legacy |
| storage | --storage | sqlite 默认，memory 仅用于后两种模式 |
| dbFile、kubeconfig | --db-file、--kubeconfig | /tmp/metrics.db 和空路径，Memory 不使用 dbFile |
| logLevel、logToStderr | --log-level、--logtostderr | info、true |
| namespaces | --namespace / -n | 列表，未指定时继承 POD_NAMESPACE，环境也为空时为集群范围。增强配置拒绝空列表、空名称、重复或非法名称 |
| policies | --metric-resolution、--metric-duration | CLI 分别覆盖 node 和 pod 的 interval、retention，其他资源不变 |
| collectors | 无 | 按采集器名称配置 enabled、auto、disabled |
| budget | 无 | 见下表，支持逐字段覆盖 |

Legacy 仅允许相同的 node 和 pod 策略，默认 1m / 15m。启动时拒绝非正周期或保留期，避免无效 ticker 或错误清理。增强模式保留期至少覆盖一个周期。

| 策略键 | interval | retention |
|---|---|---|
| cluster、apiserver、etcd、scraper | 15s | 24h |
| node、namespace、workload | 30s | 6h |
| pod | 30s | 1h |
| container | 30s | 30m |
| pvc | 1m | 6h |

metricsServer 必须开启。standard 和 enhanced 还要求 kubernetes 开启。standard 可选 kubelet、cadvisor。enhanced 在集群范围内默认自动探测 kubelet、cadvisor、apiserver、ksm、nodeExporter。指定命名空间时上述扩展均关闭且拒绝强制启用。etcd 只允许在 enhanced 集群范围内显式 enabled，需设置独立 mTLS 端点。

## 预算

| 字段 | 默认值 | 校验 |
|---|---:|---|
| maxDiskBytes | 2147483648 | SQLite 文件与日志预算，最低 16 MiB，Memory 忽略运行时磁盘限制 |
| maxBytes | 536870912 | 原始点预算，单位字节，不代表进程内存上限 |
| maxSeries、maxSamples | 300000、20000000 | 正数，序列数不超过点数，按每点 16 字节校验理论下限 |
| recoveryPercent、highPercent、criticalPercent | 70、80、90 | 介于 0 和 100 之间且严格递增 |
| maxQueries、maxMetrics、maxPoints | 20、10、50000 | 正数，对应 P1 批量项数、每项指标数、总返回点数 |
| maxScan、maxConcurrent、timeout | 500000、8、5s | 扫描上限至少等于返回点数，其余为正数 |

P3 双存储已执行逻辑预算校验，实测容量见 [存储设计](STORAGE_DESIGN.md)。Budget.QueryLimits 向 P1 契约传递静态限制，P7 执行查询限额，P10 验证压力降级。Legacy 数据通路不应用这些新增限额。


## 身份、监听和热加载

- cluster 为单集群唯一标识，默认 local。更换集群时使用独立数据库。listen 默认 :8000，示例文件绑定 127.0.0.1:8000。tokenFile 指向 32～4096 字节的随机令牌文件，不要将令牌本身写入 YAML。tlsCert 和 tlsKey 成对配置，未设置时仅允许在可信网络、回环或有加密代理的场景使用。
- API 以 Bearer 或 X-Scraper-Token 认证单一平台服务账号。持有令牌可读取该实例配置范围内的所有数据，不能据此区分最终用户。由网关校验业务权限、过滤客户端同名头并注入服务凭据。避免将明文令牌传入命令行。
- 支持热更新间隔、延长保留期、查询上限、超时、压力阈值和足以容纳已有数据的存储预算。缩短保留期、改变并发数、来源、范围、模式、凭据或监听地址需重启。无效变更保留旧配置，查看 diagnostics 中 config 的状态。已睡眠的任务在下一个周期采用新间隔。
- 超时时间也限制单轮上游请求，最大 5 分钟。增强模式周期范围 1 秒至 24 小时。部署前评估小周期带来的控制平面负载。资源列表每页 500、每目标至多 50000 个对象。上游单次响应 16 MiB，Prometheus 文本每次最多 100000 行。采集并发上限 8，按目标串行，异常退避并带抖动。
- 达到高水位时暂停新增的 metrics-server 容器明细写入并收紧查询点数，临界水位将 Pod、Container、APIServer、Etcd 清理窗口减半，低于恢复值后恢复。已淘汰历史不会恢复。

## 独立端点示例

以下片段用于不限制命名空间的 enhanced 配置。地址必须为 HTTPS，显式使用独立 CA、凭据或可信证书。不得将 Kubernetes 管理员凭据复用于这些端点。nodeExporter 的 name 必须匹配 Node 名。未配置独立 APIServer 地址时读取 Kubernetes 服务 /metrics，多实例负载均衡环境应改用固定实例地址以保证计数器连续性。

~~~yaml
collectors:
  etcd: enabled
  ksm: auto
  nodeExporter: auto
endpoints:
  etcd:
    - name: member-1
      url: https://etcd-1.example.invalid:2379/metrics
      ca: /endpoint/ca.crt
      cert: /endpoint/client.crt
      key: /endpoint/client.key
  ksm:
    - name: state
      url: https://ksm.example.invalid/metrics
      ca: /endpoint/ca.crt
  nodeExporter:
    - name: worker-1
      url: https://worker-1.example.invalid:9100/metrics
      ca: /endpoint/ca.crt
~~~

可选 tokenFile 是端点独立的 Bearer 令牌。KSM、node-exporter 未提供受信端点时不扫描集群网络。auto 端点不可用不影响其他来源。etcd 不读取键值，只读取指标端点。
