# V2 查询契约

Standard 和 Enhanced 已注册 POST /api/v2/query 和 POST /api/v2/query/batch。单项示例见 [请求](../testdata/query.json) 和 [响应](../testdata/result.json)。批量请求以 queries 数组包裹，响应以 results 数组包裹，按请求顺序关联唯一 id。

- 省略起止、步长和 reducer 时读取最新值。历史区间为 [start,end)，按 start 对齐，RFC 3339、毫秒精度，初版 reducer 仅支持 last。点数为向上取整的窗口数乘以指标数，再乘实际展开序列数。缺失点显式输出 null。同名多 UID 分序列返回。
- 身份来自可信中间件。整个批次校验通过之前禁止执行任一子查询。初始限制每批 20 项，每项 10 个指标，总计 50000 点。Check 只做静态预算检查。资源展开、请求字节数、并发和超时另由 P7 执行。运行期允许单项失败，返回 200 并在对应项提供 error。
- 错误体字段为 code、message、requestId。PublicError 仅公开稳定错误文本。400 invalid，401 unauthenticated，403 forbidden，413 body_too_large，422 budget，429 busy，503 unavailable 或 timeout，500 internal。存储无值转换为 missing，禁止直接暴露 SQL 详情。


## HTTP 路由

除探针外均需服务令牌。默认不采信用户名、角色和命名空间请求头。请求体上限 1 MiB，响应上限 16 MiB。传入未知字段或多份 JSON 返回 400。身份验证在业务读取前完成。

| 路径 | 方法和语义 |
|---|---|
| /healthz、/readyz | GET，进程存活和必要资源缓存同步。就绪不保证每个数据源都已取得样本 |
| /api/v2/resources | GET，可选 kind、namespace、name、offset、limit。默认每页 100，最大 500。列出有保留序列的资源，包括已删除对象 |
| /api/v2/metrics | GET，返回注册表，能力状态另查 diagnostics |
| /api/v2/query | POST，最新值或区间，缺失与真实零值区分 |
| /api/v2/query/batch | POST，整批鉴权，拒绝重复 ID，按输入顺序返回 |
| /api/v2/diagnostics、/api/v2/events | GET，采集器、预算、状态变更。事件最多 128 条，在状态变更时清除超过 24h 的记录 |
| /metrics | GET，Prometheus 文本，含存储、拒绝、清理、查询及采集错误计数 |
| /api/v1/dashboard/... | GET，Node 和 Pod 兼容查询，增强模式也需要认证。旧表前缀和 V2 分钟投影在切换点衔接 |

实时请求示例：

~~~json
{"id":"web","resource":{"kind":"Pod","namespace":"demo","name":"web"},"metrics":["cpu.usage_cores","memory.working_set_bytes"]}
~~~

Container 使用 Pod 名作为 name，另提供 container 字段，可选 instance 标识。Namespace 使用 name，省略 namespace。Cluster 的 name 为配置中的 cluster。Scraper 使用 self。历史区间允许毫秒精度，响应时间是窗口起点，保留缺口。latest 使用观测时间，超过两个资源周期标记 stale。单项指标缺失时结果可为 partial，调用方应检查每个点的 quality 和 reason。
