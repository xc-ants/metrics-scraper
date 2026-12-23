# P1 架构决策

P1 引入 internal/contract。现有 internal/engine 从 server.go 的非 Legacy 分支接入，原版仍用原库。Go 接口定义见 model.go 和 query.go。模块按以下顺序接入。

1. P2 加载单集群配置、可信身份来源和资源上限。未配置可信身份时拒绝受限请求。部署侧须确认网关认证以及直连隔离，Service Proxy 权限不能替代用户权限。
2. P4 的调度器传入带截止时间的 context 与单一 Target。Collector 返回 Batch，单目标部分失败放在 Failures，全局失败返回 error。P5 的 ResourceManager 用观测时刻的 UID 和缓存版本解析 owner 链，保存快照。未确认身份的数据不写正式序列。
3. Registry.Normalize 校验原始单位并转换，Sample.Validate 检查规范值。Aggregator.Apply 选择来源、计算质量及派生值。相同逻辑键和时间只保留一次。来源按字典优先级，重置或切换时隔离速率状态。
4. P3 存储仅接收已决议样本。Write 同批原子提交，相同键和时间幂等。Latest 按观测时间取最大，空结果使用 ErrNoSample。Range 升序、左闭右开、超限返回 ErrBudget，禁止部分截断。Prune 按资源类型移除早于截止毫秒的样本。后端持有数据副本，读者不得共享可变内部切片。Close 可重复，关闭后读写返回 ErrUnavailable。
5. P7 先由受信中间件构造 Scope，再用 Request.Check 校验请求。引擎限定在 Scope.Cluster 内解析资源，按 UID 和标签展开后重新核算扫描及输出预算，最后读库。Scope 不从请求正文构造。集群级资源要求 ClusterWide。授权缺口见 BASELINE.md。
6. 增强旧接口对每个已解析的 CPU 或内存序列调用 LegacyMinutes。每 UTC 分钟只选观测时间最晚的完整样本，按时间升序返回。多个生命周期不能传给同一次投影。旧适配器另将核转为毫核、保留字节，处理同名重建。原版模式不调用该函数。

## 标识与时间

单实例内 Cluster 由受信配置决定。Pod 和 Node 使用对象 UID，Container 使用 Pod UID、容器名和可得的实例标识。实例不明时禁止跨重启计算。Key.Labels 为空或按键排序、无多余空格的 Go JSON 字符串，遵守字典白名单。Source 不参与逻辑键。ReceivedMS 与 ObservedMS 独立，无源时间用接收时间并标记 EstimatedTime。P3 前需给各存储实现添加统一套件。
