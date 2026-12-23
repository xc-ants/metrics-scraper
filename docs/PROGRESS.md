# V2 开发进度

## 2026-12-17 · P0 原版基线

**本地检查通过，集群验收受阻。** F01 / T01 已建立本地对照。T10 的真实 Service Proxy 调用未执行，P0 保持进行中。

| 检查 | 结果与证据 |
|---|---|
| 源码、CLI、默认行为 | 已核对 v1.0.9，见 [BASELINE.md](BASELINE.md) |
| 原版数据库与新增回归 | CGO_ENABLED=1，go test ./... 通过。go test -count=3 -run '^TestLegacyBaseline$' . 通过 |
| 静态检查 | go vet ./... 通过，legacy_test.go 已 gofmt |
| 构建 | 沙箱账户与 Git 仓库属主不同，默认 VCS 取值失败。go build -buildvcs=false 成功，提交号单独记录。未修改全局 Git 配置 |
| 二进制冒烟 | hack/legacy_smoke.py 通过。固定输入产生 Node CPU 750、Pod CPU 200、Pod 内存 50331648。使用真实 SQLite 和本机 HTTP，未连接真实集群 |
| 证据 | 工作区根目录 .p0-tools/evidence/ 下有 help.txt、legacy.db 与三份响应。可由脚本重建。Go 测试期望值在 legacy_test.go 中 |
| 平台联调 | 已读调用方源码。当前 kubectl 请求 /version 返回 EOF，服务端版本、资源规模、真实身份、RBAC 和代理访问待核实 |
| 其他 | 未执行竞态、容器、多架构、性能或长稳验收，不计入通过项 |

改动范围为 legacy_test.go、testdata/、hack/legacy_smoke.py、docs/ 和工作区任务书。生产逻辑未变。依赖缓存和 Zig 工具链位于仓库外的工作区 .p0-tools/，未写入项目依赖。

下一步在可访问的目标集群完成基线报告中的权限与代理检查。P1 可先定义单集群资源身份、样本时间、旧接口分钟聚合和存储契约。正式授权边界须结合代理身份核验。

## 2026-12-17 · P1 核心契约

本地交付完成。新增 internal/contract 下的资源、序列、质量、采集、归属、聚合、存储和查询契约。testdata/query.json、result.json 固化任务书样本。未接入生产路由或更改 Legacy 行为。

- [架构](ARCHITECTURE.md)、[指标字典](METRICS_CATALOG.md)、[查询契约](API_SPEC.md)、[测试计划](TEST_PLAN.md) 已建立。
- 在 P0 的 Go 1.22.3、Zig 0.13.0 环境执行 go test -count=1 -cover ./... 通过，internal/contract 语句覆盖率 81.8%。go vet ./... 通过。
- 默认 Windows Zig 链接缺少 WaitOnAddress 等符号。通过显式外部链接执行 go test -race -ldflags="-linkmode=external -extldflags=-lapi-ms-win-core-synch-l1-2-0" ./internal/contract 通过。未改全局配置。
- 已确立服务端 Scope、整批先鉴权、跨集群拒绝及按分钟投影规则。P0 真实集群身份链与预算尚未验证。Pod 默认保留 1h，完整 3h 需要单独配置。下一阶段 P2 先实现配置解析、优先级和预算校验。

## 2026-12-17 · P2 配置与预算

本地配置阶段通过。server.go 接入 internal/config，保留旧入口，新增 --mode、--storage、--config、--check-config。go.mod 将已有 yaml.v3 v3.0.0 转为直接依赖，版本未变。详见 [配置说明](CONFIGURATION.md) 与 [示例](../configs/enhanced.yaml)。

- go test -count=1 -cover ./... 通过，internal/config 语句覆盖率 96.5%。go vet ./... 通过。沿用 P1 外部链接参数的 go test -race ./internal/config 通过。
- go build -buildvcs=false 通过。运行 hack/legacy_smoke.py 验证旧 CLI、真实 SQLite 写入和三个 HTTP 响应，证据位于工作区 .p0-tools/p2-evidence/。
- 已用二进制检查 standard 默认 SQLite 和 enhanced 示例 Memory。legacy + memory 校验失败符合预期。standard + memory 在打开数据库前明确退出，未回退到 legacy。
- 兼容差异：非正周期和非正保留时间改为启动时拒绝。配置中的限制暂不改变原版数据通路。未执行集群联调。下一阶段 P3 实现双存储与共享测试套件，后续接入完整运行时。

## 2026-12-17 · P3 双存储

本地验收通过。新增 internal/storage、[存储设计与容量报告](STORAGE_DESIGN.md)，更新配置及样例中的 maxDiskBytes。未修改用户实际数据库。当前 standard/enhanced 仍只支持 CLI 配置检查。

- go test -count=1 -cover ./... 和 go vet ./... 通过，存储包语句覆盖率 81.5%。沿用 P1 的外部链接参数，go test -race -count=1 ./internal/... 通过。重新构建后二进制原版冒烟通过，证据在工作区 .p0-tools/p3-evidence/。
- 共享用例覆盖批量原子性、最新值、时间边界、重复、乱序、清理、重启差异、取消、预算、并发和可变值隔离。另验证 SQLite 索引计划、触发器注入失败、升级中断、旧表回读和独立备份回读。回退演练使用原版数据库函数和 SQL，未在真实集群切换部署。
- 800 条序列 × 120 点测得常驻堆增量 17307264 字节。默认 512 MiB 无法保留任务书大规模案例全部历史。生产卷容量、长稳与真实集群访问仍待验证。
- P4 接入调度、能力探测和独立清理。P7 接入双存储查询与旧 API 拼接，P10 验证分级保护。

## 2026-12-17 · P4～P12 候选版本

各阶段结果按证据记录。原版默认入口保留。先前 P2、P3 的运行时限制已由后续实现解除。发布状态以 [验收记录](ACCEPTANCE.md) 为准。

| 阶段 | 本地交付 | 未完成项 |
|---|---|---|
| P4 | 独立调度、超时、并发上限、跳过计数、退避、退出、健康与状态诊断 | 实际网络故障和大规模目标发现 |
| P5 | metrics-server、资源列表与分段 Watch、UID 和工作负载归属 | 真实 API 版本和滚动更新复测 |
| P6 | 聚合、比率、缺口与覆盖、Counter 断点及 Histogram 插值 | 现场多源切换阈值和准确性对照 |
| P7 | 两后端接入服务、V2 API、批量、旧路由、服务令牌与范围校验 | AI-Ops 和 Service Proxy 真实身份链 |
| P8 | kubelet Summary、cAdvisor、卷、网络与节流 | 具体运行时和 CSI 驱动 |
| P9 | APIServer、etcd、KSM、node-exporter 解析和独立 TLS 端点 | 实际权限、独立成员数据和多实例覆盖 |
| P10 | 配置重读、拒绝不安全变更、压力保护、诊断事件、Dockerfile、Chart | 生产卷、网络策略、证书及回滚演练 |
| P11 | 全仓库测试、vet、竞争检测、8 并发查询短测通过 | 完整压测、故障、安全、部署、72h 长稳 |
| P12 | dist 下提供候选制品、Chart、配置、文档和 SHA256SUMS | 原生 Helm、双架构镜像运行和正式发布 |

[运维手册](OPERATIONS.md) 给出复现命令。新增代码位于 internal/engine、internal/contract、internal/storage、internal/config。执行 go test -count=1 ./...、go vet ./...、全仓库 -race、hack/legacy_smoke.py 及 hack/v2_smoke.py。首次 Windows 未认证 POST 曾被重置，已补充受限请求体读取，再以原 POST 路径连续三次验证。测试未改动外部集群或平台。
