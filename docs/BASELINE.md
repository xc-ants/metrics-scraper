# P0 原版兼容基线

## 来源与复现

- 本地 Git 标签 v1.0.9，提交 b3f5d8f275bf12d8581769851a985fbc41fd371b。审查前工作区干净。未改动生产代码、模块版本或原有测试。
- 本机 Windows/amd64、Go 1.22.3。go.mod 声明 Go 1.18。默认 CGO_ENABLED=0 且 PATH 无 gcc，默认构建即使成功也无法正常使用 go-sqlite3。验证时仅在当前进程启用 CGO，使用 Zig 0.13.0 的 zig cc。Go 模块按 go.sum 校验。
- 从源码仓库根目录运行以下命令。需要 Go、可用的本机 C 编译器和 Python 3。PowerShell 下若使用 Zig，将 CC 设为完整路径后接空格和 cc。输出目录必须尚不存在。原版固定监听所有接口的 8000 端口，只在隔离开发环境执行冒烟测试。

~~~powershell
$env:CGO_ENABLED = '1'
go test -count=1 ./pkg/database
go test -count=3 -run '^TestLegacyBaseline$' -v .
go test ./...
go vet ./...
go build -o ../legacy-scraper.exe .
python hack/legacy_smoke.py ../legacy-scraper.exe ../legacy-evidence
~~~

testdata/nodes.json 和 pods.json 是合成的 metrics.k8s.io/v1beta1 输入。Go 测试经原版客户端、update、SQLite 与路由执行，testdata/legacy.sql 固定写入时间并加入历史和跨命名空间同名资源。二进制测试使用独立临时 kubeconfig 指向本机 HTTP 服务，输出 help.txt、legacy.db 和三份 HTTP 响应。每次使用新目录，避免覆盖。实际执行状态见 PROGRESS.md。

## 旧接口观察点

| 事项 | 对照值或原版行为 |
|---|---|
| 启动 | :8000，首次 ticker 到期才采集，默认间隔 1m、保留 15m、数据库 /tmp/metrics.db，日志 info、stderr 开启 |
| 采集 | 未限定范围时先列 Node 再列所有 Pod。--namespace/-n 默认取 POD_NAMESPACE，指定范围后跳过 Node。第二个命名空间失败时此前数据也不落库 |
| 写入 | CPU 毫核、内存字节，每个容器一行。使用 SQLite 当前 UTC 写入时间，不使用输入 timestamp。写入成功后清理小于等于截止时间的行 |
| 测试向量 | node-a 为 750m。demo/web 的 app 与 sidecar 合计 200m 和 50,331,648 字节，private/web 不计入 |
| 路由 | /api/v1/dashboard/nodes/{name}/metrics/{metric}/all 和 /api/v1/dashboard/namespaces/{ns}/pod-list/{names}/metrics/{metric}/all，名称支持逗号分隔 |
| 响应 | items、dataPoints、metricPoints、metricName、uids。时间升序，秒级 UTC Z。多资源来自 map，条目顺序无保证。空结果 items 为 null |
| 特殊行为 | uids 填入资源名而非真实 UID。除 cpu 外走内存分支。未知路径可能返回 200 纯文本。SQL 错误处理写入 500 后仍继续编码响应 |

原版脆弱点：按名称和时间分组可能合并不同生命周期。同一批的容器写入跨秒时可能拆点。采集无显式截止时间，失败会跳过清理。Dockerfile 声明 EXPOSE 8080，程序实际监听 8000。以上仅登记，P0 不改变默认行为。V2 必须按 UID 和规范采样时间处理，不复制旧版错误语义。

## 平台接入证据与决策

相邻 ai-ops 仓库的 backend/services/cluster-service/service/cluster_service.go 中，fetchWorkloadPodSeries 和 buildScraperProxyBases 逐 Pod、逐指标请求。服务端口候选依次为 http、8000。实际路径模板如下。

~~~text
/api/v1/namespaces/{scraperNS}/services/{service}:{port}/proxy/api/v1/dashboard/namespaces/{workloadNS}/pod-list/{pod}/metrics/{cpu|memory}/all
~~~

平台按分钟截断时间并对同一分钟所有点求和，选择 1h 或 3h 窗口。由此产生三项 P1/P7 约束：

1. Legacy 原样保留。增强模式旧适配器默认按每 Pod 每 UTC 分钟取最后一个完整快照，再由平台跨 Pod 相加。用 00:00:00 与 00:00:30 两个 200m 样本验证旧页显示 200m，V2 保留两点。此为待验证设计，未修改平台。
2. 原版默认 15m、增强 Pod 默认 1h 都不能填满 3h 页面。需要完整 3h 时单独配置 Pod 保留并测算容量，缺口不能填零。
3. 平台按量级猜测单位。CPU 达 1,000,000 毫核或内存在 1,024～1,000,000 字节时存在误判。旧版保持原单位，V2 采用显式单位。成功必须检查响应结构，不能仅看状态码。

## 集群验证缺口

kubectl 客户端 v1.24.10，当前上下文只读请求 /version 返回 EOF，不能确认其是否为目标集群。未变更集群。服务器版本、节点架构与规模、资源预算、实际服务名、代理身份链及各采集端点可用性均待验证。未发现可用 Docker CLI，未测试镜像。

| 使用主体 | 待验证的最小权限 | 验收 |
|---|---|---|
| 集群采集账号 | metrics.k8s.io 的 nodes、pods 的 list | 按实际范围成功读取 |
| 命名空间采集账号 | 指定命名空间内 metrics.k8s.io pods 的 list | 不请求 Node，其他命名空间不可读 |
| 平台账号 | 目标服务 services/proxy 的 get | 两种端口候选分别验证，核对 CPU、内存响应与业务用户边界 |

在获准的测试集群用对应账号执行 kubectl get --raw=/version、kubectl auth can-i list pods.metrics.k8s.io -n <ns>、kubectl auth can-i list nodes.metrics.k8s.io、kubectl auth can-i get services/proxy -n <scraperNS>，再用实际值替换路径模板执行 kubectl get --raw。保存脱敏结果。管理员上下文的成功不能证明服务账号权限正确。
