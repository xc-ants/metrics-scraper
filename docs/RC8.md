# Metrics Scraper RC8 部署和验收

包内包含 metrics-scraper.yaml、Docker 镜像归档、对应架构的 cluster-service 二进制和 frontend 静态目录。未打包集群凭据。Agent 接入、Token 和 Kubeconfig 的原流程均可保留。迁移到 kube-ops 时必须更新 Agent 的 Scraper 服务地址。

## 从 RC7 升级

1. 核对 kubectl config current-context、节点架构、镜像拉取策略和存储。默认 emptyDir 在 Pod 重建后丢失旧历史，先备份；已有 PVC、私库、NodePort 或自定义配置请保留。默认只开放 ClusterIP。
2. 解压匹配架构的包，进入解压目录。以下以 AMD64 为例，ARM64 对应替换文件名。每台可调度节点按运行时二选一，或推送到自己的私库。Docker 使用 docker 归档，不能用 OCI 包替代。

    sha256sum -c SHA256SUMS
    docker load -i metrics-scraper-2.0.0-rc.8-docker-amd64.tar
    # 使用 containerd 时改用
    ctr -n k8s.io images import metrics-scraper-2.0.0-rc.8-docker-amd64.tar

3. 已有 RC7 enhanced 配置且只需要新的 etcd 趋势，可以仅更新采集端镜像。原 ConfigMap 名称不会随镜像变更。镜像名以导入结果为准。

    kubectl -n kube-ops set image deployment/metrics-scraper scraper=docker.io/library/metrics-scraper:2.0.0-rc.8
    kubectl -n kube-ops rollout status deployment/metrics-scraper --timeout=420s

4. 新装请按 metrics-scraper.yaml 顶部说明初始化命名空间与专用 Secret，核对后执行 kubectl apply -f metrics-scraper.yaml。使用隧道时核对 kube-ops 中的共享 Secret及 /etc/kubeagent/metrics-scraper/token 只读挂载。不要把平台 AGENT_TOKEN 当作采集器令牌。直连时核对 API Server CA 和专用 Role 的绑定。
5. 按原发布方式替换平台 cluster-service 可执行文件，保留配置和启动参数，更新前端静态目录。包内 cluster-service 为 Linux 可执行文件，不是容器镜像。使用容器时请用原 Dockerfile 打包替换。
6. 工作台 → 趋势来源 → Metrics Scraper。取消“ETCD 趋势改用 Prometheus”，保存并检测。旧版本采集器仍可查询六项原趋势，升级后可读取八项。已有缓存按时间范围最多保留 120 秒，失败时可能显示五分钟内的旧结果。

## 验收

    kubectl get --raw=/metrics | grep -E '^etcd_request_duration_seconds_(bucket|count)' | head
    kubectl auth can-i get /metrics --as=system:serviceaccount:kube-ops:metrics-scraper

等待至少两个有效采样周期，确认 APIServer 耗时、QPS、集群 CPU、内存、存储、Pod 数、ETCD 耗时和 QPS。隧道两项只在 Agent 模式出现。没有新请求时 P95 可以为空，计数器重置或缺样不会补零。工作台 ETCD 两条曲线反映 API Server 访问 etcd 的耗时和速率。多实例 API Server 轮询可能导致计数器不连续。若集群不暴露对应计数或直方图，可显式改用 Prometheus。

在集群工作台“更多 → Metrics Scraper 采集配置”查看状态及下载清单。检测针对已保存的来源。选择 Prometheus 时不会额外连接 Scraper。页面从默认模板生成文件，未在线修改集群。应用前先运行 kubectl diff -f metrics-scraper.yaml 并复核差异，特别是数据卷、Secret、镜像、RBAC 和原有端口。不要整体删除清单中的 Namespace。

## 扩展采集

- Node Exporter 与 kube-state-metrics 只读取指定命名空间、Service 同名的 Endpoints。开启时生成仅允许 get 指定对象的 Role 和 RoleBinding。需预先安装对应服务，配置 TCP 命名端口。仅支持 HTTPS /metrics、就绪且带 Pod 引用的地址、最多 256 个目标。每个 Node 选择一个带 nodeName 的地址，KSM 选择一个副本，不合并分片。证书须匹配 服务名.命名空间.svc。只开放 HTTP 的安装需先配置 TLS。服务不再使用时复核并删除旧命名空间遗留的发现权限。
- 可选的自签 CA 需在 metrics-scraper 中创建包含 ca.crt 的 Secret，再填写名称。没有自签 CA 时使用镜像内可信根。不要将集群管理员令牌发送到导出器。
- etcd 直连需单独配置受信任的 HTTPS 成员地址及专用 mTLS Secret。可用下方命令创建，务必限定私钥权限和证书用途。不要复用管理员证书。直连数据通过 V2 资源 Etcd 提供，包含 Leader、DB 大小、WAL、提案及 gRPC 指标。直连不会覆盖上述 APIServer 两条趋势。

    kubectl -n kube-ops create secret generic scraper-etcd-client --from-file=ca.crt --from-file=client.crt --from-file=client.key

配置变更需要重建 Pod。仅轮换证书、变更外部 Secret 或手动编辑 ConfigMap 时，确认存储后执行 kubectl -n kube-ops rollout restart deployment/metrics-scraper。扩展采集失败时先检查 HTTPS 证书、访问权限和网络；状态中的 etcd 直连未开启不影响 API Server 的 etcd 趋势。

## 回退

保留旧镜像、配置和平台发布包。先将趋势来源切回 Prometheus 或恢复旧选择。镜像升级可执行 kubectl -n kube-ops rollout undo deployment/metrics-scraper。该操作不会恢复 Secret、RBAC、网络策略、PVC 或已丢失的 emptyDir 数据，完整升级需另行恢复原清单和平台版本。
