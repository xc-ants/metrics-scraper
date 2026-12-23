# metrics-scraper 2.0.0-rc.1 运维手册

候选构建，尚未通过生产集群验收。保留 v1.0.9 默认入口。二进制、OCI 归档和配置均为本地制品，未推送仓库或变更集群。

## 本地试用

1. 准备能读取目标资源和 metrics.k8s.io 的专用 kubeconfig。不要用集群管理员账号作为长期运行身份。选择 [Standard 示例](../configs/standard.yaml) 或 [Enhanced 示例](../configs/enhanced.yaml)，将 demo 替换为实际授权范围。示例仅监听本机。运行目录需可写。
2. 在当前目录创建独立访问令牌。下列 Python 命令以独占创建方式写入随机值，已存在时拒绝覆盖。Windows 上另以文件 ACL 限制读取。
3. 将对应架构的文件命名为 metrics-scraper，Windows 保留 .exe。以源码根目录或解压后的相同布局执行。

~~~sh
python -c "import os,secrets; fd=os.open('scraper.token',os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600); os.write(fd,secrets.token_hex(32).encode()); os.close(fd)"
./metrics-scraper --config configs/standard.yaml --check-config
./metrics-scraper --config configs/standard.yaml --kubeconfig /path/to/collector-kubeconfig
~~~

在另一终端通过本地回环查询。健康接口无需令牌。首次采样可能需要等待一个周期。不要将令牌或完整诊断结果写入共享日志。

~~~python
from pathlib import Path
from urllib.request import Request, urlopen
import json
token = Path("scraper.token").read_text().strip()
req = Request("http://127.0.0.1:8000/api/v2/resources?kind=Pod&namespace=demo",
              headers={"Authorization": "Bearer " + token})
with urlopen(req, timeout=5) as response:
    print(json.load(response))
~~~

集群范围查询需删除示例中的 namespaces，且 POD_NAMESPACE 未设置。确认 RBAC 后才启用。校验模式不检查网络、证书文件存在性和实际权限。

## 部署

- 源码 Dockerfile 使用 Go 1.22 和 Debian 运行层，启用 CGO，监听 8000。离线 OCI 归档使用静态 musl 可执行程序与最小文件系统，运行身份 10001，包含 /tmp 和 /data，不含 shell 和系统 CA 包。集群内使用挂载的 ServiceAccount CA，独立 TLS 端点需指定 CA。用支持 OCI archive 的工具导入后核对本地标签，或在自有镜像仓库构建受控镜像。
- Chart 默认使用 Standard、单副本、Recreate、命名空间 Role、只读根目录和 emptyDir。默认示例引用本地镜像名 metrics-scraper:2.0.0-rc.1，需将镜像导入实际节点或覆盖为可拉取地址。持久化请指定同命名空间的 existingClaim，目录必须允许 UID/GID 10001 写入。SQLite 禁止多副本共享写入。
- 提前在部署命名空间创建名为 metrics-scraper-access 的 Secret，键名 token。服务端证书通过 tlsSecret 提供。使用外部端点时通过 endpointSecret 挂载 /endpoint，endpoints 为 YAML 文本，etcd 另需 enableEtcd=true。默认不授予 nodes/proxy 权限，开启 allowNodeProxy 会显著扩大权限，应按实际需要评估。节点和控制平面能力要求 clusterWide=true。
- NetworkPolicy 默认仅允许同命名空间来源。clientNamespace 可改为可信平台所在命名空间。具体控制取决于 CNI。Service Proxy 的控制平面来源可能需要单独放行。禁止用开放到所有来源的方式处理代理不通。
- 下列命令仅用于已获授权的测试环境。CI 对 Chart 执行 Helm 原生检查。本地离线样本 dist/standard-demo.yaml 使用命名空间 demo，release 名 scraper。

~~~sh
helm lint deploy/metrics-scraper
helm template scraper deploy/metrics-scraper -n demo
helm upgrade --install scraper deploy/metrics-scraper -n demo --set image=REGISTRY/metrics-scraper:2.0.0-rc.1
kubectl -n demo rollout status deployment/scraper
kubectl -n demo port-forward service/scraper 8000:8000
~~~

## AI-Ops 接入与回滚

Legacy 保留原有访问方式。增强模式下，平台用自己的身份调用 Kubernetes Service Proxy，并由受信网关注入 X-Scraper-Token。必须验证代理是否传递该头，且平台按用户授权过滤每个查询。此前 AI-Ops 调用逻辑未在本仓库改动，未传服务令牌时会返回 401。HTTPS Service 的端口名为 https，平台原 http/8000 候选需另验证。

升级先停旧写入、备份并验证恢复，再以独占卷运行新实例。监测 readyz、最近成功时间、预算、拒绝计数和缺失覆盖。失败时停止新进程，保存 V2 数据库副本，再使用原镜像及原库备份。切换后仅写入 V2 的样本不会被旧版读取。详见 [存储手册](STORAGE_DESIGN.md)。回滚 Chart 不会自动恢复数据库。

## 构建与测试

~~~sh
go test -count=1 ./...
go vet ./...
go test -race ./...
CGO_ENABLED=1 go build -trimpath -o metrics-scraper .
python3 hack/legacy_smoke.py ./metrics-scraper /tmp/scraper-new-evidence
python3 hack/v2_smoke.py ./metrics-scraper
SCRAPER_LOAD=1 go test -count=1 -run TestQueryLoad -v ./internal/engine
~~~

原版冒烟需要未占用的 8000 端口及全新的证据目录。Linux 静态候选使用 Zig 0.13.0，目标 x86_64-linux-musl 或 aarch64-linux-musl，CGO_CFLAGS 设为 -O2 -D_LARGEFILE64_SOURCE，Go 链接选项为 -linkmode external -extldflags -static。候选二进制放在 dist 后，运行 python3 hack/package_oci.py 构建并校验双架构归档。
