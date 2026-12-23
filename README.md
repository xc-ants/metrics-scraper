# metrics-scraper 2.0.0-rc.1

Kubernetes 短期指标采集服务。无新增参数时沿用 v1.0.9 行为。Standard 和 Enhanced 支持受保护的 V2 API、SQLite 与 Memory。当前为本地候选版，真实集群、镜像运行和长稳验收未完成。

[部署与使用](docs/OPERATIONS.md) · [配置](docs/CONFIGURATION.md) · [接口](docs/API_SPEC.md) · [指标](docs/METRICS_CATALOG.md) · [存储](docs/STORAGE_DESIGN.md) · [验收与限制](docs/ACCEPTANCE.md) · [开发进度](docs/PROGRESS.md)

视图效果

![运行概念](docs/images/运行概念.png)
![监控分析](docs/images/监控分析.png)
![集群总览](docs/images/集群总览.png)

## 原版说明

# dashboard-metrics-scraper

Small binary to scrape and store a small window of metrics from the Metrics Server in Kubernetes.

## Command-Line Arguments
| Flag  | Description  | Default  |
|---|---|---|
| kubeconfig  | The path to the kubeconfig used to connect to the Kubernetes API server and the Kubelets (defaults to in-cluster config)  |  |
| db-file  | What file to use as a SQLite3 database.  |  `/tmp/metrics.db` |
| metric-resolution | The resolution at which dashboard-metrics-scraper will poll metrics.  | `1m` |
| metric-duration | The duration after which metrics are purged from the database. | `15m` |
| log-level | The log level. | `info` |
| logtostderr | Log to standard error. | `true` |
| namespace | The namespace to use for all metric calls. When provided, skip node metrics. | defaults to cluster level metrics |

## Community, discussion, contribution, and support

Learn how to engage with the Kubernetes community on the [community page](http://kubernetes.io/community/).

You can reach the maintainers of this project at:

- [Slack](http://slack.k8s.io/)
- [Mailing List](https://groups.google.com/forum/#!forum/kubernetes-dev)

### Code of conduct

Participation in the Kubernetes community is governed by the [Kubernetes Code of Conduct](code-of-conduct.md).

[owners]: https://git.k8s.io/community/contributors/guide/owners.md
[Creative Commons 4.0]: https://git.k8s.io/website/LICENSE
