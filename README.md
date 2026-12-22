# 面向邮件网络的 GraphX PageRank 分析系统

《大数据系统综合设计》课程项目。Docker Compose 部署 Hadoop HDFS 与 Spark Standalone 集群。浏览器可选择 Stanford SNAP 数据集、上传有向边表、设置迭代次数、运行 Scala GraphX PageRank、查看排名并下载 CSV。

## 启动

需要 Docker Engine、Compose v2 或更新版本，以及支持 Linux 容器的主机。建议分配 4 核 CPU 和 6 GiB 内存。可使用 x86-64 Linux、Apple Silicon 上的 Docker Desktop 或 Colima，以及启用 Linux 容器的 Windows Docker Desktop。

### 从源代码构建

```bash
git clone https://github.com/nanami7777777/graphx-pagerank-lab.git
cd graphx-pagerank-lab
docker compose build namenode web
docker compose up -d --no-build --pull never --wait
```

首次构建会下载 Hadoop 发行包、Spark 基础镜像和 Maven 依赖。Apple Silicon 使用 ARM64 原生镜像。在没有 Docker Desktop 的 macOS 上，也可用 Colima 启动独立 Docker 环境。

### 从仓库关联的 GitHub Packages 拉取

HDFS 和 Spark/Web 各有一个镜像，均使用同一仓库中的 Dockerfile。GitHub Actions 在集群验证通过后发布 `latest` 及不可变提交对应的 `sha-<完整 Git SHA>` 标签，镜像清单包含 `linux/amd64` 和 `linux/arm64`。私有包需要仓库访问权限和带 `read:packages` 的 GitHub 经典个人访问令牌。可在 `docker login ghcr.io` 的密码提示中输入该令牌。

```bash
docker login ghcr.io
docker compose pull
docker compose up -d --no-build --pull never --wait
```

要复现报告中的版本，可把以下镜像摘要写入当前目录的 `.env`，然后执行上述拉取和启动命令。两个摘要均为多架构镜像索引，Docker 会选择主机对应的架构。[发布和拉取验证记录](https://github.com/nanami7777777/graphx-pagerank-lab/actions/runs/50968347540)

```dotenv
HDFS_IMAGE=ghcr.io/nanami7777777/graphx-pagerank-lab/hdfs@sha256:aaee124fabb500158bbc8f37e3f29eaa7a0fcaddbd0438a79dd6831cf71d151a
SPARK_IMAGE=ghcr.io/nanami7777777/graphx-pagerank-lab/spark@sha256:a9ef9c3297fedb2758719cd263f99363d8a41a21a82e2ed9772f712d89a0a876
```

## 使用

| 界面 | 访问地址 |
| --- | --- |
| PageRank 工作台 | [localhost:8000](http://localhost:8000) |
| HDFS NameNode | [localhost:9870](http://localhost:9870) |
| Spark Master | [localhost:8081](http://localhost:8081) |

1. 先选「四节点演示图」，保留默认 20 次迭代，点击「运行 PageRank」。
2. 选「SNAP email-Eu-core」运行公开数据集。服务会从 [Stanford SNAP](https://snap.stanford.edu/data/email-Eu-core.html) 下载数据。
3. 选「上传边表」提交 UTF-8 文本。每行写一条有向边 `源点 终点`，可用空白或逗号分隔。支持有符号 64 位整数节点编号、整行 `#` 注释和空行，上传上限为 16 MiB。
4. 查看节点数、边数和任务耗时。界面画出前 10 名，展开可见其余排名。CSV 包含最多 100 个节点和完整精度的分数。

系统保留重复边及自环。顶点集合取自边表中的端点。输入和输出分别保存在 HDFS 的 `/graphlab/<任务 ID>/edges.txt` 与 `/graphlab/<任务 ID>/result/`。Web 任务状态和 Spark 提交日志保存在 `jobs` 命名卷内。

## 架构与验证

| 层 | 版本与组成 |
| --- | --- |
| HDFS | Hadoop 3.4.2，1 个 NameNode、2 个 DataNode，数据块副本数为 2 |
| Spark | Spark 3.5.8 Standalone，1 个 Master、2 个 Worker，每个 Worker 分配 1 个核心 |
| 算法与界面 | Scala 2.12、GraphX 固定次数 PageRank、Python HTTP 服务、浏览器工作台 |

Spark Driver 在 Web 容器内通过 `spark-submit --deploy-mode client` 运行，Spark Worker 执行 GraphX 任务。图数据由 Web 写入 HDFS，GraphX 读取有向边、迭代计算得分，并把排序后的结果写回 HDFS。默认迭代 20 次，重置概率 0.15。

```bash
python3 scripts/verify.py
docker compose ps
docker compose logs web
docker compose down
```

验证脚本会真实提交演示图、上传图和 SNAP 数据，使用独立的 Python 实现校验得分，检查错误行提示以及 HDFS 输入输出块的实际副本数。运行记录保存到本机 `.verification/`，GitHub Actions 同时保存每次运行的验证记录。停止后命名卷保留，重新启动可复用之前的数据。端口占用时可通过 `WEB_PORT`、`HDFS_PORT`、`SPARK_UI_PORT` 调整宿主机端口，验证脚本可用 `--base` 指定 Web 地址。

- [实验报告](report/graphx-pagerank-report.docx)
- [ARM64 实测结果](report/evidence/arm64-experiment.json)与 [HDFS 块副本检查](report/evidence/arm64-hdfs-fsck.txt)
- [AMD64 实测结果](report/evidence/amd64-experiment.json)与 [HDFS 块副本检查](report/evidence/amd64-hdfs-fsck.txt)
- [GitHub Actions 运行记录](https://github.com/nanami7777777/graphx-pagerank-lab/actions/workflows/containers.yml)

三个管理入口仅绑定宿主机回环地址。HDFS 使用容器网络内的实验权限配置，集群用于课程演示。
