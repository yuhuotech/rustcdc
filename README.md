<div align="center">

# RustCDC

**新一代 Rust 原生、高性能、低资源占用的异构数据集成与实时同步（CDC）平台**

[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](./LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-orange.svg?logo=rust)](https://www.rust-lang.org/)
[![Frontend](https://img.shields.io/badge/Console-React%2019%20%2B%20Ant%20Design%205-1677ff.svg?logo=antdesign)](./web)
[![Connectors](https://img.shields.io/badge/Connectors-11%20Pure--Rust-2ea44f.svg)](#连接器生态矩阵)
[![Zero JVM](https://img.shields.io/badge/Runtime-Zero%20JVM%20%2F%20Single%20Binary-blueviolet.svg)](#快速开始)

[核心优势](#为什么选择-rustcdc) · [连接器矩阵](#连接器生态矩阵) · [系统架构](#系统架构) · [功能全景](#核心能力全景) · [快速开始](#快速开始) · [CLI 与运维](#cli-与-gitops-运维工具) · [开发与测试](#本地开发与测试)

</div>

---

**RustCDC** 是一个完全独立的企业级异构数据同步与集成平台，**控制面、任务引擎、分布式 Agent、11 大异构连接器均采用 100% 纯 Rust 实现**，并将基于 React 19 + Ant Design 5 + ECharts 6 构建的现代化 Web 控制台直接内嵌进单二进制文件。

无需部署 JVM、ZooKeeper、Kafka 或独立外部调度集群，即可在 `< 60 MB` 空载内存下开箱即用地完成 **实时 CDC 捕获、离线高并发批同步、在线 DDL 演进、流式数据清洗、跨引擎数据对账与企业级权限告警治理**。

---

## 为什么选择 RustCDC？

| 维度 | 传统 Java/JVM 系方案（Debezium + Connect / Flink CDC / SeaTunnel） | **RustCDC** |
| :--- | :--- | :--- |
| **资源占用** | 动辄数 GB JVM 堆内存 + GC 停顿抖动 | **全栈 Rust 原生**，控制面空载 `< 60 MB`，单任务 Worker 空载约 `15 MB`，无 GC 停顿 |
| **部署复杂度** | 依赖 ZooKeeper / Kafka / Flink / 独立前后端多组件拼装 | **单二进制 All-in-One**（内置 SQLite + 内嵌 Agent + 内嵌 Web UI），亦可一键平滑扩展为分布式 HA 集群 |
| **故障与凭据安全** | 多任务同 JVM 共享内存，单任务 OOM 易引发雪崩 | **OS 进程级隔离**（每任务独立 Worker 子进程）；凭据通过一次性匿名 `stdin` 管道注入并 `zeroize` 清零内存，零明文落盘 |
| **协议与依赖** | 依赖 JDBC 驱动包或 C/C++ 动态库（librdkafka / libpq 等） | **11 大连接器 100% 纯 Rust Wire Protocol**，零 C 动态库依赖，跨平台静态分发极简 |
| **独立平台治理** | 多为纯引擎，需自行二开用户、RBAC、告警、对账与前端 | **开箱即用独立控制台**：多项目隔离、RBAC + OIDC SSO + 资源级 ACL、6 渠道告警、数据对账修复、Prometheus/Grafana 与审计日志 |

---

## 连接器生态矩阵

RustCDC 内置 **11 个纯 Rust 原生连接器**，基于统一的 `CatalogClient` / `BatchSource` / `BatchSink` / `StreamingSource` trait 与 **2N 规范类型映射中心**实现任意异构组合同步：

| 引擎 | 分类 | 离线源 / 目标 | 实时源 / 目标 | 实时同步机制 | 自动建表 (DDL) | 离线原子换表 | 数据对账 | 核心特性 |
| :--- | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :--- |
| **MySQL / MariaDB / TiDB** | RDBMS | ✅ / ✅ | ✅ / ✅ | Binlog ROW / GTID | ✅ | ✅ | ✅ (行/MD5/抽样) | 无锁分片快照、在线 DDL 翻译、`gh-ost` 兼容、在线动态加表 |
| **PostgreSQL** | RDBMS | ✅ / ✅ | ✅ / ✅ | `pgoutput` WAL 逻辑复制 / 水印游标 | ✅ | ✅ | ✅ (行/MD5/抽样) | **全量前锚定复制槽+LSN 零丢数**、事务级 `RENAME` 原子换表、在线 DDL |
| **Apache Doris / StarRocks** | OLAP | ✅ / ✅ | ✅ / ✅ | 水印轮询 / Binlog | ✅ | ✅ | ✅ (行/CRC32/MD5/抽样) | Stream Load + **2PC Exactly-Once**、Group Commit、Unique MOW 自动建表 |
| **ClickHouse** | OLAP | ✅ / ✅ | ✅ / ✅ | 水印游标轮询 | ✅ | ✅ | ✅ (行/MD5/抽样) | HTTP `JSONEachRow` + GZIP、`ReplacingMergeTree`、软删列、`EXCHANGE TABLES` 原子换表 |
| **Apache HDFS / Hive** | DataLake | ✅ / ✅ | ❌ / ✅ | 仅目标端流式落湖 | ❌ | ❌ | ✅ (行数) | **WebHDFS / HttpFS**、NameNode HA 自动切主、307 直连 DataNode、Parquet/JSONL/CSV、Hive 分区列解析 |
| **Snowflake** | CloudDW | ✅ / ✅ | ❌ / ✅ | 仅目标端流式入仓 | ✅ | ❌ | ✅ (行数) | **SQL REST API v2**、PAT/OAuth/JWT、`202` 异步轮询、多 Partition 读取、`MERGE INTO` 幂等 Upsert |
| **Elasticsearch / OpenSearch** | Search | ✅ / ✅ | ✅ / ✅ | PIT + 水印游标 | ❌ | ❌ | ✅ (行数) | 共享 PIT 切片并发读取、Bulk 批写入与脏数据隔离 |
| **Apache Kafka / Redpanda / CKafka** | MQ | ✅ / ✅ | ✅ / ✅ | 原生消费组 / 分区流 | ❌ | ❌ | ❌ | 纯 Rust Kafka 协议、SASL SCRAM/PLAIN、Flat / Debezium / Canal JSON、Snappy/LZ4/Zstd |
| **MongoDB** | NoSQL | ✅ / ✅ | ✅ / ✅ | Change Streams | ❌ | ❌ | ✅ (行数) | **全量前锚定 `operationTime` 零丢数**、`ResumeToken` 断点、ReplicaSet/SRV、批量 Upsert/Delete |
| **S3 / 腾讯云 COS / MinIO** | ObjectStore | ✅ / ✅ | ❌ / ❌ | 离线对象湖同步 | ❌ | ❌ | ❌ | SigV4 签名、Snappy Parquet / CSV / TSV / JSONL / GZIP 读写 |
| **Redis** | KV | ❌ / ✅ | ❌ / ✅ | 仅目标端流式写入 | ❌ | ❌ | ❌ | String / Hash / Set 写入、字段占位符 Key 模板、TTL 与 Delete 同步 |

---

## 系统架构

```mermaid
flowchart TB
    subgraph CP["控制面 Control Plane（rustcdc server · 100% Rust）"]
        UI["内嵌 Ant Design 5 + ECharts 6 控制台<br/>(rust-embed 打包进单二进制)"]
        API["Axum REST / SSE 日志流 / OpenAPI 3.1 / Prometheus /metrics"]
        IAM["安全与治理：JWT / PAT / OIDC SSO / 三级 RBAC / 资源级 ACL / 审计日志"]
        SCHED["高可用调度引擎：Leader 选主 / Cron 定时 / 历史补数 / 告警评估 / 定时对账"]
        META[("元数据库（三方言 29 张表对称迁移）<br/>SQLite · PostgreSQL · MySQL 8.0")]
        UI --> API
        API --> IAM
        API --> SCHED
        IAM --> META
        SCHED --> META
    end

    subgraph AGENT["分布式执行集群（rustcdc agent · 跨 VPC 纯出站部署）"]
        MGR["Agent 守护进程 Manager<br/>心跳上报 · 槽位管理 · 跨节点测通 · 滚动维护排空"]
        W1["隔离 Worker 子进程 #1<br/>Tokio 运行时 · Fencing Token 防脑裂<br/>匿名 stdin 凭据注入(zeroize) · SHA-256 本地 WAL"]
        W2["隔离 Worker 子进程 #2<br/>独立进程故障隔离 · 令牌桶限流 · 脏数据隔离"]
        MGR --> W1
        MGR --> W2
    end

    SRC[("11 大异构数据源<br/>MySQL · PG · Doris · ClickHouse<br/>HDFS/Hive · Snowflake · MongoDB<br/>ES · Kafka · S3/COS · Redis")]
    DST[("11 大异构目标端<br/>实时 CDC 入仓 · 离线批同步 · 数据湖落盘")]

    MGR <== "纯出站 HTTP(S) + HMAC-SHA256 双向防重放认证" ==> API
    SRC --> W1 --> DST
    SRC --> W2 --> DST
```

---

## 核心能力全景

### 1. 实时 CDC 与零丢数架构
- **MySQL 生产级 CDC**：无锁主键分片快照（支持倾斜表/雪花 ID 采样切分与断点续传）+ Binlog ROW/GTID 增量无缝切换；支持运行中**在线动态加表**、在线 DDL 翻译（Add/Drop/Modify/Rename 列与表）及 **`gh-ost` 无损切表识别**。
- **PostgreSQL & MongoDB 全量前锚点零丢数**：在初始全量扫描启动前先锚定逻辑复制槽 LSN 或 ReplicaSet `operationTime` 并落盘 WAL，即使快照中途崩溃重启也能从原始锚点续跑，并发写入 100% 幂等回放不丢数。
- **防脑裂与端到端可靠性**：单调递增 `fencing_token` + 控制面租约自熔断；本地 SHA-256 校验原子 WAL；Doris Stream Load 2PC 崩溃恢复。

### 2. 离线批量同步与调度编排
- **高并发分片流水线**：主键区间自动分片并发读取、令牌桶限流（行/秒或 MB/秒）、可配脏数据容错阈值与样本落库。
- **零中断离线原子换表（`sink.atomic-swap=true`）**：支持 **MySQL / Doris / PostgreSQL / ClickHouse** 先写入临时表再原子切表，失败/取消/脏数据超阈自动清理临时表，保障线上查询零空窗。
- **独立定时调度**：内置 6 位 Cron 表达式、时区支持、`${biz_date}` 等日期宏变量、自依赖串行控制、历史区间一键补数、终态 **Webhook 回调通知（含 HMAC 签名）**。

### 3. 数据清洗、预览与质量对账
- **内置轻量级 Transform**：SQL 三值逻辑行过滤（`WHERE`）、字段映射/重命名/常量/脱敏/正则替换/表达式模板，提供 **`POST /transform/preview` 实时试运行演练 API** 与前端试跑抽屉。
- **跨引擎对账与定向修复**：支持 `RowCount`（行数）、`Checksum`（跨 MySQL/Doris/PG/ClickHouse 一致性 MD5 校验和）、`SampleRowDiff`（首尾抽样行级内容摘要对比），并支持一键**定向差异主键重拉修复**与定时对账策略。

### 4. 企业级安全、权限与可观测性
- **认证与细粒度授权**：内置多工作空间（Project）、`Owner / Operator / Viewer` 三级 RBAC、**OIDC / OAuth2 SSO 单点登录（含 JIT 自动建号）**、**资源级细粒度 ACL（`deny > allow > RBAC`）**、项目级 Personal Access Token（`rcdc_pat_*`）。
- **凭据安全与合规**：所有数据源、节点、告警与 SSO 密钥均采用 **AES-256-GCM 信封加密**存储；提供 `rustcdc rotate-master-key`（含 `--dry-run` 两阶段校验）实现主密钥无损轮换；全量写操作写入不可篡改审计日志。
- **监控告警与实时诊断**：
  - 独立告警中心：内置 **飞书 / 钉钉 / 企业微信 / Slack / Webhook / Email (SMTP)** 6 种通知渠道与延迟/失败/节点离线告警规则。
  - 实时诊断：数据源一键 CDC 前置体检、跨 VPC 指定 Agent 节点代测连通性、统一元数据浏览器、SSE 毫秒级实时运行日志流、任务版本对比与回滚、任务/数据源模板导入导出。
  - 可观测导出：细粒度 Prometheus `/metrics`（支持 `RUSTCDC_METRICS_TOKEN` Bearer 保护），内置开箱即用 [Grafana 仪表盘模板](./deploy/grafana/rustcdc-dashboard.json)。

---

## 快速开始

### 环境要求

- **源码构建**：Rust `1.82+`（Cargo Workspace）、Node.js `20+`（仅首次构建内嵌 Web 前端需要）。
- **Docker 部署**：Docker & Docker Compose（无需本地安装 Rust/Node）。

### 方式一：单二进制 All-in-One 一键体验（最快）

```bash
# 1. 构建内嵌 Ant Design 5 控制台
cd web && npm install && npm run build && cd ..

# 2. 编译单二进制 CLI（内含控制面、调度器、Agent、Worker 与 Web UI）
cargo build --release -p rustcdc-cli

# 3. 一键启动（内置 SQLite + 内嵌本地 Agent + 内嵌 Web 控制台）
./target/release/rustcdc server \
  --listen 0.0.0.0:8080 \
  --db "sqlite://./rustcdc.db?mode=rwc" \
  --embedded-agent
```

浏览器打开 **`http://127.0.0.1:8080`**，按首次初始化引导创建超级管理员账号后即可开始使用。

### 方式二：Docker Compose 启动（PostgreSQL 16 + RustCDC）

```bash
cd deploy
docker compose up -d --build
```

服务就绪后访问 `http://127.0.0.1:8080`（生产环境请务必修改 [deploy/docker-compose.yml](./deploy/docker-compose.yml) 中的 `RUSTCDC_MASTER_KEY` 与数据库密码）。

### 方式三：生产高可用分布式部署（多控制面 + 跨网纯出站 Agent）

1. **启动控制面集群**（支持 PostgreSQL 或 MySQL 8.0 元数据库，多实例自动 Leader 选主，无需外部协调器）：

```bash
export RUSTCDC_MASTER_KEY="replace-with-strong-32byte-random-secret"
export RUSTCDC_METRICS_TOKEN="optional-prometheus-bearer-token"

./target/release/rustcdc server \
  --listen 0.0.0.0:8080 \
  --db "postgres://rustcdc:strong_pass@10.0.0.5:5432/rustcdc" \
  --public-url "https://cdc.example.com"
# 亦支持 MySQL 8.0 元数据库：--db "mysql://rustcdc:strong_pass@10.0.0.6:3306/rustcdc"
```

2. **部署分布式执行节点**（在控制台「执行节点」页面注册节点获取 `NODE_KEY` 与 `NODE_SECRET`，Agent 全程仅发起出站 HTTPS 请求，无需开放任何入站端口）：

```bash
RUSTCDC_API_URL="https://cdc.example.com" \
RUSTCDC_NODE_KEY="<from-console>" \
RUSTCDC_NODE_SECRET="<from-console>" \
RUSTCDC_MAX_SLOTS=24 \
RUSTCDC_WAL_DIR="/var/lib/rustcdc/wal" \
./target/release/rustcdc agent
```

> 生产环境 systemd 服务配置模板可参考 [deploy/systemd/](./deploy/systemd/)。

---

## CLI 与 GitOps 运维工具

`rustcdc` 单二进制除 `server` 与 `agent` 外，还提供完整的生产运维与 CI/CD 校验命令：

```bash
# 仅执行元数据库建表/版本迁移（支持 sqlite:// / postgres:// / mysql://）
rustcdc migrate --db "postgres://user:pass@host:5432/rustcdc"

# 静态校验导出的任务 JSON 配置（适用于 CI/CD GitOps 流水线门禁）
rustcdc validate ./exports/orders-mysql-to-clickhouse.json

# 主密钥无损轮换（先 --dry-run 验证全部数据源/节点/告警/SSO 密文可正常解密）
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW" --dry-run
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW"

# 验证 Agent 节点与控制面的网络连通性及 HMAC 鉴权
rustcdc check --api-url "https://cdc.example.com" --node-key "$KEY" --node-secret "$SECRET"

# 滚动升级前将节点置入维护排空窗口（平滑排水避免误报失联告警）
rustcdc maintenance --api-url "https://cdc.example.com" --node-key "$KEY" --node-secret "$SECRET" --action enter --ttl-secs 180
```

### 常用环境变量

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `RUSTCDC_LISTEN` | `0.0.0.0:8080` | 控制面 HTTP 监听地址 |
| `RUSTCDC_DATABASE_URL` | `sqlite://./rustcdc.db` | 元数据库连接串（支持 `sqlite://`、`postgres://`、`mysql://`） |
| `RUSTCDC_MASTER_KEY` | 开发默认值 | AES-256-GCM 信封加密与 JWT 签名主密钥（**生产必填高强度随机串**） |
| `RUSTCDC_PUBLIC_URL` | `http://127.0.0.1:8080` | 供 Agent 回调与 OIDC SSO 跳转使用的外部访问地址 |
| `RUSTCDC_EMBEDDED_AGENT` | `false` | 设为 `true` 时在控制面进程内同时拉起本地 Agent |
| `RUSTCDC_METRICS_TOKEN` | 未设置 | 可选；设置后抓取 `/metrics` 需携带 `Authorization: Bearer <token>` |
| `RUSTCDC_WAL_DIR` | `./wal` | 本地 Checkpoint WAL 落盘目录 |

---

## 可观测性（Prometheus & Grafana）

- **Prometheus 指标端点**：`GET /metrics`，导出平台概览、各执行节点 CPU / 内存 / 槽位占用，以及每个实时任务的吞吐（`rustcdc_task_rps` / `rustcdc_task_bps`）、业务延迟、传输延迟、背压与 Worker RSS 内存。
- **Grafana 仪表盘**：直接导入仓库内置的 [deploy/grafana/rustcdc-dashboard.json](./deploy/grafana/rustcdc-dashboard.json)，或从运行中的控制面下载 `GET /api/v1/grafana-dashboard.json`。
- **OpenAPI 3.1 规范**：控制面内置 `GET /api/v1/openapi.json`，便于与外部编排系统、Terraform 或内部数据中台集成。

---

## 工程目录结构

```text
rustcdc/
├── Cargo.toml                              # 18-Crate Rust Workspace
├── crates/
│   ├── rustcdc-protocol/                   # 强类型任务配置、Checkpoint WAL、控制面/Agent 通信契约
│   ├── rustcdc-schema/                     # 2N 跨引擎类型映射中心、多方言 DDL 生成与在线 DDL 翻译器
│   ├── rustcdc-connector-api/              # 统一 Catalog / Batch / Streaming / AtomicSwap 连接器 trait
│   ├── rustcdc-connector-mysql/            # MySQL / MariaDB / TiDB (Binlog/GTID + 无锁快照 + 批写)
│   ├── rustcdc-connector-postgres/         # PostgreSQL (pgoutput WAL + 水印 + 事务级原子换表)
│   ├── rustcdc-connector-doris/            # Apache Doris / StarRocks (Stream Load + 2PC + Group Commit)
│   ├── rustcdc-connector-clickhouse/       # ClickHouse (HTTP JSONEachRow/GZIP + EXCHANGE TABLES)
│   ├── rustcdc-connector-hdfs/             # Apache HDFS / Hive (WebHDFS/HttpFS + HA + Parquet/CSV/JSONL)
│   ├── rustcdc-connector-snowflake/        # Snowflake (SQL REST API v2 + 异步轮询 + MERGE INTO)
│   ├── rustcdc-connector-elasticsearch/    # Elasticsearch / OpenSearch (共享 PIT 切片 + Bulk)
│   ├── rustcdc-connector-kafka/            # Apache Kafka / Redpanda / CKafka (原生协议 + SASL + Codec)
│   ├── rustcdc-connector-mongodb/          # MongoDB (Change Streams operationTime/ResumeToken + Bulk)
│   ├── rustcdc-connector-objectstore/      # S3 / COS / MinIO (SigV4 + Snappy Parquet / JSONL / CSV)
│   ├── rustcdc-connector-redis/            # Redis (Hash / String / Set + Key 模板 + TTL)
│   ├── rustcdc-engine/                     # 实时/离线核心管道、Transform、令牌桶限流与跨引擎对账引擎
│   ├── rustcdc-agent/                      # 分布式守护进程 Manager 与独立 OS Worker 执行器
│   ├── rustcdc-server/                     # Axum 控制面、三方言 SQLx 迁移、IAM/OIDC/ACL、调度与告警中心
│   └── rustcdc-cli/                        # 统一 CLI 入口（server / agent / migrate / validate / rotate-master-key）
├── web/                                    # React 19 + TypeScript + Ant Design 5 + ECharts 6 Web 控制台
├── deploy/                                 # Dockerfile、docker-compose.yml、systemd 与 Grafana Dashboard
└── docs/                                   # 架构设计、产品规划与路线图文档
```

---

## 本地开发与测试

```bash
# 1. 前端类型检查与构建（控制面编译时会通过 rust-embed 内嵌 web/dist）
cd web && npm ci && npm run build && cd ..

# 2. 运行全工作区 Rust 单元测试（覆盖协议、Schema、11 大连接器、引擎、Agent 与服务端）
cargo test --workspace --lib

# 3. 运行控制面完整端到端 API 集成测试（IAM/RBAC/ACL/OIDC/数据源/任务/Agent 协议/Metrics）
cargo test -p rustcdc-server --test api_integration
```

---

## 文档与路线图

完整的产品设计、技术架构决策、核心表结构与分阶段演进路线请参阅 **[文档中心](./docs/README.md)**：

- [01 - 产品全景规划与功能规格（PRD）](./docs/01-product-design.md)
- [02 - 系统技术架构与核心设计](./docs/02-system-architecture.md)
- [03 - 引擎架构与迁移改造说明](./docs/03-migration-and-refactoring.md)
- [04 - 实施路线图与里程碑](./docs/04-roadmap-and-milestones.md)

---

## 参与贡献

欢迎提交 Issue 与 Pull Request！无论是新增异构连接器（如 Oracle、SQL Server、Apache Iceberg / Paimon）、补充真实集群集成测试，还是优化控制台交互体验，都非常欢迎参与共建。

## 开源协议

本项目基于 **[Apache License 2.0](./LICENSE)** 开源，可自由用于商业与非商业场景。
