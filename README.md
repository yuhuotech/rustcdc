<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/logo-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="./assets/logo-light.svg" />
  <img alt="RustCDC Logo" src="./assets/logo-light.svg" width="420" />
</picture>

<br />

**基于 Rust 开发的异构数据集成与实时同步（CDC）平台，高性能、低内存占用、单文件即可运行**

[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](./LICENSE)
[![Rust](https://img.shields.io/badge/Rust-1.89%2B_2021_Edition-orange.svg)](https://www.rust-lang.org/)
[![UI](https://img.shields.io/badge/UI-React_19_Ant_Design_5-1677ff.svg)](./web)
[![Connectors](https://img.shields.io/badge/Engines-17_Pure--Rust-2ea44f.svg)](#支持的数据源与目标端)
[![Runtime](https://img.shields.io/badge/Runtime-Single_Binary-blueviolet.svg)](#快速开始)

[设计特点](#与传统方案对比) · [支持引擎](#支持的数据源与目标端) · [系统架构](#系统架构) · [主要功能](#主要功能) · [快速开始](#快速开始) · [命令行工具](#常用命令行工具) · [本地开发](#本地开发与测试)

</div>

---

**RustCDC** 是一个独立部署的异构数据同步平台。**服务端、同步引擎、分布式 Agent 以及 15 个纯 Rust 连接器 Crate（覆盖 17 种数据引擎）全部使用纯 Rust 编写**，前端管理控制台基于 React 19 + Ant Design 5 + ECharts 6 开发，编译后会直接打包进单个可执行文件。

不依赖 JVM、ZooKeeper、Kafka 或外部调度框架，服务端空载内存低于 `60 MB`，即可完成**实时 CDC 同步、离线并发导数、DDL 自动同步、字段转换过滤、数据对账修复、全链路血缘与多云任务迁移，以及账号权限、监控告警和审计日志管理**。

---

## 与传统方案对比

| 对比项 | 常见 Java 方案（Debezium + Connect / Flink CDC / SeaTunnel） | **RustCDC** |
| :--- | :--- | :--- |
| **内存与性能** | JVM 堆内存占用大，存在 GC 停顿 | **纯 Rust 实现**，服务端空载 `< 60 MB`，单任务进程约 `15 MB`，无 GC 停顿 |
| **部署方式** | 通常需要组合部署 ZooKeeper / Kafka / Flink / 前后端服务 | **单文件即可运行**（内置 SQLite、本地 Agent 和 Web 控制台），也支持多节点集群部署 |
| **任务隔离与安全** | 多任务共用一个 JVM，单个任务 OOM 容易拖垮整个进程 | **每个任务独立 OS 子进程运行**；账号密码通过一次性 `stdin` 管道传入并立即清零内存，不落盘 |
| **外部驱动依赖** | 依赖 JDBC 驱动包或 C/C++ 动态库（如 librdkafka、libpq） | **17 种引擎均为纯 Rust 协议实现**，无 C 动态库依赖，部署迁移简单 |
| **后台管理功能** | 多偏向同步引擎，需要自行开发用户权限、告警、对账和界面 | **自带完整 Web 控制台**：可视化安装向导、中英双语/深色主题、多项目与资源组隔离、RBAC / OIDC / ACL、血缘 DAG、6 种告警渠道、对账修复与多云迁移助手 |

---

## 支持的数据源与目标端

内置 **15 个纯 Rust 连接器 Crate（支持 17 种数据源/目标端引擎）**，通过统一读写接口和跨库类型映射支持异构库表互相同步：

| 引擎 | 类型 | 离线源 / 目标 | 实时源 / 目标 | 实时同步方式 | 自动建表 | 离线原子换表 | 数据对账 | 说明 |
| :--- | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :--- |
| **MySQL / MariaDB / TiDB** | RDBMS | ✅ / ✅ | ✅ / ✅ | Binlog ROW / GTID | ✅ | ✅ | ✅ (行数/MD5/抽样) | 无锁分片全量快照、DDL 同步、`gh-ost` 切表兼容、运行中动态加表 |
| **OceanBase (MySQL 模式)** | RDBMS | ✅ / ✅ | ✅ / ✅ | OB Binlog CDC | ✅ | ❌ | ✅ (行数/MD5/抽样) | 兼容 MySQL 协议、在线 DDL、运行中动态加表 |
| **PostgreSQL** | RDBMS | ✅ / ✅ | ✅ / ✅ | `pgoutput` 逻辑复制 / 水印轮询 | ✅ | ✅ | ✅ (行数/MD5/抽样) | 全量前先建复制槽记 LSN 防丢数、事务内 `RENAME` 原子换表、在线 DDL |
| **KingbaseES (V8/V9)** | RDBMS | ✅ / ✅ | ✅ / ✅ | `syslogical_output` / 水印轮询 | ✅ | ✅ | ✅ (行数/MD5/抽样) | 人大金仓原生协议兼容、逻辑复制与事务内 `RENAME` 原子换表 |
| **Microsoft SQL Server** | RDBMS | ✅ / ✅ | ✅ / ✅ | SQL Server CDC (`cdc.*_CT`) | ✅ | ❌ | ✅ (行数/MD5/抽样) | 纯 Rust TDS 协议、`MERGE` Upsert 与高并发主键分片读取 |
| **RustSQL** | RDBMS / Lakehouse | ✅ / ✅ | ✅ / ✅ | 原生 CDC 流 / 水印轮询 | ✅ | ❌ | ✅ (行数) | 纯 Rust 原生协议、集群拓扑感知、TLS/HMAC 与事务保存点批写 |
| **Apache Doris / StarRocks** | OLAP | ✅ / ✅ | ✅ / ✅ | 水印轮询 / Binlog | ✅ | ✅ | ✅ (行数/CRC32/MD5/抽样) | Stream Load + **2PC Exactly-Once**、Group Commit、Unique MOW 自动建表 |
| **ClickHouse** | OLAP | ✅ / ✅ | ✅ / ✅ | 水印游标轮询 | ✅ | ✅ | ✅ (行数/MD5/抽样) | HTTP `JSONEachRow` + GZIP、`ReplacingMergeTree`、软删标记列、`EXCHANGE TABLES` 原子换表 |
| **Apache HDFS / Hive** | DataLake | ✅ / ✅ | ❌ / ❌ | 仅离线湖仓读写 | ❌ | ❌ | ✅ (行数) | WebHDFS / HttpFS、NameNode HA 自动切主、307 直连 DataNode、Parquet/JSONL/CSV、Hive 分区列解析 |
| **Snowflake** | CloudDW | ✅ / ✅ | ❌ / ✅ | 仅目标端流式写入 | ✅ | ❌ | ✅ (行数) | SQL REST API v2、PAT/OAuth/JWT、`202` 异步查询轮询、多 Partition 拉取、`MERGE INTO` Upsert |
| **Elasticsearch / OpenSearch** | Search | ✅ / ✅ | ✅ / ✅ | PIT + 水印游标 | ❌ | ❌ | ✅ (行数) | 共享 PIT 分片并发读取、Bulk 批写入与脏数据隔离 |
| **Apache Kafka / Redpanda / CKafka** | MQ | ✅ / ✅ | ✅ / ✅ | 消费组 / 分区流 | ❌ | ❌ | ❌ | 纯 Rust Kafka 协议、SASL SCRAM/PLAIN、Flat / Debezium / Canal JSON、JSONPath 拆行、Snappy/LZ4/Zstd |
| **MongoDB** | NoSQL | ✅ / ✅ | ✅ / ✅ | Change Streams | ❌ | ❌ | ✅ (行数) | 全量前先记 `operationTime` 防丢数、`ResumeToken` 断点、ReplicaSet/SRV、批量 Upsert/Delete |
| **S3 / 腾讯云 COS / MinIO** | ObjectStore | ✅ / ✅ | ❌ / ❌ | 离线对象存储读写 | ❌ | ❌ | ❌ | SigV4 签名、Snappy Parquet / CSV / TSV / JSONL / GZIP 读写 |
| **本地文件 / FTP / FTPS / SFTP** | File / Storage | ✅ / ✅ | ❌ / ❌ | 离线文件读写 | ❌ | ❌ | ❌ | 纯 Rust FTP/FTPS/SFTP 与受限根目录本地文件读写（CSV/TSV/JSONL/Parquet/GBK） |
| **Redis** | KV | ❌ / ✅ | ❌ / ✅ | 仅目标端流式写入 | ❌ | ❌ | ❌ | String / Hash / Set 管线批写、字段占位符 Key 模板、TTL 与 Delete 同步 |
| **Stream 压测 / 黑洞** | Benchmark / Debug | ✅ / ✅ | ❌ / ❌ | 离线压测造数与黑洞 | ❌ | ❌ | ❌ | 零外部依赖压测造数与吞吐验证 |

---

## 系统架构

```mermaid
flowchart TB
    subgraph SRV["管理服务端（rustcdc server · 100% Rust）"]
        UI["内嵌 Web 控制台<br/>(React 19 + Ant Design 5 + ECharts 6)"]
        API["Axum REST API / SSE 实时日志 / OpenAPI 3.1 / Prometheus /metrics"]
        AUTH["账号与权限：JWT / PAT / OIDC SSO / RBAC / 资源级 ACL / 审计日志"]
        SCHED["调度与监控：多实例选主 / Cron 定时 / 补数 / 告警检测 / 定时对账"]
        META[("元数据库（32 张表）<br/>支持 SQLite · PostgreSQL · MySQL 8.0")]
        UI --> API
        API --> AUTH
        API --> SCHED
        AUTH --> META
        SCHED --> META
    end

    subgraph AGENT["分布式执行节点（rustcdc agent · 跨 VPC 仅需出站网络）"]
        MGR["Agent 守护进程<br/>心跳上报 · 槽位管理 · 节点代测连通 · 维护排空"]
        W1["独立任务子进程 Worker #1<br/>Tokio 运行时 · Fencing Token 防重复跑<br/>stdin 传密文(zeroize) · SHA-256 本地断点 WAL"]
        W2["独立任务子进程 Worker #2<br/>OS 进程级故障隔离 · 令牌桶限流 · 脏数据隔离"]
        MGR --> W1
        MGR --> W2
    end

    SRC[("16 种源端引擎<br/>MySQL · OceanBase · PG · Kingbase · SQL Server · RustSQL<br/>Doris · ClickHouse · HDFS · Snowflake · MongoDB · ES · Kafka · COS · File · Stream")]
    DST[("17 种目标端引擎<br/>实时入仓 · 离线导数 · 数据湖与对象存储写入")]

    MGR <== "出站 HTTP(S) + HMAC-SHA256 签名防重放" ==> API
    SRC --> W1 --> DST
    SRC --> W2 --> DST
```

---

## 主要功能

### 1. 实时同步（CDC）
- **MySQL 实时同步**：无锁主键分片全量快照（支持主键倾斜表和雪花 ID 采样切分）+ Binlog ROW/GTID 增量衔接；支持运行中**动态加表与自动补采历史数据**、秒级时间戳起点选择、在线 DDL 转换（加减列、改列、重命名）以及 `gh-ost` 切表识别。
- **PostgreSQL & MongoDB 全量转增量不丢数**：全量读取开始前先记录位点（PG 逻辑复制槽 LSN / MongoDB ReplicaSet `operationTime`）并写入本地断点文件，即便全量中途重启也能沿用原位点续跑，期间并发写入通过幂等 Upsert 补齐。
- **单表隔离与任务合并**：支持单表写入异常独立隔离与按表恢复（不拖垮整任务）；支持将多个同源同目标的实时任务**一键合并**为单条 CDC 通道以节省源库连接和执行槽位；支持多库/多源合表写入（自动注入 `__src_ds_id__` / `__src_db__` / `__src_table__` 系统元数据列）。
- **稳定性保障**：使用单调递增 `fencing_token` 和心跳租约防止同一个任务被两个节点同时执行；本地断点 WAL 带 SHA-256 校验；Doris 写入支持 Stream Load 2PC 事务恢复。

### 2. 离线同步与定时调度
- **并发、自定义源与限流**：按主键区间自动拆片并行读取，支持**自定义只读 SQL 源**、多库/多源合表与按行/秒或 MB/秒令牌桶限流；脏数据超阈值可告警或中止，保留错误样本并支持**脏数据一键重放**。
- **离线原子换表（`sink.atomic-swap=true`）**：支持 **MySQL / Doris / PostgreSQL / KingbaseES / ClickHouse** 先写入临时表再原子切表，失败或取消时自动清理临时表，不影响线上业务查询。
- **定时调度与补数**：支持 6 位 Cron 表达式、时区设置、`${biz_date}` 等日期变量、任务自依赖串行、历史区间一键补数，以及任务结束后的 **Webhook 回调通知（支持 HMAC 签名）**。

### 3. 数据转换、试跑与质量对账
- **可视化字段映射与过滤**：支持 SQL `WHERE` 行过滤、单表级实时字段映射、重命名、常量赋值、脱敏、正则替换、模板拼接，以及半结构化**嵌套 JSONPath 映射**与粘贴 JSON 样本 / JSON Schema 自动提取字段；内置 **`POST /transform/preview` 接口**与控制台实时试跑功能。
- **数据对账与差异修复**：支持 `RowCount`（行数核对）、`Checksum`（跨 **MySQL / OceanBase / Doris / PostgreSQL / KingbaseES / ClickHouse / SQL Server** 一致性校验和）、`SampleRowDiff`（首尾抽样行内容比对）；合表目标支持按系统元数据隔离列逐源核对，发现差异主键后可直接一键重拉修复，也支持按计划定时对账。

### 4. 权限安全、运维诊断与多云迁移
- **多项目与细粒度权限**：支持多项目隔离、**项目级资源组隔离**、`Owner / Operator / Viewer` 三级角色、**OIDC / OAuth2 单点登录（首次登录自动建号）**、**资源级 ACL 规则（`deny > allow > 角色权限`）**，以及项目级 API Token（`rcdc_pat_*`）。
- **密文管理与审计**：数据源密码、节点密钥、告警密钥、SSO 与云迁移凭据均使用 **AES-256-GCM 加密存储**；提供 `rustcdc rotate-master-key`（支持 `--dry-run` 演练）在线轮换主密钥；所有写操作记录操作审计日志。
- **多云迁移助手**：内置严格只读的云端配置拉取与转换向导，支持从 **腾讯云 WeData**、**阿里云 DataWorks** 与 **阿里云 DTS** 批量解析并预览转换实时/离线任务，一键导入为 RustCDC 草稿任务。
- **告警与排障工具**：
  - 告警通知：内置 **飞书 / 钉钉 / 企业微信 / Slack / Webhook / Email (SMTP)** 6 种渠道，支持任务失败、延迟超限、背压、Worker 内存与节点离线等告警规则及自动恢复通知。
  - 排障与治理：首次启动可视化安装向导（`/install`）、中英文界面与深色主题切换、**任务级前置体检**、跨 VPC 指定 Agent 节点测通、库表结构浏览器、**全局数据血缘 DAG**、SSE 实时运行日志、任务配置版本对比与回滚、任务/数据源 JSON 批量导入导出。
  - 监控对接：内置 Prometheus `/metrics` 接口（可配置 `RUSTCDC_METRICS_TOKEN` 鉴权），仓库自带 [Grafana 面板模板](./deploy/grafana/rustcdc-dashboard.json)。

---

## 快速开始

### 环境要求

- **源码编译**：Rust `1.89+`（CI/Docker 使用 `1.91`），Node.js `22+`（仅编译前端时需要）。
- **Docker 运行**：Docker & Docker Compose。

### 方式一：单机快速启动（内置 SQLite）

```bash
# 1. 构建内嵌 Web 控制台
cd web && npm ci && npm run build && cd ..

# 2. 编译单二进制文件（包含服务端、调度器、Agent、Worker 和前端页面）
cargo build --release --locked -p rustcdc-cli

# 3A. 零参数启动（推荐：首次访问 http://127.0.0.1:6081/install 由安装向导自动生成强主密钥并初始化）
./target/release/rustcdc server --listen 0.0.0.0:6081

# 3B. 或显式指定元数据库与强主密钥（--db 模式要求 RUSTCDC_MASTER_KEY 不少于 16 字节）
export RUSTCDC_MASTER_KEY="$(openssl rand -hex 24)"
./target/release/rustcdc server \
  --listen 0.0.0.0:6081 \
  --db "sqlite://./rustcdc.db?mode=rwc" \
  --embedded-agent true
```

浏览器访问 **`http://127.0.0.1:6081`**，首次进入按页面引导创建管理员账号即可使用。

### 方式二：Docker Compose 启动（PostgreSQL 16）

```bash
cd deploy
docker compose up -d --build
```

启动后访问 `http://127.0.0.1:6081`。用于生产环境前，请修改 [deploy/docker-compose.yml](./deploy/docker-compose.yml) 中的 `RUSTCDC_MASTER_KEY` 和数据库密码。

### 方式三：分布式部署（多管理端 + 独立执行节点）

1. **启动管理服务端**（使用 PostgreSQL 或 MySQL 8.0 作为元数据库，多实例自动选主）：

```bash
export RUSTCDC_MASTER_KEY="replace-with-strong-32byte-random-secret"
export RUSTCDC_METRICS_TOKEN="optional-prometheus-bearer-token"

./target/release/rustcdc server \
  --listen 0.0.0.0:6081 \
  --db "postgres://rustcdc:strong_pass@10.0.0.5:5432/rustcdc" \
  --public-url "https://cdc.example.com"
# 使用 MySQL 8.0：--db "mysql://rustcdc:strong_pass@10.0.0.6:3306/rustcdc"
```

2. **启动执行节点 Agent**（在控制台「执行节点」页面新增节点获取 `NODE_KEY` 和 `NODE_SECRET`，节点只需能出站访问服务端，无需暴露入站端口）：

```bash
RUSTCDC_API_URL="https://cdc.example.com" \
RUSTCDC_NODE_KEY="<from-console>" \
RUSTCDC_NODE_SECRET="<from-console>" \
RUSTCDC_MAX_SLOTS=24 \
RUSTCDC_WAL_DIR="/var/lib/rustcdc/wal" \
./target/release/rustcdc agent
```

> Linux 生产环境 systemd 配置示例见 [deploy/systemd/](./deploy/systemd/)。

---

## 常用命令行工具

除 `server` 和 `agent` 外，`rustcdc` 还内置了日常运维与 CI 校验命令：

```bash
# 单独执行元数据库初始化与版本升级（支持 sqlite:// / postgres:// / mysql://）
rustcdc migrate --db "postgres://user:pass@host:5432/rustcdc"

# 校验导出的任务 JSON 配置是否合法（适合接入 CI 流水线）
rustcdc validate ./exports/orders-mysql-to-clickhouse.json

# 轮换加密主密钥（先加 --dry-run 检查所有已存密文都能正常解密，再正式写入）
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW" --dry-run
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW"

# 检查 Agent 节点与服务端的连通性及 HMAC 签名配置
rustcdc check --api-url "https://cdc.example.com" --node-key "$KEY" --node-secret "$SECRET"

# 节点重启升级前开启维护排空窗口，避免误报节点失联告警（支持 enter_restart / exit_restart / drain / resume）
rustcdc maintenance --api-url "https://cdc.example.com" --node-key "$KEY" --node-secret "$SECRET" --action enter_restart --ttl-secs 180
```

### 常用环境变量

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `RUSTCDC_LISTEN` | `0.0.0.0:6081` | 服务端 HTTP 监听地址 |
| `RUSTCDC_DATABASE_URL` | 未设置（走 `/install` 向导） | 元数据库连接地址（支持 `sqlite://`、`postgres://`、`mysql://`）；显式指定时须配合 `RUSTCDC_MASTER_KEY` |
| `RUSTCDC_MASTER_KEY` | 未设置（向导自动生成） | AES-256-GCM 密文加密与 JWT 签名主密钥（**长度须 >= 16 字节，生产环境务必使用 32 字节强随机串**） |
| `RUSTCDC_CONFIG_PATH` | `./rustcdc.config.json` | 服务端安装向导持久化配置文件路径 |
| `RUSTCDC_PUBLIC_URL` | `http://127.0.0.1:6081` | 供 Agent 回调和 OIDC 登录跳转使用的外部访问地址 |
| `RUSTCDC_EMBEDDED_AGENT` | `false`（安装向导/Docker 默认 `true`） | 显式设为 `true`/`false` 以控制是否在服务端进程内启动本地 Agent |
| `RUSTCDC_METRICS_TOKEN` | 未设置 | 可选；设置后拉取 `/metrics` 需携带 `Authorization: Bearer <token>` |
| `RUSTCDC_WAL_DIR` | `./wal` | 本地断点 WAL 存储目录 |
| `RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS` | 未设置（默认拦截系统敏感目录） | 可选；逗号分隔的允许本地 File/SFTP 私钥访问的根路径白名单 |

---

## 监控与接口对接

- **Prometheus 指标**：`GET /metrics`，提供平台任务统计、各执行节点 CPU / 内存 / 槽位使用率，以及实时任务吞吐（`rustcdc_task_rps` / `rustcdc_task_bps`）、延迟、背压和 Worker 内存指标。
- **Grafana 仪表盘**：直接导入 [deploy/grafana/rustcdc-dashboard.json](./deploy/grafana/rustcdc-dashboard.json)，或通过接口 `GET /api/v1/grafana-dashboard.json` 下载。
- **OpenAPI 3.1**：服务端自带 `GET /api/v1/openapi.json`，方便与外部调度系统或内部平台对接。

---

## 项目目录结构

```text
rustcdc/
├── Cargo.toml                              # 22-Crate Rust Workspace
├── crates/
│   ├── rustcdc-protocol/                   # 任务配置、JSONPath、断点 WAL 与服务端/Agent 通信协议定义
│   ├── rustcdc-schema/                     # 跨库类型映射、自动建表 DDL 与在线 DDL 翻译
│   ├── rustcdc-connector-api/              # 统一 Catalog / Batch / Streaming / AtomicSwap 连接器接口
│   ├── rustcdc-connector-mysql/            # MySQL / MariaDB / TiDB / OceanBase (Binlog/GTID + 无锁快照 + 批写)
│   ├── rustcdc-connector-postgres/         # PostgreSQL / KingbaseES (pgoutput WAL + 水印 + 事务级原子换表)
│   ├── rustcdc-connector-sqlserver/        # Microsoft SQL Server (纯 Rust TDS + CDC + MERGE + 主键分片)
│   ├── rustcdc-connector-rustsql/          # RustSQL (纯 Rust 原生协议 + CDC + 集群感知)
│   ├── rustcdc-connector-doris/            # Apache Doris / StarRocks (Stream Load + 2PC + Group Commit)
│   ├── rustcdc-connector-clickhouse/       # ClickHouse (HTTP JSONEachRow/GZIP + EXCHANGE TABLES)
│   ├── rustcdc-connector-hdfs/             # Apache HDFS / Hive (WebHDFS/HttpFS + HA + Parquet/CSV/JSONL)
│   ├── rustcdc-connector-snowflake/        # Snowflake (SQL REST API v2 + 异步轮询 + MERGE INTO)
│   ├── rustcdc-connector-elasticsearch/    # Elasticsearch / OpenSearch (共享 PIT 切片 + Bulk)
│   ├── rustcdc-connector-kafka/            # Apache Kafka / Redpanda / CKafka (原生协议 + SASL + Codec)
│   ├── rustcdc-connector-mongodb/          # MongoDB (Change Streams operationTime/ResumeToken + Bulk)
│   ├── rustcdc-connector-objectstore/      # S3 / COS / MinIO (SigV4 + Snappy Parquet / JSONL / CSV)
│   ├── rustcdc-connector-file/             # 本地文件 / FTP / FTPS / SFTP (纯 Rust 读写 + 安全路径校验)
│   ├── rustcdc-connector-redis/            # Redis (Hash / String / Set + Key 模板 + TTL)
│   ├── rustcdc-connector-stream/           # Stream 压测造数与黑洞连接器
│   ├── rustcdc-engine/                     # 实时/离线同步核心管道、字段转换、限流与跨库对账
│   ├── rustcdc-agent/                      # 分布式守护进程与独立子进程 Worker 管理
│   ├── rustcdc-server/                     # Axum 服务端、三方言数据库迁移、权限认证、调度与告警
│   └── rustcdc-cli/                        # 统一命令行入口（server / agent / migrate / validate / rotate-master-key）
├── web/                                    # React 19 + TypeScript + Ant Design 5 + ECharts 6 前端控制台
├── deploy/                                 # Dockerfile、docker-compose.yml、systemd 与 Grafana 面板
└── docs/                                   # 设计文档与开发路线图
```

---

## 本地开发与测试

```bash
# 1. 前端类型检查与构建（编译服务端时会通过 rust-embed 打入 web/dist）
cd web && npm ci && npm run build && cd ..

# 2. 全工作区静态检查（Clippy 零警告门禁）
cargo clippy --workspace --all-targets -- -D warnings

# 3. 运行全工作区 Rust 单元测试（库与 CLI 二进制）
cargo test --workspace --lib
cargo test --workspace --bins

# 4. 运行服务端完整 API 集成测试（涵盖登录权限、OIDC、ACL、数据源、任务、Agent 协议与指标接口）
cargo test -p rustcdc-server --test api_integration
```

---

## 更多文档

立项阶段的规划与架构设计文档见 **[docs/README.md](./docs/README.md)**（注：`docs/` 反映早期立项规划，最新支持引擎清单、运行方式与接口能力请以本 README 及当前源码为准）：

- [01 - 产品功能设计](./docs/01-product-design.md)
- [02 - 系统架构设计](./docs/02-system-architecture.md)
- [03 - 引擎迁移与重构说明](./docs/03-migration-and-refactoring.md)
- [04 - 开发里程碑与路线图](./docs/04-roadmap-and-milestones.md)

---

## 参与贡献

欢迎提 Issue 或 Pull Request，一起完善更多数据源连接器（如 Oracle、Apache Iceberg / Paimon）、真实集群测试和控制台体验。

## 开源协议

本项目采用 **[Apache License 2.0](./LICENSE)** 开源。
