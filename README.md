# RustCDC

> 新一代 Rust 原生、高性能、低资源占用、用户友好的异构数据集成与实时同步（CDC）平台（Apache-2.0）。

## 核心特性

- **100% Rust 原生全栈**：控制面（Axum + SQLx）与数据同步引擎、分布式守护进程统一 Cargo Workspace，共享强类型协议与连接器底座，空载内存占用 `< 60 MB`。
- **8 大纯 Rust 异构连接器**：MySQL / MariaDB / TiDB、PostgreSQL、Apache Doris / StarRocks、Elasticsearch / OpenSearch、Kafka / Redpanda / CKafka、MongoDB、S3 / 腾讯云 COS / MinIO（CSV/JSONL/Parquet）、Redis。
- **OS 级进程故障隔离**：守护进程（Manager）+ 每任务独立 Worker 子进程（内嵌 Tokio 多线程），凭据通过一次性匿名 `stdin` 管道传入并 `zeroize` 清零内存，零明文落盘。
- **企业级实时 CDC & 离线批同步**：无锁 Watermark 全量快照 + Binlog/GTID 增量流、运行中在线动态加表、在线 DDL 翻译与 `gh-ost` 兼容、Doris 2PC Exactly-Once、离线分片并发/限流/Cron 调度/历史补数/原子换表、数据对账。
- **完整独立平台能力**：内置多工作空间（Project）、用户与三级 RBAC 权限、OpenAPI Token、AES-256-GCM 凭据信封加密、CDC 环境一键体检、统一元数据浏览器、独立多渠道告警中心（飞书/钉钉/企业微信/Slack/Webhook/Email）、Prometheus `/metrics` 导出与操作审计日志。
- **极简与高可用部署兼得**：支持 **SQLite / PostgreSQL / MySQL 8.0** 三元数据库；支持内嵌 Ant Design Web 控制台的单二进制 All-in-One 启动，也支持多控制面 Leader 选主 + 跨网纯出站分布式 Agent 集群。

## 快速启动

### 1. 构建前端并编译单二进制

```bash
cd web && npm install && npm run build && cd ..
cargo build --release -p rustcdc-cli
```

### 2. 单机 All-in-One 一键体验（内置 SQLite + 内嵌 Agent + 内嵌 Ant Design 控制台）

```bash
./target/release/rustcdc server \
  --listen 0.0.0.0:8080 \
  --db sqlite://./rustcdc.db \
  --embedded-agent
```

浏览器打开 `http://127.0.0.1:8080`，按首次初始化向导创建超级管理员即可使用。

### 3. 生产分布式部署（PostgreSQL / MySQL 8.0 + 独立 Agent 节点）

```bash
# 控制面（支持 PostgreSQL 或 MySQL 8.0 元数据库，多实例自动 Leader 选主）
RUSTCDC_MASTER_KEY="your-strong-random-32byte-master-key" \
./target/release/rustcdc server \
  --listen 0.0.0.0:8080 \
  --db "postgres://rustcdc:pass@10.0.0.5:5432/rustcdc" \
  --public-url "https://cdc.example.com"

# 执行节点（纯出站 HTTPS + HMAC-SHA256，无需开放入站端口）
RUSTCDC_API_URL="https://cdc.example.com" \
RUSTCDC_NODE_KEY="<from-console>" \
RUSTCDC_NODE_SECRET="<from-console>" \
./target/release/rustcdc agent
```

## 文档导航

完整产品规划、架构设计、迁移方案与路线图详见 [docs/README.md](./docs/README.md)。

## 开源协议

本项目基于 [Apache License 2.0](./LICENSE) 开源。
