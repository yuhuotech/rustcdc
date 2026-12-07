# 02. RustCDC 系统技术架构与核心设计

## 1. 核心架构选型与论证

### 1.1 控制面技术栈选型：全 Rust 原生（主推） vs 保留 Python FastAPI

| 评估维度 | **方案 A（唯一主推）：全 Rust 原生控制面（Axum + SQLx）** | 方案 B（备选）：迁出原 Python FastAPI 控制面 |
| :--- | :--- | :--- |
| **与产品定位一致性** | **100% 契合**「Rust 原生、高性能、低资源占用」定位，整套平台单一语言栈 | 控制面依赖 Python 运行时，架构割裂，对外难以称 Rust 原生平台 |
| **协议与模型一致性** | 控制面与 Agent **直接共享 `rustcdc-protocol` crate**，编译期强类型校验，彻底根除双语言字段漂移导致的 P0 丢字段缺陷 | 需在 Rust Serde 与 Python Pydantic 间手工双写同步，历史上已多次发生断点字段丢失 |
| **元数据探测与建表复用** | 控制面 **直接复用 `rustcdc-connector-*` 的 `CatalogClient` 与 `rustcdc-schema`**，8 大数据源天然全量支持库/表/列探测与精准 DDL 预览 | 需在 Python 侧再维护 8 套数据库驱动和一套建表翻译器（原系统对 PG/Mongo/COS/Redis 探测为空） |
| **部署形态与资源占用** | **单二进制（内嵌静态前端 + 可选 SQLite + 可选内嵌 Agent）**，空载内存 `< 60MB`，零外部环境依赖 | 需部署 Python + uv/venv + FastAPI + 独立 Scheduler + Node/Nginx，常驻内存数百 MB |
| **短期迁移工作量** | 需将原 1.3 万行 Python 控制面按模块重写为 Rust（复用现有协议与连接器后实际代码量约 8~10k 行） | 短期搬运快，但仍需重写用户/RBAC/数据源/告警/调度全套独立底座 |

**结论**：采用 **方案 A（全 Rust 原生控制面 + 现有 Rust 引擎/守护进程统一 Workspace + React/Vite 静态内嵌控制台）**。

### 1.2 Web 管理端技术栈选型

- **主推技术栈**：**React 19 + TypeScript + Vite + React Router + Ant Design (antd) + ECharts**。
- **选型理由**：
  1. **企业级数据平台一致性体验**：Ant Design 提供开箱即用的复杂表格、多步向导、树形穿梭框、抽屉运维台、表单校验与主题体系，契合数据集成与运维控制台场景，交互逻辑完整借鉴原 `ddp-console` 的 xsync 工作流；
  2. **彻底告别 Node.js 线上运行依赖**：Vite 构建出的静态资源可直接通过 `rust-embed` 打入 `rustcdc-server` 二进制（同时也支持通过外置目录或 Nginx 独立托管），用户下载一个二进制即可打开完整现代化 Web 管理台。

### 1.3 元数据库选型（Metadata Store）

- **开发与开源协议**：**Apache-2.0**。
- **元数据库三引擎原生兼容（Phase 1 全支持）**：通过 **SQLx** 统一抽象 `repo` 层，同步维护 `migrations/{sqlite,postgres,mysql}` 迁移脚本：
  - **开箱即用模式（默认）**：内置 **SQLite 3（WAL + busy_timeout）**，零依赖单机启动，适合开发、测试、中小规模与边缘同步场景。
  - **生产高可用模式**：原生同时支持 **PostgreSQL 14+** 与 **MySQL 8.0+**，支持控制面多实例水平扩展，基于数据库分布式锁（PostgreSQL Advisory Lock / MySQL `GET_LOCK`）实现调度器与故障漂移巡检的自动选主（Leader Election），**无需强制引入 Redis / ZooKeeper / etcd**。

### 1.4 数据面进程模型（继承 `ddp-xsync` 最佳实践）

继续坚持经过生产验证的 **Manager 单主守护进程 + 每任务独立 Worker 子进程（内部 Tokio 多线程）** 架构：
- **OS 级故障隔离**：单任务 OOM/Panic 绝不拖垮同节点其他同步任务；
- **精准资源观测与强终止**：直接按 PID 采集 RSS/CPU，停止任务时 `SIGTERM` 优雅刷盘退出，超时 `SIGKILL` 彻底回收句柄与连接；
- **单二进制派生**：`rustcdc agent` 通过派生自身 `rustcdc worker` 启动子进程，复用只读代码页，空载 RSS 仅 ~15MB。

---

## 2. 总体系统架构与通信拓扑

```mermaid
flowchart TB
    subgraph Client["用户端与外部生态"]
        Browser["Web 管理台 (React 19 + Vite SPA)"]
        CLI["rustcdc CLI / OpenAPI 调用方"]
        Prom["Prometheus / Grafana"]
    end

    subgraph ControlPlane["RustCDC 控制面集群 (rustcdc-server, Axum)"]
        WEB["静态 Web UI 托管 / REST API / SSE 日志流"]
        IAM["认证与 RBAC 中间件 (JWT / PAT / Audit)"]
        META["数据源管理 & 统一 Catalog (直调 Rust 连接器)"]
        ORCH["编排核心 (调度器 / 故障漂移巡检 / 指令分发 / Leader 选主)"]
        ALERT["独立告警引擎 (规则评估 / 冷却聚合 / 飞书钉钉企微邮件 Webhook)"]
        METRICS["/metrics Exporter"]
        DB[("元数据库: SQLite 轻量 / PostgreSQL 或 MySQL 生产 HA")]
    end

    subgraph DataPlaneA["执行节点 A (rustcdc agent)"]
        M1["Manager 守护进程 - 心跳/指令拉取/进程看护/指标汇总"]
        W1["Worker PID 101 - 实时任务 (Tokio)"]
        W2["Worker PID 102 - 离线任务 (Tokio)"]
        WAL1[("本地原子 Checkpoint WAL")]
    end

    subgraph DataPlaneB["执行节点 B (内网隔离区 / 跨 VPC)"]
        M2["Manager 守护进程"]
        W3["Worker PID 205 - 实时任务 (Tokio)"]
        WAL2[("本地原子 Checkpoint WAL")]
    end

    subgraph Targets["异构源 / 目标数据系统"]
        S1[("MySQL / PostgreSQL / MongoDB")]
        S2[("Doris / Elasticsearch / Kafka / S3 / Redis")]
    end

    Browser -->|"HTTPS + JWT"| WEB
    CLI -->|"HTTPS + API Token"| WEB
    Prom -->|"Pull /metrics"| METRICS
    WEB --- IAM
    IAM --- META
    IAM --- ORCH
    ORCH --- ALERT
    META --- DB
    ORCH --- DB
    ALERT --- DB

    M1 -->|"纯出站 HTTPS + HMAC-SHA256"| WEB
    M2 -->|"纯出站 HTTPS + HMAC-SHA256"| WEB
    M1 -->|"匿名 stdin 管道传密文并清零"| W1
    M1 --> W2
    W1 --- WAL1
    M2 --> W3
    W3 --- WAL2
    W1 <--> S1
    W1 <--> S2
    W2 <--> S1
    W2 <--> S2
    W3 <--> S1
    W3 <--> S2
```

---

## 3. Monorepo 目录与 Crate 划分规划

整个项目采用清晰的 **Cargo Workspace + `web/` 前端目录** 单仓组织，前后端与执行引擎统一版本发布：

```text
rustcdc/
├── Cargo.toml                           # Workspace 根定义（100% 纯 Rust + rustls 约束）
├── Cargo.lock
├── docs/                                # 架构与产品规划文档
├── deploy/                              # Docker / docker-compose / systemd / Helm 部署模板
├── crates/
│   ├── rustcdc-protocol/                # 共享协议 DTO、任务配置模型、Checkpoint、HMAC 签名算法
│   ├── rustcdc-schema/                  # Canonical 2N 类型映射、自动建表器、sqlparser DDL 翻译器
│   ├── rustcdc-connector-api/           # CatalogClient / BatchSource / StreamingSource / BatchSink Trait
│   ├── rustcdc-connector-mysql/         # MySQL Binlog CDC (GTID/Pos) + 无锁快照 + Batch Upsert
│   ├── rustcdc-connector-postgres/      # PostgreSQL 分片/Upsert + 水位游标 + pgoutput 逻辑复制槽(P2)
│   ├── rustcdc-connector-doris/         # Doris 切割读 + HTTP Stream Load (2PC/DeleteSign/Gzip)
│   ├── rustcdc-connector-elasticsearch/ # ES PIT + search_after + Sliced 并发 + Bulk NDJSON
│   ├── rustcdc-connector-kafka/         # 纯 Rust Kafka 协议 (SASL/TLS/Snappy/Gzip/Debezium/Canal)
│   ├── rustcdc-connector-mongodb/       # MongoDB ReplicaSet Change Streams + BSON 转换 + 快照交接(P2)
│   ├── rustcdc-connector-objectstore/   # S3 / COS / MinIO SigV4 + CSV / JSONL / Parquet
│   ├── rustcdc-connector-redis/         # Redis RESP 高速在线回流 Sink (String/Hash/Set)
│   ├── rustcdc-engine/                  # 实时引擎、离线引擎、通用 Pipeline、ETL 转换、对账引擎、控制面客户端
│   ├── rustcdc-agent/                   # Manager 守护进程、Worker 启动器、本地 WAL、进程看护与指标采集
│   ├── rustcdc-server/                  # 控制面后端 (Axum):
│   │   ├── migrations/                  # SQLx 跨库迁移脚本 (sqlite/ & postgres/ & mysql/)
│   │   └── src/
│   │       ├── api/                     # auth / users / projects / datasources / tasks / runs / nodes / alerts / agent
│   │       ├── domain/                  # RBAC 权限评估、安全校验、引擎能力矩阵
│   │       ├── crypto/                  # Argon2id 密码哈希、JWT、AES-256-GCM 凭据信封加密
│   │       ├── orchestrator/            # Leader 选主、离线 Cron 调度器、节点失联漂移、指令队列、定时对账
│   │       ├── alerting/                # 告警评估引擎、冷却/聚合/恢复状态机、多渠道发送器
│   │       ├── telemetry/               # Prometheus Exporter、轻量时序采样与日志清理器
│   │       └── repo/                    # 元数据库访问层
│   └── rustcdc-cli/                     # 统一二进制入口 `rustcdc` (server / agent / worker / check / maintenance / migrate)
└── web/                                 # React 19 + Vite + TypeScript + Ant Design 管理台
    ├── src/
    │   ├── api/                         # OpenAPI 客户端封装
    │   ├── pages/                       # 登录、概览、数据源、实时/离线同步、对账、集群、告警、日志、IAM 设置
    │   └── components/                  # 复用改造的同步向导、SVG 字段映射画布、运维抽屉等
    └── package.json
```

> **二进制交付策略**：
> - `rustcdc`（全功能单二进制，内嵌 Web 静态资源，支持 `server` / `agent` / `worker` / `check` / `maintenance` 全部子命令）；
> - `rustcdc-agent`（可选独立轻量二进制，不含 Web UI 与控制面，专供只需安装执行节点的业务服务器使用，体积更小）。

---

## 4. 全链路安全与高可用防脑裂设计

### 4.1 四层安全防护体系

1. **用户与接口鉴权层**
   - 密码存储：Argon2id（抗 GPU/ASIC 破解）+ 随机盐。
   - 会话令牌：Access Token（短期，如 30 分钟，HMAC/Ed25519 JWT）+ Refresh Token（DB 持久化可随时吊销，支持单点踢出/改密全端失效）。
   - API Token：前缀化令牌（如 `rcdc_pat_...`），库中仅存 SHA-256 摘要，创建时仅明文展示一次。
   - RBAC 中间件：所有接口强制经过 `Auth → ProjectMembership → PermissionCheck` 三段校验；所有写操作自动落盘审计日志。

2. **敏感凭据保护层（零明文泄露）**
   - 元数据库中数据源密码、节点 Secret、告警通道密钥（Webhook Secret / SMTP 密码）全部采用 **AES-256-GCM 认证加密**（主密钥通过环境变量 `RUSTCDC_MASTER_KEY` 或密钥文件注入，支持带 `key_version` 的平滑密钥轮换）。
   - 凭据在 Rust 内存中包裹 `Zeroizing<String>` / `ZeroizeOnDrop`，所有 `Debug` 与日志输出统一强制脱敏（覆盖嵌套数组及 `scheme://user:pass@host` URI 格式）。
   - Manager 启动 Worker 时，**仅通过一次性匿名 `stdin` 管道**下发连接凭据并在读取后立即关闭，绝不写入磁盘配置文件、环境变量或命令行参数。

3. **Agent 双向鉴权与零入站通信**
   - 执行节点仅向控制面发起出站 HTTPS 请求，无需开放任何入站监听端口。
   - 每次请求附带：`X-RustCDC-Node-Key`、`X-RustCDC-Timestamp`（±60s 防过期）、`X-RustCDC-Nonce`（服务端防重放缓存）、`X-RustCDC-Signature`（`HMAC-SHA256(secret, method + "\n" + path_with_query + "\n" + timestamp + "\n" + nonce + "\n" + sha256(body))`）。

4. **防脑裂与数据安全护栏**
   - **Fencing Token 机制**：任务每次启动、恢复、故障漂移时控制面原子递增 `fencing_token` 并授予节点租约（默认 TTL 75s）；所有状态、断点与日志上报校验 `fencing_token`，旧进程收到 `409 Conflict` 立即自停。
   - **单调时钟自熔断（Self-Fencing）**：Worker 内部采用单调时钟跟踪距上次续租的时间，超出 `lease_ttl - 5s` 主动停止拉取与写入；在途 MySQL/Doris 写入严格收敛超时至剩余租约内，超时主动执行 `KILL QUERY` 中断数据库在途事务。
   - **物理同实例自保护**：同步前探测源/目标真实集群指纹（MySQL `@@server_uuid`、Doris `SHOW FRONTENDS`、PG `system_identifier`、ES `cluster_uuid`），彻底阻断同物理实例误清空源表或实时自回环。

### 4.2 控制面高可用（HA）与选主设计

```mermaid
sequenceDiagram
    participant S1 as rustcdc-server #1 (Leader)
    participant S2 as rustcdc-server #2 (Standby)
    participant DB as PostgreSQL / MySQL
    participant Agent as rustcdc-agent

    S1->>DB: 竞争分布式租约/锁 (leader_lease)
    DB-->>S1: 获取成功 (成为 Leader)
    S2->>DB: 尝试获取锁失败 (以 Standby 处理 API 请求)
    Note over S1: 仅 Leader 执行离线调度、故障漂移巡检、定时对账、告警评估与日志清理
    Agent->>S2: 心跳/状态上报 (任意控制面实例均可无状态处理)
    S2->>DB: 原子更新节点/断点/状态
    Note over S1: 若 Server #1 宕机，租约过期后 Server #2 秒级接管 Leader 职责
```

---

## 5. 核心元数据库模型规划

所有表采用简洁清晰的独立命名空间，分 5 大领域，共约 25 张核心表：

### 5.1 身份、项目与权限域（IAM）
| 表名 | 说明 | 核心字段 |
| :--- | :--- | :--- |
| `users` | 系统用户 | `id`, `username`(唯一), `email`, `display_name`, `password_hash`, `status`(active/locked/disabled), `is_super_admin`, `failed_login_count`, `locked_until`, `last_login_at` |
| `roles` | 角色定义（预置+自定义） | `id`, `code`(唯一), `name`, `scope`(system/project), `permissions_json`, `is_builtin` |
| `user_system_roles` | 用户系统级角色绑定 | `user_id`, `role_id` |
| `projects` | 工作空间/项目 | `id`, `code`(唯一), `name`, `description`, `status`, `created_by` |
| `project_members` | 项目成员与角色 | `id`, `project_id`, `user_id`, `role_id` |
| `refresh_tokens` | 登录刷新会话 | `id`, `user_id`, `token_hash`, `user_agent`, `ip`, `expires_at`, `revoked_at` |
| `api_tokens` | OpenAPI 个人/服务令牌 | `id`, `user_id`, `project_id`, `name`, `token_prefix`, `token_hash`, `scopes_json`, `expires_at`, `last_used_at` |

### 5.2 数据源与集群资源域
| 表名 | 说明 | 核心字段 |
| :--- | :--- | :--- |
| `data_sources` | 异构数据源定义 | `id`, `project_id`, `name`, `engine_type`, `env_tag`(dev/staging/prod), `protocol`, `host`, `port`, `http_port`, `database_name`, `username`, `password_encrypted`, `verify_ssl`, `extra_config_encrypted`, `status`, `connection_status`, `last_tested_at`, `created_by` |
| `resource_groups` | 集成资源组 | `id`, `project_id`(NULL=全局共享), `name`, `group_type`(realtime/offline/mixed), `max_concurrency`, `status` |
| `agent_nodes` | 守护进程节点注册表 | `id`, `resource_group_id`, `name`, `node_key`(唯一), `node_secret_encrypted`, `host_ip`, `hostname`, `version`, `status`(online/offline/draining/restarting), `max_slots`, `used_slots`, `cpu_usage`, `mem_usage_mb`, `mem_total_mb`, `last_heartbeat_at`, `maintenance_until`, `boot_id` |
| `agent_commands` | 控制指令异步队列 | `id`, `node_id`, `task_id`, `run_id`, `command_type`, `payload_json`, `status`, `dispatched_at`, `delivery_attempts`, `result_json`, `message` |

### 5.3 同步任务与执行状态域
| 表名 | 说明 | 核心字段 |
| :--- | :--- | :--- |
| `sync_tasks` | 实时+离线统一任务主表 | `id`, `task_uid`, `project_id`, `name`, `sync_mode`(realtime/offline), `task_type`(whole_db/single_table/sharding), `config_mode`, `source_engine`, `target_engine`, `source_ds_id`, `target_ds_id`, `resource_group_id`, `status`, `is_submitted`, `current_version`, `published_version`, `published_config_json`, `config_json`, `schedule_json`, `lock_user_id`, `lock_expires_at`, `fencing_token`, `assigned_node_id`, `lease_expires_at`, `next_run_at`, `last_error`, `owner_ids_json` |
| `sync_task_versions` | 任务版本历史快照 | `id`, `task_id`, `version`, `source_ds_id`, `target_ds_id`, `config_json`, `schedule_json`, `commit_message`, `is_submitted`, `created_by` |
| `sync_checkpoints` | 实时任务中心 Checkpoint | `id`, `task_id`(唯一), `fencing_token`, `phase`, `binlog_file`, `binlog_pos`, `gtid_set`, `checkpoint_json`(含 `source_offset` / `shards` / `pending_2pc` / 表结构缓存) |
| `sync_runs` | 离线运行实例 & 实时运行批次 | `id`, `task_id`, `node_id`, `run_type`, `biz_date`, `scheduled_for`, `task_version`, `config_snapshot_json`, `fencing_token`, `worker_pid`, `status`, `retry_count`, `next_retry_at`, `rows_read`, `rows_written`, `bytes_written`, `dirty_rows`, `business_lag_ms`, `transport_lag_ms`, `backpressure_pct`, `rss_mb`, `telemetry_json`, `error_summary`, `started_at`, `finished_at` |
| `sync_table_statuses` | 实时任务表级进度状态 | `id`, `task_id`, `source_db`, `source_table`, `target_db`, `target_table`, `stage`, `snapshot_total_rows`, `snapshot_done_rows`, `snapshot_total_bytes`, `snapshot_done_bytes`, `snapshot_eta_secs`, `inc_rows`, `last_event_at`, `last_error` |
| `sync_batch_create_jobs` | 离线批量建任务记录 | `id`, `project_id`, `name`, `source_ds_id`, `target_ds_id`, `total_count`, `success_count`, `failed_count`, `status`, `details_json`, `created_by` |

### 5.4 数据质量、日志、指标与审计域
| 表名 | 说明 | 核心字段 |
| :--- | :--- | :--- |
| `sync_ddl_logs` | DDL 变更与拦截审计 | `id`, `task_id`, `source_db`, `source_table`, `ddl_type`, `source_ddl`, `target_ddl`, `policy_applied`, `status`, `error_message`, `created_at` |
| `sync_dirty_records` | 脏数据与写入异常明细 | `id`, `task_id`, `run_id`, `source_db`, `source_table`, `reason`, `raw_sample_json`, `external_error_url`, `created_at` |
| `sync_reconcile_jobs` | 数据对账作业与差异明细 | `id`, `task_id`, `run_id`, `trigger_type`, `mode`, `status`, `total_tables`, `matched_tables`, `diff_tables`, `details_json`, `started_at`, `finished_at` |
| `sync_run_logs` | Worker 运行日志 | `id`, `task_id`, `run_id`, `level`, `message`, `fields_json`, `logged_at` |
| `metric_samples` | 轻量级时序监控采样表（用于内置趋势图，定期降采样/清理） | `id`, `scope_type`(task/node), `scope_id`, `ts`, `rps`, `bps`, `business_lag_ms`, `transport_lag_ms`, `backpressure_pct`, `cpu_pct`, `rss_mb` |
| `audit_logs` | 全平台安全操作审计日志 | `id`, `project_id`, `actor_id`, `actor_name`, `actor_ip`, `action`, `resource_type`, `resource_id`, `detail_json`, `created_at` |

### 5.5 独立告警域
| 表名 | 说明 | 核心字段 |
| :--- | :--- | :--- |
| `alert_channels` | 告警通知渠道 | `id`, `project_id`, `name`, `channel_type`(webhook/feishu/dingtalk/wecom/slack/email), `config_encrypted`, `enabled` |
| `alert_rules` | 告警规则配置 | `id`, `project_id`, `name`, `scope`(realtime/offline/node), `enabled`, `metrics_config_json`, `channel_ids_json`, `cooldown_secs`, `notify_on_recovery` |
| `alert_incidents` | 告警事件与恢复状态机 | `id`, `rule_id`, `group_key`, `project_id`, `task_id`, `node_id`, `event_type`, `severity`, `status`(firing/resolved/silenced), `title`, `message`, `payload_json`, `fired_at`, `resolved_at`, `last_notified_at` |

---

## 6. 核心 API 接口体系规划

所有管理端接口统一挂在 `/api/v1/*`，Agent 内部通信接口独立挂在 `/api/v1/agent/*`（强制 HMAC 签名鉴权，与用户 JWT 物理隔离）：

| 模块前缀 | 关键接口 |
| :--- | :--- |
| `/api/v1/auth/*` | `POST /login`、`POST /refresh`、`POST /logout`、`GET /me`、`PUT /me/password` |
| `/api/v1/users/*` & `/roles/*` & `/projects/*` | 用户/角色/项目/成员/API Token CRUD 与权限配置 |
| `/api/v1/projects/{pid}/data-sources/*` | 数据源 CRUD、直连测试、节点侧测通、库/表/列 Catalog 探测、**CDC 环境前置体检** |
| `/api/v1/projects/{pid}/tasks/*` | 实时/离线任务 CRUD、复制、提交发布、锁定/解锁、版本列表与回滚、批量建离线任务、导入/导出 |
| `/api/v1/projects/{pid}/tasks/{id}/*` | 启动/暂停/恢复/停止/重启、动态加表、单表恢复/重做快照、重置断点、手动执行、历史补数、触发对账、映射预览与批量建表 |
| `/api/v1/projects/{pid}/runs/*` | 运行实例列表、详情、日志检索/SSE 实时流、终止运行、重试 |
| `/api/v1/projects/{pid}/alerts/*` | 通知渠道 CRUD + 测试发送、告警规则 CRUD、告警事件查询/静默/确认 |
| `/api/v1/resource-groups/*` & `/nodes/*` | 资源组 CRUD、节点注册/编辑/排水/密钥轮换/删除/一键部署脚本生成、异步指令状态查询 |
| `/api/v1/overview` & `/audit-logs` & `/engines` | 全局看板指标、时序趋势数据、平台审计日志、连接器能力矩阵与高级参数字典 |
| `/api/v1/agent/*`（HMAC 鉴权） | `GET /ping`、`POST /heartbeat`、`POST /maintenance`、`POST /commands/{id}/ack`、`GET /tasks/{id}/bootstrap`、`GET /data-sources/{id}`、`POST /checkpoint`、`POST /status`、`POST /ddl-audit`、`POST /dirty-records`、`POST /reconcile-report`、`POST /logs` |
| `/metrics` | Prometheus 标准指标导出端点 |

---

## 7. 部署形态规划

1. **模式一：单机极速启动（All-in-One）**
   ```bash
   rustcdc server --db sqlite:///var/lib/rustcdc/meta.db --embedded-agent --listen 0.0.0.0:8080
   ```
   - 单个二进制包含控制面 + 内嵌 Web Console + SQLite 元数据库 + 本地执行节点；
   - 启动后访问 `http://localhost:8080` 按初始化向导创建超管账号即可使用，全程 `< 10 秒`。

2. **模式二：Docker Compose 一键体验/中小生产部署**
   - `docker-compose.yml` 编排 `rustcdc-server` + `postgres` + 可选多副本 `rustcdc-agent`，支持数据卷持久化 WAL 与元数据。

3. **模式三：企业级分布式高可用部署**
   - 2+ 台无状态 `rustcdc-server` 挂在四层/七层负载均衡（Nginx/ALB）后，共享高可用 PostgreSQL/MySQL；
   - 按网络区域/业务隔离部署多组 `rustcdc-agent`（systemd 守护或 Kubernetes DaemonSet/Deployment），纯出站连接控制面域名，支持滚动升级与节点失联自动漂移。
