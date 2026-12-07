# 03. `ddp-xsync` 资产迁移与深度改造方案

> **资产来源**：`/data/xiangjia/xjdw-ddp/`（基线 tag `v0.33.9`，提交 `2c6c9eaa`）

## 1. 存量资产盘点与迁移策略总览

经过源码级审查，原项目与数据同步直接相关的三部分代码资产质量高、边界清晰，迁移策略如下：

| 资产模块 | 原路径 | 代码规模 | 复用度 | 迁移策略 |
| :--- | :--- | :---: | :---: | :--- |
| **Rust 同步引擎与守护进程** | `/data/xiangjia/xjdw-ddp/ddp-xsync/` | ~75,675 行 Rust（13 crates） | **95%+ 直接复用** | 完整迁入 `crates/rustcdc-*`，做统一重命名、去 DDP/WeData 耦合、协议对齐与核心短板升级 |
| **控制面后端** | `/data/xiangjia/xjdw-ddp/ddp-api/app/{models,schemas,routers,services}/xsync*` | ~13,093 行 Python | **业务逻辑 100% 参考，代码用 Rust 重写** | 迁入 `crates/rustcdc-server`（Axum + SQLx），复用全部状态机/调度/漂移/安全校验语义，补齐 IAM/RBAC/数据源/独立告警 |
| **Web 前端管理台** | `/data/xiangjia/xjdw-ddp/ddp-console/{app,components}/xsync*` & `lib/xsync-api.ts` | ~15,538 行 TSX/TS | **交互逻辑与配置结构 100% 参考，UI 使用 Ant Design 重建** | 迁入 `web/`（Vite + React 19 + Ant Design），基于 Ant Design 企业级组件体系重写管理台并内嵌到 `rustcdc` 单二进制 |

---

## 2. Rust 引擎精确迁入与「去 DDP / 去 WeData 化」清单

原 `ddp-xsync` 本身已做到与 `xjdw-ddp` 高度松耦合，迁入时仅需执行以下明确、机械且可 100% 单元测试回归验证的改造：

### 2.1 Crate 与二进制命名体系映射

| 原名称 | RustCDC 新名称 | 说明 |
| :--- | :--- | :--- |
| `xsync-protocol` | `rustcdc-protocol` | 共享 DTO、配置模型、Checkpoint、HMAC 签名 |
| `xsync-schema` | `rustcdc-schema` | Canonical 2N 映射、建表器、DDL 翻译器 |
| `xsync-connector-api` | `rustcdc-connector-api` | 统一连接器 Trait 与注册表 |
| `xsync-connector-{mysql,doris,postgres,elasticsearch,kafka,mongodb,objectstore,redis}` | `rustcdc-connector-{...}` | 8 大纯 Rust 连接器，保持零系统级 C 动态库依赖约束 |
| `xsync-engine` | `rustcdc-engine` | 实时/离线/通用 Pipeline、ETL 转换、对账、控制面客户端 |
| `xsync-daemon` | `rustcdc-agent` + `rustcdc-cli` | 将原守护进程拆出库 crate `rustcdc-agent`（供 All-in-One 内嵌调用与独立 Agent 共用），统一入口由 `rustcdc-cli` 提供 |
| 二进制 `ddp-xsync` | `rustcdc`（含 `server`/`agent`/`worker`/`check`/`maintenance`） | 同时保留可选轻量二进制 `rustcdc-agent` |

### 2.2 符号、配置与通信协议去耦合清单

| 改造项 | 原 `ddp-xsync` 实现 | RustCDC 目标实现 | 兼容性说明 |
| :--- | :--- | :--- | :--- |
| **环境变量前缀** | `DDP_XSYNC_API_URL`、`DDP_XSYNC_NODE_KEY`、`DDP_XSYNC_NODE_SECRET`、`DDP_XSYNC_MAX_SLOTS`、`DDP_XSYNC_WAL_DIR`、`DDP_XSYNC_HEARTBEAT_SECS`、`DDP_XSYNC_WORKER_THREADS` | `RUSTCDC_API_URL`、`RUSTCDC_NODE_KEY`、`RUSTCDC_NODE_SECRET`、`RUSTCDC_MAX_SLOTS`、`RUSTCDC_WAL_DIR`、`RUSTCDC_HEARTBEAT_SECS`、`RUSTCDC_WORKER_THREADS` | 默认 WAL 路径改为 `/var/lib/rustcdc/wal` |
| **HTTP 鉴权 Header** | `X-XSync-Node-Key` / `X-XSync-Timestamp` / `X-XSync-Nonce` / `X-XSync-Signature` | `X-RustCDC-Node-Key` / `X-RustCDC-Timestamp` / `X-RustCDC-Nonce` / `X-RustCDC-Signature` | 控制面与 Agent 共享 `rustcdc-protocol` 常量定义 |
| **Agent 上报 URL 路径** | `/api/v1/xsync/agent/*` | `/api/v1/agent/*` | 独立系统精简路径 |
| **系统元数据默认列名** | `processing_time_wedata_di` | `_rustcdc_ingest_time`（`__op_type__` 等统一规范为 `_rustcdc_op` / `_rustcdc_event_time` / `_rustcdc_src_db` / `_rustcdc_src_table` / `_rustcdc_src_ds_id`） | 保留 `processing_time_column` 可自定义配置，支持从 WeData 平滑迁移存量表 |
| **Kafka Client ID** | `CLIENT_ID = "ddp-xsync"` | `CLIENT_ID = "rustcdc"` | — |
| **内部常量与测试样例** | `WEDATA_UTF8MB4_MULTIPLIER`、测试中 `xjdw_ddp`/`ods_ddp`、`DDP_TEST_*` | `DORIS_UTF8MB4_LENGTH_MULTIPLIER`、测试用 `demo_src`/`demo_ods`、`RUSTCDC_TEST_*` | 保留基于生产 11,564 列实测验证的精确映射逻辑 |
| **Systemd 模板** | `deploy/systemd/ddp-xsync.service` | `deploy/systemd/rustcdc-server.service` & `rustcdc-agent.service` | 补充安全沙箱配置（`DynamicUser` / `LimitNOFILE`） |

---

## 3. 原 DDP 平台耦合逻辑的剥离与替代设计

原 `ddp-api` 中 `xsync` 模块依赖了 6 处 `xjdw-ddp` 平台能力，迁入独立系统 RustCDC 后全部替换为原生能力或通用扩展机制：

| 原 DDP 耦合点 | 原实现方式 | RustCDC 独立替代方案 |
| :--- | :--- | :--- |
| **用户与菜单权限** | 复用 DDP `User` 表与 `require_xsync_access/manage` 菜单码 | 新建完整 **IAM + Workspace + 细粒度 RBAC** 体系 |
| **数据源表** | 外键关联 `xjdw_data_source`，`schema_inspector.py` 仅支持 MySQL/Doris/ES | 独立 `data_sources` 表（含项目归属与加密存储）；控制面**直调 Rust `CatalogClient`** 支持全部 8 种引擎元数据发现 |
| **告警系统** | 写入 DDP `xjdw_alert_rule` / `AlertEvent` / `AlertIncident`；节点 CPU 状态依赖 DDP Redis | 新建独立 `alerting/` 模块（支持飞书/钉钉/企微/Webhook/Slack/Email），节点 CPU 持续窗口与冷却直接基于内存/DB 持久化状态（无需强制 Redis） |
| **离线调度与 DAG 融合** | 嵌入 `ddp-api` 的 `scheduler.py` 并与 DDP `Task`/`executor.py` DAG 耦合 | `rustcdc-server` 内置 Leader 选主调度器；对外提供 **OpenAPI + Webhook 完成通知**，供任意外部调度器（DolphinScheduler/Airflow 等）集成 |
| **数据新鲜度与血缘扫描** | 回调 `xjdw_table_refresh` 与 `lineage_scanner.py` | 剥离 DDP 专有表回调，抽象为通用的 **Task Event Webhook（`run.succeeded` / `table.ddl_applied` / `reconcile.diff`）**，便于对接外部元数据/血缘系统 |
| **表前缀与 Alembic 迁移** | `xjdw_xsync_*` 表 + 7 个增量 Alembic 脚本 | 全新初始化干净的 SQLx Schema 迁移基线，保留所有原生产加固索引（如复合索引、租约索引、防全表扫描自依赖索引） |

---

## 4. `ddp-xsync` 现有引擎短板升级方案（承接 `05-production-readiness-recheck` 遗留项）

通过深度审查原项目的生产复核文档与最新 `v0.33.9` 代码，我们把原引擎中已经明确识别的 4 项架构短板纳入 RustCDC 的升级计划，确保真正达到“全功能、生产级 CDC 产品”水准：

### 4.1 升级 1：控制面直连 Rust `CatalogClient`，补齐 8 大数据源自动发现
- **现状痛点**：原 `schema_inspector.py` 仅支持 MySQL / Doris / ES 的库表列发现，对 PostgreSQL、MongoDB、COS、Redis 返回空列表。
- **改造方案**：由于 `rustcdc-server` 本身是 Rust，直接引用 `rustcdc-engine::build_default_registry()` 与 `rustcdc-schema`，所有 8 种连接器的 `list_namespaces` / `list_resources` / `introspect_schema` / `ping` / 建表 DDL 预览一套代码两端复用，彻底消除语言壁垒。

### 4.2 升级 2：PostgreSQL 原生 `pgoutput` 逻辑复制槽 CDC（P2 核心）
- **现状痛点**：当前 `xsync-connector-postgres` 实时同步基于 `(watermark_col, tie_col)` 复合游标轮询，无法捕获物理 `DELETE`，且强依赖业务表存在单调更新时间戳列。
- **改造方案**：
  - 在 `rustcdc-connector-postgres` 中基于纯 Rust（复用 `tokio-postgres` / `rustls` 复制协议模式 `replication=database`）实现 PostgreSQL Logical Replication 流式消费；
  - 解析 `pgoutput` 二进制协议消息（`Relation`、`Insert`、`Update`、`Delete`、`Truncate`、`Begin`/`Commit`），以 `LSN` 作为精确 `SourceOffset` 持久化并发送 `StandbyStatusUpdate` 推进复制槽防 WAL 堆积；
  - 保留既有水位轮询模式作为无 `REPLICATION` 权限时的可选降级模式。

### 4.3 升级 3：通用实时连接器「初始全量快照 + 增量无缝交接」框架（P2 核心）
- **现状痛点**：当前仅 MySQL 实时引擎实现了无锁 Watermark 全量快照 + 增量交接；PostgreSQL、MongoDB 等走 `generic_pipeline` 的连接器直接进入增量消费，不支持一键“先全量同步存量数据，再无缝切入实时流”。
- **改造方案**：
  - 扩展 `StreamingSource` Trait 增加可选的 `SnapshotCapable` 协作契约：
    - **PostgreSQL**：`CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT` → 用导出快照并发读取全量分片 → 完成后无缝从槽起始 LSN 消费 `pgoutput` 流；
    - **MongoDB**：先打开 Change Stream 记录起始 `ResumeToken`（或 `operationTime`）→ 并发分片扫描集合全量文档 → 完成后从该 `ResumeToken` 开始回放并转为实时流；
  - `generic_pipeline` 统一托管阶段状态（`snapshotting` → `streaming`）与表级进度上报。

### 4.4 升级 4：定时自动对账与通用连接器对账扩展（P2~P3）
- **现状痛点**：原系统已有 `ReconcileConfig.schedule_cron` 配置字段与手动对账执行能力，但定时触发尚未接入调度循环，且对账逻辑主要覆盖 MySQL / Doris。
- **改造方案**：
  - 在 `rustcdc-server` 的 Leader 调度循环中接入实时任务 `reconcile.schedule_cron` 扫描，自动下发 `Reconcile` 指令；
  - 扩展 `rustcdc-engine::reconcile` 消费 `CatalogClient::count_rows()` 及分引擎 Checksum 能力，逐步覆盖 PostgreSQL、Elasticsearch、MongoDB 的自动化对账；
  - P3 增加基于差异主键的定向回源订正（Repair）指令。

---

## 5. 前端 UI 重建与交互承接策略（Ant Design）

原 `ddp-console` 中的 1.55 万行 xsync 代码沉淀了完整的产品交互流程、表单校验逻辑与配置结构，迁入 `web/` 时采用 **React 19 + Vite + TypeScript + Ant Design** 统一构建：

1. **承接并升级的核心同步页面**（Ant Design Pro 风格企业级交互）：
   - 实时同步多步向导（`Steps` + 树形选表 + 映射预览与一键建表 + DDL/容错/对账策略 + 高级参数）；
   - 离线同步可视化编辑器（左右分栏源/目标配置 + SVG 连线字段映射 + 调度与通道配置）；
   - 实时运维抽屉（表级进度/动态加表/单表恢复/实时日志/对账报告）与离线运维抽屉（补数/重跑/日志）；
   - 集成资源组与节点管理页面（节点部署脚本、排水、密钥轮换、连通性测试）。
2. **独立系统全新建设的页面**：
   - 登录页与首次部署初始化向导（创建超级管理员 & 默认项目）；
   - 顶部工作空间切换器 + 侧边栏全新信息架构（概览 / 数据源 / 实时同步 / 离线同步 / 运行监控 / 数据对账 / 告警中心 / 集群节点 / 审计日志 / 系统与权限管理）；
   - 异构数据源管理与可视化 Schema Explorer 页面；
   - 独立告警中心页面（渠道管理 / 规则配置 / 告警事件列表）；
   - IAM 权限管理页面（用户 / 角色 / 项目成员 / API Token）。
3. **API 层与静态内嵌**：
   - 编写 `web/src/api/` 客户端，对接 RustCDC 的 `/api/v1/projects/{pid}/*` 路由与 JWT 自动无感刷新拦截器；
   - Vite 构建产物（`web/dist`）直接内嵌到 `rustcdc` 二进制，无需线上运行 Node.js。
