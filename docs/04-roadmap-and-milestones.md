# 04. 分阶段实施路线图、验收标准与决策基线

## 1. 分阶段演进路线图

遵循「**先交付功能完备的独立 1.0 平台 → 深化专业 CDC 引擎能力 → 强化企业级治理 → 扩展连接器与生态**」的节奏，分 4 个清晰里程碑交付：

```mermaid
flowchart LR
    P1["Phase 1: 独立平台 1.0 - 引擎迁入、Rust 控制面三库兼容、IAM/数据源/实时/离线/集群/独立告警与 Ant Design 控制台"]
    P2["Phase 2: CDC 能力深化 - PG pgoutput、通用快照交接、前置体检、定时对账与实时监控趋势"]
    P3["Phase 3: 企业级治理 - SSO/ACL、差异一键修复、版本 Diff、Prometheus 与 HA 压测"]
    P4["Phase 4: 连接器与生态 - ClickHouse/SQLServer/Oracle/湖表与 Rhai/WASM 加工"]

    P1 --> P2 --> P3 --> P4
```

---

### Phase 1：独立平台 1.0 全功能闭环（核心迁移 + 独立底座 + 独立告警 + Ant Design 控制台）

**目标**：彻底脱离 `xjdw-ddp`，以 **Apache-2.0** 协议交付可单二进制（All-in-One）或分布式独立部署运行的完整 RustCDC 1.0 平台，核心同步能力不低于现有 `ddp-xsync v0.33.9`，并完整内置独立 IAM/RBAC、三元数据库兼容与多渠道告警中心。

| 工作包 | 核心交付内容 |
| :--- | :--- |
| **1.1 引擎迁移与去耦合** | 将 `ddp-xsync` 13 个 crate 迁入并重构为 `rustcdc-*` Workspace（Apache-2.0）；完成环境变量、Header、路由、系统列名、测试样例去 DDP/WeData 化；保持全部 78+ Rust 单元测试与 release 编译 100% 通过。 |
| **1.2 控制面三库底座与 IAM（`rustcdc-server`）** | 搭建 Axum + SQLx **三库（SQLite + PostgreSQL + MySQL 8.0）**框架与迁移脚本；实现用户登录（Argon2id + JWT/Refresh）、工作空间/项目、RBAC 权限中间件、API Token、操作审计日志与 AES-256-GCM 凭据加密。 |
| **1.3 数据源与统一 Catalog** | 8 大异构数据源 CRUD + 凭据脱敏 + 直连与节点侧测通；控制面直调 Rust `CatalogClient` 实现全引擎库/表/列自动发现与自动建表 DDL 预览。 |
| **1.4 核心编排与 Agent 协议** | 完整实现 `/api/v1/agent/*`（HMAC 鉴权、心跳、维护模式、指令队列、Bootstrap、断点全字段持久化、状态/DDL/脏数据/对账/日志上报）、Leader 选主调度器（离线 Cron/自依赖/重试/补数）、节点故障自动漂移、All-in-One 内嵌 Agent 模式。 |
| **1.5 独立告警中心** | 告警渠道管理（飞书、钉钉、企业微信、Webhook、Slack、Email + 测试发送）、12 项实时 + 4 项离线 + 节点健康告警规则评估引擎、冷却/聚合/恢复通知状态机、告警事件查询与静默管理。 |
| **1.6 独立前端控制台（`web/`）** | 搭建 Vite + React 19 + **Ant Design** 框架；构建登录/初始化向导、全局概览、数据源管理与 Schema Explorer、实时同步向导与运维台、离线可视化编辑器与 SVG 字段映射、集群与资源组、独立告警中心、运行日志与审计日志、IAM 权限管理；支持静态资源内嵌到 `rustcdc` 单二进制。 |

**Phase 1 硬验收标准**：
- `cargo test --workspace` 全绿，零编译警告，保持零系统级 C 动态库依赖；
- `web/` `npm run typecheck && npm run build` 零报错，且 `rustcdc server --embedded-agent` 单二进制启动后浏览器可直接访问完整 Ant Design 控制台；
- 端到端实测闭环：初始化超管与项目 → 用户/角色/RBAC 权限隔离验证 → 数据源创建/加密存储/Catalog 探测 → 实时/离线任务生命周期、Agent 心跳/指令/断点/状态/日志上报、故障漂移、离线调度与补数 → 独立告警规则触发、通道发送与恢复通知 → 审计日志落盘全部验证通过。

---

### Phase 2：CDC 核心深度强化与可观测增强

**目标**：补齐专业 CDC 产品的核心引擎差异化能力与生产运维体验。

| 工作包 | 核心交付内容 |
| :--- | :--- |
| **2.1 CDC 前置环境一键体检** | MySQL / PostgreSQL / Doris / MongoDB 等数据源建任务前一键检查复制配置、权限、无主键风险、自回环风险，并提供可执行修复 SQL 指引。 |
| **2.2 PostgreSQL 原生 `pgoutput` CDC** | 纯 Rust 实现 PG 逻辑复制槽消费（支持 Insert/Update/Delete/Truncate 与 LSN 精确续传 + 心跳推进防 WAL 堆积），同时保留水位轮询降级选项。 |
| **2.3 通用快照 + 增量无缝交接** | 为 `generic_pipeline` 引入统一的「初始并发全量快照 → 增量流无缝切换」状态机，优先落地 PostgreSQL（导出快照 + 逻辑复制槽）与 MongoDB（Change Streams + 全量分片）。 |
| **2.4 定时对账与全连接器对账** | 调度器接入 `reconcile.schedule_cron` 自动定期巡检；扩展对账引擎支持 PostgreSQL / ES / MongoDB 行数与校验和比对；差异接入独立告警中心。 |
| **2.5 实时监控趋势与 SSE 日志流** | 内置 `metric_samples` 时序采样与任务/节点历史吞吐、延迟、内存趋势图表；运行日志支持 SSE 实时流式推送与自动保留期清理。 |

---

### Phase 3：企业级治理、数据修复与高可用生产化

| 工作包 | 核心交付内容 |
| :--- | :--- |
| **3.1 企业 SSO 与细粒度 ACL** | 接入标准 OIDC / OAuth2 / LDAP 单点登录；支持数据源级/任务级细粒度访问授权策略；主密钥在线轮换工具。 |
| **3.2 数据差异一键修复（Repair）** | 基于对账发现的差异主键列表，支持在控制面发起定向回源订正（Upsert/Delete），全过程可审计、可限速、可中断。 |
| **3.3 协作与配置治理增强** | 任务版本可视化 JSON Diff 对比；任务/数据源配置跨环境 JSON/YAML 导出导入；OpenAPI 3.1 文档与外部调度回调 Webhook。 |
| **3.4 企业可观测与生产交付** | 控制面原生导出 Prometheus `/metrics` + 配套 Grafana Dashboard 模板；完善官方 Docker 镜像、多节点 HA `docker-compose.yml`、systemd 与 Helm Chart；完成生产同版本混沌压测。 |

---

### Phase 4：连接器矩阵与流式加工生态扩展

| 工作包 | 核心交付内容 |
| :--- | :--- |
| **4.1 新连接器扩展** | 按需新增 ClickHouse、SQL Server（CDC/CT）、Oracle、OceanBase、Apache Iceberg / Paimon 数据湖连接器。 |
| **4.2 可编程轻量加工** | 集成安全沙箱脚本引擎（Rhai 或 WASM），支持自定义单行转换、复杂拆分与动态目标路由。 |
| **4.3 高级网络适配** | 数据源原生支持 SSH 跳板机隧道与自定义客户端 mTLS 证书管理。 |

---

## 2. 主要技术风险与应对措施

| 风险项 | 影响 | 应对策略 |
| :--- | :--- | :--- |
| **1. Python 控制面转 Rust 的状态机语义遗漏** | 故障漂移、离线自依赖、草稿/发布隔离等边界条件复杂 | 参照原 `ddp-api/tests/xsync` 核心回归场景，在 `rustcdc-server` 编写完整 Rust 集成测试覆盖全部 P0/P1 状态机边界。 |
| **2. 三元数据库（SQLite / PG / MySQL 8.0）SQL 方言差异** | 占位符（`?` vs `$1`）、自增主键、锁语法、JSON/布尔类型存在方言差异 | 统一封装轻量三库 `MetaDb` 适配层（SQLx `Any` 或显式三后端分发 + 独立三套 SQL 迁移文件 `migrations/{sqlite,postgres,mysql}`），保证每条查询在三库下均有类型安全与语义一致的实现。 |
| **3. MySQL 以外连接器真机边界问题** | PG `pgoutput`、MongoDB ReplicaSet、真实 CKafka/Doris 存在协议与权限细节差异 | 配套 Docker Compose 真实容器集成环境逐步完成真机双跑复验。 |
| **4. 全量控制台工作量平衡** | 页面模块多，需保持高内聚与一致体验 | 使用 Ant Design 标准 Layout / ProTable 风格组件与统一状态封装，保持代码清晰可维护。 |

---

## 3. 已确认的架构与产品决策基线（2026-12-07）

以下 5 项核心决策已审核通过，作为正式落地依据：

1. **控制面技术栈**：全 Rust 原生控制面（Axum + SQLx），与现有 Rust 同步引擎共享协议与 8 大连接器。
2. **前端架构与 UI 框架**：React 19 + Vite SPA 内嵌进 Rust 二进制，采用 **Ant Design** 作为统一 UI 组件库。
3. **元数据库支持**：Phase 1 原生同时兼容 **SQLite + PostgreSQL + MySQL 8.0**。
4. **开源协议**：全项目采用 **Apache-2.0** 许可。
5. **Phase 1 范围**：包含独立告警中心（飞书/钉钉/企微/Webhook/Slack/Email）在内的全量独立平台功能一并完成。
