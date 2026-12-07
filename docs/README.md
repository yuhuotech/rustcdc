# RustCDC 规划与设计文档中心

> **RustCDC** —— 新一代 Rust 原生、高性能、低资源占用、用户友好的异构数据集成与实时同步（CDC）平台。

本目录沉淀 RustCDC 独立立项阶段的完整产品规划、技术架构设计、存量 `ddp-xsync` 引擎迁移改造方案及分阶段交付路线图，供立项评审与研发落地使用。

## 文档导航

| 序号 | 文档 | 核心内容 |
| :---: | :--- | :--- |
| 01 | [产品全景规划与功能规格（PRD）](./01-product-design.md) | 产品定位与差异化护城河、全功能 10 大能力域规划（IAM/RBAC、数据源与前置体检、实时 CDC、离线同步与调度、数据校验与修复、可观测与告警审计、OpenAPI/CLI）、现有 `ddp-xsync` 继承与补齐矩阵、权限角色设计 |
| 02 | [系统技术架构与核心设计](./02-system-architecture.md) | 架构选型与论证（全 Rust 控制面 + 守护进程 + 内嵌 React SPA）、总体分层与通信拓扑、Cargo Workspace 与代码目录规划、安全体系（认证/凭据信封加密/HMAC/Fencing 防脑裂）、核心数据库 ER 与表设计、API 契约与部署形态 |
| 03 | [`ddp-xsync` 资产迁移与改造方案](./03-migration-and-refactoring.md) | `/data/xiangjia/xjdw-ddp/` 存量 7.57 万行 Rust 引擎 + 1.31 万行控制面 + 1.55 万行前端资产盘点、精准的去 DDP/WeData 化重命名与解耦清单、Python 控制面迁至 Rust 的策略、引擎核心短板升级设计（PG `pgoutput`、通用全量+增量交接、全连接器元数据发现、定时对账） |
| 04 | [实施路线图、验收标准与待审核决策](./04-roadmap-and-milestones.md) | 4 阶段（MVP → 独立完整版 → 企业增强版 → 生态扩展版）里程碑拆分、每阶段自动化与实机验收硬指标、风险应对、以及**需审核拍板的关键决策清单** |

## 一页看懂 RustCDC 核心设计

- **极致性能与资源效率**：数据面与控制面 100% Rust 原生，无 JVM GC 抖动与高内存底噪；单机 All-in-One 空载内存 `< 60 MB`，单 Worker 进程隔离且空载 RSS 约 `15 MB`，资源开销比传统 Java 系 CDC 平台降低 1~2 个数量级。
- **开箱即用与企业级 HA 兼得**：支持「单二进制 + 内置 SQLite + 内嵌 Web 控制台」零外部依赖一键启动，也支持「控制面多实例高可用（PostgreSQL/MySQL）+ 跨机房/跨 VPC 纯出站分布式 Agent 集群」支撑生产级规模。
- **异构全链路同步底座**：首批自带 8 大纯 Rust 连接器（MySQL、PostgreSQL、Apache Doris、Elasticsearch、Kafka、MongoDB、COS/S3 对象存储、Redis），一套平台同时覆盖实时 CDC、离线批量同步、流式数据清洗、在线 DDL 演进与数据对账。
- **独立闭环的企业治理能力**：内置多工作空间/项目隔离、用户与细粒度 RBAC 权限、凭据信封加密、前置环境一键体检、多渠道独立告警中心、运行日志与不可篡改审计日志。
