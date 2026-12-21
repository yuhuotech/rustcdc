import type { Locale } from "../lib/i18n";
import type {
  ConnectorCapability,
  ConnectorCategory,
} from "../lib/connectors";

export interface NavItem {
  href: string;
  label: string;
}

export interface PipelineSourcePreset {
  id: string;
  label: string;
  shortLabel: string;
  protocol: string;
  positionTag: string;
  sampleEvent: string;
  opsPerSec: string;
}

export interface PipelineSinkPreset {
  id: string;
  label: string;
  shortLabel: string;
  mode: string;
  guarantee: string;
  latencyMs: string;
}

export interface ComparisonRow {
  dimension: string;
  legacy: string;
  rustcdc: string;
}

export interface ArchitectureLayer {
  id: "control" | "tunnel" | "execution";
  badge: string;
  title: string;
  subtitle: string;
  summary: string;
  bullets: string[];
  metrics: Array<{ label: string; value: string }>;
}

export interface FeatureBentoCard {
  id: string;
  eyebrow: string;
  title: string;
  description: string;
  highlights: string[];
  span: "wide" | "normal";
  accent: "rust" | "cyan" | "emerald" | "amber";
}

export interface QuickStartTab {
  id: string;
  label: string;
  badge: string;
  description: string;
  code: string;
}

export interface ReleaseTarget {
  os: string;
  arch: string;
  target: string;
  archive: "tar.gz" | "zip";
}

export const RELEASE_TARGETS: ReleaseTarget[] = [
  {
    os: "Linux",
    arch: "x86_64 (glibc)",
    target: "x86_64-unknown-linux-gnu",
    archive: "tar.gz",
  },
  {
    os: "Linux",
    arch: "ARM64 (glibc)",
    target: "aarch64-unknown-linux-gnu",
    archive: "tar.gz",
  },
  {
    os: "macOS",
    arch: "Apple Silicon (ARM64)",
    target: "aarch64-apple-darwin",
    archive: "tar.gz",
  },
  {
    os: "macOS",
    arch: "Intel (x86_64)",
    target: "x86_64-apple-darwin",
    archive: "tar.gz",
  },
  {
    os: "Windows",
    arch: "x86_64 (MSVC)",
    target: "x86_64-pc-windows-msvc",
    archive: "zip",
  },
];

export interface SiteContent {
  brandTagline: string;
  nav: NavItem[];
  navCta: string;
  githubLabel: string;
  releaseBadgeFallback: string;
  themeLabels: {
    auto: string;
    light: string;
    dark: string;
    ariaLabel: string;
  };
  langAriaLabel: string;
  hero: {
    eyebrowTag: string;
    eyebrowSuffix: string;
    headlineLine1: string;
    headlineLine2: string;
    description: string;
    primaryCta: string;
    secondaryCta: string;
    copyPrompt: string;
    copiedLabel: string;
    metrics: Array<{ value: string; label: string; sub: string }>;
  };
  pipeline: {
    title: string;
    statusLive: string;
    sourceLabel: string;
    coreLabel: string;
    coreSub: string;
    sinkLabel: string;
    telemetryLabel: string;
    workerRamLabel: string;
    latencyLabel: string;
    coreGuards: string[];
    sources: PipelineSourcePreset[];
    sinks: PipelineSinkPreset[];
  };
  compare: {
    eyebrow: string;
    title: string;
    subtitle: string;
    legacyTitle: string;
    legacyBadge: string;
    rustcdcTitle: string;
    rustcdcBadge: string;
    ramBarTitle: string;
    ramLegacyLabel: string;
    ramRustcdcLabel: string;
    ramSavingTag: string;
    workerBarTitle: string;
    workerLegacyLabel: string;
    workerRustcdcLabel: string;
    headers: {
      dimension: string;
      legacy: string;
      rustcdc: string;
    };
    rows: ComparisonRow[];
  };
  engines: {
    eyebrow: string;
    title: string;
    subtitle: string;
    searchPlaceholder: string;
    resetFilters: string;
    emptyState: string;
    showingCount: (shown: number, total: number) => string;
    categories: Record<ConnectorCategory, string>;
    capabilities: Record<ConnectorCapability, string>;
    legend: {
      offline: string;
      realtime: string;
      autoCreate: string;
      atomicSwap: string;
      reconcile: string;
      src: string;
      dst: string;
    };
  };
  architecture: {
    eyebrow: string;
    title: string;
    subtitle: string;
    inspectorLabel: string;
    selectHint: string;
    layers: ArchitectureLayer[];
  };
  features: {
    eyebrow: string;
    title: string;
    subtitle: string;
    cards: FeatureBentoCard[];
  };
  quickstart: {
    eyebrow: string;
    title: string;
    subtitle: string;
    copyButton: string;
    copiedButton: string;
    releasesTitle: string;
    releasesSubtitle: string;
    viewAllReleases: string;
    verifyChecksumHint: string;
    tabs: QuickStartTab[];
  };
  cta: {
    eyebrow: string;
    title: string;
    subtitle: string;
    primary: string;
    secondary: string;
  };
  footer: {
    description: string;
    columns: Array<{
      title: string;
      links: Array<{ label: string; href: string; external?: boolean }>;
    }>;
    licenseNote: string;
    copyright: string;
  };
}

const GITHUB_URL = "https://github.com/yuhuotech/rustcdc";

export const SITE_CONTENT: Record<Locale, SiteContent> = {
  zh: {
    brandTagline: "纯 Rust 实时数据集成与 CDC 平台",
    nav: [
      { href: "#compare", label: "性能对比" },
      { href: "#engines", label: "17 款引擎" },
      { href: "#architecture", label: "系统架构" },
      { href: "#features", label: "核心能力" },
      { href: "#quickstart", label: "快速开始" },
    ],
    navCta: "快速部署",
    githubLabel: "GitHub",
    releaseBadgeFallback: "Latest",
    themeLabels: {
      auto: "自动",
      light: "浅色",
      dark: "深色",
      ariaLabel: "切换外观主题",
    },
    langAriaLabel: "切换中英文语言",
    hero: {
      eyebrowTag: "100% Pure Rust",
      eyebrowSuffix: "零 JVM · 单二进制 · Apache-2.0 开源",
      headlineLine1: "单二进制驱动的",
      headlineLine2: "实时异构数据同步平台",
      description:
        "从服务端、调度内核、分布式 Agent 到 17 种数据引擎连接器全部纯 Rust 锻造。不依赖 JVM、ZooKeeper 或 Kafka，空载内存低于 60 MB，开箱自带完整 Web 管理控制台。",
      primaryCta: "60 秒快速启动",
      secondaryCta: "查看 GitHub 源码",
      copyPrompt: "复制启动命令",
      copiedLabel: "已复制",
      metrics: [
        { value: "< 60 MB", label: "服务端空载内存", sub: "无 JVM 堆与 GC 停顿" },
        { value: "~15 MB", label: "单任务独立进程", sub: "OS 级故障隔离不串扰" },
        { value: "17", label: "纯 Rust 数据引擎", sub: "无 JDBC / C 动态库依赖" },
        { value: "1 Binary", label: "单文件交付运行", sub: "内置控制台与 SQLite" },
      ],
    },
    pipeline: {
      title: "实时 CDC 引擎交互沙盒",
      statusLive: "流式同步运行中",
      sourceLabel: "选择源端引擎",
      coreLabel: "RustCDC 纯 Rust 内核",
      coreSub: "独立 OS 子进程 Worker · Tokio 异步管线",
      sinkLabel: "选择目标引擎",
      telemetryLabel: "实时事件流遥测",
      workerRamLabel: "Worker RSS",
      latencyLabel: "端到端延迟",
      coreGuards: [
        "stdin zeroize 传密",
        "SHA-256 断点 WAL",
        "Fencing Token 防脑裂",
        "在线 DDL 翻译",
      ],
      sources: [
        {
          id: "mysql",
          label: "MySQL / TiDB",
          shortLabel: "MySQL",
          protocol: "Binlog ROW / GTID",
          positionTag: "GTID 8f2c:1-492018",
          sampleEvent: "UPDATE prod.orders SET status='PAID' WHERE id=984210",
          opsPerSec: "148,200 rows/s",
        },
        {
          id: "postgres",
          label: "PostgreSQL",
          shortLabel: "PostgreSQL",
          protocol: "pgoutput 逻辑复制",
          positionTag: "LSN 0/3A94F810",
          sampleEvent: "INSERT public.ledger_entries (tx_id, amount) VALUES (...)",
          opsPerSec: "132,600 rows/s",
        },
        {
          id: "mongodb",
          label: "MongoDB",
          shortLabel: "MongoDB",
          protocol: "Change Streams",
          positionTag: "opTime 7449201841",
          sampleEvent: "REPLACE shop.carts {_id: 'c_882a', items: [...]}",
          opsPerSec: "116,900 docs/s",
        },
        {
          id: "sqlserver",
          label: "SQL Server",
          shortLabel: "SQL Server",
          protocol: "纯 Rust TDS · CDC",
          positionTag: "LSN 0x0000018B:04A2",
          sampleEvent: "MERGE dbo.inventory_stock KEY=(sku_4410)",
          opsPerSec: "104,500 rows/s",
        },
      ],
      sinks: [
        {
          id: "doris",
          label: "Apache Doris",
          shortLabel: "Doris",
          mode: "Stream Load 2PC",
          guarantee: "Exactly-Once + 原子换表",
          latencyMs: "3.8 ms",
        },
        {
          id: "clickhouse",
          label: "ClickHouse",
          shortLabel: "ClickHouse",
          mode: "JSONEachRow + GZIP",
          guarantee: "ReplacingMergeTree · EXCHANGE",
          latencyMs: "4.1 ms",
        },
        {
          id: "snowflake",
          label: "Snowflake",
          shortLabel: "Snowflake",
          mode: "SQL REST API v2",
          guarantee: "MERGE INTO 幂等 Upsert",
          latencyMs: "18.4 ms",
        },
        {
          id: "kafka",
          label: "Kafka / Redpanda",
          shortLabel: "Kafka",
          mode: "Pure-Rust Wire + Zstd",
          guarantee: "Debezium / Flat JSON 零依赖",
          latencyMs: "2.3 ms",
        },
      ],
    },
    compare: {
      eyebrow: "WHY RUSTCDC",
      title: "告别笨重的 JVM 数据链路拼装",
      subtitle:
        "相比传统的 Debezium + Kafka + Flink / SeaTunnel 多组件栈，RustCDC 以原生系统级性能、极低内存占用与内置完整控制台，让数据同步回归简洁可靠。",
      legacyTitle: "传统 Java 方案栈",
      legacyBadge: "Debezium / Flink CDC / SeaTunnel",
      rustcdcTitle: "RustCDC 单二进制架构",
      rustcdcBadge: "100% Pure Rust",
      ramBarTitle: "控制面 + 基础底座常驻内存对比",
      ramLegacyLabel: "JVM + ZooKeeper + Kafka + Flink · ~2,400+ MB",
      ramRustcdcLabel: "RustCDC Server + 内嵌控制台 · < 60 MB",
      ramSavingTag: "内存降低 97%+",
      workerBarTitle: "任务隔离与故障爆炸半径",
      workerLegacyLabel: "共享 JVM 堆 · 易受 GC 停顿与单任务 OOM 连坐",
      workerRustcdcLabel: "每任务独立 OS 子进程 (~15 MB) · 零 GC 停顿",
      headers: {
        dimension: "对比维度",
        legacy: "传统 Java 方案（Debezium / Flink / SeaTunnel）",
        rustcdc: "RustCDC 纯 Rust 平台",
      },
      rows: [
        {
          dimension: "内存与延迟",
          legacy: "JVM 堆内存占用高，存在 Stop-The-World GC 抖动",
          rustcdc: "服务端空载 < 60 MB，单任务约 15 MB，确定性低延迟无 GC",
        },
        {
          dimension: "部署复杂度",
          legacy: "需组合维护 ZooKeeper / Kafka / Flink 集群与自建前端",
          rustcdc: "单个二进制即刻启动（含 SQLite、Agent 与 Web 控制台），也支持多节点 HA",
        },
        {
          dimension: "隔离与密钥安全",
          legacy: "多任务共享进程易相互拖垮，配置凭据常落盘暴露",
          rustcdc: "独立 OS 子进程隔离；密文经一次性 stdin 管道传入后 zeroize 立即清零",
        },
        {
          dimension: "驱动与动态库",
          legacy: "依赖 JDBC 包及 librdkafka / libpq 等 C/C++ 动态库",
          rustcdc: "17 种引擎全部纯 Rust 协议实现，零 C 动态库与 JDBC 冲突",
        },
        {
          dimension: "企业级管理台",
          legacy: "偏底层同步引擎，权限、告警、血缘、对账均需二次开发",
          rustcdc: "开箱内置 RBAC/OIDC/ACL、全局血缘 DAG、6 渠道告警、对账修复与多云迁移助手",
        },
      ],
    },
    engines: {
      eyebrow: "15 CRATES · 17 ENGINES",
      title: "17 种纯 Rust 数据引擎矩阵",
      subtitle:
        "统一 Catalog / Batch / Streaming / AtomicSwap 连接器抽象与跨库类型映射，无需安装任何 JDBC 驱动或 C 动态库，即可实现异构库、仓、湖、搜索与消息队列互通。",
      searchPlaceholder: "搜索引擎、协议或特性（如 MySQL、2PC、Parquet、pgoutput）...",
      resetFilters: "重置筛选",
      emptyState: "未找到匹配条件的引擎，请尝试清空关键词或切换筛选能力。",
      showingCount: (shown, total) => `已匹配 ${shown} / ${total} 种纯 Rust 引擎`,
      categories: {
        all: "全部引擎",
        rdbms: "关系型数据库",
        olap: "OLAP 与云数仓/数据湖",
        "search-nosql": "搜索 / NoSQL / KV",
        "mq-storage": "消息队列与对象/文件存储",
      },
      capabilities: {
        all: "全部能力",
        realtime: "实时 CDC / 流写",
        autoCreate: "自动建表 DDL",
        atomicSwap: "离线原子换表",
        reconcile: "一致性对账",
      },
      legend: {
        offline: "离线",
        realtime: "实时",
        autoCreate: "自动建表",
        atomicSwap: "原子换表",
        reconcile: "数据对账",
        src: "源",
        dst: "目标",
      },
    },
    architecture: {
      eyebrow: "SYSTEM ARCHITECTURE",
      title: "三层解耦、跨 VPC 安全的分布式架构",
      subtitle:
        "单机模式下控制面与执行面合一秒启；生产集群下多管理节点自动选主，分布式 Agent 仅需出站 HTTPS 即可穿越 VPC 防火墙安全拉取任务。",
      inspectorLabel: "点击下方架构层检视工程细节",
      selectHint: "当前检视层",
      layers: [
        {
          id: "control",
          badge: "LAYER 01 · CONTROL PLANE",
          title: "管理服务端（rustcdc server · 100% Rust）",
          subtitle: "Axum + 内嵌 React 19 控制台 + 三方言元数据库（32 张表）",
          summary:
            "通过 rust-embed 将 React 19 + Ant Design 5 + ECharts 6 控制台直接打包进单二进制；原生支持 SQLite、PostgreSQL、MySQL 8.0 元数据库与多实例自动选主。",
          bullets: [
            "Axum REST API + SSE 实时任务日志 + OpenAPI 3.1 + Prometheus /metrics",
            "JWT / 项目级 PAT / OIDC SSO / RBAC / 资源级 ACL（deny > allow > role）",
            "6 位 Cron 调度、历史补数、定时对账巡检与 6 渠道告警自动恢复",
            "AES-256-GCM 密文落库，支持 rustcdc rotate-master-key 在线无损轮换主密钥",
          ],
          metrics: [
            { label: "空载内存", value: "< 60 MB" },
            { label: "元数据库", value: "SQLite / PG / MySQL" },
            { label: "内嵌控制台", value: "rust-embed 单文件" },
          ],
        },
        {
          id: "tunnel",
          badge: "LAYER 02 · ZERO-INBOUND TUNNEL",
          title: "跨 VPC 出站安全通信通道",
          subtitle: "出站 HTTP(S) + HMAC-SHA256 签名防重放",
          summary:
            "执行节点只需单向出站访问管理服务端，无需在私网或客户 VPC 暴露任何入站端口；每次心跳与任务认领均采用 HMAC-SHA256 签名与防重放校验。",
          bullets: [
            "跨云 / 跨 VPC 部署零公网入站暴露，防火墙策略极简",
            "节点代测数据源连通性，避免控制台直连隔离内网数据库",
            "支持 maintenance enter_restart / drain 优雅维护排空窗口，升级零误报",
            "单调递增 fencing_token + 心跳租约严格防止网络分区双写脑裂",
          ],
          metrics: [
            { label: "网络方向", value: "仅需出站 Outbound" },
            { label: "签名算法", value: "HMAC-SHA256" },
            { label: "防脑裂机制", value: "Fencing Token 租约" },
          ],
        },
        {
          id: "execution",
          badge: "LAYER 03 · EXECUTION PLANE",
          title: "分布式 Agent 与独立子进程 Worker",
          subtitle: "OS 进程级故障隔离 · SHA-256 WAL · 内存密文清零",
          summary:
            "Agent 负责槽位管控与心跳上报，每个同步任务在独立的操作系统子进程内运行 Tokio 异步管道；单个任务异常或上游畸形数据绝不影响同节点其他任务。",
          bullets: [
            "账号密码仅通过一次性 stdin 管道传入 Worker 并立即 zeroize 清零，绝不落盘",
            "本地断点 WAL 带 SHA-256 完整性校验，重启精准续跑不丢不重",
            "支持按行/秒或 MB/秒令牌桶限流、单表异常隔离恢复与脏数据一键重放",
            "支持 MySQL / Doris / PG / Kingbase / ClickHouse 临时表离线原子切换",
          ],
          metrics: [
            { label: "单 Worker 内存", value: "~15 MB" },
            { label: "断点校验", value: "SHA-256 本地 WAL" },
            { label: "故障隔离", value: "独立 OS 子进程" },
          ],
        },
      ],
    },
    features: {
      eyebrow: "ENTERPRISE CAPABILITIES",
      title: "不止于引擎，开箱即用的企业级同步平台",
      subtitle:
        "围绕生产环境真实痛点打磨全链路能力：从不丢数的全增量无缝衔接、可视字段转换，到跨库一致性对账修复与多云任务一键迁移。",
      cards: [
        {
          id: "cdc",
          eyebrow: "ZERO-DROP REALTIME CDC",
          title: "全量转增量零丢数 + 运行中动态加表",
          description:
            "MySQL 无锁主键分片快照（兼容倾斜主键与雪花 ID），PG/MongoDB 全量前锚定位点（LSN / operationTime）并落盘校验；支持在线 DDL、gh-ost 切表识别、多任务通道合并与多源合表元数据注入。",
          highlights: [
            "单表异常独立隔离与按表恢复",
            "同源同目标任务一键合并省连接",
            "Doris Stream Load 2PC 事务恢复",
          ],
          span: "wide",
          accent: "rust",
        },
        {
          id: "offline",
          eyebrow: "ATOMIC SWAP & SCHEDULING",
          title: "离线原子换表与定时补数调度",
          description:
            "通过 sink.atomic-swap=true 先写临时表再原子切表，失败自动清理零脏表；内置 6 位 Cron、时区、${biz_date} 日期变量、历史区间补数与 HMAC Webhook 回调。",
          highlights: [
            "支持 5 大引擎原子换表",
            "只读自定义 SQL 源 & 令牌桶限流",
            "脏数据样本留存与一键重放",
          ],
          span: "normal",
          accent: "cyan",
        },
        {
          id: "reconcile",
          eyebrow: "TRANSFORM & RECONCILE",
          title: "可视字段转换试跑 + 跨库对账修复",
          description:
            "内置 WHERE 过滤、脱敏、正则替换、嵌套 JSONPath 映射与 POST /transform/preview 实时试跑；提供行数、跨库 Checksum 与抽样行比对，差异主键一键重拉修复。",
          highlights: [
            "粘贴 JSON / Schema 自动提取字段",
            "支持合表按来源隔离列逐源核对",
            "支持按计划定时自动巡检对账",
          ],
          span: "normal",
          accent: "emerald",
        },
        {
          id: "security",
          eyebrow: "DEFENSE IN DEPTH",
          title: "多项目资源隔离与纵深安全体系",
          description:
            "多项目与资源组严格隔离，支持 Owner / Operator / Viewer 角色、OIDC 单点登录、资源级 ACL、项目级 API Token（rcdc_pat_*）与全量写操作审计日志。",
          highlights: [
            "AES-256-GCM 密文存储 + 在线主密钥轮换",
            "Worker 凭据 stdin 传入后 zeroize 清零",
            "受限根目录校验拦截系统敏感路径",
          ],
          span: "wide",
          accent: "cyan",
        },
        {
          id: "migration",
          eyebrow: "MULTI-CLOUD MIGRATION",
          title: "多云同步任务一键迁移助手",
          description:
            "内置严格只读的云端配置拉取与解析向导，直接兼容腾讯云 WeData、阿里云 DataWorks 与阿里云 DTS，批量预览转换映射并一键导入为 RustCDC 草稿任务。",
          highlights: [
            "严格只读 API，零侵入原云端任务",
            "实时 / 离线配置自动映射与差异高亮",
          ],
          span: "normal",
          accent: "amber",
        },
        {
          id: "observability",
          eyebrow: "OBSERVABILITY & OPS",
          title: "血缘拓扑、6 渠道告警与可视化安装",
          description:
            "首次启动自带 /install 图形安装向导；内置全局数据血缘 DAG、任务配置版本对比回滚、前置体检、SSE 实时日志、Prometheus + Grafana 模板及 6 种告警通知渠道。",
          highlights: [
            "飞书 / 钉钉 / 企微 / Slack / Webhook / SMTP",
            "覆盖失败、延迟、背压、内存与节点失联",
          ],
          span: "normal",
          accent: "rust",
        },
      ],
    },
    quickstart: {
      eyebrow: "QUICK START & CLI",
      title: "60 秒启动，从单机体验到多云集群",
      subtitle:
        "零配置图形安装向导、Docker Compose 一键编排、跨 VPC 分布式节点以及完备的运维与 CI 校验 CLI，全场景开箱即用。",
      copyButton: "复制命令",
      copiedButton: "已复制到剪贴板",
      releasesTitle: "多平台预编译单二进制发布包",
      releasesSubtitle:
        "每个压缩包均内置全功能 rustcdc（含内嵌 Web 控制台）与轻量独立执行节点 rustcdc-agent，附带 SHA256SUMS 校验。",
      viewAllReleases: "查看全部 GitHub Releases",
      verifyChecksumHint: "校验文件完整性：sha256sum -c SHA256SUMS.txt --ignore-missing",
      tabs: [
        {
          id: "binary",
          label: "单机零配置启动",
          badge: "推荐体验",
          description:
            "零参数启动后访问 http://127.0.0.1:6081/install，由安装向导自动生成强主密钥、初始化内置 SQLite 并创建管理员账号。",
          code: `# 1. 源码构建单二进制（或直接下载下方预编译发布包）
cd web && npm ci && npm run build && cd ..
cargo build --release --locked -p rustcdc-cli

# 2. 零参数启动（自动进入 /install 可视化初始化向导）
./target/release/rustcdc server --listen 0.0.0.0:6081

# 或显式指定元数据库与强主密钥直接启动
export RUSTCDC_MASTER_KEY="$(openssl rand -hex 24)"
./target/release/rustcdc server \\
  --listen 0.0.0.0:6081 \\
  --db "sqlite://./rustcdc.db?mode=rwc" \\
  --embedded-agent true`,
        },
        {
          id: "docker",
          label: "Docker Compose",
          badge: "PostgreSQL 16",
          description:
            "一键拉起 RustCDC 服务端（含内置 Agent 与控制台）和 PostgreSQL 16 元数据库，启动后访问 http://127.0.0.1:6081。",
          code: `# 克隆仓库并启动服务编排（生产前请修改 deploy/docker-compose.yml 密钥）
git clone https://github.com/yuhuotech/rustcdc.git
cd rustcdc/deploy
docker compose up -d --build

# 查看实时日志
docker compose logs -f rustcdc`,
        },
        {
          id: "cluster",
          label: "分布式集群部署",
          badge: "跨 VPC 高可用",
          description:
            "多管理端共享 PostgreSQL / MySQL 8.0 元数据库自动选主；远端执行节点仅需出站 HTTPS 即可安全接入。",
          code: `# 1. 启动管理服务端（多实例自动选主）
export RUSTCDC_MASTER_KEY="replace-with-strong-32byte-random-secret"
./rustcdc server \\
  --listen 0.0.0.0:6081 \\
  --db "postgres://rustcdc:strong_pass@10.0.0.5:5432/rustcdc" \\
  --public-url "https://cdc.example.com"

# 2. 在业务 VPC 内启动出站 Agent 执行节点（零入站端口暴露）
RUSTCDC_API_URL="https://cdc.example.com" \\
RUSTCDC_NODE_KEY="<from-console>" \\
RUSTCDC_NODE_SECRET="<from-console>" \\
RUSTCDC_MAX_SLOTS=24 \\
RUSTCDC_WAL_DIR="/var/lib/rustcdc/wal" \\
./rustcdc agent`,
        },
        {
          id: "cli",
          label: "运维与 CI 工具链",
          badge: "Production Ops",
          description:
            "内置数据库迁移、CI 配置校验、主密钥无损演练轮换、节点连通性体检与优雅维护排空命令。",
          code: `# 独立执行元数据库迁移（支持 sqlite:// · postgres:// · mysql://）
rustcdc migrate --db "postgres://user:pass@host:5432/rustcdc"

# CI 流水线校验导出的任务 JSON 配置
rustcdc validate ./exports/orders-mysql-to-clickhouse.json

# 在线轮换 AES-256-GCM 主密钥（先 --dry-run 演练再正式写入）
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW" --dry-run

# 节点重启升级前开启维护排空窗口，避免误报节点离线告警
rustcdc maintenance --api-url "https://cdc.example.com" \\
  --node-key "$KEY" --node-secret "$SECRET" \\
  --action enter_restart --ttl-secs 180`,
        },
      ],
    },
    cta: {
      eyebrow: "OPEN SOURCE · APACHE-2.0",
      title: "用纯 Rust 重塑你的实时数据底座",
      subtitle:
        "单二进制交付、17 种原生连接器、毫秒级低内存同步与完整 Web 控制台。立即在本地或生产集群中免费部署 RustCDC。",
      primary: "前往 GitHub 获取源码",
      secondary: "查看快速开始",
    },
    footer: {
      description:
        "基于 Rust 构建的下一代异构数据集成与实时同步（CDC）平台。高性能、低内存占用、单文件即可运行。",
      columns: [
        {
          title: "产品导航",
          links: [
            { label: "性能对比", href: "#compare" },
            { label: "17 款纯 Rust 引擎", href: "#engines" },
            { label: "系统架构", href: "#architecture" },
            { label: "核心能力", href: "#features" },
          ],
        },
        {
          title: "开发与部署",
          links: [
            { label: "60 秒快速启动", href: "#quickstart" },
            { label: "设计文档", href: `${GITHUB_URL}/tree/main/docs`, external: true },
            { label: "Grafana 监控模板", href: `${GITHUB_URL}/blob/main/deploy/grafana/rustcdc-dashboard.json`, external: true },
            { label: "Docker Compose", href: `${GITHUB_URL}/blob/main/deploy/docker-compose.yml`, external: true },
          ],
        },
        {
          title: "开源社区",
          links: [
            { label: "GitHub 仓库", href: GITHUB_URL, external: true },
            { label: "Releases 发布", href: `${GITHUB_URL}/releases`, external: true },
            { label: "提交 Issue", href: `${GITHUB_URL}/issues`, external: true },
            { label: "Apache-2.0 协议", href: `${GITHUB_URL}/blob/main/LICENSE`, external: true },
          ],
        },
      ],
      licenseNote: "基于 Apache License 2.0 开源协议发布",
      copyright: `© ${new Date().getFullYear()} RustCDC Contributors`,
    },
  },
  en: {
    brandTagline: "Pure-Rust Real-Time Data Integration & CDC",
    nav: [
      { href: "#compare", label: "Compare" },
      { href: "#engines", label: "17 Engines" },
      { href: "#architecture", label: "Architecture" },
      { href: "#features", label: "Capabilities" },
      { href: "#quickstart", label: "Quick Start" },
    ],
    navCta: "Get Started",
    githubLabel: "GitHub",
    releaseBadgeFallback: "Latest",
    themeLabels: {
      auto: "Auto",
      light: "Light",
      dark: "Dark",
      ariaLabel: "Switch color theme",
    },
    langAriaLabel: "Switch language between Chinese and English",
    hero: {
      eyebrowTag: "100% Pure Rust",
      eyebrowSuffix: "Zero JVM · Single Binary · Apache-2.0",
      headlineLine1: "Pure-Rust Real-Time",
      headlineLine2: "Data Integration & CDC",
      description:
        "Control plane, sync engine, distributed agent, and 17 native data connectors forged completely in Rust. No JVM, no ZooKeeper, no Kafka required—under 60 MB idle memory with an embedded full-featured Web Console.",
      primaryCta: "Deploy in 60s",
      secondaryCta: "Star on GitHub",
      copyPrompt: "Copy launch command",
      copiedLabel: "Copied",
      metrics: [
        { value: "< 60 MB", label: "Idle Server RAM", sub: "Zero JVM heap or GC pauses" },
        { value: "~15 MB", label: "Per-Task Worker", sub: "OS-process fault isolation" },
        { value: "17", label: "Pure-Rust Engines", sub: "Zero JDBC or C-lib deps" },
        { value: "1 Binary", label: "Single Executable", sub: "Embedded UI + SQLite ready" },
      ],
    },
    pipeline: {
      title: "Interactive Live CDC Pipeline",
      statusLive: "STREAMING LIVE",
      sourceLabel: "Select Source Engine",
      coreLabel: "RustCDC Pure-Rust Core",
      coreSub: "Isolated OS Subprocess Worker · Tokio Runtime",
      sinkLabel: "Select Target Engine",
      telemetryLabel: "Live Event Telemetry",
      workerRamLabel: "Worker RSS",
      latencyLabel: "End-to-End Lag",
      coreGuards: [
        "Zeroize stdin secrets",
        "SHA-256 Checkpoint WAL",
        "Fencing Token Lease",
        "Online DDL Sync",
      ],
      sources: [
        {
          id: "mysql",
          label: "MySQL / TiDB",
          shortLabel: "MySQL",
          protocol: "Binlog ROW / GTID",
          positionTag: "GTID 8f2c:1-492018",
          sampleEvent: "UPDATE prod.orders SET status='PAID' WHERE id=984210",
          opsPerSec: "148,200 rows/s",
        },
        {
          id: "postgres",
          label: "PostgreSQL",
          shortLabel: "PostgreSQL",
          protocol: "pgoutput Logical WAL",
          positionTag: "LSN 0/3A94F810",
          sampleEvent: "INSERT public.ledger_entries (tx_id, amount) VALUES (...)",
          opsPerSec: "132,600 rows/s",
        },
        {
          id: "mongodb",
          label: "MongoDB",
          shortLabel: "MongoDB",
          protocol: "Change Streams",
          positionTag: "opTime 7449201841",
          sampleEvent: "REPLACE shop.carts {_id: 'c_882a', items: [...]}",
          opsPerSec: "116,900 docs/s",
        },
        {
          id: "sqlserver",
          label: "SQL Server",
          shortLabel: "SQL Server",
          protocol: "Pure-Rust TDS · CDC",
          positionTag: "LSN 0x0000018B:04A2",
          sampleEvent: "MERGE dbo.inventory_stock KEY=(sku_4410)",
          opsPerSec: "104,500 rows/s",
        },
      ],
      sinks: [
        {
          id: "doris",
          label: "Apache Doris",
          shortLabel: "Doris",
          mode: "Stream Load 2PC",
          guarantee: "Exactly-Once + Atomic Swap",
          latencyMs: "3.8 ms",
        },
        {
          id: "clickhouse",
          label: "ClickHouse",
          shortLabel: "ClickHouse",
          mode: "JSONEachRow + GZIP",
          guarantee: "ReplacingMergeTree · EXCHANGE",
          latencyMs: "4.1 ms",
        },
        {
          id: "snowflake",
          label: "Snowflake",
          shortLabel: "Snowflake",
          mode: "SQL REST API v2",
          guarantee: "Idempotent MERGE INTO",
          latencyMs: "18.4 ms",
        },
        {
          id: "kafka",
          label: "Kafka / Redpanda",
          shortLabel: "Kafka",
          mode: "Pure-Rust Wire + Zstd",
          guarantee: "Debezium / Flat JSON · No C-lib",
          latencyMs: "2.3 ms",
        },
      ],
    },
    compare: {
      eyebrow: "WHY RUSTCDC",
      title: "Leave Heavyweight JVM Glue Stacks Behind",
      subtitle:
        "Replace sprawling Debezium + Kafka + Flink / SeaTunnel topologies with deterministic native Rust throughput, tiny memory footprints, and a complete built-in platform console.",
      legacyTitle: "Legacy Java Data Stack",
      legacyBadge: "Debezium / Flink CDC / SeaTunnel",
      rustcdcTitle: "RustCDC Single-Binary Platform",
      rustcdcBadge: "100% Pure Rust",
      ramBarTitle: "Baseline Control Plane & Runtime Memory Footprint",
      ramLegacyLabel: "JVM + ZooKeeper + Kafka + Flink · ~2,400+ MB",
      ramRustcdcLabel: "RustCDC Server + Embedded Console · < 60 MB",
      ramSavingTag: "97%+ Less RAM",
      workerBarTitle: "Task Isolation & Blast Radius",
      workerLegacyLabel: "Shared JVM Heap · GC Pauses & Cross-Task OOM Risk",
      workerRustcdcLabel: "Isolated OS Subprocess (~15 MB) · Zero GC Pauses",
      headers: {
        dimension: "Dimension",
        legacy: "Traditional Java Stacks (Debezium / Flink / SeaTunnel)",
        rustcdc: "RustCDC Pure-Rust Platform",
      },
      rows: [
        {
          dimension: "Memory & Latency",
          legacy: "High JVM heap consumption with stop-the-world GC spikes",
          rustcdc: "< 60 MB idle server, ~15 MB per task, deterministic zero-GC latency",
        },
        {
          dimension: "Deployment",
          legacy: "Requires orchestrating ZooKeeper, Kafka, Flink & custom web UI",
          rustcdc: "Single binary with embedded SQLite, Agent & Web Console; scales to HA cluster",
        },
        {
          dimension: "Isolation & Security",
          legacy: "Multi-tenant tasks share a JVM; one OOM brings down peers",
          rustcdc: "Dedicated OS subprocess per task; secrets piped via one-shot stdin & zeroized",
        },
        {
          dimension: "Driver Dependencies",
          legacy: "Requires JDBC jars and native C/C++ libs (librdkafka, libpq)",
          rustcdc: "All 17 engines speak native pure-Rust protocols—zero C libraries or JDBC jars",
        },
        {
          dimension: "Management Console",
          legacy: "Engine-only core; auth, alerting, lineage & reconciliation must be built separately",
          rustcdc: "Built-in RBAC/OIDC/ACL, Lineage DAG, 6 alert channels, Reconcile & Cloud Migration",
        },
      ],
    },
    engines: {
      eyebrow: "15 CRATES · 17 ENGINES",
      title: "17 Pure-Rust Data Engines Matrix",
      subtitle:
        "Unified Catalog, Batch, Streaming, and AtomicSwap abstractions with cross-engine type mapping—connect RDBMS, OLAP, Cloud DW, Lakehouse, Search, NoSQL, and MQ without a single JDBC jar.",
      searchPlaceholder: "Search engine, protocol, or feature (e.g. MySQL, 2PC, Parquet, pgoutput)...",
      resetFilters: "Reset filters",
      emptyState: "No engines match your current filters. Clear search or switch capability tags.",
      showingCount: (shown, total) => `Showing ${shown} of ${total} pure-Rust engines`,
      categories: {
        all: "All Engines",
        rdbms: "RDBMS",
        olap: "OLAP & Lakehouse",
        "search-nosql": "Search / NoSQL / KV",
        "mq-storage": "MQ & Object / File Storage",
      },
      capabilities: {
        all: "All Capabilities",
        realtime: "Realtime CDC / Stream",
        autoCreate: "Auto-Create DDL",
        atomicSwap: "Atomic Table Swap",
        reconcile: "Data Reconcile",
      },
      legend: {
        offline: "Offline",
        realtime: "Realtime",
        autoCreate: "Auto DDL",
        atomicSwap: "Atomic Swap",
        reconcile: "Reconcile",
        src: "Src",
        dst: "Dst",
      },
    },
    architecture: {
      eyebrow: "SYSTEM ARCHITECTURE",
      title: "Decoupled, Zero-Inbound Distributed Architecture",
      subtitle:
        "Run all-in-one locally in seconds, or scale into multi-instance HA control planes with outbound-only Agents safely traversing private VPC firewalls.",
      inspectorLabel: "Select any plane below to inspect engineering guarantees",
      selectHint: "Inspecting plane",
      layers: [
        {
          id: "control",
          badge: "LAYER 01 · CONTROL PLANE",
          title: "Management Server (rustcdc server · 100% Rust)",
          subtitle: "Axum + Embedded React 19 Console + 3-Dialect Metadata DB (32 Tables)",
          summary:
            "Embeds the React 19 + Ant Design 5 + ECharts 6 Console right inside the single binary via rust-embed, backed by SQLite, PostgreSQL, or MySQL 8.0 with multi-instance leader election.",
          bullets: [
            "Axum REST API, SSE live task logs, OpenAPI 3.1 & Prometheus /metrics",
            "JWT, project PATs, OIDC SSO, RBAC & resource-level ACL (deny > allow > role)",
            "6-field Cron scheduler, backfill engine, scheduled reconciliation & 6 alert channels",
            "AES-256-GCM secret encryption with online rustcdc rotate-master-key support",
          ],
          metrics: [
            { label: "Idle RAM", value: "< 60 MB" },
            { label: "Metadata DB", value: "SQLite / PG / MySQL" },
            { label: "Console Delivery", value: "rust-embed Binary" },
          ],
        },
        {
          id: "tunnel",
          badge: "LAYER 02 · ZERO-INBOUND TUNNEL",
          title: "Cross-VPC Outbound Signed Tunnel",
          subtitle: "Outbound HTTP(S) + HMAC-SHA256 Anti-Replay",
          summary:
            "Execution Agents only initiate outbound connections to the control plane—no inbound ports are ever opened in private VPCs. Every control call is authenticated via HMAC-SHA256 anti-replay signing.",
          bullets: [
            "Zero public ingress exposure across hybrid and multi-VPC networks",
            "Agent-proxied datasource connectivity tests inside isolated subnets",
            "Graceful maintenance windows (enter_restart / drain) eliminate false offline alerts",
            "Monotonic fencing_token + heartbeat leases prevent split-brain duplicate runs",
          ],
          metrics: [
            { label: "Network Flow", value: "Outbound Only" },
            { label: "Auth Protocol", value: "HMAC-SHA256" },
            { label: "Split-Brain Guard", value: "Fencing Token Lease" },
          ],
        },
        {
          id: "execution",
          badge: "LAYER 03 · EXECUTION PLANE",
          title: "Distributed Agent & Isolated OS Worker Subprocesses",
          subtitle: "Process-Level Fault Isolation · SHA-256 WAL · Zeroize Secrets",
          summary:
            "Agents govern execution slots and heartbeats while spawning each sync task in its own dedicated OS subprocess running Tokio—isolating failures and malformed records completely.",
          bullets: [
            "Credentials pass once over stdin pipe and are immediately zeroized in memory",
            "Local checkpoint WAL protected by SHA-256 checksums for exact resume",
            "Token-bucket RPS/MBps rate limiting, per-table isolation & 1-click dirty-row replay",
            "Transactional / temp-table atomic swaps across MySQL, Doris, PG, Kingbase & ClickHouse",
          ],
          metrics: [
            { label: "Per-Worker RAM", value: "~15 MB" },
            { label: "Checkpoint WAL", value: "SHA-256 Verified" },
            { label: "Fault Boundary", value: "OS Subprocess" },
          ],
        },
      ],
    },
    features: {
      eyebrow: "ENTERPRISE CAPABILITIES",
      title: "More Than an Engine — A Complete Operations Platform",
      subtitle:
        "Purpose-built for real production workflows: zero-drop snapshot-to-CDC handoff, visual transforms, cross-database reconciliation with 1-click repair, and multi-cloud migration.",
      cards: [
        {
          id: "cdc",
          eyebrow: "ZERO-DROP REALTIME CDC",
          title: "Seamless Snapshot-to-CDC & Live Table Addition",
          description:
            "Lock-free PK-sharded snapshots (handling skewed keys & Snowflake IDs), pre-snapshot LSN / operationTime anchoring for PG & MongoDB, online DDL sync, gh-ost detection, channel merge & multi-source table consolidation.",
          highlights: [
            "Per-table error isolation & recovery",
            "Merge tasks into one CDC stream to save DB slots",
            "Doris Stream Load 2PC transactional recovery",
          ],
          span: "wide",
          accent: "rust",
        },
        {
          id: "offline",
          eyebrow: "ATOMIC SWAP & SCHEDULING",
          title: "Atomic Table Swap & Cron Backfill Engine",
          description:
            "Enable sink.atomic-swap=true to load into staging tables and cut over atomically with automatic cleanup on failure. Includes 6-field Cron, ${biz_date} macros, backfill & HMAC Webhooks.",
          highlights: [
            "Atomic swap on 5 major SQL/OLAP sinks",
            "Read-only custom SQL sources & rate limiting",
            "Dirty-row sample capture & 1-click replay",
          ],
          span: "normal",
          accent: "cyan",
        },
        {
          id: "reconcile",
          eyebrow: "TRANSFORM & RECONCILE",
          title: "Visual Transform Preview & Auto-Repair",
          description:
            "Configure SQL WHERE filters, masking, regex, and nested JSONPath mappings with live POST /transform/preview dry-runs. Verify integrity via RowCount, cross-DB Checksum & SampleRowDiff with 1-click PK repair.",
          highlights: [
            "Paste JSON / Schema to extract fields instantly",
            "Per-source reconciliation for merged tables",
            "Scheduled automated integrity audits",
          ],
          span: "normal",
          accent: "emerald",
        },
        {
          id: "security",
          eyebrow: "DEFENSE IN DEPTH",
          title: "Multi-Project Governance & Hardened Security",
          description:
            "Isolate teams via projects and resource groups with Owner / Operator / Viewer roles, OIDC SSO auto-provisioning, fine-grained resource ACLs, project PATs (rcdc_pat_*), and full audit trails.",
          highlights: [
            "AES-256-GCM encryption + online master-key rotation",
            "One-shot stdin secret handoff + zeroize wipe",
            "Root-jailed file path validation against traversal",
          ],
          span: "wide",
          accent: "cyan",
        },
        {
          id: "migration",
          eyebrow: "MULTI-CLOUD MIGRATION",
          title: "Read-Only Cloud Task Migration Wizard",
          description:
            "Pull and translate existing batch & realtime sync jobs from Tencent Cloud WeData, Alibaba Cloud DataWorks, and Alibaba Cloud DTS using strictly read-only APIs—preview and import as drafts in one click.",
          highlights: [
            "Strict read-only cloud inspection, zero side effects",
            "Automated config translation & side-by-side preview",
          ],
          span: "normal",
          accent: "amber",
        },
        {
          id: "observability",
          eyebrow: "OBSERVABILITY & OPS",
          title: "Global Lineage DAG, 6 Alert Channels & Guided Setup",
          description:
            "Guided /install web wizard on first boot, global lineage DAG, config version diff & rollback, pre-flight checks, SSE logs, Prometheus + Grafana template, and 6 alert integrations.",
          highlights: [
            "Feishu / DingTalk / WeCom / Slack / Webhook / SMTP",
            "Alerts for failure, lag, backpressure, RAM & node drop",
          ],
          span: "normal",
          accent: "rust",
        },
      ],
    },
    quickstart: {
      eyebrow: "QUICK START & CLI",
      title: "Launch in 60 Seconds — Laptop to Multi-VPC Cluster",
      subtitle:
        "Zero-flag web installer, Docker Compose stack, outbound-only distributed Agents, and production-grade operational CLI utilities included in the same binary.",
      copyButton: "Copy",
      copiedButton: "Copied to clipboard",
      releasesTitle: "Prebuilt Cross-Platform Release Archives",
      releasesSubtitle:
        "Every release archive bundles the full rustcdc binary (with embedded Web Console) plus the lightweight rustcdc-agent executable and SHA256SUMS.",
      viewAllReleases: "Browse All GitHub Releases",
      verifyChecksumHint: "Verify integrity: sha256sum -c SHA256SUMS.txt --ignore-missing",
      tabs: [
        {
          id: "binary",
          label: "Single Binary",
          badge: "Recommended",
          description:
            "Start with zero flags and open http://127.0.0.1:6081/install — the guided wizard generates a strong master key, initializes SQLite, and creates your admin account.",
          code: `# 1. Build single binary from source (or grab a prebuilt archive below)
cd web && npm ci && npm run build && cd ..
cargo build --release --locked -p rustcdc-cli

# 2. Zero-flag boot (opens guided /install wizard automatically)
./target/release/rustcdc server --listen 0.0.0.0:6081

# Or boot explicitly with SQLite and a 48-char random master key
export RUSTCDC_MASTER_KEY="$(openssl rand -hex 24)"
./target/release/rustcdc server \\
  --listen 0.0.0.0:6081 \\
  --db "sqlite://./rustcdc.db?mode=rwc" \\
  --embedded-agent true`,
        },
        {
          id: "docker",
          label: "Docker Compose",
          badge: "PostgreSQL 16",
          description:
            "Spin up RustCDC Server (with embedded Agent & Web Console) alongside PostgreSQL 16, then open http://127.0.0.1:6081.",
          code: `# Clone repository and start Compose stack (update secrets in deploy/docker-compose.yml for prod)
git clone https://github.com/yuhuotech/rustcdc.git
cd rustcdc/deploy
docker compose up -d --build

# Follow live logs
docker compose logs -f rustcdc`,
        },
        {
          id: "cluster",
          label: "Distributed Cluster",
          badge: "Cross-VPC HA",
          description:
            "Run HA control-plane nodes on PostgreSQL or MySQL 8.0 with automatic leader election; attach remote Agents over outbound-only HTTPS.",
          code: `# 1. Launch HA management server
export RUSTCDC_MASTER_KEY="replace-with-strong-32byte-random-secret"
./rustcdc server \\
  --listen 0.0.0.0:6081 \\
  --db "postgres://rustcdc:strong_pass@10.0.0.5:5432/rustcdc" \\
  --public-url "https://cdc.example.com"

# 2. Launch outbound-only Agent inside your private VPC (zero inbound ports)
RUSTCDC_API_URL="https://cdc.example.com" \\
RUSTCDC_NODE_KEY="<from-console>" \\
RUSTCDC_NODE_SECRET="<from-console>" \\
RUSTCDC_MAX_SLOTS=24 \\
RUSTCDC_WAL_DIR="/var/lib/rustcdc/wal" \\
./rustcdc agent`,
        },
        {
          id: "cli",
          label: "Ops & CI CLI",
          badge: "Production Ops",
          description:
            "Built-in commands for schema migrations, CI JSON validation, zero-downtime key rotation dry-runs, agent probes, and graceful maintenance drains.",
          code: `# Run standalone metadata DB migrations (sqlite:// · postgres:// · mysql://)
rustcdc migrate --db "postgres://user:pass@host:5432/rustcdc"

# Validate exported task JSON specs in CI pipelines
rustcdc validate ./exports/orders-mysql-to-clickhouse.json

# Rotate AES-256-GCM master key safely (--dry-run verifies every stored secret first)
rustcdc rotate-master-key --db "postgres://..." --old-key "$OLD" --new-key "$NEW" --dry-run

# Enter graceful maintenance window before rolling upgrades
rustcdc maintenance --api-url "https://cdc.example.com" \\
  --node-key "$KEY" --node-secret "$SECRET" \\
  --action enter_restart --ttl-secs 180`,
        },
      ],
    },
    cta: {
      eyebrow: "OPEN SOURCE · APACHE-2.0",
      title: "Rebuild Your Real-Time Data Fabric in Pure Rust",
      subtitle:
        "Single binary, 17 pure-Rust connectors, deterministic low-memory streaming, and a complete built-in Web Console—free and open source under Apache-2.0.",
      primary: "Explore on GitHub",
      secondary: "Read Quick Start",
    },
    footer: {
      description:
        "Next-generation heterogeneous data integration and real-time CDC platform built 100% in Rust. Fast, tiny footprint, single-binary delivery.",
      columns: [
        {
          title: "Product",
          links: [
            { label: "Benchmark Compare", href: "#compare" },
            { label: "17 Pure-Rust Engines", href: "#engines" },
            { label: "System Architecture", href: "#architecture" },
            { label: "Capabilities", href: "#features" },
          ],
        },
        {
          title: "Developers",
          links: [
            { label: "60s Quick Start", href: "#quickstart" },
            { label: "Design Docs", href: `${GITHUB_URL}/tree/main/docs`, external: true },
            { label: "Grafana Dashboard", href: `${GITHUB_URL}/blob/main/deploy/grafana/rustcdc-dashboard.json`, external: true },
            { label: "Docker Compose", href: `${GITHUB_URL}/blob/main/deploy/docker-compose.yml`, external: true },
          ],
        },
        {
          title: "Community",
          links: [
            { label: "GitHub Repository", href: GITHUB_URL, external: true },
            { label: "Releases", href: `${GITHUB_URL}/releases`, external: true },
            { label: "Issue Tracker", href: `${GITHUB_URL}/issues`, external: true },
            { label: "Apache-2.0 License", href: `${GITHUB_URL}/blob/main/LICENSE`, external: true },
          ],
        },
      ],
      licenseNote: "Released under the Apache License 2.0",
      copyright: `© ${new Date().getFullYear()} RustCDC Contributors`,
    },
  },
};
