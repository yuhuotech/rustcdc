import type { Locale } from "./i18n";

export type ConnectorCategory =
  | "all"
  | "rdbms"
  | "olap"
  | "search-nosql"
  | "mq-storage";

export type ConnectorCapability =
  | "all"
  | "realtime"
  | "autoCreate"
  | "atomicSwap"
  | "reconcile";

export interface LocalizedText {
  zh: string;
  en: string;
}

export interface ConnectorEngine {
  id: string;
  name: string;
  crateName: string;
  category: Exclude<ConnectorCategory, "all">;
  typeBadge: string;
  offlineSource: boolean;
  offlineSink: boolean;
  realtimeSource: boolean;
  realtimeSink: boolean;
  autoCreateTable: boolean;
  atomicSwap: boolean;
  reconcile: boolean;
  reconcileDetail?: LocalizedText;
  protocol: LocalizedText;
  highlights: LocalizedText;
  accent: "rust" | "cyan" | "emerald" | "amber";
}

export const CONNECTORS: ConnectorEngine[] = [
  {
    id: "mysql",
    name: "MySQL / MariaDB / TiDB",
    crateName: "rustcdc-connector-mysql",
    category: "rdbms",
    typeBadge: "RDBMS",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: true,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: { zh: "Binlog ROW / GTID", en: "Binlog ROW / GTID" },
    highlights: {
      zh: "无锁主键分片快照、在线 DDL 同步、gh-ost 切表识别、运行中动态加表",
      en: "Lock-free PK-sharded snapshot, online DDL sync, gh-ost swap detection & live table addition",
    },
    accent: "rust",
  },
  {
    id: "oceanbase",
    name: "OceanBase (MySQL)",
    crateName: "rustcdc-connector-mysql",
    category: "rdbms",
    typeBadge: "RDBMS",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: { zh: "OB Binlog CDC", en: "OB Binlog CDC" },
    highlights: {
      zh: "兼容 MySQL 协议、在线 DDL 转换、运行中动态加表与自动补采",
      en: "MySQL protocol compatible, online DDL translation & live dynamic table capture",
    },
    accent: "cyan",
  },
  {
    id: "postgres",
    name: "PostgreSQL",
    crateName: "rustcdc-connector-postgres",
    category: "rdbms",
    typeBadge: "RDBMS",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: true,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: {
      zh: "pgoutput 逻辑复制 / 水印轮询",
      en: "pgoutput Logical Replication / Watermark",
    },
    highlights: {
      zh: "全量前先建槽记 LSN 防丢数、事务内 RENAME 原子换表、在线 DDL",
      en: "Slot LSN pinned before snapshot (zero data loss), transactional RENAME swap & online DDL",
    },
    accent: "cyan",
  },
  {
    id: "kingbase",
    name: "KingbaseES (V8 / V9)",
    crateName: "rustcdc-connector-postgres",
    category: "rdbms",
    typeBadge: "RDBMS",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: true,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: {
      zh: "syslogical_output / 水印轮询",
      en: "syslogical_output / Watermark",
    },
    highlights: {
      zh: "人大金仓原生协议兼容、逻辑复制增量捕获与事务内 RENAME 原子换表",
      en: "Native KingbaseES protocol compatibility, logical CDC & transactional atomic swap",
    },
    accent: "rust",
  },
  {
    id: "sqlserver",
    name: "Microsoft SQL Server",
    crateName: "rustcdc-connector-sqlserver",
    category: "rdbms",
    typeBadge: "RDBMS",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: { zh: "SQL Server CDC (cdc.*_CT)", en: "SQL Server CDC (cdc.*_CT)" },
    highlights: {
      zh: "纯 Rust TDS 协议、MERGE Upsert 幂等写入与高并发主键分片读取",
      en: "Pure-Rust TDS protocol, idempotent MERGE upsert & parallel PK-sharded reads",
    },
    accent: "cyan",
  },
  {
    id: "rustsql",
    name: "RustSQL",
    crateName: "rustcdc-connector-rustsql",
    category: "rdbms",
    typeBadge: "RDBMS / Lakehouse",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数核对", en: "RowCount" },
    protocol: { zh: "原生 CDC 流 / 水印轮询", en: "Native CDC Stream / Watermark" },
    highlights: {
      zh: "纯 Rust 原生协议、集群拓扑感知、TLS/HMAC 鉴权与保存点批写",
      en: "Pure-Rust native wire protocol, topology awareness, TLS/HMAC & savepoint batching",
    },
    accent: "rust",
  },
  {
    id: "doris",
    name: "Apache Doris / StarRocks",
    crateName: "rustcdc-connector-doris",
    category: "olap",
    typeBadge: "OLAP",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: true,
    reconcile: true,
    reconcileDetail: {
      zh: "行数 / CRC32 / MD5 / 抽样",
      en: "RowCount / CRC32 / MD5 / Sample",
    },
    protocol: { zh: "Stream Load 2PC / Binlog", en: "Stream Load 2PC / Binlog" },
    highlights: {
      zh: "Stream Load + 2PC Exactly-Once 事务恢复、Group Commit、Unique MOW 自动建表",
      en: "Stream Load + 2PC Exactly-Once recovery, Group Commit & Unique MOW auto-DDL",
    },
    accent: "rust",
  },
  {
    id: "clickhouse",
    name: "ClickHouse",
    crateName: "rustcdc-connector-clickhouse",
    category: "olap",
    typeBadge: "OLAP",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: true,
    reconcile: true,
    reconcileDetail: { zh: "行数 / MD5 / 抽样", en: "RowCount / MD5 / Sample" },
    protocol: {
      zh: "HTTP JSONEachRow + GZIP",
      en: "HTTP JSONEachRow + GZIP",
    },
    highlights: {
      zh: "ReplacingMergeTree、软删标记列、EXCHANGE TABLES 零感知原子换表",
      en: "ReplacingMergeTree, soft-delete columns & EXCHANGE TABLES atomic swap",
    },
    accent: "amber",
  },
  {
    id: "hdfs",
    name: "Apache HDFS / Hive",
    crateName: "rustcdc-connector-hdfs",
    category: "olap",
    typeBadge: "DataLake",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: false,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数核对", en: "RowCount" },
    protocol: { zh: "WebHDFS / HttpFS + HA", en: "WebHDFS / HttpFS + HA" },
    highlights: {
      zh: "NameNode HA 自动切主、307 直连 DataNode、Parquet/JSONL/CSV 与 Hive 分区解析",
      en: "NameNode HA failover, 307 direct DataNode I/O, Parquet/JSONL/CSV & Hive partitions",
    },
    accent: "emerald",
  },
  {
    id: "snowflake",
    name: "Snowflake",
    crateName: "rustcdc-connector-snowflake",
    category: "olap",
    typeBadge: "CloudDW",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: true,
    autoCreateTable: true,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数核对", en: "RowCount" },
    protocol: { zh: "SQL REST API v2", en: "SQL REST API v2" },
    highlights: {
      zh: "PAT/OAuth/JWT、202 异步查询轮询、多 Partition 拉取与 MERGE INTO Upsert",
      en: "PAT/OAuth/JWT auth, 202 async polling, multi-partition fetch & MERGE INTO upsert",
    },
    accent: "cyan",
  },
  {
    id: "elasticsearch",
    name: "Elasticsearch / OpenSearch",
    crateName: "rustcdc-connector-elasticsearch",
    category: "search-nosql",
    typeBadge: "Search",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数核对", en: "RowCount" },
    protocol: { zh: "Shared PIT + 水印游标", en: "Shared PIT + Watermark Cursor" },
    highlights: {
      zh: "共享 PIT 分片并发读取、Bulk 批写入与文档级脏数据隔离",
      en: "Shared Point-in-Time parallel shard reads, Bulk API writes & dirty-row isolation",
    },
    accent: "emerald",
  },
  {
    id: "mongodb",
    name: "MongoDB",
    crateName: "rustcdc-connector-mongodb",
    category: "search-nosql",
    typeBadge: "NoSQL",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: true,
    reconcileDetail: { zh: "行数核对", en: "RowCount" },
    protocol: { zh: "Change Streams", en: "Change Streams" },
    highlights: {
      zh: "全量前先记 operationTime 防丢数、ResumeToken 断点续传、ReplicaSet/SRV 批写",
      en: "operationTime anchored before snapshot, ResumeToken checkpointing & Bulk Upsert/Delete",
    },
    accent: "emerald",
  },
  {
    id: "redis",
    name: "Redis",
    crateName: "rustcdc-connector-redis",
    category: "search-nosql",
    typeBadge: "KV",
    offlineSource: false,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: true,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: false,
    protocol: { zh: "Pipeline 实时流式写入", en: "Pipelined Streaming Sink" },
    highlights: {
      zh: "String / Hash / Set 管线批写、字段占位符 Key 模板、TTL 与 Delete 实时同步",
      en: "String / Hash / Set pipelined writes, placeholder Key templates, TTL & delete sync",
    },
    accent: "rust",
  },
  {
    id: "kafka",
    name: "Apache Kafka / Redpanda / CKafka",
    crateName: "rustcdc-connector-kafka",
    category: "mq-storage",
    typeBadge: "MQ",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: true,
    realtimeSink: true,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: false,
    protocol: {
      zh: "纯 Rust Kafka 协议 (无 librdkafka)",
      en: "Pure-Rust Kafka Protocol (No librdkafka)",
    },
    highlights: {
      zh: "SASL SCRAM/PLAIN、Flat/Debezium/Canal JSON、JSONPath 拆行、Snappy/LZ4/Zstd",
      en: "SASL SCRAM/PLAIN, Flat/Debezium/Canal JSON, JSONPath explosion & Snappy/LZ4/Zstd",
    },
    accent: "cyan",
  },
  {
    id: "objectstore",
    name: "S3 / 腾讯云 COS / MinIO",
    crateName: "rustcdc-connector-objectstore",
    category: "mq-storage",
    typeBadge: "ObjectStore",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: false,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: false,
    protocol: { zh: "SigV4 对象存储读写", en: "SigV4 Object Storage I/O" },
    highlights: {
      zh: "零外部依赖 SigV4 签名，支持 Snappy Parquet / CSV / TSV / JSONL / GZIP 读写",
      en: "Zero-dep SigV4 signing with Snappy Parquet, CSV, TSV, JSONL & GZIP support",
    },
    accent: "amber",
  },
  {
    id: "file",
    name: "Local File / FTP / FTPS / SFTP",
    crateName: "rustcdc-connector-file",
    category: "mq-storage",
    typeBadge: "File / Storage",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: false,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: false,
    protocol: { zh: "纯 Rust FTP / FTPS / SFTP", en: "Pure-Rust FTP / FTPS / SFTP" },
    highlights: {
      zh: "受限根目录安全校验，支持 CSV / TSV / JSONL / Parquet / GBK 离线文件同步",
      en: "Root-jailed path validation supporting CSV, TSV, JSONL, Parquet & GBK encoding",
    },
    accent: "amber",
  },
  {
    id: "stream",
    name: "Stream Benchmark / Blackhole",
    crateName: "rustcdc-connector-stream",
    category: "mq-storage",
    typeBadge: "Benchmark",
    offlineSource: true,
    offlineSink: true,
    realtimeSource: false,
    realtimeSink: false,
    autoCreateTable: false,
    atomicSwap: false,
    reconcile: false,
    protocol: { zh: "零外部依赖压测引擎", en: "Zero-Dependency Load Generator" },
    highlights: {
      zh: "内建离线压测造数源与吞吐验证黑洞目标，秒级评估集群上限",
      en: "Built-in synthetic data generator & blackhole sink for instant throughput benchmarking",
    },
    accent: "cyan",
  },
];

export interface ConnectorFilterOptions {
  category: ConnectorCategory;
  capability: ConnectorCapability;
  query: string;
}

export function filterConnectors(
  connectors: ConnectorEngine[],
  options: ConnectorFilterOptions,
  locale: Locale,
): ConnectorEngine[] {
  const normalizedQuery = options.query.trim().toLowerCase();

  return connectors.filter((item) => {
    if (options.category !== "all" && item.category !== options.category) {
      return false;
    }

    if (
      options.capability === "realtime" &&
      !item.realtimeSource &&
      !item.realtimeSink
    ) {
      return false;
    }
    if (options.capability === "autoCreate" && !item.autoCreateTable) {
      return false;
    }
    if (options.capability === "atomicSwap" && !item.atomicSwap) {
      return false;
    }
    if (options.capability === "reconcile" && !item.reconcile) {
      return false;
    }

    if (normalizedQuery.length > 0) {
      const haystack = [
        item.name,
        item.typeBadge,
        item.crateName,
        item.protocol[locale],
        item.highlights[locale],
        item.protocol.en,
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(normalizedQuery);
    }

    return true;
  });
}
