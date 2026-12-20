import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Col,
  Collapse,
  Divider,
  Drawer,
  Dropdown,
  Form,
  Input,
  InputNumber,
  List,
  Modal,
  Row,
  Select,
  Space,
  Spin,
  Switch,
  Table,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import {
  CheckCircleOutlined,
  CloseCircleOutlined,
  CloudServerOutlined,
  CopyOutlined,
  DeleteOutlined,
  DownloadOutlined,
  EllipsisOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
  UploadOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useTabs } from "../context/TabsContext";
import { useI18n } from "../i18n";

const ENGINE_OPTIONS = [
  { value: "mysql", label: "MySQL / MariaDB / TiDB", defaultPort: 3306 },
  { value: "doris", label: "Apache Doris / StarRocks", defaultPort: 9030 },
  { value: "postgres", label: "PostgreSQL", defaultPort: 5432 },
  { value: "kingbase", label: "人大金仓 KingbaseES (V8/V9)", defaultPort: 54321 },
  { value: "oceanbase", label: "OceanBase (MySQL 模式)", defaultPort: 2881 },
  { value: "sqlserver", label: "Microsoft SQL Server (纯 Rust TDS)", defaultPort: 1433 },
  { value: "rustsql", label: "RustSQL (纯 Rust 原生协议)", defaultPort: 6330 },
  { value: "clickhouse", label: "ClickHouse", defaultPort: 8123 },
  { value: "hdfs", label: "Apache HDFS / Hive (WebHDFS)", defaultPort: 9870 },
  { value: "snowflake", label: "Snowflake Cloud DW", defaultPort: 443 },
  { value: "elasticsearch", label: "Elasticsearch / OpenSearch", defaultPort: 9200 },
  { value: "kafka", label: "Apache Kafka / Redpanda / CKafka", defaultPort: 9092 },
  { value: "mongodb", label: "MongoDB", defaultPort: 27017 },
  { value: "cos", label: "S3 / 腾讯云 COS / MinIO", defaultPort: 443 },
  { value: "file", label: "本地文件 / FTP / FTPS / SFTP (纯 Rust)", defaultPort: 22 },
  { value: "stream", label: "Stream 压测造数 / 黑洞调试 (零依赖)", defaultPort: 0 },
  { value: "redis", label: "Redis", defaultPort: 6379 },
];

const ROLE_OPTIONS = [
  { value: "both", label: "双向 (源/目标)" },
  { value: "source_only", label: "仅源端 (防误写入)" },
  { value: "target_only", label: "仅目标端 (防误抽取)" },
];

const MANAGED_EXTRA_KEYS: Record<string, string[]> = {
  mysql: ["charset", "server_id"],
  doris: ["dialect", "stream_load_format", "load_method", "be_http_hosts"],
  postgres: ["cdc_mode", "replication_slot", "publication_name", "watermark_column"],
  kingbase: [
    "cdc_mode",
    "replication_plugin",
    "replication_slot",
    "publication_name",
    "watermark_column",
  ],
  oceanbase: ["charset", "server_id", "obbinlog_host", "obbinlog_port"],
  sqlserver: ["encrypt", "trust_server_certificate", "cdc_mode", "watermark_column"],
  rustsql: ["endpoints", "cdc_mode", "consistency", "engine_hint", "watermark_column", "ca_pem"],
  clickhouse: ["table_engine", "cluster_name", "compress", "soft_delete_column", "watermark_column"],
  hdfs: [
    "base_path",
    "namenode_ha_hosts",
    "file_format",
    "encoding",
    "field_delimiter",
    "null_format",
    "compression",
    "max_file_size_mb",
    "write_conflict_mode",
    "staging_commit",
    "hive_style",
    "parse_hive_partitions",
    "partition_path",
    "auth_mode",
    "datanode_host_override",
  ],
  snowflake: ["account", "warehouse", "role", "schema", "token_type"],
  elasticsearch: ["index_prefix", "api_key", "partial_update"],
  kafka: ["brokers", "sasl_mechanism", "sasl_username", "sasl_password", "codec"],
  mongodb: ["mongo_uri", "replica_set", "auth_source"],
  cos: [
    "region",
    "bucket",
    "format",
    "encoding",
    "field_delimiter",
    "null_format",
    "compression",
    "max_file_size_mb",
    "write_conflict_mode",
    "staging_commit",
    "path_style",
  ],
  file: [
    "base_path",
    "file_format",
    "encoding",
    "field_delimiter",
    "null_format",
    "compression",
    "max_file_size_mb",
    "write_conflict_mode",
    "staging_commit",
    "private_key",
    "private_key_path",
    "passphrase",
  ],
  stream: ["row_count", "seed", "print_sample_rows", "columns"],
  redis: ["db", "data_structure", "key_template", "ttl_secs"],
};

const ENGINE_DEFAULT_FIELDS: Record<string, Record<string, any>> = {
  mysql: { ex_charset: "utf8mb4" },
  doris: { http_port: 8030, ex_dialect: "doris", ex_stream_load_format: "json" },
  postgres: { ex_cdc_mode: "pgoutput" },
  kingbase: { ex_cdc_mode: "pgoutput", ex_replication_plugin: "syslogical_output" },
  oceanbase: { ex_charset: "utf8mb4" },
  sqlserver: {
    ex_cdc_mode: "cdc",
    ex_encrypt: "optional",
    ex_trust_server_certificate: true,
  },
  rustsql: {
    protocol: "rustsql",
    ex_cdc_mode: "auto",
    ex_consistency: "session",
    ex_engine_hint: "sqlite",
  },
  clickhouse: { protocol: "http", ex_table_engine: "ReplacingMergeTree", ex_compress: true },
  hdfs: {
    protocol: "http",
    ex_base_path: "/user/hive/warehouse",
    ex_file_format: "parquet",
    ex_hive_style: true,
    ex_parse_hive_partitions: true,
    ex_auth_mode: "simple",
  },
  snowflake: { ex_schema: "PUBLIC", ex_token_type: "PROGRAMMATIC_ACCESS_TOKEN" },
  elasticsearch: { protocol: "http" },
  kafka: { ex_codec: "json" },
  mongodb: { ex_auth_source: "admin" },
  cos: { ex_format: "parquet" },
  file: { protocol: "local", ex_base_path: "/data/exports", ex_file_format: "csv" },
  stream: { ex_row_count: 1000, ex_seed: 42, ex_print_sample_rows: 10 },
  redis: { ex_db: 0, ex_data_structure: "hash", ex_key_template: "{table}:{id}", ex_ttl_secs: 0 },
};

function buildExtraConfigFromForm(engine: string, vals: any, baseExtra: Record<string, any>) {
  const out: Record<string, any> = { ...baseExtra };
  const keys = MANAGED_EXTRA_KEYS[engine] || [];
  for (const k of keys) {
    const v = vals[`ex_${k}`];
    if (v === undefined || v === null || v === "") {
      delete out[k];
    } else {
      out[k] = v;
    }
  }
  return out;
}

export const DataSourcesPage: React.FC = () => {
  const { currentProjectId, hasProjectPerm } = useAuth();
  const canWriteDs = hasProjectPerm("datasource:write");
  const { notifyDataChanged } = useTabs();
  const { t } = useI18n();
  const { message, modal } = AntdApp.useApp();
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [engineFilter, setEngineFilter] = useState<string>("");
  const [roleFilter, setRoleFilter] = useState<string>("");
  const [keyword, setKeyword] = useState("");
  const [debouncedKeyword, setDebouncedKeyword] = useState("");
  const loadSeqRef = useRef(0);
  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<any | null>(null);
  const [saving, setSaving] = useState(false);
  const [form] = Form.useForm();
  const selectedEngine = Form.useWatch("engine_type", form) || "mysql";

  // Preflight drawer
  const [preflightOpen, setPreflightOpen] = useState(false);
  const [preflightLoading, setPreflightLoading] = useState(false);
  const [preflightTitle, setPreflightTitle] = useState("");
  const [preflightChecks, setPreflightChecks] = useState<any[]>([]);

  // Schema Explorer drawer
  const [explorerOpen, setExplorerOpen] = useState(false);
  const [explorerDs, setExplorerDs] = useState<any | null>(null);
  const [namespaces, setNamespaces] = useState<string[]>([]);
  const [curNs, setCurNs] = useState<string>("");
  const [resources, setResources] = useState<string[]>([]);
  const [curRes, setCurRes] = useState<string>("");
  const [schemaInfo, setSchemaInfo] = useState<any | null>(null);
  const [explorerLoading, setExplorerLoading] = useState(false);

  // Agent Node Test Modal
  const [nodeTestOpen, setNodeTestOpen] = useState(false);
  const [nodeTestDs, setNodeTestDs] = useState<any | null>(null);
  const [nodes, setNodes] = useState<any[]>([]);
  const [selectedNodeId, setSelectedNodeId] = useState<number | undefined>(undefined);
  const [nodeTesting, setNodeTesting] = useState(false);
  const [nodeCmdResult, setNodeCmdResult] = useState<any | null>(null);
  const pollTimerRef = useRef<number | null>(null);
  const pollGenRef = useRef(0);

  // Batch Import / Export Modals
  const [importOpen, setImportOpen] = useState(false);
  const [importText, setImportText] = useState("");
  const [importing, setImporting] = useState(false);

  const stopPolling = () => {
    pollGenRef.current += 1;
    if (pollTimerRef.current !== null) {
      window.clearTimeout(pollTimerRef.current);
      pollTimerRef.current = null;
    }
  };

  useEffect(() => {
    return () => stopPolling();
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    const seq = ++loadSeqRef.current;
    setLoading(true);
    try {
      const qs = new URLSearchParams();
      if (engineFilter) qs.set("engine_type", engineFilter);
      if (roleFilter) qs.set("allowed_role", roleFilter);
      if (debouncedKeyword) qs.set("keyword", debouncedKeyword);
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources?${qs.toString()}`,
      );
      if (seq !== loadSeqRef.current) return;
      setItems(res.items || []);
    } catch (e: any) {
      if (seq !== loadSeqRef.current) return;
      message.error(e.message || "加载数据源失败");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, engineFilter, roleFilter, debouncedKeyword, message]);

  useEffect(() => {
    load();
  }, [load]);

  const openCreate = () => {
    setEditing(null);
    form.resetFields();
    form.setFieldsValue({
      engine_type: "mysql",
      env_tag: "prod",
      allowed_role: "both",
      port: 3306,
      verify_ssl: false,
      ...ENGINE_DEFAULT_FIELDS.mysql,
      extra_config_text: "{}",
    });
    setModalOpen(true);
  };

  const openEdit = (rec: any) => {
    setEditing(rec);
    form.resetFields();
    const ex = rec.extra_config || {};
    const eng = rec.engine_type || "mysql";
    const managed = new Set(MANAGED_EXTRA_KEYS[eng] || []);
    const customExtra: Record<string, any> = {};
    const structuredFields: Record<string, any> = {};
    for (const [k, v] of Object.entries(ex)) {
      if (managed.has(k)) {
        structuredFields[`ex_${k}`] = v;
      } else {
        customExtra[k] = v;
      }
    }
    form.setFieldsValue({
      ...rec,
      password: "",
      ...structuredFields,
      extra_config_text: JSON.stringify(customExtra, null, 2),
    });
    setModalOpen(true);
  };

  const handleSave = async () => {
    if (!currentProjectId) return;
    let vals: any;
    try {
      vals = await form.validateFields();
    } catch {
      return;
    }
    let baseExtra: Record<string, any> = {};
    const rawExtraText = vals.extra_config_text ?? form.getFieldValue("extra_config_text");
    try {
      baseExtra = rawExtraText?.trim() ? JSON.parse(rawExtraText) : {};
    } catch {
      message.error("自定义扩展 JSON 格式非法");
      return;
    }
    const extra_config = buildExtraConfigFromForm(vals.engine_type, vals, baseExtra);
    const payload = {
      name: vals.name,
      engine_type: vals.engine_type,
      env_tag: vals.env_tag,
      allowed_role: vals.allowed_role || "both",
      protocol: vals.protocol || null,
      host: vals.host,
      port: vals.port,
      http_port: vals.http_port || null,
      database_name: vals.database_name || "",
      username: vals.username || "",
      password:
        editing && (!vals.password || vals.password === "********")
          ? undefined
          : vals.password,
      verify_ssl: Boolean(vals.verify_ssl),
      extra_config,
      description: vals.description || null,
    };
    setSaving(true);
    try {
      if (editing) {
        await api.put(`/api/v1/projects/${currentProjectId}/data-sources/${editing.id}`, payload);
        message.success("数据源已更新");
      } else {
        await api.post(`/api/v1/projects/${currentProjectId}/data-sources`, payload);
        message.success("数据源已创建");
      }
      setModalOpen(false);
      notifyDataChanged("datasources");
      load();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
    }
  };

  const handleClone = async (rec: any) => {
    if (!currentProjectId) return;
    try {
      const cloned = await api.post(
        `/api/v1/projects/${currentProjectId}/data-sources/${rec.id}/clone`,
        {},
      );
      message.success(`已克隆数据源：${cloned.name}`);
      notifyDataChanged("datasources");
      load();
    } catch (e: any) {
      message.error(e.message || "克隆数据源失败");
    }
  };

  const handleTest = async (rec: any) => {
    if (!currentProjectId) return;
    const hide = message.loading(`正在检测 ${rec.name} 连通性...`, 0);
    try {
      const res = await api.post(`/api/v1/projects/${currentProjectId}/data-sources/${rec.id}/test`);
      hide();
      if (res.ok) {
        message.success(res.message || "连接成功");
      } else {
        message.error(res.message || "连接失败");
      }
      load();
    } catch (e: any) {
      hide();
      message.error(e.message || "测试异常");
    }
  };

  const openNodeTestModal = async (rec: any) => {
    stopPolling();
    setNodeTestDs(rec);
    setNodeCmdResult(null);
    setNodeTesting(false);
    setNodeTestOpen(true);
    try {
      const res = await api.get("/api/v1/nodes");
      const list = res.items || [];
      setNodes(list);
      const firstOnline = list.find((n: any) => n.status === "online") || list[0];
      setSelectedNodeId(firstOnline?.id);
    } catch (e: any) {
      message.error(e.message || "加载执行节点列表失败");
    }
  };

  const runNodeTest = async () => {
    if (!nodeTestDs || !selectedNodeId) {
      message.warning("请先选择一个执行节点");
      return;
    }
    stopPolling();
    const gen = pollGenRef.current;
    setNodeTesting(true);
    setNodeCmdResult({ status: "pending", message: "正在下发跨节点测通指令..." });
    try {
      const res = await api.post(`/api/v1/nodes/${selectedNodeId}/test-datasource`, {
        data_source_id: nodeTestDs.id,
      });
      if (gen !== pollGenRef.current) return;
      const cmdId = res.command_id;
      let attempts = 0;
      const poll = async () => {
        if (gen !== pollGenRef.current) return;
        attempts += 1;
        try {
          const st = await api.get(`/api/v1/commands/${cmdId}`);
          if (gen !== pollGenRef.current) return;
          setNodeCmdResult(st);
          if (st.status === "done" || st.status === "failed") {
            setNodeTesting(false);
            load();
            return;
          }
          if (attempts >= 20) {
            setNodeTesting(false);
            setNodeCmdResult({
              ...st,
              message: "轮询超时（20s），请确认所选执行节点心跳是否在线",
            });
            return;
          }
          pollTimerRef.current = window.setTimeout(poll, 1000);
        } catch (err: any) {
          if (gen !== pollGenRef.current) return;
          setNodeTesting(false);
          setNodeCmdResult({ status: "failed", message: err.message || "查询指令结果失败" });
        }
      };
      pollTimerRef.current = window.setTimeout(poll, 600);
    } catch (e: any) {
      if (gen !== pollGenRef.current) return;
      setNodeTesting(false);
      setNodeCmdResult({ status: "failed", message: e.message || "下发指令失败" });
    }
  };

  const handleExportAll = async () => {
    if (!currentProjectId) return;
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/data-sources/export`);
      const blob = new Blob([JSON.stringify(res, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `rustcdc-datasources-project-${currentProjectId}.json`;
      a.click();
      URL.revokeObjectURL(url);
      message.success(`已导出 ${res.count || 0} 个脱敏数据源模板`);
    } catch (e: any) {
      message.error(e.message || "导出失败");
    }
  };

  const handleImportAll = async () => {
    if (!currentProjectId) return;
    let parsed: any;
    try {
      parsed = JSON.parse(importText || "{}");
    } catch {
      message.error("请输入合法的 JSON 内容");
      return;
    }
    const list = Array.isArray(parsed) ? parsed : Array.isArray(parsed.items) ? parsed.items : null;
    if (!list) {
      message.error("JSON 中需包含 items 数组或直接为数据源数组");
      return;
    }
    setImporting(true);
    try {
      const res = await api.post(`/api/v1/projects/${currentProjectId}/data-sources/import`, {
        items: list,
        skip_existing: true,
      });
      message.success(
        `批量导入完成：新建 ${res.created_count}，跳过同名 ${res.skipped_count}，失败 ${res.failed_count}`,
      );
      setImportOpen(false);
      setImportText("");
      notifyDataChanged("datasources");
      load();
    } catch (e: any) {
      message.error(e.message || "导入失败");
    } finally {
      setImporting(false);
    }
  };

  const handlePreflight = async (rec: any) => {
    if (!currentProjectId) return;
    setPreflightTitle(`${rec.name} (${rec.engine_type.toUpperCase()}) CDC 前置环境体检`);
    setPreflightChecks([]);
    setPreflightOpen(true);
    setPreflightLoading(true);
    try {
      const res = await api.post(
        `/api/v1/projects/${currentProjectId}/data-sources/${rec.id}/preflight`,
      );
      setPreflightChecks(res.checks || []);
    } catch (e: any) {
      message.error(e.message || "体检请求失败");
    } finally {
      setPreflightLoading(false);
    }
  };

  const openExplorer = async (rec: any) => {
    if (!currentProjectId) return;
    setExplorerDs(rec);
    setNamespaces([]);
    setResources([]);
    setCurNs("");
    setCurRes("");
    setSchemaInfo(null);
    setExplorerOpen(true);
    setExplorerLoading(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${rec.id}/namespaces`,
      );
      setNamespaces(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载命名空间失败");
    } finally {
      setExplorerLoading(false);
    }
  };

  const selectNamespace = async (ns: string) => {
    if (!currentProjectId || !explorerDs) return;
    setCurNs(ns);
    setCurRes("");
    setSchemaInfo(null);
    setExplorerLoading(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${explorerDs.id}/resources?namespace=${encodeURIComponent(ns)}`,
      );
      setResources(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载表列表失败");
    } finally {
      setExplorerLoading(false);
    }
  };

  const selectResource = async (resName: string) => {
    if (!currentProjectId || !explorerDs || !curNs) return;
    setCurRes(resName);
    setExplorerLoading(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${explorerDs.id}/schema?namespace=${encodeURIComponent(curNs)}&resource=${encodeURIComponent(resName)}`,
      );
      setSchemaInfo(res);
    } catch (e: any) {
      message.error(e.message || "加载表结构失败");
    } finally {
      setExplorerLoading(false);
    }
  };

  const renderEngineSpecificFields = () => {
    switch (selectedEngine) {
      case "mysql":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">MySQL / MariaDB / TiDB 专属参数</span>
            </div>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_charset" label="连接字符集">
                  <Input placeholder="utf8mb4" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_server_id" label="默认 Binlog server_id" tooltip="留空时系统自动分配">
                  <InputNumber style={{ width: "100%" }} placeholder="留空自动分配" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "doris":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Apache Doris / StarRocks 专属参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="ex_dialect" label="兼容方言" tooltip="StarRocks 写入 VARBINARY 时自动启用 to_binary 十六进制编码">
                  <Select
                    options={[
                      { value: "doris", label: "Apache Doris" },
                      { value: "starrocks", label: "StarRocks" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_stream_load_format" label="Stream Load 格式">
                  <Select
                    options={[
                      { value: "json", label: "JSON (推荐)" },
                      { value: "csv", label: "CSV" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_load_method" label="HTTP 写入通道" tooltip="云上 SelectDB/无直连 BE 场景可选 copy_into">
                  <Select
                    allowClear
                    placeholder="stream_load"
                    options={[
                      { value: "stream_load", label: "Stream Load (默认)" },
                      { value: "copy_into", label: "COPY INTO (云上推荐)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_be_http_hosts" label="BE HTTP 直连地址" tooltip="多个节点逗号分隔，可选">
                  <Input placeholder="例如：10.0.0.11:8040,10.0.0.12:8040" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "kingbase":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">人大金仓 KingbaseES (V8/V9) 逻辑复制参数</span>
            </div>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_cdc_mode" label="实时 CDC 模式">
                  <Select
                    options={[
                      { value: "pgoutput", label: "WAL 逻辑复制（推荐，自动兼容 syslogical_output）" },
                      { value: "watermark_cursor", label: "水位线增量游标轮询" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_replication_plugin" label="逻辑复制插件" tooltip="默认 syslogical_output，不存在时自动降级 pgoutput">
                  <Input placeholder="syslogical_output" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_replication_slot" label="逻辑复制槽">
                  <Input placeholder="例如：rustcdc_kes_slot" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_publication_name" label="发布名称">
                  <Input placeholder="例如：rustcdc_kes_pub" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_watermark_column" label="水位线列名">
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "oceanbase":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">OceanBase (MySQL 模式) 与 obbinlog 参数</span>
            </div>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_obbinlog_host" label="obbinlog 服务主机" tooltip="独立部署 obbinlog 服务时填写；留空则复用主连接 Host">
                  <Input placeholder="例如：10.0.0.50" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_obbinlog_port" label="obbinlog 服务端口" tooltip="通常为 2983；留空则复用主连接 Port">
                  <InputNumber style={{ width: "100%" }} placeholder="例如：2983" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_charset" label="连接字符集">
                  <Input placeholder="utf8mb4" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_server_id" label="默认 Binlog server_id">
                  <InputNumber style={{ width: "100%" }} placeholder="留空自动分配" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "rustsql":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">
                RustSQL 原生协议参数（默认端口 6330，支持 Zstd 压缩与原生 CDC）
              </span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="原生通信协议">
                  <Select
                    options={[
                      { value: "rustsql", label: "rustsql:// (原生二进制协议)" },
                      { value: "rustsqls", label: "rustsqls:// (原生 TLS)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_cdc_mode" label="实时增量模式 (cdc_mode)">
                  <Select
                    options={[
                      { value: "auto", label: "auto（优先原生 CDC，未开启回退水位轮询）" },
                      { value: "native_cdc", label: "native_cdc（强制原生 CDC 变更日志）" },
                      { value: "watermark", label: "watermark（水位列增量轮询）" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_consistency" label="集群读一致性 (consistency)">
                  <Select
                    options={[
                      { value: "session", label: "session（会话因果一致，默认）" },
                      { value: "local", label: "local（本节点 WAL 读）" },
                      { value: "strong", label: "strong（强一致读）" },
                      { value: "linearizable", label: "linearizable（线性一致读）" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_engine_hint" label="查询引擎提示 (engine_hint)">
                  <Select
                    options={[
                      { value: "sqlite", label: "sqlite（精确 WAL 行级快照，默认）" },
                      { value: "auto", label: "auto（服务端自动路由）" },
                      { value: "olap", label: "olap（DataFusion/Parquet 列存加速）" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item
                  name="ex_watermark_column"
                  label="水位回退字段 (watermark_column)"
                  tooltip="仅 watermark 模式使用；原生 CDC 无需填写"
                >
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item
                  name="ex_endpoints"
                  label="高可用多节点 (endpoints)"
                  tooltip="逗号分隔 host:port，主节点故障自动切换"
                >
                  <Input placeholder="如 10.0.0.2:6330,10.0.0.3:6330" />
                </Form.Item>
              </Col>
              <Col span={24}>
                <Form.Item
                  name="ex_ca_pem"
                  label="自定义 CA 证书 PEM (ca_pem)"
                  tooltip="rustsqls 严格校验选填；留空使用系统根证书，仅支持内联 PEM 证书内容"
                >
                  <Input.TextArea
                    rows={3}
                    style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                    placeholder={"留空使用系统根证书；粘贴内联 PEM 证书：\n-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----"}
                  />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "sqlserver":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">SQL Server (纯 Rust TDS 协议) 参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="ex_encrypt" label="TDS 加密模式">
                  <Select
                    options={[
                      { value: "optional", label: "Optional (推荐)" },
                      { value: "required", label: "Required (强制 TLS)" },
                      { value: "off", label: "Off (明文内网)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_cdc_mode" label="实时采集模式">
                  <Select
                    options={[
                      { value: "cdc", label: "原生 CDC 表 (cdc.fn_cdc_get_all_changes_*)" },
                      { value: "watermark", label: "水位线增量轮询" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_watermark_column" label="水位线列名" tooltip="仅水位线轮询模式使用">
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
            </Row>
            <div className="rustcdc-switch-row">
              <div>
                <Typography.Text strong style={{ fontSize: 12.5 }}>信任服务端自签名证书 (TrustServerCertificate)</Typography.Text>
                <div style={{ fontSize: 12, color: "#64748b" }}>内网自签 TLS 证书环境建议开启，生产公网可关闭</div>
              </div>
              <Form.Item name="ex_trust_server_certificate" valuePropName="checked" noStyle>
                <Switch size="small" />
              </Form.Item>
            </div>
          </div>
        );
      case "postgres":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">PostgreSQL 逻辑复制与增量参数</span>
            </div>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_cdc_mode" label="实时 CDC 模式">
                  <Select
                    options={[
                      { value: "pgoutput", label: "pgoutput 原生 WAL 逻辑复制（推荐）" },
                      { value: "watermark_cursor", label: "水位线增量游标轮询" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_replication_slot" label="逻辑复制槽 (replication_slot)">
                  <Input placeholder="例如：rustcdc_slot_orders" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_publication_name" label="发布名称 (publication_name)" tooltip="留空时由系统自动创建">
                  <Input placeholder="例如：rustcdc_pub_all" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_watermark_column" label="水位线列名" tooltip="仅在游标轮询模式下生效">
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "elasticsearch":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Elasticsearch / OpenSearch 专属参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="通信协议">
                  <Select
                    allowClear
                    options={[
                      { value: "http", label: "HTTP" },
                      { value: "https", label: "HTTPS" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_index_prefix" label="默认索引前缀">
                  <Input placeholder="例如：orders_" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_api_key" label="API Key" tooltip="可选，使用 AES-256-GCM 加密存储">
                  <Input.Password placeholder="加密存储" />
                </Form.Item>
              </Col>
            </Row>
            <div className="rustcdc-switch-row">
              <div>
                <Typography.Text strong style={{ fontSize: 12.5 }}>启用 ES 局部更新 (Partial Update)</Typography.Text>
                <div style={{ fontSize: 12, color: "#64748b" }}>UPDATE 事件走 update + doc_as_upsert，避免覆盖未同步字段</div>
              </div>
              <Form.Item name="ex_partial_update" valuePropName="checked" noStyle>
                <Switch size="small" />
              </Form.Item>
            </div>
          </div>
        );
      case "kafka":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Kafka / Redpanda / CKafka 专属参数</span>
            </div>
            <Row gutter={12}>
              <Col span={15}>
                <Form.Item name="ex_brokers" label="Bootstrap Brokers" tooltip="多节点逗号分隔，留空时复用上方主机:端口">
                  <Input placeholder="10.0.0.1:9092,10.0.0.2:9092" />
                </Form.Item>
              </Col>
              <Col span={9}>
                <Form.Item name="ex_codec" label="消息序列化格式 (Codec)">
                  <Select
                    options={[
                      { value: "json", label: "Flat JSON" },
                      { value: "debezium_json", label: "Debezium Envelope JSON" },
                      { value: "canal_json", label: "Canal JSON" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_sasl_mechanism" label="SASL 认证机制">
                  <Select
                    allowClear
                    placeholder="无认证"
                    options={[
                      { value: "PLAIN", label: "PLAIN" },
                      { value: "SCRAM-SHA-256", label: "SCRAM-SHA-256" },
                      { value: "SCRAM-SHA-512", label: "SCRAM-SHA-512" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_sasl_username" label="SASL 用户名">
                  <Input />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_sasl_password" label="SASL 密码">
                  <Input.Password placeholder="加密存储" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "mongodb":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">MongoDB 专属参数</span>
            </div>
            <Form.Item name="ex_mongo_uri" label="完整 Connection URI" tooltip="可选，填写后优先于 Host/Port 配置">
              <Input placeholder="mongodb://user:pass@host1:27017,host2:27017/?replicaSet=rs0" />
            </Form.Item>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_replica_set" label="副本集名称 (replicaSet)" tooltip="开启 Change Streams 实时同步必需">
                  <Input placeholder="例如：rs0" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_auth_source" label="认证库 (authSource)">
                  <Input placeholder="admin" />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "cos":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">S3 / 腾讯云 COS / MinIO 专属参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="ex_region" label="Region 区域">
                  <Input placeholder="ap-guangzhou" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_bucket" label="默认 Bucket">
                  <Input placeholder="my-data-lake" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_format" label="默认文件格式">
                  <Select
                    options={[
                      { value: "parquet", label: "Apache Parquet" },
                      { value: "jsonl", label: "JSON Lines" },
                      { value: "csv", label: "CSV" },
                      { value: "tsv", label: "TSV" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_encoding" label="文本编码">
                  <Select
                    allowClear
                    placeholder="UTF-8"
                    options={[
                      { value: "UTF-8", label: "UTF-8" },
                      { value: "GBK", label: "GBK" },
                      { value: "GB18030", label: "GB18030" },
                      { value: "ISO-8859-1", label: "ISO-8859-1" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_compression" label="压缩算法">
                  <Select
                    allowClear
                    placeholder="none"
                    options={[
                      { value: "none", label: "不压缩" },
                      { value: "gzip", label: "GZIP (.gz)" },
                      { value: "zstd", label: "ZSTD (.zst)" },
                      { value: "snappy", label: "Snappy (.snappy)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_field_delimiter" label="列分隔符" tooltip="支持 \t、\x01、| 等">
                  <Input placeholder="默认 , 或 \t" />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_null_format" label="NULL 标记" tooltip="例如 \N，留空按空串处理">
                  <Input placeholder="例如：\N" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_max_file_size_mb" label="单文件滚动上限 (MiB)" tooltip=">0 时自动合并批次防小文件爆炸">
                  <InputNumber min={0} max={2048} style={{ width: "100%" }} placeholder="0（每批落盘）" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_write_conflict_mode" label="冲突写策略">
                  <Select
                    allowClear
                    placeholder="append"
                    options={[
                      { value: "append", label: "Append 追加" },
                      { value: "truncate", label: "Truncate 清空后写" },
                      { value: "non_conflict", label: "NonConflict 存在即报错" },
                    ]}
                  />
                </Form.Item>
              </Col>
            </Row>
            <Row gutter={12}>
              <Col span={12}>
                <div className="rustcdc-switch-row">
                  <div>
                    <Typography.Text strong style={{ fontSize: 12.5 }}>强制 Path-Style 访问</Typography.Text>
                    <div style={{ fontSize: 12, color: "#64748b" }}>对接私有 MinIO 或无泛域名解析时开启</div>
                  </div>
                  <Form.Item name="ex_path_style" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
              <Col span={12}>
                <div className="rustcdc-switch-row">
                  <div>
                    <Typography.Text strong style={{ fontSize: 12.5 }}>临时前缀原子提交 (staging_commit)</Typography.Text>
                    <div style={{ fontSize: 12, color: "#64748b" }}>先写临时前缀，收尾统一提交防半成品可见</div>
                  </div>
                  <Form.Item name="ex_staging_commit" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
            </Row>
          </div>
        );
      case "redis":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Redis 写入模板与数据结构</span>
            </div>
            <Row gutter={12}>
              <Col span={6}>
                <Form.Item name="ex_db" label="逻辑库 DB">
                  <InputNumber min={0} max={15} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_data_structure" label="数据结构">
                  <Select
                    options={[
                      { value: "hash", label: "Hash" },
                      { value: "string", label: "String (JSON)" },
                      { value: "set", label: "Set" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_key_template" label="Key 模板">
                  <Input placeholder="{table}:{id}" />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_ttl_secs" label="过期 TTL (秒)">
                  <InputNumber min={0} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "clickhouse":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">ClickHouse HTTP 数仓参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="HTTP 协议">
                  <Select
                    allowClear
                    placeholder="http"
                    options={[
                      { value: "http", label: "HTTP (8123)" },
                      { value: "https", label: "HTTPS (8443)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_table_engine" label="自动建表引擎">
                  <Select
                    options={[
                      { value: "ReplacingMergeTree", label: "ReplacingMergeTree (推荐)" },
                      { value: "MergeTree", label: "MergeTree (追加)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_cluster_name" label="集群名 (ON CLUSTER)" tooltip="分布式表 DDL 时填写，可选">
                  <Input placeholder="例如：default_cluster" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_soft_delete_column" label="软删标记列" tooltip="例如 _is_deleted，开启后 DELETE 走高频追加写">
                  <Input placeholder="例如：_is_deleted" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_watermark_column" label="增量水位线列" tooltip="作为源端增量拉取时使用">
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
            </Row>
            <div className="rustcdc-switch-row">
              <div>
                <Typography.Text strong style={{ fontSize: 12.5 }}>启用 GZIP 压缩写入</Typography.Text>
                <div style={{ fontSize: 12, color: "#64748b" }}>大批量导入时显著降低网络带宽占用</div>
              </div>
              <Form.Item name="ex_compress" valuePropName="checked" noStyle>
                <Switch size="small" />
              </Form.Item>
            </div>
          </div>
        );
      case "hdfs":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Apache HDFS / Hive (WebHDFS / HttpFS) 参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="通信协议">
                  <Select
                    allowClear
                    placeholder="http"
                    options={[
                      { value: "http", label: "HTTP (9870)" },
                      { value: "https", label: "HTTPS (SWebHDFS)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_file_format" label="读写文件格式">
                  <Select
                    options={[
                      { value: "parquet", label: "Apache Parquet (推荐)" },
                      { value: "jsonl", label: "JSON Lines" },
                      { value: "csv", label: "CSV" },
                      { value: "tsv", label: "TSV" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_auth_mode" label="认证方式">
                  <Select
                    options={[
                      { value: "simple", label: "Simple (user.name)" },
                      { value: "token", label: "Bearer Token" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_base_path" label="数仓根路径 (base_path)">
                  <Input placeholder="/user/hive/warehouse" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_namenode_ha_hosts" label="备用 NameNode HA" tooltip="多个地址逗号分隔">
                  <Input placeholder="nn2.internal:9870" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_partition_path" label="写入分区子路径模板">
                  <Input placeholder="例如：dt={{date}}" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_datanode_host_override" label="DataNode 跳转覆写" tooltip="跨网段访问时可覆写 DataNode 地址">
                  <Input placeholder="例如：10.0.0.20:9864" />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_encoding" label="文本编码">
                  <Select
                    allowClear
                    placeholder="UTF-8"
                    options={[
                      { value: "UTF-8", label: "UTF-8" },
                      { value: "GBK", label: "GBK" },
                      { value: "GB18030", label: "GB18030" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_compression" label="压缩算法">
                  <Select
                    allowClear
                    placeholder="none"
                    options={[
                      { value: "none", label: "不压缩" },
                      { value: "gzip", label: "GZIP" },
                      { value: "zstd", label: "ZSTD" },
                      { value: "snappy", label: "Snappy" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_field_delimiter" label="列分隔符">
                  <Input placeholder="例如：\x01 或 |" />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_null_format" label="NULL 标记">
                  <Input placeholder="例如：\N" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_max_file_size_mb" label="单文件滚动上限 (MiB)">
                  <InputNumber min={0} max={2048} style={{ width: "100%" }} placeholder="0（每批落盘）" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_write_conflict_mode" label="冲突写策略">
                  <Select
                    allowClear
                    placeholder="append"
                    options={[
                      { value: "append", label: "Append 追加" },
                      { value: "truncate", label: "Truncate 清空后写" },
                      { value: "non_conflict", label: "NonConflict 存在即报错" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <div className="rustcdc-switch-row" style={{ marginTop: 26 }}>
                  <Typography.Text style={{ fontSize: 12.5, fontWeight: 500 }}>临时目录 RENAME 原子提交</Typography.Text>
                  <Form.Item name="ex_staging_commit" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
            </Row>
            <Row gutter={12}>
              <Col span={12}>
                <div className="rustcdc-switch-row">
                  <Typography.Text style={{ fontSize: 12.5, fontWeight: 500 }}>Hive 目录风格 (*.db)</Typography.Text>
                  <Form.Item name="ex_hive_style" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
              <Col span={12}>
                <div className="rustcdc-switch-row">
                  <Typography.Text style={{ fontSize: 12.5, fontWeight: 500 }}>自动解析 Hive 分区列</Typography.Text>
                  <Form.Item name="ex_parse_hive_partitions" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
            </Row>
          </div>
        );
      case "snowflake":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Snowflake SQL REST API v2 参数</span>
            </div>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_account" label="Account 标识符" tooltip="Host 留空时自动按 Account 拼接域名">
                  <Input placeholder="例如：xy12345.ap-southeast-1" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_warehouse" label="计算仓库 (Warehouse)">
                  <Input placeholder="例如：COMPUTE_WH" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_schema" label="默认 Schema">
                  <Input placeholder="PUBLIC" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_role" label="执行角色 (Role)">
                  <Input placeholder="例如：SYSADMIN" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_token_type" label="Token 类型" tooltip="请在上方密码框填写对应 Token">
                  <Select
                    options={[
                      { value: "PROGRAMMATIC_ACCESS_TOKEN", label: "PAT (推荐)" },
                      { value: "OAUTH", label: "OAuth Bearer" },
                      { value: "KEYPAIR_JWT", label: "Key-Pair JWT" },
                    ]}
                  />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "file":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">本地文件 / FTP / FTPS / SFTP 纯 Rust 参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="传输协议">
                  <Select
                    allowClear
                    placeholder="local"
                    options={[
                      { value: "local", label: "Local 本地目录" },
                      { value: "sftp", label: "SFTP (纯 Rust russh)" },
                      { value: "ftp", label: "FTP (被动模式)" },
                      { value: "ftps", label: "FTPS (显式 TLS)" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_base_path" label="根目录 (base_path)">
                  <Input placeholder="/data/exports" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_file_format" label="文件格式">
                  <Select
                    allowClear
                    placeholder="csv"
                    options={[
                      { value: "csv", label: "CSV" },
                      { value: "tsv", label: "TSV" },
                      { value: "jsonl", label: "JSON Lines" },
                      { value: "parquet", label: "Apache Parquet" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_encoding" label="字符编码">
                  <Select
                    allowClear
                    placeholder="UTF-8"
                    options={[
                      { value: "UTF-8", label: "UTF-8" },
                      { value: "GBK", label: "GBK" },
                      { value: "GB18030", label: "GB18030" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_compression" label="压缩格式">
                  <Select
                    allowClear
                    placeholder="none"
                    options={[
                      { value: "none", label: "不压缩" },
                      { value: "gzip", label: "GZIP" },
                      { value: "zstd", label: "ZSTD" },
                      { value: "snappy", label: "Snappy" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_field_delimiter" label="列分隔符">
                  <Input placeholder="默认 ,（支持 \x01 / |）" />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="ex_null_format" label="NULL 标记">
                  <Input placeholder="例如：\N" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_max_file_size_mb" label="滚动文件上限 (MiB)">
                  <InputNumber min={0} max={2048} style={{ width: "100%" }} placeholder="0（每批落盘）" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_write_conflict_mode" label="冲突策略">
                  <Select
                    allowClear
                    placeholder="append"
                    options={[
                      { value: "append", label: "Append 追加" },
                      { value: "truncate", label: "Truncate 清空" },
                      { value: "non_conflict", label: "NonConflict 存在即报错" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <div className="rustcdc-switch-row" style={{ marginTop: 26 }}>
                  <Typography.Text style={{ fontSize: 12.5, fontWeight: 500 }}>临时目录原子提交</Typography.Text>
                  <Form.Item name="ex_staging_commit" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_private_key_path" label="SFTP 私钥路径 (可选)">
                  <Input placeholder="例如：/etc/rustcdc/id_ed25519" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_passphrase" label="SFTP 私钥口令 (可选)">
                  <Input.Password placeholder="无口令留空" />
                </Form.Item>
              </Col>
              <Col span={24}>
                <Form.Item name="ex_private_key" label="SFTP PEM 私钥内容 (可选，加密存储)">
                  <Input.TextArea rows={2} placeholder="-----BEGIN OPENSSH PRIVATE KEY-----" style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }} />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      case "stream":
        return (
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">Stream 压测造数源 / 调试黑洞目标参数</span>
            </div>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="ex_row_count" label="合成行数 (作为源端)">
                  <InputNumber min={1} max={100000000} style={{ width: "100%" }} placeholder="1000" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_seed" label="随机种子 (seed)">
                  <InputNumber min={0} style={{ width: "100%" }} placeholder="42" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="ex_print_sample_rows" label="目标采样日志行数" tooltip="0 表示纯高速黑洞模式">
                  <InputNumber min={0} max={1000} style={{ width: "100%" }} placeholder="10" />
                </Form.Item>
              </Col>
              <Col span={24}>
                <Form.Item name="ex_columns" label="自定义列模板 JSON (可选)" tooltip='留空自动生成 id/name/amount/active/category/created_at 6 列'>
                  <Input.TextArea
                    rows={2}
                    placeholder='[{"name":"id","type":"seq","min":1},{"name":"amount","type":"decimal","min":1,"max":999,"scale":2}]'
                    style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                  />
                </Form.Item>
              </Col>
            </Row>
          </div>
        );
      default:
        return null;
    }
  };

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "14px 18px" } }}>
        <div className="rustcdc-toolbar">
          <Space wrap size={8}>
            <Select
              allowClear
              placeholder={t("datasources.enginePlaceholder")}
              style={{ width: 190 }}
              value={engineFilter || undefined}
              onChange={(v) => setEngineFilter(v || "")}
              options={ENGINE_OPTIONS}
            />
            <Select
              allowClear
              placeholder="角色限制"
              style={{ width: 145 }}
              value={roleFilter || undefined}
              onChange={(v) => setRoleFilter(v || "")}
              options={ROLE_OPTIONS}
            />
            <Input.Search
              placeholder={t("datasources.searchPlaceholder")}
              style={{ width: 230 }}
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              onSearch={(val) => {
                setKeyword(val);
                setDebouncedKeyword(val);
              }}
              allowClear
            />
            <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
              {t("common.refresh")}
            </Button>
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {t("datasources.totalCount", { count: items.length })}
            </Typography.Text>
          </Space>
          <Space wrap size={8}>
            <Button icon={<DownloadOutlined />} onClick={handleExportAll}>
              {t("datasources.exportTemplate")}
            </Button>
            <Button icon={<UploadOutlined />} disabled={!canWriteDs} onClick={() => setImportOpen(true)}>
              {t("datasources.batchImport")}
            </Button>
            <Button type="primary" icon={<PlusOutlined />} disabled={!canWriteDs} onClick={openCreate}>
              {t("datasources.createBtn")}
            </Button>
          </Space>
        </div>

        <Table
          rowKey="id"
          loading={loading}
          dataSource={items}
          pagination={{
            pageSize: 12,
            showSizeChanger: true,
            showTotal: (total) => t("datasources.paginationTotal", { total }),
          }}
          columns={[
            {
              title: t("datasources.colName"),
              dataIndex: "name",
              render: (v: string, r: any) => (
                <Space size={8}>
                  <Typography.Text strong>{v}</Typography.Text>
                  <Tag color={r.env_tag === "prod" ? "red" : r.env_tag === "staging" ? "orange" : "blue"}>
                    {r.env_tag}
                  </Tag>
                </Space>
              ),
            },
            {
              title: t("datasources.colEngine"),
              dataIndex: "engine_type",
              width: 195,
              render: (v: string, r: any) => {
                const role = r.allowed_role || "both";
                return (
                  <Space size={4}>
                    <Tag color="geekblue">{v.toUpperCase()}</Tag>
                    {role === "source_only" && <Tag color="orange">仅源端</Tag>}
                    {role === "target_only" && <Tag color="purple">仅目标端</Tag>}
                  </Space>
                );
              },
            },
            {
              title: t("datasources.colEndpoint"),
              render: (_: any, r: any) => (
                <code style={{ fontSize: 12 }}>
                  {r.host}:{r.port}
                  {r.http_port ? ` (HTTP:${r.http_port})` : ""}
                </code>
              ),
            },
            {
              title: t("datasources.colDefaultDb"),
              dataIndex: "database_name",
              render: (v: string) => v || <Typography.Text type="secondary">-</Typography.Text>,
            },
            {
              title: t("datasources.colStatus"),
              dataIndex: "connection_status",
              width: 110,
              render: (st: string, r: any) => (
                <Tooltip title={r.last_test_message || t("datasources.untestedTip")}>
                  <Tag color={st === "connected" ? "green" : st === "failed" ? "red" : "default"}>
                    {st === "connected"
                      ? t("datasources.statusConnected")
                      : st === "failed"
                      ? t("datasources.statusFailed")
                      : t("datasources.statusUntested")}
                  </Tag>
                </Tooltip>
              ),
            },
            {
              title: t("common.actions"),
              width: 220,
              align: "right",
              render: (_: any, r: any) => (
                <div className="rustcdc-row-actions">
                  <Button type="link" size="small" onClick={() => handleTest(r)}>
                    {t("datasources.testBtn")}
                  </Button>
                  <Divider type="vertical" style={{ margin: "0 2px" }} />
                  <Button type="link" size="small" onClick={() => openExplorer(r)}>
                    {t("datasources.catalogBtn")}
                  </Button>
                  <Divider type="vertical" style={{ margin: "0 2px" }} />
                  <Button type="link" size="small" disabled={!canWriteDs} onClick={() => openEdit(r)}>
                    {t("common.edit")}
                  </Button>
                  <Divider type="vertical" style={{ margin: "0 2px" }} />
                  <Dropdown
                    placement="bottomRight"
                    menu={{
                      items: [
                        {
                          key: "clone",
                          icon: <CopyOutlined />,
                          label: "一键克隆",
                          disabled: !canWriteDs,
                          onClick: () => handleClone(r),
                        },
                        {
                          key: "node-test",
                          icon: <CloudServerOutlined />,
                          label: t("datasources.nodeTest"),
                          onClick: () => openNodeTestModal(r),
                        },
                        {
                          key: "preflight",
                          icon: <SafetyCertificateOutlined />,
                          label: t("datasources.preflight"),
                          onClick: () => handlePreflight(r),
                        },
                        { type: "divider" },
                        {
                          key: "delete",
                          icon: <DeleteOutlined />,
                          label: t("datasources.deleteItem"),
                          danger: true,
                          disabled: !canWriteDs,
                          onClick: () => {
                            modal.confirm({
                              title: t("datasources.deleteConfirmTitle", { name: r.name }),
                              content: t("datasources.deleteConfirmContent"),
                              okText: t("datasources.confirmDelete"),
                              okButtonProps: { danger: true },
                              onOk: async () => {
                                try {
                                  await api.delete(`/api/v1/projects/${currentProjectId}/data-sources/${r.id}`);
                                  message.success("已删除");
                                  notifyDataChanged("datasources");
                                  load();
                                } catch (e: any) {
                                  message.error(e.message || "删除失败");
                                }
                              },
                            });
                          },
                        },
                      ],
                    }}
                  >
                    <Button type="text" size="small" icon={<EllipsisOutlined />} />
                  </Dropdown>
                </div>
              ),
            },
          ]}
        />
      </Card>

      <Modal
        title={editing ? `编辑数据源 · ${editing.name}` : "新建异构数据源"}
        open={modalOpen}
        width={760}
        onCancel={() => setModalOpen(false)}
        onOk={handleSave}
        okText={editing ? "保存修改" : "创建数据源"}
        confirmLoading={saving}
      >
        <Form form={form} layout="vertical" requiredMark="optional">
          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">基础信息与连接地址</span>
            </div>
            <Row gutter={12}>
              <Col span={10}>
                <Form.Item name="name" label="数据源名称" rules={[{ required: true, message: "请输入数据源名称" }]}>
                  <Input placeholder="例如：prod-mysql-orders" />
                </Form.Item>
              </Col>
              <Col span={7}>
                <Form.Item name="engine_type" label="引擎类型" rules={[{ required: true, message: "请选择引擎" }]}>
                  <Select
                    disabled={Boolean(editing)}
                    options={ENGINE_OPTIONS}
                    onChange={(val) => {
                      const opt = ENGINE_OPTIONS.find((o) => o.value === val);
                      if (opt && !editing) {
                        form.setFieldsValue({
                          port: opt.defaultPort,
                          http_port: undefined,
                          protocol: undefined,
                          ...(ENGINE_DEFAULT_FIELDS[val] || {}),
                        });
                      }
                    }}
                  />
                </Form.Item>
              </Col>
              <Col span={3}>
                <Form.Item name="env_tag" label="环境">
                  <Select
                    options={[
                      { value: "prod", label: "生产" },
                      { value: "staging", label: "预发" },
                      { value: "dev", label: "开发" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={4}>
                <Form.Item name="allowed_role" label="角色护栏" tooltip="限制此数据源只能作源端或目标端，防止误选生产库写入">
                  <Select options={ROLE_OPTIONS} />
                </Form.Item>
              </Col>
            </Row>

            <Row gutter={12}>
              <Col span={selectedEngine === "doris" ? 12 : 16}>
                <Form.Item name="host" label="主机 / Endpoint" rules={[{ required: true, message: "请输入主机地址" }]}>
                  <Input placeholder="10.0.0.10 或 cos.ap-guangzhou.myqcloud.com" />
                </Form.Item>
              </Col>
              <Col span={selectedEngine === "doris" ? 6 : 8}>
                <Form.Item name="port" label="端口" rules={[{ required: true, message: "必填" }]}>
                  <InputNumber min={selectedEngine === "stream" ? 0 : 1} max={65535} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              {selectedEngine === "doris" && (
                <Col span={6}>
                  <Form.Item name="http_port" label="FE HTTP 端口">
                    <InputNumber placeholder="8030" style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
              )}
            </Row>

            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="database_name" label="默认库 / Bucket">
                  <Input placeholder="可选" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="username" label="用户名 / AccessKey">
                  <Input placeholder="请输入账号" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="password" label="密码 / SecretKey">
                  <Input.Password placeholder={editing ? "留空保持原密码不变" : "AES-256-GCM 加密存储"} />
                </Form.Item>
              </Col>
            </Row>
          </div>

          {renderEngineSpecificFields()}

          <div className="rustcdc-form-section">
            <div className="rustcdc-form-section-header">
              <span className="rustcdc-form-section-title">安全校验与备注</span>
            </div>
            <Row gutter={12} align="middle">
              <Col span={10}>
                <div className="rustcdc-switch-row">
                  <Typography.Text style={{ fontSize: 12.5, fontWeight: 500 }}>启用 TLS 证书校验</Typography.Text>
                  <Form.Item name="verify_ssl" valuePropName="checked" noStyle>
                    <Switch size="small" />
                  </Form.Item>
                </div>
              </Col>
              <Col span={14}>
                <Form.Item name="description" label="用途备注">
                  <Input placeholder="数据源所属业务域与用途说明" />
                </Form.Item>
              </Col>
            </Row>
          </div>

          <Collapse
            size="small"
            items={[
              {
                key: "raw_extra",
                forceRender: true,
                label: "高级自定义扩展参数 (JSON)",
                children: (
                  <Form.Item name="extra_config_text" style={{ marginBottom: 0 }}>
                    <Input.TextArea rows={3} style={{ fontFamily: "monospace", fontSize: 12 }} />
                  </Form.Item>
                ),
              },
            ]}
          />
        </Form>
      </Modal>

      {/* Cross-VPC Test via Agent Node Modal */}
      <Modal
        title={`通过执行节点测通 - ${nodeTestDs?.name || ""}`}
        open={nodeTestOpen}
        onCancel={() => {
          stopPolling();
          setNodeTestOpen(false);
        }}
        footer={[
          <Button
            key="close"
            onClick={() => {
              stopPolling();
              setNodeTestOpen(false);
            }}
          >
            关闭
          </Button>,
          <Button key="run" type="primary" loading={nodeTesting} onClick={runNodeTest}>
            发起节点侧检测
          </Button>,
        ]}
      >
        <Space direction="vertical" size={14} style={{ width: "100%" }}>
          <Typography.Text type="secondary">
            当数据源位于独立 VPC 或内网隔离区、控制面无法直连时，可通过部署在目标网段的 Agent 节点发起真实连接探测。
          </Typography.Text>
          <Select
            style={{ width: "100%" }}
            placeholder="选择执行节点"
            value={selectedNodeId}
            onChange={setSelectedNodeId}
            options={nodes.map((n) => ({
              value: n.id,
              label: `${n.name} (${n.host_ip || n.node_key}) [${n.status.toUpperCase()}]`,
            }))}
          />
          {nodeTesting && (
            <div style={{ textAlign: "center", padding: 12 }}>
              <Spin tip="已下发指令至 Agent，正在等待测通结果..." />
            </div>
          )}
          {nodeCmdResult && !nodeTesting && (
            <Alert
              showIcon
              type={
                nodeCmdResult.status === "done"
                  ? "success"
                  : nodeCmdResult.status === "failed"
                  ? "error"
                  : "info"
              }
              message={`指令状态：${String(nodeCmdResult.status || "").toUpperCase()}`}
              description={
                <div>
                  <div>{nodeCmdResult.message || JSON.stringify(nodeCmdResult.result || {})}</div>
                </div>
              }
            />
          )}
        </Space>
      </Modal>

      <Drawer
        title={preflightTitle}
        open={preflightOpen}
        onClose={() => setPreflightOpen(false)}
        width={620}
      >
        <List
          loading={preflightLoading}
          dataSource={preflightChecks}
          renderItem={(item: any) => (
            <List.Item>
              <List.Item.Meta
                avatar={
                  item.status === "pass" ? (
                    <CheckCircleOutlined style={{ color: "#52c41a", fontSize: 20 }} />
                  ) : item.status === "warn" ? (
                    <WarningOutlined style={{ color: "#faad14", fontSize: 20 }} />
                  ) : (
                    <CloseCircleOutlined style={{ color: "#ff4d4f", fontSize: 20 }} />
                  )
                }
                title={
                  <Space>
                    <span>{item.name}</span>
                    <Tag
                      color={
                        item.status === "pass"
                          ? "green"
                          : item.status === "warn"
                          ? "orange"
                          : "red"
                      }
                    >
                      {item.status.toUpperCase()}
                    </Tag>
                  </Space>
                }
                description={
                  <Space direction="vertical" style={{ width: "100%" }}>
                    <span>{item.detail}</span>
                    {item.fix_hint && <div className="code-block">{item.fix_hint}</div>}
                  </Space>
                }
              />
            </List.Item>
          )}
        />
      </Drawer>

      <Drawer
        title={`统一元数据目录 - ${explorerDs?.name || ""}`}
        open={explorerOpen}
        onClose={() => setExplorerOpen(false)}
        width="50vw"
      >
        <Space direction="vertical" size={16} style={{ width: "100%" }}>
          <Space wrap>
            <Select
              showSearch
              style={{ width: 260 }}
              placeholder="选择数据库 / Schema / Bucket"
              value={curNs || undefined}
              onChange={selectNamespace}
              options={namespaces.map((n) => ({ value: n, label: n }))}
            />
            <Select
              showSearch
              style={{ width: 320 }}
              placeholder="选择数据表 / Topic / 索引 / 集合"
              value={curRes || undefined}
              onChange={selectResource}
              options={resources.map((r) => ({ value: r, label: r }))}
            />
          </Space>

          {schemaInfo && (
            <Card
              size="small"
              title={`字段结构：${curNs}.${curRes} (主键: ${(schemaInfo.primary_keys || []).join(", ") || "无"})`}
            >
              <Table
                rowKey="name"
                size="small"
                loading={explorerLoading}
                pagination={false}
                dataSource={schemaInfo.columns || []}
                columns={[
                  { title: "列名", dataIndex: "name" },
                  { title: "原始类型", dataIndex: "column_type" },
                  {
                    title: "可空",
                    dataIndex: "nullable",
                    render: (v: boolean) => (v ? "YES" : "NO"),
                  },
                  { title: "默认值", dataIndex: "default_value" },
                  { title: "注释", dataIndex: "comment" },
                ]}
              />
            </Card>
          )}
        </Space>
      </Drawer>

      <Modal
        title="批量导入异构数据源模板 (JSON)"
        open={importOpen}
        width={680}
        onCancel={() => setImportOpen(false)}
        onOk={handleImportAll}
        confirmLoading={importing}
      >
        <Space direction="vertical" style={{ width: "100%" }}>
          <Typography.Text type="secondary">
            粘贴通过「导出模板」生成的 <code>rustcdc-datasources-v1</code> JSON，同名数据源默认自动跳过；导入后请按需补填生产环境密码。
          </Typography.Text>
          <Input.TextArea
            rows={10}
            style={{ fontFamily: "monospace", fontSize: 12 }}
            placeholder='{"format":"rustcdc-datasources-v1","items":[{"name":"prod-mysql","engine_type":"mysql","host":"10.0.0.10","port":3306}]}'
            value={importText}
            onChange={(e) => setImportText(e.target.value)}
          />
        </Space>
      </Modal>
    </div>
  );
};
