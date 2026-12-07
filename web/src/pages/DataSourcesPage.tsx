import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Col,
  Collapse,
  Drawer,
  Form,
  Input,
  InputNumber,
  List,
  Modal,
  Popconfirm,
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
  ApiOutlined,
  CheckCircleOutlined,
  CloseCircleOutlined,
  CloudServerOutlined,
  DeleteOutlined,
  EditOutlined,
  EyeOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

const ENGINE_OPTIONS = [
  { value: "mysql", label: "MySQL / MariaDB / TiDB", defaultPort: 3306 },
  { value: "doris", label: "Apache Doris / StarRocks", defaultPort: 9030 },
  { value: "postgres", label: "PostgreSQL", defaultPort: 5432 },
  { value: "elasticsearch", label: "Elasticsearch / OpenSearch", defaultPort: 9200 },
  { value: "kafka", label: "Apache Kafka / Redpanda / CKafka", defaultPort: 9092 },
  { value: "mongodb", label: "MongoDB", defaultPort: 27017 },
  { value: "cos", label: "S3 / 腾讯云 COS / MinIO", defaultPort: 443 },
  { value: "redis", label: "Redis", defaultPort: 6379 },
];

const MANAGED_EXTRA_KEYS: Record<string, string[]> = {
  mysql: ["charset", "server_id"],
  doris: ["stream_load_format", "be_http_hosts"],
  postgres: ["cdc_mode", "replication_slot", "publication_name", "watermark_column"],
  elasticsearch: ["index_prefix", "api_key"],
  kafka: ["brokers", "sasl_mechanism", "sasl_username", "sasl_password", "codec"],
  mongodb: ["mongo_uri", "replica_set", "auth_source"],
  cos: ["region", "bucket", "format", "path_style"],
  redis: ["db", "data_structure", "key_template", "ttl_secs"],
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
  const { currentProjectId } = useAuth();
  const { message } = AntdApp.useApp();
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [engineFilter, setEngineFilter] = useState<string>("");
  const [keyword, setKeyword] = useState("");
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

  const stopPolling = () => {
    if (pollTimerRef.current !== null) {
      window.clearTimeout(pollTimerRef.current);
      pollTimerRef.current = null;
    }
  };

  useEffect(() => {
    return () => stopPolling();
  }, []);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const qs = new URLSearchParams();
      if (engineFilter) qs.set("engine_type", engineFilter);
      if (keyword) qs.set("keyword", keyword);
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources?${qs.toString()}`,
      );
      setItems(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载数据源失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, engineFilter, keyword, message]);

  useEffect(() => {
    load();
  }, [load]);

  const openCreate = () => {
    setEditing(null);
    form.resetFields();
    form.setFieldsValue({
      engine_type: "mysql",
      env_tag: "prod",
      port: 3306,
      verify_ssl: false,
      ex_charset: "utf8mb4",
      ex_cdc_mode: "pgoutput",
      ex_stream_load_format: "json",
      ex_codec: "json",
      ex_auth_source: "admin",
      ex_format: "parquet",
      ex_db: 0,
      ex_data_structure: "hash",
      ex_key_template: "{table}:{id}",
      ex_ttl_secs: 0,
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
      ...structuredFields,
      extra_config_text: JSON.stringify(customExtra, null, 2),
    });
    setModalOpen(true);
  };

  const handleSave = async () => {
    if (!currentProjectId) return;
    const vals = await form.validateFields();
    let baseExtra: Record<string, any> = {};
    try {
      baseExtra = vals.extra_config_text?.trim() ? JSON.parse(vals.extra_config_text) : {};
    } catch {
      message.error("自定义扩展 JSON 格式非法");
      return;
    }
    const extra_config = buildExtraConfigFromForm(vals.engine_type, vals, baseExtra);
    const payload = {
      name: vals.name,
      engine_type: vals.engine_type,
      env_tag: vals.env_tag,
      protocol: vals.protocol || null,
      host: vals.host,
      port: vals.port,
      http_port: vals.http_port || null,
      database_name: vals.database_name || "",
      username: vals.username || "",
      password: vals.password,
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
      load();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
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
    setNodeTesting(true);
    setNodeCmdResult({ status: "pending", message: "正在下发跨节点测通指令..." });
    try {
      const res = await api.post(`/api/v1/nodes/${selectedNodeId}/test-datasource`, {
        data_source_id: nodeTestDs.id,
      });
      const cmdId = res.command_id;
      let attempts = 0;
      const poll = async () => {
        attempts += 1;
        try {
          const st = await api.get(`/api/v1/commands/${cmdId}`);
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
          setNodeTesting(false);
          setNodeCmdResult({ status: "failed", message: err.message || "查询指令结果失败" });
        }
      };
      pollTimerRef.current = window.setTimeout(poll, 600);
    } catch (e: any) {
      setNodeTesting(false);
      setNodeCmdResult({ status: "failed", message: e.message || "下发指令失败" });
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
          <Card size="small" title="MySQL / MariaDB / TiDB 专属参数" style={{ marginBottom: 16 }}>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_charset" label="连接字符集">
                  <Input placeholder="utf8mb4" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_server_id" label="默认 Binlog server_id（可选）">
                  <InputNumber style={{ width: "100%" }} placeholder="留空自动分配" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        );
      case "doris":
        return (
          <Card size="small" title="Apache Doris / StarRocks 专属参数" style={{ marginBottom: 16 }}>
            <Row gutter={12}>
              <Col span={10}>
                <Form.Item name="ex_stream_load_format" label="Stream Load 格式">
                  <Select
                    options={[
                      { value: "json", label: "JSON (推荐)" },
                      { value: "csv", label: "CSV" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={14}>
                <Form.Item name="ex_be_http_hosts" label="BE HTTP 直连地址（可选，逗号分隔）">
                  <Input placeholder="例如：10.0.0.11:8040,10.0.0.12:8040" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        );
      case "postgres":
        return (
          <Card size="small" title="PostgreSQL 逻辑复制与增量参数" style={{ marginBottom: 16 }}>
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
                <Form.Item name="ex_publication_name" label="发布名称 (publication_name)">
                  <Input placeholder="例如：rustcdc_pub_all（留空自动创建）" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_watermark_column" label="水位线列名（仅轮询模式）">
                  <Input placeholder="例如：updated_at" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        );
      case "elasticsearch":
        return (
          <Card size="small" title="Elasticsearch / OpenSearch 专属参数" style={{ marginBottom: 16 }}>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="protocol" label="协议">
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
                <Form.Item name="ex_api_key" label="API Key（可选）">
                  <Input.Password placeholder="加密存储" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        );
      case "kafka":
        return (
          <Card size="small" title="Kafka / Redpanda / CKafka 专属参数" style={{ marginBottom: 16 }}>
            <Form.Item name="ex_brokers" label="Bootstrap Brokers（多节点逗号分隔，留空使用上方主机:端口）">
              <Input placeholder="10.0.0.1:9092,10.0.0.2:9092,10.0.0.3:9092" />
            </Form.Item>
            <Row gutter={12}>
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
            <Form.Item name="ex_codec" label="消息序列化协议 (Codec)">
              <Select
                options={[
                  { value: "json", label: "Flat JSON" },
                  { value: "debezium_json", label: "Debezium CDC Envelope JSON" },
                  { value: "canal_json", label: "Canal JSON" },
                ]}
              />
            </Form.Item>
          </Card>
        );
      case "mongodb":
        return (
          <Card size="small" title="MongoDB 专属参数" style={{ marginBottom: 16 }}>
            <Form.Item name="ex_mongo_uri" label="完整 Connection URI（可选，填写后优先于 Host/Port）">
              <Input placeholder="mongodb://user:pass@host1:27017,host2:27017/?replicaSet=rs0" />
            </Form.Item>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="ex_replica_set" label="副本集名称 (replicaSet)">
                  <Input placeholder="rs0（开启 Change Streams 必需）" />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="ex_auth_source" label="认证库 (authSource)">
                  <Input placeholder="admin" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        );
      case "cos":
        return (
          <Card size="small" title="S3 / 腾讯云 COS / MinIO 专属参数" style={{ marginBottom: 16 }}>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="ex_region" label="Region 区域">
                  <Input placeholder="ap-guangzhou / us-east-1" />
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
                    ]}
                  />
                </Form.Item>
              </Col>
            </Row>
            <Form.Item name="ex_path_style" label="强制 Path-Style 访问（MinIO 推荐开启）" valuePropName="checked">
              <Switch />
            </Form.Item>
          </Card>
        );
      case "redis":
        return (
          <Card size="small" title="Redis 写入模板与数据结构" style={{ marginBottom: 16 }}>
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
          </Card>
        );
      default:
        return null;
    }
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card>
        <div style={{ display: "flex", justifyContent: "space-between", flexWrap: "wrap", gap: 12 }}>
          <Space wrap>
            <Select
              allowClear
              placeholder="按引擎筛选"
              style={{ width: 200 }}
              value={engineFilter || undefined}
              onChange={(v) => setEngineFilter(v || "")}
              options={ENGINE_OPTIONS}
            />
            <Input.Search
              placeholder="搜索名称 / 主机 / 库名"
              style={{ width: 240 }}
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              onSearch={load}
              allowClear
            />
            <Button icon={<ReloadOutlined />} onClick={load}>
              刷新
            </Button>
          </Space>
          <Button type="primary" icon={<PlusOutlined />} onClick={openCreate}>
            新建数据源
          </Button>
        </div>
      </Card>

      <Card>
        <Table
          rowKey="id"
          loading={loading}
          dataSource={items}
          columns={[
            {
              title: "数据源名称",
              dataIndex: "name",
              render: (v: string, r: any) => (
                <Space>
                  <Typography.Text strong>{v}</Typography.Text>
                  <Tag color={r.env_tag === "prod" ? "red" : "blue"}>{r.env_tag}</Tag>
                </Space>
              ),
            },
            {
              title: "引擎类型",
              dataIndex: "engine_type",
              render: (v: string) => <Tag color="geekblue">{v.toUpperCase()}</Tag>,
            },
            {
              title: "连接地址",
              render: (_: any, r: any) => (
                <span>
                  {r.host}:{r.port}
                  {r.http_port ? ` (HTTP:${r.http_port})` : ""}
                </span>
              ),
            },
            { title: "默认库/Bucket", dataIndex: "database_name" },
            {
              title: "连通状态",
              dataIndex: "connection_status",
              render: (st: string, r: any) => (
                <Tooltip title={r.last_test_message || "尚未测试"}>
                  <Tag color={st === "connected" ? "green" : st === "failed" ? "red" : "default"}>
                    {st === "connected" ? "已连通" : st === "failed" ? "异常" : "未测试"}
                  </Tag>
                </Tooltip>
              ),
            },
            {
              title: "操作",
              width: 410,
              render: (_: any, r: any) => (
                <Space size={4} wrap>
                  <Button size="small" icon={<ApiOutlined />} onClick={() => handleTest(r)}>
                    直连测通
                  </Button>
                  <Button
                    size="small"
                    icon={<CloudServerOutlined />}
                    onClick={() => openNodeTestModal(r)}
                  >
                    节点测通
                  </Button>
                  <Button
                    size="small"
                    icon={<SafetyCertificateOutlined />}
                    onClick={() => handlePreflight(r)}
                  >
                    体检
                  </Button>
                  <Button size="small" icon={<EyeOutlined />} onClick={() => openExplorer(r)}>
                    元数据
                  </Button>
                  <Button size="small" icon={<EditOutlined />} onClick={() => openEdit(r)} />
                  <Popconfirm
                    title="确认删除该数据源？"
                    onConfirm={async () => {
                      try {
                        await api.delete(`/api/v1/projects/${currentProjectId}/data-sources/${r.id}`);
                        message.success("已删除");
                        load();
                      } catch (e: any) {
                        message.error(e.message || "删除失败");
                      }
                    }}
                  >
                    <Button size="small" danger icon={<DeleteOutlined />} />
                  </Popconfirm>
                </Space>
              ),
            },
          ]}
        />
      </Card>

      <Modal
        title={editing ? `编辑数据源 - ${editing.name}` : "新建异构数据源"}
        open={modalOpen}
        width={720}
        onCancel={() => setModalOpen(false)}
        onOk={handleSave}
        confirmLoading={saving}
      >
        <Form form={form} layout="vertical">
          <Row gutter={12}>
            <Col span={16}>
              <Form.Item name="name" label="数据源名称" rules={[{ required: true }]}>
                <Input placeholder="例如：prod-mysql-orders" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="env_tag" label="环境标签">
                <Select
                  options={[
                    { value: "prod", label: "生产" },
                    { value: "staging", label: "预发" },
                    { value: "dev", label: "开发" },
                  ]}
                />
              </Form.Item>
            </Col>
          </Row>

          <Form.Item name="engine_type" label="引擎类型" rules={[{ required: true }]}>
            <Select
              options={ENGINE_OPTIONS}
              onChange={(val) => {
                const opt = ENGINE_OPTIONS.find((o) => o.value === val);
                if (opt && !editing) {
                  form.setFieldValue("port", opt.defaultPort);
                  if (val === "doris") form.setFieldValue("http_port", 8030);
                }
              }}
            />
          </Form.Item>

          <Row gutter={12}>
            <Col span={selectedEngine === "doris" ? 12 : 16}>
              <Form.Item name="host" label="主机 / Endpoint" rules={[{ required: true }]}>
                <Input placeholder="10.0.0.10 或 cos.ap-guangzhou.myqcloud.com" />
              </Form.Item>
            </Col>
            <Col span={selectedEngine === "doris" ? 6 : 8}>
              <Form.Item name="port" label="端口" rules={[{ required: true }]}>
                <InputNumber style={{ width: "100%" }} />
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
              <Form.Item name="database_name" label="默认库 / Bucket / DB">
                <Input placeholder="可选" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="username" label="用户名 / AccessKey">
                <Input />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="password" label="密码 / SecretKey">
                <Input.Password placeholder={editing ? "保持 ******** 不变" : "AES-256-GCM 加密存储"} />
              </Form.Item>
            </Col>
          </Row>

          {renderEngineSpecificFields()}

          <Row gutter={12} align="middle">
            <Col span={8}>
              <Form.Item name="verify_ssl" label="启用 TLS 证书校验" valuePropName="checked">
                <Switch />
              </Form.Item>
            </Col>
            <Col span={16}>
              <Form.Item name="description" label="备注">
                <Input placeholder="数据源用途说明" />
              </Form.Item>
            </Col>
          </Row>

          <Collapse
            size="small"
            items={[
              {
                key: "raw_extra",
                label: "高级自定义扩展参数 (JSON)",
                children: (
                  <Form.Item name="extra_config_text" style={{ marginBottom: 0 }}>
                    <Input.TextArea rows={3} style={{ fontFamily: "monospace" }} />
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
        width={780}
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
    </Space>
  );
};
