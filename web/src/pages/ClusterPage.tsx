import React, { useCallback, useEffect, useState } from "react";
import {
  CodeOutlined,
  DeleteOutlined,
  KeyOutlined,
  LineChartOutlined,
  PlusOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Descriptions,
  Drawer,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Progress,
  Select,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import { MetricsChart } from "../components/MetricsChart";
import { useI18n } from "../i18n";

export const ClusterPage: React.FC = () => {
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [groups, setGroups] = useState<any[]>([]);
  const [nodes, setNodes] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  const [rgOpen, setRgOpen] = useState(false);
  const [rgForm] = Form.useForm();
  const [nodeOpen, setNodeOpen] = useState(false);
  const [nodeForm] = Form.useForm();

  const [deployOpen, setDeployOpen] = useState(false);
  const [deployData, setDeployData] = useState<any>(null);

  // Node Metrics Drawer
  const [metricsOpen, setMetricsOpen] = useState(false);
  const [metricsNode, setMetricsNode] = useState<any | null>(null);
  const [nodeMetrics, setNodeMetrics] = useState<any[]>([]);
  const [metricsLoading, setMetricsLoading] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [gRes, nRes] = await Promise.all([
        api.get("/api/v1/resource-groups"),
        api.get("/api/v1/nodes"),
      ]);
      setGroups(gRes.items || []);
      setNodes(nRes.items || []);
    } catch (e: any) {
      message.error(e.message || t("cluster.loadFailed"));
    } finally {
      setLoading(false);
    }
  }, [message, t]);

  useEffect(() => {
    load();
  }, [load]);

  const openDeployScript = async (nodeId: number) => {
    try {
      const res = await api.get(`/api/v1/nodes/${nodeId}/deploy-script`);
      setDeployData(res);
      setDeployOpen(true);
    } catch (e: any) {
      message.error(e.message || t("cluster.deployScriptFailed"));
    }
  };

  const openNodeMetrics = async (node: any) => {
    setMetricsNode(node);
    setMetricsOpen(true);
    setMetricsLoading(true);
    try {
      const res = await api.get(`/api/v1/nodes/${node.id}/metrics`);
      setNodeMetrics(res.items || []);
    } catch (e: any) {
      message.error(e.message || t("cluster.nodeMetricsFailed"));
    } finally {
      setMetricsLoading(false);
    }
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card
        title={t("cluster.rgCardTitle")}
        extra={
          <Space>
            <Button icon={<ReloadOutlined />} onClick={load}>
              {t("common.refresh")}
            </Button>
            <Button type="primary" icon={<PlusOutlined />} onClick={() => setRgOpen(true)}>
              {t("cluster.newRg")}
            </Button>
          </Space>
        }
      >
        <Table
          rowKey="id"
          size="middle"
          loading={loading}
          pagination={false}
          dataSource={groups}
          columns={[
            { title: t("cluster.colRgName"), dataIndex: "name", render: (v: string) => <strong>{v}</strong> },
            { title: t("common.type"), dataIndex: "group_type", render: (v: string) => <Tag color="blue">{v}</Tag> },
            { title: t("cluster.colRgMaxConcurrency"), dataIndex: "max_concurrency" },
            {
              title: t("cluster.colNodeHealth"),
              render: (_: any, r: any) => (
                <Tag color={r.online_node_count > 0 ? "green" : "default"}>
                  {t("cluster.onlineOfTotal", { online: r.online_node_count, total: r.node_count })}
                </Tag>
              ),
            },
            { title: t("common.description"), dataIndex: "description" },
            {
              title: t("common.actions"),
              width: 100,
              render: (_: any, r: any) => (
                <Popconfirm
                  title={t("cluster.deleteRgConfirm")}
                  onConfirm={async () => {
                    try {
                      await api.delete(`/api/v1/resource-groups/${r.id}`);
                      message.success(t("cluster.deleted"));
                      load();
                    } catch (e: any) {
                      message.error(e.message);
                    }
                  }}
                >
                  <Button size="small" danger icon={<DeleteOutlined />} disabled={r.name === "default"} />
                </Popconfirm>
              ),
            },
          ]}
        />
      </Card>

      <Card
        title={t("cluster.nodesCardTitle")}
        extra={
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={() => {
              nodeForm.resetFields();
              nodeForm.setFieldsValue({ resource_group_id: groups[0]?.id, max_slots: 24 });
              setNodeOpen(true);
            }}
          >
            {t("cluster.registerNode")}
          </Button>
        }
      >
        <Table
          rowKey="id"
          loading={loading}
          dataSource={nodes}
          columns={[
            {
              title: t("cluster.colNodeName"),
              render: (_: any, r: any) => (
                <Space direction="vertical" size={0}>
                  <Typography.Text strong>{r.name}</Typography.Text>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    {r.node_key} · {r.host_ip || t("cluster.unreportedIp")} ({r.hostname || "-"})
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: t("common.status"),
              dataIndex: "status",
              render: (s: string) => (
                <Tag
                  color={
                    s === "online"
                      ? "green"
                      : s === "draining" || s === "restarting"
                      ? "orange"
                      : "red"
                  }
                >
                  {s}
                </Tag>
              ),
            },
            {
              title: t("cluster.colSlots"),
              render: (_: any, r: any) => (
                <Progress
                  percent={Math.round(((r.used_slots || 0) * 100) / Math.max(1, r.max_slots || 1))}
                  size="small"
                  format={() => `${r.used_slots}/${r.max_slots}`}
                />
              ),
            },
            {
              title: t("cluster.colCpuMem"),
              render: (_: any, r: any) => (
                <span>
                  CPU {(r.cpu_usage || 0).toFixed(1)}% · MEM {r.mem_usage_mb || 0}/{r.mem_total_mb || 0} MB
                </span>
              ),
            },
            { title: t("cluster.colVersion"), dataIndex: "version", render: (v: string) => v || "-" },
            { title: t("cluster.colHeartbeat"), dataIndex: "last_heartbeat_at", width: 180 },
            {
              title: t("common.actions"),
              width: 360,
              render: (_: any, r: any) => (
                <Space size={4} wrap>
                  <Button
                    size="small"
                    icon={<LineChartOutlined />}
                    onClick={() => openNodeMetrics(r)}
                  >
                    {t("cluster.metricsBtn")}
                  </Button>
                  <Button size="small" icon={<CodeOutlined />} onClick={() => openDeployScript(r.id)}>
                    {t("cluster.deployScriptBtn")}
                  </Button>
                  {r.status !== "draining" ? (
                    <Button
                      size="small"
                      onClick={async () => {
                        await api.put(`/api/v1/nodes/${r.id}`, { status: "draining" });
                        message.success(t("cluster.drainSuccess"));
                        load();
                      }}
                    >
                      {t("cluster.drainBtn")}
                    </Button>
                  ) : (
                    <Button
                      size="small"
                      type="primary"
                      ghost
                      onClick={async () => {
                        await api.put(`/api/v1/nodes/${r.id}`, { status: "online" });
                        message.success(t("cluster.resumeSuccess"));
                        load();
                      }}
                    >
                      {t("cluster.resumeBtn")}
                    </Button>
                  )}
                  <Popconfirm
                    title={t("cluster.rotateConfirm")}
                    onConfirm={async () => {
                      const res = await api.post(`/api/v1/nodes/${r.id}/rotate-secret`);
                      Modal.info({
                        title: t("cluster.rotateModalTitle"),
                        content: <div className="code-block">{res.node_secret}</div>,
                      });
                    }}
                  >
                    <Button size="small" icon={<KeyOutlined />} />
                  </Popconfirm>
                  <Popconfirm
                    title={t("cluster.deleteNodeConfirm")}
                    onConfirm={async () => {
                      try {
                        await api.delete(`/api/v1/nodes/${r.id}`);
                        message.success(t("cluster.nodeDeleted"));
                        load();
                      } catch (e: any) {
                        message.error(e.message);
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

      {/* Node Metrics Drawer */}
      <Drawer
        title={t("cluster.metricsDrawerTitle", { name: metricsNode?.name || "" })}
        open={metricsOpen}
        onClose={() => setMetricsOpen(false)}
        width="50vw"
        extra={
          metricsNode && (
            <Button
              size="small"
              icon={<ReloadOutlined />}
              loading={metricsLoading}
              onClick={() => openNodeMetrics(metricsNode)}
            >
              {t("common.refresh")}
            </Button>
          )
        }
      >
        {metricsNode && (
          <Space direction="vertical" size={16} style={{ width: "100%" }}>
            <Descriptions bordered size="small" column={2}>
              <Descriptions.Item label="Node Key">{metricsNode.node_key}</Descriptions.Item>
              <Descriptions.Item label={t("common.status")}>
                <Tag color={metricsNode.status === "online" ? "green" : "orange"}>
                  {metricsNode.status}
                </Tag>
              </Descriptions.Item>
              <Descriptions.Item label={t("cluster.descHostIp")}>
                {metricsNode.hostname || "-"} ({metricsNode.host_ip || "-"})
              </Descriptions.Item>
              <Descriptions.Item label={t("cluster.descSlots")}>
                {metricsNode.used_slots}/{metricsNode.max_slots}
              </Descriptions.Item>
              <Descriptions.Item label={t("cluster.descCpu")}>
                {(metricsNode.cpu_usage || 0).toFixed(1)}%
              </Descriptions.Item>
              <Descriptions.Item label={t("cluster.descMem")}>
                {metricsNode.mem_usage_mb || 0} / {metricsNode.mem_total_mb || 0} MB
              </Descriptions.Item>
            </Descriptions>

            <Card size="small" title={t("cluster.chartTitle")}>
              <MetricsChart
                height={280}
                timestamps={nodeMetrics.map((m) => m.ts)}
                leftAxisName="CPU (%)"
                rightAxisName={t("cluster.chartMemAxis")}
                series={[
                  {
                    name: t("cluster.chartSeriesCpu"),
                    unit: "%",
                    data: nodeMetrics.map((m) => Number((m.cpu_pct || 0).toFixed(1))),
                    color: "#fa541c",
                    area: true,
                    yAxisIndex: 0,
                  },
                  {
                    name: t("cluster.chartSeriesMem"),
                    unit: "MB",
                    data: nodeMetrics.map((m) => Number((m.rss_mb || 0).toFixed(0))),
                    color: "#1677ff",
                    yAxisIndex: 1,
                  },
                ]}
              />
            </Card>
          </Space>
        )}
      </Drawer>

      <Modal
        title={t("cluster.newRg")}
        open={rgOpen}
        onCancel={() => setRgOpen(false)}
        onOk={async () => {
          const v = await rgForm.validateFields();
          try {
            await api.post("/api/v1/resource-groups", v);
            message.success(t("cluster.rgCreated"));
            setRgOpen(false);
            rgForm.resetFields();
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={rgForm} layout="vertical">
          <Form.Item name="name" label={t("common.name")} rules={[{ required: true }]}>
            <Input placeholder={t("cluster.rgNamePlaceholder")} />
          </Form.Item>
          <Form.Item name="group_type" label={t("cluster.rgTypeLabel")} initialValue="mixed">
            <Select
              options={[
                { value: "mixed", label: t("cluster.rgTypeMixed") },
                { value: "realtime", label: t("cluster.rgTypeRealtime") },
                { value: "offline", label: t("cluster.rgTypeOffline") },
              ]}
            />
          </Form.Item>
          <Form.Item name="max_concurrency" label={t("cluster.rgMaxSlotsLabel")} initialValue={32}>
            <InputNumber min={1} max={512} style={{ width: "100%" }} />
          </Form.Item>
          <Form.Item name="description" label={t("common.description")}>
            <Input />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={t("cluster.registerNodeModalTitle")}
        open={nodeOpen}
        onCancel={() => setNodeOpen(false)}
        onOk={async () => {
          const v = await nodeForm.validateFields();
          try {
            const res = await api.post("/api/v1/nodes", v);
            message.success(t("cluster.nodeRegistered"));
            setNodeOpen(false);
            load();
            openDeployScript(res.id);
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={nodeForm} layout="vertical">
          <Form.Item name="resource_group_id" label={t("cluster.nodeGroupLabel")} rules={[{ required: true }]}>
            <Select options={groups.map((g) => ({ value: g.id, label: g.name }))} />
          </Form.Item>
          <Form.Item name="name" label={t("cluster.colNodeName")} rules={[{ required: true }]}>
            <Input placeholder={t("cluster.nodeNamePlaceholder")} />
          </Form.Item>
          <Form.Item name="max_slots" label={t("cluster.nodeMaxSlotsLabel")} initialValue={24}>
            <InputNumber min={1} max={256} style={{ width: "100%" }} />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={t("cluster.deployModalTitle")}
        open={deployOpen}
        width={760}
        onCancel={() => setDeployOpen(false)}
        footer={<Button onClick={() => setDeployOpen(false)}>{t("common.close")}</Button>}
      >
        <Tabs
          items={[
            {
              key: "cli",
              label: t("cluster.deployTabCli"),
              children: <div className="code-block">{deployData?.cli_command}</div>,
            },
            {
              key: "docker",
              label: t("cluster.deployTabDocker"),
              children: <div className="code-block">{deployData?.docker_command}</div>,
            },
            {
              key: "systemd",
              label: t("cluster.deployTabSystemd"),
              children: <div className="code-block">{deployData?.systemd_unit}</div>,
            },
          ]}
        />
      </Modal>
    </Space>
  );
};
