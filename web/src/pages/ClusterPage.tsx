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

export const ClusterPage: React.FC = () => {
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
      message.error(e.message || "加载集群信息失败");
    } finally {
      setLoading(false);
    }
  }, [message]);

  useEffect(() => {
    load();
  }, [load]);

  const openDeployScript = async (nodeId: number) => {
    try {
      const res = await api.get(`/api/v1/nodes/${nodeId}/deploy-script`);
      setDeployData(res);
      setDeployOpen(true);
    } catch (e: any) {
      message.error(e.message || "获取部署脚本失败");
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
      message.error(e.message || "加载节点监控趋势失败");
    } finally {
      setMetricsLoading(false);
    }
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card
        title="集成资源组 (Resource Groups)"
        extra={
          <Space>
            <Button icon={<ReloadOutlined />} onClick={load}>
              刷新
            </Button>
            <Button type="primary" icon={<PlusOutlined />} onClick={() => setRgOpen(true)}>
              新建资源组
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
            { title: "资源组名称", dataIndex: "name", render: (v: string) => <strong>{v}</strong> },
            { title: "类型", dataIndex: "group_type", render: (v: string) => <Tag color="blue">{v}</Tag> },
            { title: "组最大并发槽位", dataIndex: "max_concurrency" },
            {
              title: "节点健康",
              render: (_: any, r: any) => (
                <Tag color={r.online_node_count > 0 ? "green" : "default"}>
                  {r.online_node_count} 在线 / 共 {r.node_count}
                </Tag>
              ),
            },
            { title: "描述", dataIndex: "description" },
            {
              title: "操作",
              width: 100,
              render: (_: any, r: any) => (
                <Popconfirm
                  title="确认删除该资源组？"
                  onConfirm={async () => {
                    try {
                      await api.delete(`/api/v1/resource-groups/${r.id}`);
                      message.success("已删除");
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
        title="分布式执行节点 (rustcdc agent)"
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
            注册执行节点
          </Button>
        }
      >
        <Table
          rowKey="id"
          loading={loading}
          dataSource={nodes}
          columns={[
            {
              title: "节点名称",
              render: (_: any, r: any) => (
                <Space direction="vertical" size={0}>
                  <Typography.Text strong>{r.name}</Typography.Text>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    {r.node_key} · {r.host_ip || "未上报 IP"} ({r.hostname || "-"})
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: "状态",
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
              title: "槽位使用",
              render: (_: any, r: any) => (
                <Progress
                  percent={Math.round(((r.used_slots || 0) * 100) / Math.max(1, r.max_slots || 1))}
                  size="small"
                  format={() => `${r.used_slots}/${r.max_slots}`}
                />
              ),
            },
            {
              title: "CPU / 内存",
              render: (_: any, r: any) => (
                <span>
                  CPU {(r.cpu_usage || 0).toFixed(1)}% · MEM {r.mem_usage_mb || 0}/{r.mem_total_mb || 0} MB
                </span>
              ),
            },
            { title: "版本", dataIndex: "version", render: (v: string) => v || "-" },
            { title: "最近心跳", dataIndex: "last_heartbeat_at", width: 180 },
            {
              title: "操作",
              width: 360,
              render: (_: any, r: any) => (
                <Space size={4} wrap>
                  <Button
                    size="small"
                    icon={<LineChartOutlined />}
                    onClick={() => openNodeMetrics(r)}
                  >
                    监控
                  </Button>
                  <Button size="small" icon={<CodeOutlined />} onClick={() => openDeployScript(r.id)}>
                    部署脚本
                  </Button>
                  {r.status !== "draining" ? (
                    <Button
                      size="small"
                      onClick={async () => {
                        await api.put(`/api/v1/nodes/${r.id}`, { status: "draining" });
                        message.success("已切换为排水模式，正在迁移实时任务");
                        load();
                      }}
                    >
                      排水
                    </Button>
                  ) : (
                    <Button
                      size="small"
                      type="primary"
                      ghost
                      onClick={async () => {
                        await api.put(`/api/v1/nodes/${r.id}`, { status: "online" });
                        message.success("已恢复调度");
                        load();
                      }}
                    >
                      恢复
                    </Button>
                  )}
                  <Popconfirm
                    title="轮换密钥后需更新该节点配置并重启 Agent，确认？"
                    onConfirm={async () => {
                      const res = await api.post(`/api/v1/nodes/${r.id}/rotate-secret`);
                      Modal.info({
                        title: "新节点密钥（请妥善保存）",
                        content: <div className="code-block">{res.node_secret}</div>,
                      });
                    }}
                  >
                    <Button size="small" icon={<KeyOutlined />} />
                  </Popconfirm>
                  <Popconfirm
                    title="确认删除该节点？"
                    onConfirm={async () => {
                      try {
                        await api.delete(`/api/v1/nodes/${r.id}`);
                        message.success("节点已删除");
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
        title={`节点资源监控趋势 - ${metricsNode?.name || ""}`}
        open={metricsOpen}
        onClose={() => setMetricsOpen(false)}
        width={780}
        extra={
          metricsNode && (
            <Button
              size="small"
              icon={<ReloadOutlined />}
              loading={metricsLoading}
              onClick={() => openNodeMetrics(metricsNode)}
            >
              刷新
            </Button>
          )
        }
      >
        {metricsNode && (
          <Space direction="vertical" size={16} style={{ width: "100%" }}>
            <Descriptions bordered size="small" column={2}>
              <Descriptions.Item label="Node Key">{metricsNode.node_key}</Descriptions.Item>
              <Descriptions.Item label="状态">
                <Tag color={metricsNode.status === "online" ? "green" : "orange"}>
                  {metricsNode.status}
                </Tag>
              </Descriptions.Item>
              <Descriptions.Item label="主机 / IP">
                {metricsNode.hostname || "-"} ({metricsNode.host_ip || "-"})
              </Descriptions.Item>
              <Descriptions.Item label="并发槽位">
                {metricsNode.used_slots}/{metricsNode.max_slots}
              </Descriptions.Item>
              <Descriptions.Item label="当前 CPU">
                {(metricsNode.cpu_usage || 0).toFixed(1)}%
              </Descriptions.Item>
              <Descriptions.Item label="当前内存">
                {metricsNode.mem_usage_mb || 0} / {metricsNode.mem_total_mb || 0} MB
              </Descriptions.Item>
            </Descriptions>

            <Card size="small" title="CPU 使用率 & 内存占用趋势">
              <MetricsChart
                height={280}
                timestamps={nodeMetrics.map((m) => m.ts)}
                leftAxisName="CPU (%)"
                rightAxisName="内存 (MB)"
                series={[
                  {
                    name: "CPU 负载",
                    unit: "%",
                    data: nodeMetrics.map((m) => Number((m.cpu_pct || 0).toFixed(1))),
                    color: "#fa541c",
                    area: true,
                    yAxisIndex: 0,
                  },
                  {
                    name: "内存占用",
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
        title="新建资源组"
        open={rgOpen}
        onCancel={() => setRgOpen(false)}
        onOk={async () => {
          const v = await rgForm.validateFields();
          try {
            await api.post("/api/v1/resource-groups", v);
            message.success("资源组已创建");
            setRgOpen(false);
            rgForm.resetFields();
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={rgForm} layout="vertical">
          <Form.Item name="name" label="名称" rules={[{ required: true }]}>
            <Input placeholder="例如：realtime-prod-vpc-a" />
          </Form.Item>
          <Form.Item name="group_type" label="用途类型" initialValue="mixed">
            <Select
              options={[
                { value: "mixed", label: "混合（实时+离线）" },
                { value: "realtime", label: "实时专用" },
                { value: "offline", label: "离线专用" },
              ]}
            />
          </Form.Item>
          <Form.Item name="max_concurrency" label="最大并发槽位" initialValue={32}>
            <InputNumber min={1} max={512} style={{ width: "100%" }} />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title="注册新执行节点"
        open={nodeOpen}
        onCancel={() => setNodeOpen(false)}
        onOk={async () => {
          const v = await nodeForm.validateFields();
          try {
            const res = await api.post("/api/v1/nodes", v);
            message.success("节点已注册");
            setNodeOpen(false);
            load();
            openDeployScript(res.id);
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={nodeForm} layout="vertical">
          <Form.Item name="resource_group_id" label="所属资源组" rules={[{ required: true }]}>
            <Select options={groups.map((g) => ({ value: g.id, label: g.name }))} />
          </Form.Item>
          <Form.Item name="name" label="节点名称" rules={[{ required: true }]}>
            <Input placeholder="例如：agent-shanghai-01" />
          </Form.Item>
          <Form.Item name="max_slots" label="最大并行 Worker 槽位数" initialValue={24}>
            <InputNumber min={1} max={256} style={{ width: "100%" }} />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title="一键部署执行节点 (纯出站 HTTPS + HMAC，无需开放入站端口)"
        open={deployOpen}
        width={760}
        onCancel={() => setDeployOpen(false)}
        footer={<Button onClick={() => setDeployOpen(false)}>关闭</Button>}
      >
        <Tabs
          items={[
            {
              key: "cli",
              label: "二进制直接启动",
              children: <div className="code-block">{deployData?.cli_command}</div>,
            },
            {
              key: "docker",
              label: "Docker 启动",
              children: <div className="code-block">{deployData?.docker_command}</div>,
            },
            {
              key: "systemd",
              label: "Systemd 守护服务",
              children: <div className="code-block">{deployData?.systemd_unit}</div>,
            },
          ]}
        />
      </Modal>
    </Space>
  );
};
