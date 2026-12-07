import React, { useEffect, useState, useCallback } from "react";
import {
  AlertOutlined,
  ClusterOutlined,
  DatabaseOutlined,
  ReloadOutlined,
  SyncOutlined,
  ThunderboltOutlined,
} from "@ant-design/icons";
import { Button, Card, Col, Row, Space, Statistic, Table, Tag, Typography } from "antd";
import { useNavigate } from "react-router-dom";
import { api } from "../api/client";
import { MetricsChart } from "../components/MetricsChart";
import { useAuth } from "../context/AuthContext";

const STATUS_COLORS: Record<string, string> = {
  running_incremental: "green",
  running_snapshot: "processing",
  running: "green",
  starting: "blue",
  paused: "default",
  stopped: "default",
  failed: "red",
  recovering: "orange",
  draft: "default",
  submitted: "cyan",
};

export const OverviewPage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const navigate = useNavigate();
  const [loading, setLoading] = useState(false);
  const [data, setData] = useState<any>(null);
  const [series, setSeries] = useState<any[]>([]);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const [ovRes, mRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/overview`),
        api.get(`/api/v1/projects/${currentProjectId}/metrics/overview`).catch(() => ({ items: [] })),
      ]);
      setData(ovRes);
      setSeries(mRes.items || []);
    } finally {
      setLoading(false);
    }
  }, [currentProjectId]);

  useEffect(() => {
    load();
    const t = setInterval(load, 10000);
    return () => clearInterval(t);
  }, [load]);

  const formatBps = (bps: number) => {
    if (!bps) return "0 B/s";
    if (bps > 1024 * 1024) return `${(bps / (1024 * 1024)).toFixed(2)} MB/s`;
    if (bps > 1024) return `${(bps / 1024).toFixed(1)} KB/s`;
    return `${bps.toFixed(0)} B/s`;
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <Typography.Title level={4} style={{ margin: 0 }}>
            数据集成全景概览
          </Typography.Title>
          <Typography.Text type="secondary">
            实时监控异构同步作业吞吐、延迟、执行节点健康与活跃告警状态
          </Typography.Text>
        </div>
        <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
          刷新数据
        </Button>
      </div>

      <Row gutter={[16, 16]}>
        <Col xs={24} sm={12} lg={6}>
          <Card hoverable onClick={() => navigate("/realtime")}>
            <Statistic
              title="实时同步作业 (运行中 / 总计)"
              value={data?.realtime_running ?? 0}
              suffix={`/ ${data?.realtime_total ?? 0}`}
              prefix={<SyncOutlined style={{ color: "#1677ff" }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              异常作业：{data?.realtime_failed ?? 0} · 离线作业：{data?.offline_total ?? 0}
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="平台实时总吞吐 (RPS)"
              value={Math.round(data?.total_rps ?? 0)}
              suffix="行/秒"
              prefix={<ThunderboltOutlined style={{ color: "#13c2c2" }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              实时字节带宽：{formatBps(data?.total_bps ?? 0)}
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card hoverable onClick={() => navigate("/cluster")}>
            <Statistic
              title="执行节点 (在线 / 总注册)"
              value={data?.nodes_online ?? 0}
              suffix={`/ ${data?.nodes_total ?? 0}`}
              prefix={<ClusterOutlined style={{ color: "#52c41a" }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              已纳管数据源：{data?.datasource_total ?? 0} 个
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card hoverable onClick={() => navigate("/alerts")}>
            <Statistic
              title="活跃触发告警"
              value={data?.firing_alerts ?? 0}
              valueStyle={{ color: (data?.firing_alerts ?? 0) > 0 ? "#cf1322" : "#3f8600" }}
              prefix={<AlertOutlined />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              点击进入独立告警中心处理
            </Typography.Text>
          </Card>
        </Col>
      </Row>

      <Row gutter={[16, 16]}>
        <Col xs={24} lg={12}>
          <Card size="small" title="项目吞吐速率趋势 (RPS & KB/s)">
            <MetricsChart
              height={230}
              timestamps={series.map((s) => s.ts)}
              leftAxisName="RPS"
              rightAxisName="KB/s"
              series={[
                {
                  name: "实时吞吐",
                  unit: "行/s",
                  data: series.map((s) => Number((s.rps || 0).toFixed(1))),
                  color: "#1677ff",
                  area: true,
                  yAxisIndex: 0,
                },
                {
                  name: "字节带宽",
                  unit: "KB/s",
                  data: series.map((s) => Number(((s.bps || 0) / 1024).toFixed(1))),
                  color: "#52c41a",
                  yAxisIndex: 1,
                },
              ]}
            />
          </Card>
        </Col>
        <Col xs={24} lg={12}>
          <Card size="small" title="项目同步延迟与背压趋势">
            <MetricsChart
              height={230}
              timestamps={series.map((s) => s.ts)}
              leftAxisName="延迟(s)"
              rightAxisName="背压(%)"
              series={[
                {
                  name: "业务延迟",
                  unit: "s",
                  data: series.map((s) => Number(((s.business_lag_ms || 0) / 1000).toFixed(1))),
                  color: "#faad14",
                  yAxisIndex: 0,
                },
                {
                  name: "传输延迟",
                  unit: "s",
                  data: series.map((s) => Number(((s.transport_lag_ms || 0) / 1000).toFixed(1))),
                  color: "#722ed1",
                  yAxisIndex: 0,
                },
                {
                  name: "Worker 背压",
                  unit: "%",
                  data: series.map((s) => Number((s.backpressure_pct || 0).toFixed(1))),
                  color: "#ff4d4f",
                  area: true,
                  yAxisIndex: 1,
                },
              ]}
            />
          </Card>
        </Col>
      </Row>

      <Card
        title="实时同步作业健康看板"
        extra={
          <Space>
            <Button size="small" icon={<DatabaseOutlined />} onClick={() => navigate("/datasources")}>
              管理数据源
            </Button>
            <Button size="small" type="primary" onClick={() => navigate("/realtime")}>
              进入实时同步中心
            </Button>
          </Space>
        }
      >
        <Table
          rowKey="id"
          size="middle"
          loading={loading}
          dataSource={data?.realtime_tasks || []}
          pagination={false}
          columns={[
            { title: "任务名称", dataIndex: "name", key: "name" },
            {
              title: "同步链路",
              dataIndex: "direction",
              render: (v: string) => <Tag color="geekblue">{v.toUpperCase()}</Tag>,
            },
            {
              title: "状态",
              dataIndex: "status",
              render: (s: string) => <Tag color={STATUS_COLORS[s] || "default"}>{s}</Tag>,
            },
            {
              title: "实时吞吐 (RPS)",
              dataIndex: "rps",
              render: (v: number) => `${Math.round(v || 0)} 行/秒`,
            },
            {
              title: "带宽",
              dataIndex: "bps",
              render: (v: number) => formatBps(v || 0),
            },
            {
              title: "业务延迟",
              dataIndex: "business_lag_ms",
              render: (ms: number) => {
                const secs = Math.round((ms || 0) / 1000);
                return (
                  <Tag color={secs > 60 ? "orange" : "green"}>
                    {secs < 60 ? `${secs}s` : `${(secs / 60).toFixed(1)}m`}
                  </Tag>
                );
              },
            },
          ]}
        />
      </Card>
    </Space>
  );
};
