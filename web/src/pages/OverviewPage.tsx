import React, { useEffect, useState, useCallback, useRef } from "react";
import {
  AlertOutlined,
  ArrowRightOutlined,
  ClusterOutlined,
  DatabaseOutlined,
  PartitionOutlined,
  PlusOutlined,
  ReloadOutlined,
  SyncOutlined,
  ThunderboltOutlined,
} from "@ant-design/icons";
import { App as AntdApp, Button, Card, Col, Row, Space, Table, Tag, Typography } from "antd";
import { useNavigate } from "react-router-dom";
import { api } from "../api/client";
import { MetricsChart } from "../components/MetricsChart";
import { useAuth } from "../context/AuthContext";
import { useTabActive, useTabs } from "../context/TabsContext";
import { useI18n, type MessageKey } from "../i18n";

const STATUS_META: Record<string, { color: string; labelKey: MessageKey }> = {
  running_incremental: { color: "green", labelKey: "overview.status.running_incremental" },
  running_snapshot: { color: "processing", labelKey: "overview.status.running_snapshot" },
  running: { color: "green", labelKey: "overview.status.running" },
  starting: { color: "blue", labelKey: "overview.status.starting" },
  pausing: { color: "orange", labelKey: "overview.status.pausing" },
  paused: { color: "default", labelKey: "overview.status.paused" },
  stopped: { color: "default", labelKey: "overview.status.stopped" },
  failed: { color: "red", labelKey: "overview.status.failed" },
  recovering: { color: "orange", labelKey: "overview.status.recovering" },
  draft: { color: "default", labelKey: "overview.status.draft" },
  submitted: { color: "cyan", labelKey: "overview.status.submitted" },
};

export const OverviewPage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const { openRealtimeCreateTab } = useTabs();
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const isTabActive = useTabActive();
  const navigate = useNavigate();
  const [loading, setLoading] = useState(false);
  const [data, setData] = useState<any>(null);
  const [series, setSeries] = useState<any[]>([]);
  const reqSeqRef = useRef(0);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    const seq = ++reqSeqRef.current;
    setLoading(true);
    try {
      const [ovRes, mRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/overview`),
        api.get(`/api/v1/projects/${currentProjectId}/metrics/overview`).catch(() => ({ items: [] })),
      ]);
      if (seq !== reqSeqRef.current) return;
      setData(ovRes);
      setSeries(mRes.items || []);
    } catch (e: any) {
      if (seq !== reqSeqRef.current) return;
      message.error(e?.message || "加载总览数据失败");
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    if (!isTabActive) return;
    if (!document.hidden) {
      load();
    }
    const timer = setInterval(() => {
      if (!document.hidden) {
        load();
      }
    }, 10000);
    const onVisChange = () => {
      if (!document.hidden) {
        load();
      }
    };
    document.addEventListener("visibilitychange", onVisChange);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", onVisChange);
      reqSeqRef.current += 1;
    };
  }, [isTabActive, load]);

  const formatBps = (bps: number) => {
    if (!bps) return "0 B/s";
    if (bps > 1024 * 1024) return `${(bps / (1024 * 1024)).toFixed(2)} MB/s`;
    if (bps > 1024) return `${(bps / 1024).toFixed(1)} KB/s`;
    return `${bps.toFixed(0)} B/s`;
  };

  const firingAlerts = data?.firing_alerts ?? 0;

  return (
    <div className="rustcdc-page">
      <div className="rustcdc-page-header" style={{ marginBottom: -4 }}>
        <Space size={8} align="center">
          <span className="rustcdc-header-db-dot" />
          <Typography.Text type="secondary" style={{ fontSize: 12.5 }}>
            {t("overview.liveHint")}
          </Typography.Text>
        </Space>
        <Space size={8}>
          <Button icon={<PartitionOutlined />} onClick={() => navigate("/lineage")}>
            {t("nav.lineage")}
          </Button>
          <Button icon={<DatabaseOutlined />} onClick={() => navigate("/datasources")}>
            {t("nav.datasources")}
          </Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={openRealtimeCreateTab}>
            {t("realtime.createBtn")}
          </Button>
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            {t("common.refresh")}
          </Button>
        </Space>
      </div>

      <Row gutter={[14, 14]}>
        <Col xs={24} sm={12} lg={6}>
          <Card
            className="rustcdc-kpi-card"
            styles={{ body: { padding: "16px 18px" } }}
            style={{ cursor: "pointer" }}
            onClick={() => navigate("/realtime")}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start" }}>
              <div>
                <div style={{ fontSize: 12.5, color: "#64748b", fontWeight: 500 }}>
                  {t("overview.realtimeTasks")}
                </div>
                <div style={{ marginTop: 6, display: "flex", alignItems: "baseline", gap: 6 }}>
                  <span style={{ fontSize: 26, fontWeight: 700, color: "var(--rcdc-text)", lineHeight: 1.1 }}>
                    {data?.realtime_running ?? 0}
                  </span>
                  <span style={{ fontSize: 13, color: "#94a3b8" }}>
                    {t("overview.runningOf", { total: data?.realtime_total ?? 0 })}
                  </span>
                </div>
              </div>
              <div className="rustcdc-kpi-icon" style={{ background: "var(--rcdc-kpi-blue-bg)", color: "#3b82f6" }}>
                <SyncOutlined />
              </div>
            </div>
            <div style={{ marginTop: 12, paddingTop: 10, borderTop: "1px solid var(--rcdc-divider)", fontSize: 12, color: "var(--rcdc-text-muted)", display: "flex", justifyContent: "space-between" }}>
              <span>{t("overview.failedTasks", { count: data?.realtime_failed ?? 0 })}</span>
              <span>{t("overview.offlineTasks", { count: data?.offline_total ?? 0 })}</span>
            </div>
          </Card>
        </Col>

        <Col xs={24} sm={12} lg={6}>
          <Card
            className="rustcdc-kpi-card"
            styles={{ body: { padding: "16px 18px" } }}
            style={{ cursor: "pointer" }}
            onClick={() => navigate("/runs")}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start" }}>
              <div>
                <div style={{ fontSize: 12.5, color: "#64748b", fontWeight: 500 }}>
                  {t("overview.totalThroughput")}
                </div>
                <div style={{ marginTop: 6, display: "flex", alignItems: "baseline", gap: 6 }}>
                  <span style={{ fontSize: 26, fontWeight: 700, color: "var(--rcdc-text)", lineHeight: 1.1 }}>
                    {Math.round(data?.total_rps ?? 0).toLocaleString()}
                  </span>
                  <span style={{ fontSize: 13, color: "#94a3b8" }}>{t("overview.rowsPerSec")}</span>
                </div>
              </div>
              <div className="rustcdc-kpi-icon" style={{ background: "var(--rcdc-kpi-cyan-bg)", color: "#06b6d4" }}>
                <ThunderboltOutlined />
              </div>
            </div>
            <div style={{ marginTop: 12, paddingTop: 10, borderTop: "1px solid var(--rcdc-divider)", fontSize: 12, color: "var(--rcdc-text-muted)", display: "flex", justifyContent: "space-between" }}>
              <span>{t("overview.byteBandwidth")}</span>
              <span style={{ fontWeight: 600, color: "var(--rcdc-text-strong)" }}>{formatBps(data?.total_bps ?? 0)}</span>
            </div>
          </Card>
        </Col>

        <Col xs={24} sm={12} lg={6}>
          <Card
            className="rustcdc-kpi-card"
            styles={{ body: { padding: "16px 18px" } }}
            style={{ cursor: "pointer" }}
            onClick={() => navigate("/cluster")}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start" }}>
              <div>
                <div style={{ fontSize: 12.5, color: "#64748b", fontWeight: 500 }}>
                  {t("overview.clusterNodes")}
                </div>
                <div style={{ marginTop: 6, display: "flex", alignItems: "baseline", gap: 6 }}>
                  <span style={{ fontSize: 26, fontWeight: 700, color: "var(--rcdc-text)", lineHeight: 1.1 }}>
                    {data?.nodes_online ?? 0}
                  </span>
                  <span style={{ fontSize: 13, color: "#94a3b8" }}>
                    {t("overview.onlineOf", { total: data?.nodes_total ?? 0 })}
                  </span>
                </div>
              </div>
              <div className="rustcdc-kpi-icon" style={{ background: "var(--rcdc-kpi-green-bg)", color: "#16a34a" }}>
                <ClusterOutlined />
              </div>
            </div>
            <div style={{ marginTop: 12, paddingTop: 10, borderTop: "1px solid var(--rcdc-divider)", fontSize: 12, color: "var(--rcdc-text-muted)", display: "flex", justifyContent: "space-between" }}>
              <span>{t("overview.managedDatasources")}</span>
              <span style={{ fontWeight: 600, color: "var(--rcdc-text-strong)" }}>
                {t("overview.countUnit", { count: data?.datasource_total ?? 0 })}
              </span>
            </div>
          </Card>
        </Col>

        <Col xs={24} sm={12} lg={6}>
          <Card
            className="rustcdc-kpi-card"
            styles={{ body: { padding: "16px 18px" } }}
            style={{ cursor: "pointer" }}
            onClick={() => navigate("/alerts")}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start" }}>
              <div>
                <div style={{ fontSize: 12.5, color: "#64748b", fontWeight: 500 }}>
                  {t("overview.firingAlerts")}
                </div>
                <div style={{ marginTop: 6, display: "flex", alignItems: "baseline", gap: 6 }}>
                  <span
                    style={{
                      fontSize: 26,
                      fontWeight: 700,
                      color: firingAlerts > 0 ? "#dc2626" : "#16a34a",
                      lineHeight: 1.1,
                    }}
                  >
                    {firingAlerts}
                  </span>
                  <span style={{ fontSize: 13, color: "#94a3b8" }}>
                    {firingAlerts > 0 ? t("overview.pendingAlerts") : t("overview.healthyStatus")}
                  </span>
                </div>
              </div>
              <div
                className="rustcdc-kpi-icon"
                style={{
                  background: firingAlerts > 0 ? "var(--rcdc-kpi-red-bg)" : "var(--rcdc-kpi-green-bg)",
                  color: firingAlerts > 0 ? "#ef4444" : "#16a34a",
                }}
              >
                <AlertOutlined />
              </div>
            </div>
            <div style={{ marginTop: 12, paddingTop: 10, borderTop: "1px solid var(--rcdc-divider)", fontSize: 12, color: "var(--rcdc-text-muted)", display: "flex", justifyContent: "space-between", alignItems: "center" }}>
              <span>{t("overview.goAlertCenter")}</span>
              <ArrowRightOutlined style={{ fontSize: 11 }} />
            </div>
          </Card>
        </Col>
      </Row>

      <Row gutter={[14, 14]}>
        <Col xs={24} lg={12}>
          <Card size="small" title={t("overview.throughputChartTitle")}>
            <MetricsChart
              height={224}
              timestamps={series.map((s) => s.ts)}
              leftAxisName="RPS"
              rightAxisName="KB/s"
              series={[
                {
                  name: t("overview.seriesRps"),
                  unit: t("overview.seriesRpsUnit"),
                  data: series.map((s) => Number((s.rps || 0).toFixed(1))),
                  color: "#2563eb",
                  area: true,
                  yAxisIndex: 0,
                },
                {
                  name: t("overview.seriesBandwidth"),
                  unit: "KB/s",
                  data: series.map((s) => Number(((s.bps || 0) / 1024).toFixed(1))),
                  color: "#16a34a",
                  yAxisIndex: 1,
                },
              ]}
            />
          </Card>
        </Col>
        <Col xs={24} lg={12}>
          <Card size="small" title={t("overview.lagChartTitle")}>
            <MetricsChart
              height={224}
              timestamps={series.map((s) => s.ts)}
              leftAxisName={t("overview.lagLeftAxis")}
              rightAxisName={t("overview.lagRightAxis")}
              series={[
                {
                  name: t("overview.seriesBizLag"),
                  unit: "s",
                  data: series.map((s) => Number(((s.business_lag_ms || 0) / 1000).toFixed(1))),
                  color: "#d97706",
                  yAxisIndex: 0,
                },
                {
                  name: t("overview.seriesTransportLag"),
                  unit: "s",
                  data: series.map((s) => Number(((s.transport_lag_ms || 0) / 1000).toFixed(1))),
                  color: "#7c3aed",
                  yAxisIndex: 0,
                },
                {
                  name: t("overview.seriesBackpressure"),
                  unit: "%",
                  data: series.map((s) => Number((s.backpressure_pct || 0).toFixed(1))),
                  color: "#dc2626",
                  area: true,
                  yAxisIndex: 1,
                },
              ]}
            />
          </Card>
        </Col>
      </Row>

      <Card
        size="small"
        title={t("overview.healthBoardTitle")}
        extra={
          <Button size="small" type="primary" onClick={() => navigate("/realtime")}>
            {t("overview.enterRealtime")}
          </Button>
        }
      >
        <Table
          rowKey="id"
          size="middle"
          loading={loading}
          dataSource={data?.realtime_tasks || []}
          pagination={false}
          columns={[
            {
              title: t("overview.colTaskName"),
              dataIndex: "name",
              key: "name",
              render: (v: string) => <Typography.Text strong>{v}</Typography.Text>,
            },
            {
              title: t("overview.colPipeline"),
              dataIndex: "direction",
              render: (v: string) => <Tag color="geekblue">{v.toUpperCase()}</Tag>,
            },
            {
              title: t("overview.colStatus"),
              dataIndex: "status",
              render: (s: string) => {
                const meta = STATUS_META[s];
                return <Tag color={meta?.color || "default"}>{meta ? t(meta.labelKey) : s}</Tag>;
              },
            },
            {
              title: t("overview.colRps"),
              dataIndex: "rps",
              align: "right",
              render: (v: number) => `${Math.round(v || 0).toLocaleString()} ${t("overview.rowsPerSec")}`,
            },
            {
              title: t("overview.colBandwidth"),
              dataIndex: "bps",
              align: "right",
              render: (v: number) => formatBps(v || 0),
            },
            {
              title: t("overview.colBizLag"),
              dataIndex: "business_lag_ms",
              align: "right",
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
    </div>
  );
};
