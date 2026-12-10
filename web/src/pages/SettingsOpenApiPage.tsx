import React, { useCallback, useEffect, useState } from "react";
import {
  ApiOutlined,
  CheckCircleTwoTone,
  CloseCircleTwoTone,
  CopyOutlined,
  DownloadOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Descriptions,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useI18n } from "../i18n";

interface OpenApiEndpointRow {
  key: string;
  method: string;
  path: string;
  summary: string;
}

export const SettingsOpenApiPage: React.FC = () => {
  const { currentProjectId, dbDialect, schemaVersion, version } = useAuth();
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [engines, setEngines] = useState<any[]>([]);
  const [openapiRaw, setOpenapiRaw] = useState<any | null>(null);
  const [endpoints, setEndpoints] = useState<OpenApiEndpointRow[]>([]);
  const [metricsText, setMetricsText] = useState<string>("");
  const [migrationInfo, setMigrationInfo] = useState<any | null>(null);
  const [loading, setLoading] = useState(false);

  const origin = typeof window !== "undefined" ? window.location.origin : "http://localhost:8080";

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [engRes, oasRes, migRes, promResp] = await Promise.all([
        api.get("/api/v1/engines"),
        api.get("/api/v1/openapi.json"),
        api.get("/api/v1/system/migrations").catch(() => null),
        fetch("/metrics")
          .then((r) => (r.ok ? r.text() : ""))
          .catch(() => ""),
      ]);
      setEngines(engRes.items || []);
      setOpenapiRaw(oasRes);
      setMigrationInfo(migRes);
      setMetricsText(promResp);

      const rows: OpenApiEndpointRow[] = [];
      const paths = oasRes?.paths || {};
      for (const [p, methods] of Object.entries<any>(paths)) {
        for (const [m, info] of Object.entries<any>(methods || {})) {
          rows.push({
            key: `${m}:${p}`,
            method: m.toUpperCase(),
            path: p,
            summary: info?.summary || "",
          });
        }
      }
      setEndpoints(rows);
    } catch (e: any) {
      message.error(e.message || t("settings.loadFailed"));
    } finally {
      setLoading(false);
    }
  }, [message, t]);

  useEffect(() => {
    load();
  }, [load]);

  const promScrapeYaml = `scrape_configs:
  - job_name: 'rustcdc'
    scrape_interval: 15s
    metrics_path: /metrics
    # 若控制面配置了 RUSTCDC_METRICS_TOKEN，取消下行注释：
    # authorization:
    #   credentials: 'your-metrics-bearer-token'
    static_configs:
      - targets: ['${origin.replace(/^https?:\/\//, "")}']`;

  const cliOpsSnippet = `# 1. 主密钥在线安全轮换（先 dry-run 预检，再正式重加密全库凭据）
rustcdc rotate-master-key --db "$RUSTCDC_DATABASE_URL" \\
  --old-key "$OLD_MASTER_KEY" --new-key "$NEW_MASTER_KEY" --dry-run
rustcdc rotate-master-key --db "$RUSTCDC_DATABASE_URL" \\
  --old-key "$OLD_MASTER_KEY" --new-key "$NEW_MASTER_KEY"

# 2. CI/CD GitOps 离线静态校验导出的任务 JSON（Schema、互斥规则、WHERE、Cron）
rustcdc validate ./orders-sync.rustcdc.json

# 3. 节点计划维护滚动重启保护（不触发误漂移和误告警）
rustcdc maintenance --api-url "${origin}" --node-key "$NODE_KEY" --node-secret "$NODE_SECRET" --action enter_restart --ttl-secs 180`;

  const downloadGrafanaDashboard = async () => {
    try {
      const resp = await fetch("/api/v1/grafana-dashboard.json");
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const text = await resp.text();
      const blob = new Blob([text], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = "rustcdc-grafana-dashboard.json";
      a.click();
      URL.revokeObjectURL(url);
      message.success(t("settings.grafanaDownloaded"));
    } catch (e: any) {
      message.error(e.message || t("settings.downloadFailed"));
    }
  };

  const curlExample = `# 1. 在「用户与权限 (IAM)」创建个人访问令牌 (PAT: rcdc_pat_...)
export RUSTCDC_TOKEN="rcdc_pat_xxxxxxxxxxxx"
export RUSTCDC_URL="${origin}"
export PROJECT_ID="${currentProjectId ?? 1}"

# 2. 触发指定离线同步任务立即执行（Airflow / DolphinScheduler / CI 集成）
curl -sS -X POST "$RUSTCDC_URL/api/v1/projects/$PROJECT_ID/tasks/1/run-now" \\
  -H "Authorization: Bearer $RUSTCDC_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{"biz_date": "2026-12-07"}'

# 3. 发起历史区间补数
curl -sS -X POST "$RUSTCDC_URL/api/v1/projects/$PROJECT_ID/tasks/1/backfill" \\
  -H "Authorization: Bearer $RUSTCDC_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{"start_date": "2026-12-01", "end_date": "2026-12-07"}'`;

  const boolIcon = (v: boolean) =>
    v ? (
      <CheckCircleTwoTone twoToneColor="#52c41a" />
    ) : (
      <CloseCircleTwoTone twoToneColor="#d9d9d9" />
    );

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card
        title={t("settings.overviewTitle")}
        extra={
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            {t("common.refresh")}
          </Button>
        }
      >
        <Descriptions bordered size="small" column={3}>
          <Descriptions.Item label={t("settings.platformVersion")}>RustCDC v{version}</Descriptions.Item>
          <Descriptions.Item label={t("settings.license")}>
            <Tag color="green">Apache-2.0</Tag>
          </Descriptions.Item>
          <Descriptions.Item label={t("settings.metaDb")}>
            <Space size={6}>
              <Tag color="blue">{dbDialect.toUpperCase()}</Tag>
              {schemaVersion && <Tag color="cyan">Schema: {schemaVersion}</Tag>}
            </Space>
          </Descriptions.Item>
          <Descriptions.Item label={t("settings.openapiUrl")}>
            <code>{origin}/api/v1/openapi.json</code>
          </Descriptions.Item>
          <Descriptions.Item label={t("settings.prometheusUrl")}>
            <code>{origin}/metrics</code>
          </Descriptions.Item>
          <Descriptions.Item label={t("settings.healthzUrl")}>
            <code>{origin}/healthz</code>
          </Descriptions.Item>
        </Descriptions>
      </Card>

      <Card>
        <Tabs
          items={[
            {
              key: "migrations",
              label: t("settings.tabMigrations", {
                applied: migrationInfo?.migrations?.applied_count ?? 0,
                total: migrationInfo?.migrations?.total_count ?? 0,
              }),
              children: (
                <Space direction="vertical" size={14} style={{ width: "100%" }}>
                  <Descriptions bordered size="small" column={{ xs: 1, sm: 2 }}>
                    <Descriptions.Item label={t("settings.dbType")}>
                      <Tag color="blue">{(migrationInfo?.db_dialect || dbDialect).toUpperCase()}</Tag>
                    </Descriptions.Item>
                    <Descriptions.Item label={t("settings.migrationStatus")}>
                      {migrationInfo?.migrations?.up_to_date ? (
                        <Tag color="success">{t("settings.upToDate")}</Tag>
                      ) : (
                        <Tag color="warning">{t("settings.pendingMigrations")}</Tag>
                      )}
                    </Descriptions.Item>
                    <Descriptions.Item label={t("settings.maskedDbUrl")} span={2}>
                      <code>{migrationInfo?.masked_database_url || "-"}</code>
                    </Descriptions.Item>
                    <Descriptions.Item label={t("settings.configPath")}>
                      <code>{migrationInfo?.config_path || t("settings.configPathFallback")}</code>
                    </Descriptions.Item>
                    <Descriptions.Item label={t("settings.embeddedAgent")}>
                      {migrationInfo?.embedded_agent ? (
                        <Tag color="green">{t("common.enabled")}</Tag>
                      ) : (
                        <Tag>{t("common.disabled")}</Tag>
                      )}
                    </Descriptions.Item>
                  </Descriptions>
                  <Table
                    rowKey="version"
                    size="small"
                    pagination={false}
                    dataSource={migrationInfo?.migrations?.items || []}
                    columns={[
                      {
                        title: t("settings.colMigVersion"),
                        dataIndex: "version",
                        width: 190,
                        render: (v: string) => <Tag color="cyan">{v}</Tag>,
                      },
                      { title: t("settings.colMigDesc"), dataIndex: "description" },
                      {
                        title: t("settings.colMigChecksum"),
                        dataIndex: "checksum",
                        width: 170,
                        render: (c: string) => <code>{c}</code>,
                      },
                      {
                        title: t("common.status"),
                        dataIndex: "applied",
                        width: 100,
                        render: (ok: boolean) =>
                          ok ? (
                            <Tag color="green">{t("settings.migApplied")}</Tag>
                          ) : (
                            <Tag color="orange">{t("settings.migPending")}</Tag>
                          ),
                      },
                      {
                        title: t("settings.colMigTime"),
                        dataIndex: "applied_at",
                        width: 210,
                        render: (ts?: string | null) => ts || "-",
                      },
                    ]}
                  />
                </Space>
              ),
            },
            {
              key: "openapi",
              label: t("settings.tabOpenApi", { count: endpoints.length }),
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                    <Typography.Text type="secondary">
                      {t("settings.openApiHint")} <code>Authorization: Bearer rcdc_pat_*</code>
                    </Typography.Text>
                    <Button
                      icon={<DownloadOutlined />}
                      onClick={() => {
                        if (!openapiRaw) return;
                        const blob = new Blob([JSON.stringify(openapiRaw, null, 2)], {
                          type: "application/json",
                        });
                        const url = URL.createObjectURL(blob);
                        const a = document.createElement("a");
                        a.href = url;
                        a.download = "rustcdc-openapi-3.1.json";
                        a.click();
                        URL.revokeObjectURL(url);
                      }}
                    >
                      {t("settings.downloadOpenApi")}
                    </Button>
                  </div>
                  <Table
                    rowKey="key"
                    size="small"
                    pagination={{ pageSize: 15 }}
                    dataSource={endpoints}
                    columns={[
                      {
                        title: "Method",
                        dataIndex: "method",
                        width: 90,
                        render: (m: string) => (
                          <Tag
                            color={
                              m === "GET"
                                ? "blue"
                                : m === "POST"
                                ? "green"
                                : m === "PUT"
                                ? "orange"
                                : "red"
                            }
                          >
                            {m}
                          </Tag>
                        ),
                      },
                      {
                        title: "Endpoint Path",
                        dataIndex: "path",
                        render: (p: string) => <code>{p}</code>,
                      },
                      { title: t("settings.colEndpointSummary"), dataIndex: "summary" },
                    ]}
                  />
                </Space>
              ),
            },
            {
              key: "engines",
              label: t("settings.tabEngines", { count: engines.length }),
              children: (
                <Table
                  rowKey="engine"
                  size="small"
                  pagination={false}
                  dataSource={engines}
                  columns={[
                    {
                      title: t("settings.colEngine"),
                      render: (_: any, r: any) => (
                        <Space>
                          <Tag color="geekblue">{r.engine.toUpperCase()}</Tag>
                          <span>{r.label}</span>
                        </Space>
                      ),
                    },
                    { title: t("settings.colCategory"), dataIndex: "category", width: 95 },
                    { title: t("settings.colRtSrc"), dataIndex: "realtime_source", align: "center", render: boolIcon },
                    { title: t("settings.colRtTgt"), dataIndex: "realtime_target", align: "center", render: boolIcon },
                    { title: t("settings.colOffSrc"), dataIndex: "offline_source", align: "center", render: boolIcon },
                    { title: t("settings.colOffTgt"), dataIndex: "offline_target", align: "center", render: boolIcon },
                    { title: t("settings.colDdl"), dataIndex: "supports_ddl", align: "center", render: boolIcon },
                    { title: t("settings.colReconcile"), dataIndex: "supports_reconcile", align: "center", render: boolIcon },
                    { title: t("settings.colEos"), dataIndex: "supports_exactly_once", align: "center", render: boolIcon },
                    { title: t("settings.colRtMode"), dataIndex: "realtime_mode" },
                  ]}
                />
              ),
            },
            {
              key: "prometheus",
              label: t("settings.tabPrometheus"),
              children: (
                <Space direction="vertical" size={14} style={{ width: "100%" }}>
                  <Card
                    size="small"
                    title={t("settings.promCardTitle")}
                    extra={
                      <Space>
                        <Button size="small" icon={<DownloadOutlined />} onClick={downloadGrafanaDashboard}>
                          {t("settings.downloadGrafana")}
                        </Button>
                        <Button
                          size="small"
                          icon={<CopyOutlined />}
                          onClick={() => {
                            navigator.clipboard?.writeText(promScrapeYaml);
                            message.success(t("settings.copiedConfig"));
                          }}
                        >
                          {t("common.copy")}
                        </Button>
                      </Space>
                    }
                  >
                    <div className="code-block">{promScrapeYaml}</div>
                  </Card>
                  <Card size="small" title={t("settings.metricsSnapshotTitle")}>
                    <div className="code-block" style={{ maxHeight: 300, overflowY: "auto" }}>
                      {metricsText || t("settings.noMetrics")}
                    </div>
                  </Card>
                </Space>
              ),
            },
            {
              key: "scheduler",
              label: t("settings.tabScheduler"),
              children: (
                <Space direction="vertical" size={14} style={{ width: "100%" }}>
                  <Card
                    size="small"
                    title={t("settings.schedulerCardTitle")}
                    extra={
                      <Button
                        size="small"
                        icon={<ApiOutlined />}
                        onClick={() => {
                          navigator.clipboard?.writeText(curlExample);
                          message.success(t("settings.copiedCommand"));
                        }}
                      >
                        {t("settings.copyCommand")}
                      </Button>
                    }
                  >
                    <div className="code-block">{curlExample}</div>
                  </Card>
                  <Card size="small" title={t("settings.cliOpsTitle")}>
                    <div className="code-block">{cliOpsSnippet}</div>
                  </Card>
                </Space>
              ),
            },
          ]}
        />
      </Card>
    </Space>
  );
};
