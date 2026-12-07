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

interface OpenApiEndpointRow {
  key: string;
  method: string;
  path: string;
  summary: string;
}

export const SettingsOpenApiPage: React.FC = () => {
  const { currentProjectId, dbDialect, version } = useAuth();
  const { message } = AntdApp.useApp();
  const [engines, setEngines] = useState<any[]>([]);
  const [openapiRaw, setOpenapiRaw] = useState<any | null>(null);
  const [endpoints, setEndpoints] = useState<OpenApiEndpointRow[]>([]);
  const [metricsText, setMetricsText] = useState<string>("");
  const [loading, setLoading] = useState(false);

  const origin = typeof window !== "undefined" ? window.location.origin : "http://localhost:8080";

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [engRes, oasRes, promResp] = await Promise.all([
        api.get("/api/v1/engines"),
        api.get("/api/v1/openapi.json"),
        fetch("/metrics").then((r) => r.text()).catch(() => ""),
      ]);
      setEngines(engRes.items || []);
      setOpenapiRaw(oasRes);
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
      message.error(e.message || "加载平台开放能力信息失败");
    } finally {
      setLoading(false);
    }
  }, [message]);

  useEffect(() => {
    load();
  }, [load]);

  const promScrapeYaml = `scrape_configs:
  - job_name: 'rustcdc'
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets: ['${origin.replace(/^https?:\/\//, "")}']`;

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
        title="系统设置、可观测性与 OpenAPI 3.1 开放平台"
        extra={
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            刷新
          </Button>
        }
      >
        <Descriptions bordered size="small" column={3}>
          <Descriptions.Item label="平台版本">RustCDC v{version}</Descriptions.Item>
          <Descriptions.Item label="开源协议">
            <Tag color="green">Apache-2.0</Tag>
          </Descriptions.Item>
          <Descriptions.Item label="控制面元数据库">
            <Tag color="blue">{dbDialect.toUpperCase()} (原生支持 SQLite / PostgreSQL / MySQL 8.0)</Tag>
          </Descriptions.Item>
          <Descriptions.Item label="OpenAPI 3.1 规范地址">
            <code>{origin}/api/v1/openapi.json</code>
          </Descriptions.Item>
          <Descriptions.Item label="Prometheus 抓取端点">
            <code>{origin}/metrics</code>
          </Descriptions.Item>
          <Descriptions.Item label="健康检查端点">
            <code>{origin}/healthz</code>
          </Descriptions.Item>
        </Descriptions>
      </Card>

      <Card>
        <Tabs
          items={[
            {
              key: "openapi",
              label: `OpenAPI 3.1 接口目录 (${endpoints.length})`,
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                    <Typography.Text type="secondary">
                      所有管理端接口均支持 JWT 及无状态个人令牌 <code>Authorization: Bearer rcdc_pat_*</code> 鉴权。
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
                      下载 OpenAPI 3.1 JSON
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
                      { title: "接口说明", dataIndex: "summary" },
                    ]}
                  />
                </Space>
              ),
            },
            {
              key: "engines",
              label: `8 大纯 Rust 连接器能力矩阵 (${engines.length})`,
              children: (
                <Table
                  rowKey="engine"
                  size="small"
                  pagination={false}
                  dataSource={engines}
                  columns={[
                    {
                      title: "引擎",
                      render: (_: any, r: any) => (
                        <Space>
                          <Tag color="geekblue">{r.engine.toUpperCase()}</Tag>
                          <span>{r.label}</span>
                        </Space>
                      ),
                    },
                    { title: "分类", dataIndex: "category", width: 95 },
                    { title: "实时读", dataIndex: "realtime_source", align: "center", render: boolIcon },
                    { title: "实时写", dataIndex: "realtime_target", align: "center", render: boolIcon },
                    { title: "离线读", dataIndex: "offline_source", align: "center", render: boolIcon },
                    { title: "离线写", dataIndex: "offline_target", align: "center", render: boolIcon },
                    { title: "DDL 演进", dataIndex: "supports_ddl", align: "center", render: boolIcon },
                    { title: "数据对账", dataIndex: "supports_reconcile", align: "center", render: boolIcon },
                    { title: "2PC EOS", dataIndex: "supports_exactly_once", align: "center", render: boolIcon },
                    { title: "实时模式", dataIndex: "realtime_mode" },
                  ]}
                />
              ),
            },
            {
              key: "prometheus",
              label: "Prometheus /metrics 接入",
              children: (
                <Space direction="vertical" size={14} style={{ width: "100%" }}>
                  <Card
                    size="small"
                    title="Prometheus scrape_configs 配置示例"
                    extra={
                      <Button
                        size="small"
                        icon={<CopyOutlined />}
                        onClick={() => {
                          navigator.clipboard?.writeText(promScrapeYaml);
                          message.success("已复制配置");
                        }}
                      >
                        复制
                      </Button>
                    }
                  >
                    <div className="code-block">{promScrapeYaml}</div>
                  </Card>
                  <Card size="small" title="当前 /metrics 实时抓取快照">
                    <div className="code-block" style={{ maxHeight: 300, overflowY: "auto" }}>
                      {metricsText || "暂无指标输出"}
                    </div>
                  </Card>
                </Space>
              ),
            },
            {
              key: "scheduler",
              label: "外部调度器集成 (PAT + API)",
              children: (
                <Card
                  size="small"
                  title="Airflow / DolphinScheduler / CI 调用示例"
                  extra={
                    <Button
                      size="small"
                      icon={<ApiOutlined />}
                      onClick={() => {
                        navigator.clipboard?.writeText(curlExample);
                        message.success("已复制示例命令");
                      }}
                    >
                      复制命令
                    </Button>
                  }
                >
                  <div className="code-block">{curlExample}</div>
                </Card>
              ),
            },
          ]}
        />
      </Card>
    </Space>
  );
};
