import React, { useCallback, useEffect, useMemo, useState } from "react";
import { DownloadOutlined, ReloadOutlined } from "@ant-design/icons";
import { App as AntdApp, Button, Card, Input, Space, Table, Tag, Typography } from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useI18n } from "../i18n";

function csvEscape(v: any): string {
  const s = String(v ?? "");
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

export const AuditPage: React.FC = () => {
  const { currentProjectId, hasSystemPerm } = useAuth();
  const canReadSystemAudit = hasSystemPerm("audit:read");
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [actionFilter, setActionFilter] = useState("");
  const [actorFilter, setActorFilter] = useState("");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const qs = new URLSearchParams({ limit: "500" });
      if (!canReadSystemAudit && currentProjectId) {
        qs.set("project_id", String(currentProjectId));
      }
      if (actionFilter) qs.set("action", actionFilter);
      const res = await api.get(`/api/v1/audit-logs?${qs.toString()}`);
      setItems(res.items || []);
    } catch (e: any) {
      message.error(e.message || t("audit.loadFailed"));
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, canReadSystemAudit, actionFilter, message, t]);

  useEffect(() => {
    load();
  }, [load]);

  const filteredItems = useMemo(() => {
    const kw = actorFilter.trim().toLowerCase();
    if (!kw) return items;
    return items.filter(
      (i) =>
        String(i.actor_name || "").toLowerCase().includes(kw) ||
        String(i.actor_ip || "").toLowerCase().includes(kw),
    );
  }, [actorFilter, items]);

  const exportCsv = () => {
    const header = ["id", "created_at", "actor_name", "actor_ip", "action", "resource_type", "resource_id", "detail"];
    const lines = [
      header.join(","),
      ...filteredItems.map((r) =>
        [
          r.id,
          r.created_at,
          r.actor_name,
          r.actor_ip,
          r.action,
          r.resource_type,
          r.resource_id ?? "",
          JSON.stringify(r.detail || {}),
        ]
          .map(csvEscape)
          .join(","),
      ),
    ];
    const blob = new Blob(["\uFEFF" + lines.join("\n")], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `rustcdc-audit-logs-${new Date().toISOString().slice(0, 10)}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    message.success(t("audit.exportCsvSuccess", { count: filteredItems.length }));
  };

  const exportJson = () => {
    const blob = new Blob([JSON.stringify(filteredItems, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `rustcdc-audit-logs-${new Date().toISOString().slice(0, 10)}.json`;
    a.click();
    URL.revokeObjectURL(url);
    message.success(t("audit.exportJsonSuccess", { count: filteredItems.length }));
  };

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "14px 18px" } }}>
        <div className="rustcdc-toolbar">
          <Space wrap size={8}>
            <Input
              placeholder={t("audit.actorPlaceholder")}
              style={{ width: 180 }}
              value={actorFilter}
              onChange={(e) => setActorFilter(e.target.value)}
              allowClear
            />
            <Input.Search
              placeholder={t("audit.actionPlaceholder")}
              style={{ width: 225 }}
              value={actionFilter}
              onChange={(e) => setActionFilter(e.target.value)}
              onSearch={load}
              allowClear
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {t("audit.totalCount", { count: filteredItems.length })}
            </Typography.Text>
          </Space>
          <Space wrap size={8}>
            <Button icon={<DownloadOutlined />} onClick={exportCsv} disabled={filteredItems.length === 0}>
              {t("audit.exportCsv")}
            </Button>
            <Button icon={<DownloadOutlined />} onClick={exportJson} disabled={filteredItems.length === 0}>
              {t("audit.exportJson")}
            </Button>
            <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
              {t("common.refresh")}
            </Button>
          </Space>
        </div>

        <Table
        rowKey="id"
        size="middle"
        loading={loading}
        dataSource={filteredItems}
        columns={[
          { title: t("audit.colTime"), dataIndex: "created_at", width: 190 },
          { title: t("audit.colActor"), dataIndex: "actor_name", width: 130 },
          { title: t("audit.colIp"), dataIndex: "actor_ip", width: 130, render: (v: string) => v || "-" },
          {
            title: t("audit.colAction"),
            dataIndex: "action",
            width: 190,
            render: (a: string) => <Tag color="blue">{a}</Tag>,
          },
          {
            title: t("audit.colResource"),
            width: 160,
            render: (_: any, r: any) =>
              `${r.resource_type}${r.resource_id ? ` #${r.resource_id}` : ""}`,
          },
          {
            title: t("audit.colDetail"),
            dataIndex: "detail",
            render: (d: any) => (
              <Typography.Text code style={{ fontSize: 12 }}>
                {JSON.stringify(d || {})}
              </Typography.Text>
            ),
          },
        ]}
      />
      </Card>
    </div>
  );
};
