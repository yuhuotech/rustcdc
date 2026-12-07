import React, { useCallback, useEffect, useMemo, useState } from "react";
import { DownloadOutlined, ReloadOutlined } from "@ant-design/icons";
import { App as AntdApp, Button, Card, Input, Space, Table, Tag, Typography } from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

function csvEscape(v: any): string {
  const s = String(v ?? "");
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

export const AuditPage: React.FC = () => {
  const { currentProjectId, user } = useAuth();
  const { message } = AntdApp.useApp();
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [actionFilter, setActionFilter] = useState("");
  const [actorFilter, setActorFilter] = useState("");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const qs = new URLSearchParams({ limit: "500" });
      if (!user?.is_super_admin && currentProjectId) {
        qs.set("project_id", String(currentProjectId));
      }
      if (actionFilter) qs.set("action", actionFilter);
      const res = await api.get(`/api/v1/audit-logs?${qs.toString()}`);
      setItems(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载审计日志失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, user, actionFilter, message]);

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
    message.success(`已导出 ${filteredItems.length} 条审计记录 (CSV)`);
  };

  const exportJson = () => {
    const blob = new Blob([JSON.stringify(filteredItems, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `rustcdc-audit-logs-${new Date().toISOString().slice(0, 10)}.json`;
    a.click();
    URL.revokeObjectURL(url);
    message.success(`已导出 ${filteredItems.length} 条审计记录 (JSON)`);
  };

  return (
    <Card
      title="平台安全操作审计日志"
      extra={
        <Space wrap>
          <Input
            placeholder="过滤操作人 / IP"
            style={{ width: 170 }}
            value={actorFilter}
            onChange={(e) => setActorFilter(e.target.value)}
            allowClear
          />
          <Input.Search
            placeholder="按动作过滤（如 task.start）"
            style={{ width: 220 }}
            value={actionFilter}
            onChange={(e) => setActionFilter(e.target.value)}
            onSearch={load}
            allowClear
          />
          <Button icon={<DownloadOutlined />} onClick={exportCsv} disabled={filteredItems.length === 0}>
            导出 CSV
          </Button>
          <Button icon={<DownloadOutlined />} onClick={exportJson} disabled={filteredItems.length === 0}>
            导出 JSON
          </Button>
          <Button icon={<ReloadOutlined />} onClick={load}>
            刷新
          </Button>
        </Space>
      }
    >
      <Table
        rowKey="id"
        size="middle"
        loading={loading}
        dataSource={filteredItems}
        columns={[
          { title: "操作时间", dataIndex: "created_at", width: 190 },
          { title: "操作人", dataIndex: "actor_name", width: 130 },
          { title: "来源 IP", dataIndex: "actor_ip", width: 130, render: (v: string) => v || "-" },
          {
            title: "动作",
            dataIndex: "action",
            width: 190,
            render: (a: string) => <Tag color="blue">{a}</Tag>,
          },
          {
            title: "资源对象",
            width: 160,
            render: (_: any, r: any) =>
              `${r.resource_type}${r.resource_id ? ` #${r.resource_id}` : ""}`,
          },
          {
            title: "变更明细",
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
  );
};
