import React, { useCallback, useEffect, useState } from "react";
import { ReloadOutlined } from "@ant-design/icons";
import { App as AntdApp, Button, Card, Input, Space, Table, Tag, Typography } from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

export const AuditPage: React.FC = () => {
  const { currentProjectId, user } = useAuth();
  const { message } = AntdApp.useApp();
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [actionFilter, setActionFilter] = useState("");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const qs = new URLSearchParams({ limit: "200" });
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

  return (
    <Card
      title="平台安全操作审计日志"
      extra={
        <Space>
          <Input.Search
            placeholder="按动作过滤（如 task.start）"
            style={{ width: 240 }}
            value={actionFilter}
            onChange={(e) => setActionFilter(e.target.value)}
            onSearch={load}
            allowClear
          />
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
        dataSource={items}
        columns={[
          { title: "操作时间", dataIndex: "created_at", width: 190 },
          { title: "操作人", dataIndex: "actor_name", width: 130 },
          { title: "来源 IP", dataIndex: "actor_ip", width: 130, render: (v: string) => v || "-" },
          {
            title: "动作",
            dataIndex: "action",
            width: 180,
            render: (a: string) => <Tag color="blue">{a}</Tag>,
          },
          {
            title: "资源对象",
            width: 160,
            render: (_: any, r: any) => `${r.resource_type}${r.resource_id ? ` #${r.resource_id}` : ""}`,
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
