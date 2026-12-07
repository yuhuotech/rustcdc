import React, { useCallback, useEffect, useState } from "react";
import {
  CheckCircleOutlined,
  ExclamationCircleOutlined,
  ReloadOutlined,
  SyncOutlined,
  ToolOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Col,
  Popconfirm,
  Row,
  Select,
  Space,
  Statistic,
  Table,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

export const ReconcileCenterPage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const { message } = AntdApp.useApp();
  const [jobs, setJobs] = useState<any[]>([]);
  const [tasks, setTasks] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [selectedTaskId, setSelectedTaskId] = useState<number | undefined>(undefined);
  const [selectedMode, setSelectedMode] = useState<string>("row_count");
  const [triggering, setTriggering] = useState(false);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const [jRes, tRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/reconcile-jobs`),
        api.get(`/api/v1/projects/${currentProjectId}/tasks?sync_mode=realtime`),
      ]);
      setJobs(jRes.items || []);
      const rtList = tRes.items || [];
      setTasks(rtList);
      if (!selectedTaskId && rtList.length > 0) {
        setSelectedTaskId(rtList[0].id);
      }
    } catch (e: any) {
      message.error(e.message || "加载数据对账中心失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message, selectedTaskId]);

  useEffect(() => {
    load();
  }, [load]);

  const handleTrigger = async () => {
    if (!currentProjectId || !selectedTaskId) {
      message.warning("请先选择一个实时任务");
      return;
    }
    setTriggering(true);
    try {
      await api.post(`/api/v1/projects/${currentProjectId}/tasks/${selectedTaskId}/reconcile`, {
        mode: selectedMode,
      });
      message.success("已下发数据对账指令至执行节点");
      load();
    } catch (e: any) {
      message.error(e.message || "发起对账失败");
    } finally {
      setTriggering(false);
    }
  };

  const handleRepair = async (taskId: number, detail: any) => {
    if (!currentProjectId) return;
    const hide = message.loading(
      `正在按源端最新数据修复 ${detail.source_db}.${detail.source_table} 的 ${(detail.diff_keys || []).length} 条差异主键...`,
      0,
    );
    try {
      const res = await api.post(
        `/api/v1/projects/${currentProjectId}/tasks/${taskId}/reconcile/repair`,
        {
          source_db: detail.source_db,
          source_table: detail.source_table,
          target_db: detail.target_db || detail.source_db,
          target_table: detail.target_table || detail.source_table,
          pk_columns: detail.pk_columns || ["id"],
          diff_keys: detail.diff_keys || [],
        },
      );
      hide();
      message.success(
        `修复完成：Upsert ${res.repaired_upserts || 0} 条，Delete ${res.repaired_deletes || 0} 条`,
      );
    } catch (e: any) {
      hide();
      message.error(e.message || "差异修复失败");
    }
  };

  const totalJobs = jobs.length;
  const diffJobs = jobs.filter((j) => (j.diff_tables || 0) > 0).length;
  const cleanJobs = jobs.filter((j) => j.status === "completed" && (j.diff_tables || 0) === 0).length;
  const totalDiffTables = jobs.reduce((acc, j) => acc + (j.diff_tables || 0), 0);

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 12 }}>
          <div>
            <Typography.Title level={4} style={{ margin: 0 }}>
              数据一致性对账与差异修复中心
            </Typography.Title>
            <Typography.Text type="secondary">
              集中监控全项目定时/手动对账结果（行数、校验和、抽样主键 Diff），支持对不一致主键一键定向重放修复
            </Typography.Text>
          </div>
          <Space wrap>
            <Select
              style={{ width: 240 }}
              placeholder="选择要对账的实时任务"
              value={selectedTaskId}
              onChange={setSelectedTaskId}
              options={tasks.map((t) => ({
                value: t.id,
                label: `${t.name} (${t.source_engine}→${t.target_engine})`,
              }))}
            />
            <Select
              style={{ width: 150 }}
              value={selectedMode}
              onChange={setSelectedMode}
              options={[
                { value: "row_count", label: "行数比对" },
                { value: "checksum", label: "聚合校验和" },
                { value: "sample_row_diff", label: "抽样主键差异" },
              ]}
            />
            <Button
              type="primary"
              icon={<SyncOutlined />}
              loading={triggering}
              onClick={handleTrigger}
            >
              立即发起对账
            </Button>
            <Button icon={<ReloadOutlined />} onClick={load}>
              刷新
            </Button>
          </Space>
        </div>
      </Card>

      <Row gutter={16}>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic title="累计对账作业" value={totalJobs} />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title="完全一致批次"
              value={cleanJobs}
              valueStyle={{ color: "#3f8600" }}
              prefix={<CheckCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title="存在差异批次"
              value={diffJobs}
              valueStyle={{ color: diffJobs > 0 ? "#cf1322" : undefined }}
              prefix={<ExclamationCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title="累计差异表次"
              value={totalDiffTables}
              valueStyle={{ color: totalDiffTables > 0 ? "#fa8c16" : undefined }}
            />
          </Card>
        </Col>
      </Row>

      <Card title="对账任务执行明细（点击行首 + 展开逐表差异与修复按钮）">
        <Table
          rowKey="id"
          loading={loading}
          dataSource={jobs}
          expandable={{
            expandedRowRender: (job: any) => {
              const details = Array.isArray(job.details)
                ? job.details
                : Array.isArray(job.details?.tables)
                ? job.details.tables
                : [];
              if (details.length === 0) {
                return <Typography.Text type="secondary">该批次暂无表级明细（运行中或未上报明细）</Typography.Text>;
              }
              return (
                <Table
                  rowKey={(d: any, idx?: number) => `${d.source_db}.${d.source_table}.${idx ?? 0}`}
                  size="small"
                  pagination={false}
                  dataSource={details}
                  columns={[
                    { title: "源表", render: (_: any, d: any) => `${d.source_db}.${d.source_table}` },
                    {
                      title: "目标表",
                      render: (_: any, d: any) =>
                        `${d.target_db || d.source_db}.${d.target_table || d.source_table}`,
                    },
                    { title: "源行数", dataIndex: "source_count" },
                    { title: "目标行数", dataIndex: "target_count" },
                    {
                      title: "一致性",
                      dataIndex: "matched",
                      render: (ok: boolean) => (
                        <Tag color={ok ? "green" : "red"}>{ok ? "一致" : "不一致"}</Tag>
                      ),
                    },
                    {
                      title: "差异主键样本",
                      dataIndex: "diff_keys",
                      render: (keys: any[]) =>
                        Array.isArray(keys) && keys.length > 0
                          ? `${keys.slice(0, 6).join(", ")} (共 ${keys.length} 条)`
                          : "-",
                    },
                    {
                      title: "差异修复",
                      width: 150,
                      render: (_: any, d: any) =>
                        Array.isArray(d.diff_keys) && d.diff_keys.length > 0 ? (
                          <Popconfirm
                            title={`按源表最新值修复 ${d.diff_keys.length} 条主键？`}
                            onConfirm={() => handleRepair(job.task_id, d)}
                          >
                            <Button size="small" type="primary" icon={<ToolOutlined />}>
                              一键修复
                            </Button>
                          </Popconfirm>
                        ) : (
                          "-"
                        ),
                    },
                  ]}
                />
              );
            },
          }}
          columns={[
            { title: "ID", dataIndex: "id", width: 70 },
            {
              title: "所属实时任务",
              render: (_: any, r: any) => (
                <Space>
                  <Typography.Text strong>{r.task_name}</Typography.Text>
                  <Tag color="geekblue">{String(r.direction || "").toUpperCase()}</Tag>
                </Space>
              ),
            },
            {
              title: "触发方式",
              dataIndex: "trigger_type",
              render: (t: string) => <Tag>{t === "scheduled" ? "定时 Cron" : "手动触发"}</Tag>,
            },
            { title: "对账模式", dataIndex: "mode" },
            {
              title: "状态",
              dataIndex: "status",
              render: (s: string) => (
                <Tag color={s === "completed" ? "green" : s === "failed" ? "red" : "processing"}>
                  {s}
                </Tag>
              ),
            },
            { title: "总表数", dataIndex: "total_tables", width: 80 },
            { title: "一致表", dataIndex: "matched_tables", width: 80 },
            {
              title: "差异表",
              dataIndex: "diff_tables",
              width: 85,
              render: (n: number) => <Tag color={n > 0 ? "red" : "green"}>{n}</Tag>,
            },
            { title: "开始时间", dataIndex: "started_at", width: 185 },
          ]}
        />
      </Card>
    </Space>
  );
};
