import React, { useCallback, useEffect, useState } from "react";
import {
  CheckCircleOutlined,
  DiffOutlined,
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
  Row,
  Select,
  Space,
  Statistic,
  Table,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import {
  extractDiffKeys,
  ReconcileFieldDiffModal,
  ReconcileRepairModal,
  type ReconcileDetailItem,
} from "../components/ReconcileDiffModals";
import { useAuth } from "../context/AuthContext";
import { useI18n } from "../i18n";
import { formatLocalDateTime } from "../utils/time";

export const ReconcileCenterPage: React.FC = () => {
  const { currentProjectId, hasProjectPerm } = useAuth();
  const canOperateTask = hasProjectPerm("task:operate");
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [jobs, setJobs] = useState<any[]>([]);
  const [tasks, setTasks] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [selectedTaskId, setSelectedTaskId] = useState<number | undefined>(undefined);
  const [selectedMode, setSelectedMode] = useState<string>("row_count");
  const [triggering, setTriggering] = useState(false);
  const [diffModalState, setDiffModalState] = useState<{
    taskId: number;
    detail: ReconcileDetailItem;
  } | null>(null);
  const [repairModalState, setRepairModalState] = useState<{
    taskId: number;
    detail: ReconcileDetailItem;
  } | null>(null);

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
      setSelectedTaskId((prev) => (rtList.some((x: any) => x.id === prev) ? prev : rtList[0]?.id));
    } catch (e: any) {
      message.error(e.message || t("reconcile.loadFailed"));
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message, t]);

  useEffect(() => {
    load();
  }, [load]);

  const handleTrigger = async () => {
    if (!currentProjectId || !selectedTaskId) {
      message.warning(t("reconcile.selectTaskFirst"));
      return;
    }
    setTriggering(true);
    try {
      await api.post(`/api/v1/projects/${currentProjectId}/tasks/${selectedTaskId}/reconcile`, {
        mode: selectedMode,
      });
      message.success(t("reconcile.triggeredSuccess"));
      load();
    } catch (e: any) {
      message.error(e.message || t("reconcile.triggerFailed"));
    } finally {
      setTriggering(false);
    }
  };

  const totalJobs = jobs.length;
  const diffJobs = jobs.filter((j) => (j.diff_tables || 0) > 0).length;
  const cleanJobs = jobs.filter((j) => j.status === "completed" && (j.diff_tables || 0) === 0).length;
  const totalDiffTables = jobs.reduce((acc, j) => acc + (j.diff_tables || 0), 0);

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "12px 18px" } }}>
        <div className="rustcdc-toolbar" style={{ paddingBottom: 0, marginBottom: 0, borderBottom: "none" }}>
          <Space wrap size={8}>
            <Select
              style={{ width: 240 }}
              placeholder={t("reconcile.taskPlaceholder")}
              value={selectedTaskId}
              onChange={setSelectedTaskId}
              options={tasks.map((taskItem) => ({
                value: taskItem.id,
                label: `${taskItem.name} (${taskItem.source_engine}→${taskItem.target_engine})`,
              }))}
            />
            <Select
              style={{ width: 165 }}
              value={selectedMode}
              onChange={setSelectedMode}
              options={[
                { value: "row_count", label: t("reconcile.modeRowCount") },
                { value: "checksum", label: t("reconcile.modeChecksum") },
                { value: "sample_row_diff", label: t("reconcile.modeSampleDiff") },
                { value: "schema_diff", label: t("reconcile.modeSchemaDiff") },
                { value: "index_diff", label: t("reconcile.modeIndexDiff") },
              ]}
            />
            <Button
              type="primary"
              icon={<SyncOutlined />}
              loading={triggering}
              disabled={!canOperateTask}
              onClick={handleTrigger}
            >
              {t("reconcile.runCompare")}
            </Button>
          </Space>
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            {t("common.refresh")}
          </Button>
        </div>
      </Card>

      <Row gutter={[14, 14]}>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic title={t("reconcile.statTotalJobs")} value={totalJobs} />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title={t("reconcile.statCleanJobs")}
              value={cleanJobs}
              valueStyle={{ color: "#3f8600" }}
              prefix={<CheckCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title={t("reconcile.statDiffJobs")}
              value={diffJobs}
              valueStyle={{ color: diffJobs > 0 ? "#cf1322" : undefined }}
              prefix={<ExclamationCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} md={6}>
          <Card size="small">
            <Statistic
              title={t("reconcile.statTotalDiffTables")}
              value={totalDiffTables}
              valueStyle={{ color: totalDiffTables > 0 ? "#fa8c16" : undefined }}
            />
          </Card>
        </Col>
      </Row>

      <Card title={t("reconcile.tableTitle")}>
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
                return <Typography.Text type="secondary">{t("reconcile.emptyDetails")}</Typography.Text>;
              }
              return (
                <Table
                  rowKey={(d: any, idx?: number) => `${d.source_db}.${d.source_table}.${idx ?? 0}`}
                  size="small"
                  pagination={false}
                  dataSource={details}
                  columns={[
                    { title: t("reconcile.colSourceTable"), render: (_: any, d: any) => `${d.source_db}.${d.source_table}` },
                    {
                      title: t("reconcile.colTargetTable"),
                      render: (_: any, d: any) =>
                        `${d.target_db || d.source_db}.${d.target_table || d.source_table}`,
                    },
                    { title: t("reconcile.colSourceCount"), dataIndex: "source_count" },
                    { title: t("reconcile.colTargetCount"), dataIndex: "target_count" },
                    {
                      title: t("reconcile.colConsistency"),
                      dataIndex: "matched",
                      render: (ok: boolean) => (
                        <Tag color={ok ? "green" : "red"}>
                          {ok ? t("reconcile.consistent") : t("reconcile.inconsistent")}
                        </Tag>
                      ),
                    },
                    {
                      title: t("reconcile.colDiffKeys"),
                      render: (_: any, d: any) => {
                        const keys = extractDiffKeys(d);
                        const sDiffs: string[] = Array.isArray(d.schema_diffs) ? d.schema_diffs : [];
                        const iDiffs: string[] = Array.isArray(d.index_diffs) ? d.index_diffs : [];
                        if (sDiffs.length > 0 || iDiffs.length > 0) {
                          const all = [...sDiffs, ...iDiffs];
                          return (
                            <div style={{ fontSize: 12 }}>
                              {all.slice(0, 4).map((msg, i) => (
                                <div key={i} style={{ color: "#cf1322" }}>
                                  • {msg}
                                </div>
                              ))}
                              {all.length > 4 && (
                                <Typography.Text type="secondary">
                                  …共 {all.length} 处结构/索引差异
                                </Typography.Text>
                              )}
                            </div>
                          );
                        }
                        if (d.error) {
                          return <Typography.Text type="danger">{d.error}</Typography.Text>;
                        }
                        return keys.length > 0
                          ? t("reconcile.diffKeysTotal", {
                              sample: keys.slice(0, 6).join(", "),
                              count: keys.length,
                            })
                          : "-";
                      },
                    },
                    {
                      title: t("reconcile.colRepair"),
                      width: 210,
                      render: (_: any, d: any) => {
                        const keys = extractDiffKeys(d);
                        return keys.length > 0 ? (
                          <Space size={6}>
                            <Button
                              size="small"
                              icon={<DiffOutlined />}
                              onClick={() => setDiffModalState({ taskId: job.task_id, detail: d })}
                            >
                              字段明细
                            </Button>
                            <Button
                              size="small"
                              type="primary"
                              icon={<ToolOutlined />}
                              disabled={!canOperateTask}
                              onClick={() => setRepairModalState({ taskId: job.task_id, detail: d })}
                            >
                              {t("reconcile.repairBtn")}
                            </Button>
                          </Space>
                        ) : (
                          "-"
                        );
                      },
                    },
                  ]}
                />
              );
            },
          }}
          columns={[
            { title: "ID", dataIndex: "id", width: 70 },
            {
              title: t("reconcile.colTask"),
              render: (_: any, r: any) => (
                <Space>
                  <Typography.Text strong>{r.task_name}</Typography.Text>
                  <Tag color="geekblue">{String(r.direction || "").toUpperCase()}</Tag>
                </Space>
              ),
            },
            {
              title: t("reconcile.colTrigger"),
              dataIndex: "trigger_type",
              render: (triggerType: string) => (
                <Tag>
                  {triggerType === "scheduled"
                    ? t("reconcile.triggerScheduled")
                    : t("reconcile.triggerManual")}
                </Tag>
              ),
            },
            { title: t("reconcile.colMode"), dataIndex: "mode" },
            {
              title: t("common.status"),
              dataIndex: "status",
              render: (s: string) => (
                <Tag color={s === "completed" ? "green" : s === "failed" ? "red" : "processing"}>
                  {s}
                </Tag>
              ),
            },
            { title: t("reconcile.colTotalTables"), dataIndex: "total_tables", width: 85 },
            { title: t("reconcile.colMatchedTables"), dataIndex: "matched_tables", width: 85 },
            {
              title: t("reconcile.colDiffTables"),
              dataIndex: "diff_tables",
              width: 85,
              render: (n: number) => <Tag color={n > 0 ? "red" : "green"}>{n}</Tag>,
            },
            {
              title: t("reconcile.colStartedAt"),
              dataIndex: "started_at",
              width: 185,
              render: (v: string) => formatLocalDateTime(v),
            },
          ]}
        />
      </Card>

      <ReconcileFieldDiffModal
        projectId={currentProjectId}
        taskId={diffModalState?.taskId ?? null}
        detail={diffModalState?.detail ?? null}
        open={Boolean(diffModalState)}
        onClose={() => setDiffModalState(null)}
      />
      <ReconcileRepairModal
        projectId={currentProjectId}
        taskId={repairModalState?.taskId ?? null}
        detail={repairModalState?.detail ?? null}
        open={Boolean(repairModalState)}
        onClose={() => setRepairModalState(null)}
        onRepaired={load}
      />
    </div>
  );
};
