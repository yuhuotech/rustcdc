import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Col,
  Collapse,
  Descriptions,
  Input,
  Modal,
  Radio,
  Row,
  Select,
  Space,
  Spin,
  Table,
  Tag,
  Typography,
} from "antd";
import { MergeCellsOutlined, WarningOutlined } from "@ant-design/icons";
import { api } from "../api/client";
import { DateTimeSecondPicker } from "./DateTimeSecondPicker";

const { Text } = Typography;

export interface RealtimeMergeModalProps {
  open: boolean;
  projectId: number | null;
  taskIds: number[];
  resourceGroups: any[];
  onClose: () => void;
  onMerged: (createdTask: any, summary: any) => void;
}

interface MergeConflictOption {
  option_key: string;
  label: string;
  value: any;
  task_ids: number[];
  task_names: string[];
}

interface MergeConflict {
  field: string;
  label: string;
  severity: "high" | "medium" | "low";
  hint: string;
  selected_option_key: string;
  selected_value: any;
  options: MergeConflictOption[];
}

interface MergePlan {
  can_merge: boolean;
  errors: string[];
  warnings: string[];
  base_task_id: number;
  source_data_source_id: number;
  source_data_source_name: string;
  target_data_source_id: number;
  target_data_source_name: string;
  source_engine: string;
  target_engine: string;
  suggested_name: string;
  suggested_description: string;
  suggested_resource_group_id?: number | null;
  scope_mode: string;
  earliest_timestamp_ms?: number | null;
  source_tasks: Array<{
    id: number;
    task_uid: string;
    name: string;
    status: string;
    scope_mode: string;
    table_count: number;
    target_db: string;
    is_base: boolean;
  }>;
  conflicts: MergeConflict[];
  duplicate_source_tables: Array<{
    database: string;
    table: string;
    from_tasks: string[];
  }>;
  target_collisions: Array<{
    target_db: string;
    target_table: string;
    sources: Array<{
      source_db: string;
      source_table: string;
      from_task: string;
    }>;
  }>;
  summary: {
    merged_task_count: number;
    selected_table_count: number;
    database_rule_count: number;
    duplicate_table_count: number;
    cross_target_db_table_count: number;
    target_collision_count: number;
    table_override_count: number;
    conflict_count: number;
    primary_target_db: string;
    read_mode: string;
    startup_mode: string;
    startup_timestamp_ms?: number | null;
  };
}

function formatTsMs(ms?: number | null): string {
  if (!ms || ms <= 0) return "-";
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return String(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export const RealtimeMergeModal: React.FC<RealtimeMergeModalProps> = ({
  open,
  projectId,
  taskIds,
  resourceGroups,
  onClose,
  onMerged,
}) => {
  const [loading, setLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [fetchError, setFetchError] = useState<string | null>(null);
  const [plan, setPlan] = useState<MergePlan | null>(null);

  const [baseTaskId, setBaseTaskId] = useState<number | undefined>(undefined);
  const [name, setName] = useState("");
  const [nameTouched, setNameTouched] = useState(false);
  const [description, setDescription] = useState("");
  const [descTouched, setDescTouched] = useState(false);
  const [resourceGroupId, setResourceGroupId] = useState<number | undefined>(undefined);
  const [resolutions, setResolutions] = useState<Record<string, any>>({});
  const [startupModeChoice, setStartupModeChoice] = useState<string>("auto_earliest");
  const [customTimestampMs, setCustomTimestampMs] = useState<number | null>(null);

  const previewSeqRef = useRef(0);
  const nameTouchedRef = useRef(false);
  const descTouchedRef = useRef(false);
  const rgTouchedRef = useRef(false);
  nameTouchedRef.current = nameTouched;
  descTouchedRef.current = descTouched;

  const taskIdsKey = taskIds.join(",");

  // Reset form state whenever modal opens with a new selection
  useEffect(() => {
    if (!open) return;
    previewSeqRef.current += 1;
    nameTouchedRef.current = false;
    descTouchedRef.current = false;
    rgTouchedRef.current = false;
    setBaseTaskId(undefined);
    setName("");
    setNameTouched(false);
    setDescription("");
    setDescTouched(false);
    setResourceGroupId(undefined);
    setResolutions({});
    setStartupModeChoice("auto_earliest");
    setCustomTimestampMs(null);
    setPlan(null);
    setFetchError(null);
  }, [open, taskIdsKey]);

  const fetchPreview = useCallback(async () => {
    if (!open || !projectId || taskIds.length < 2) return;
    const seq = ++previewSeqRef.current;
    setLoading(true);
    setFetchError(null);
    try {
      const res: MergePlan = await api.post(
        `/api/v1/projects/${projectId}/tasks/merge-preview`,
        {
          task_ids: taskIds,
          base_task_id: baseTaskId,
          resolutions,
          startup_mode_choice: startupModeChoice,
          custom_timestamp_ms:
            startupModeChoice === "custom_timestamp" ? customTimestampMs : undefined,
        },
      );
      if (seq !== previewSeqRef.current) return;
      setPlan(res);
      if (!nameTouchedRef.current) setName(res.suggested_name || "");
      if (!descTouchedRef.current) setDescription(res.suggested_description || "");
      if (!rgTouchedRef.current && res.suggested_resource_group_id) {
        setResourceGroupId(res.suggested_resource_group_id);
      }
    } catch (e: any) {
      if (seq !== previewSeqRef.current) return;
      setFetchError(e?.message || "加载合并预检失败");
    } finally {
      if (seq === previewSeqRef.current) {
        setLoading(false);
      }
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, projectId, taskIdsKey, baseTaskId, resolutions, startupModeChoice, customTimestampMs]);

  useEffect(() => {
    if (!open) return;
    const t = setTimeout(() => {
      void fetchPreview();
    }, 80);
    return () => clearTimeout(t);
  }, [open, fetchPreview]);

  const handleConfirmMerge = async () => {
    if (!projectId || !plan || !plan.can_merge) return;
    const trimmedName = name.trim();
    if (!trimmedName) return;
    setSubmitting(true);
    setFetchError(null);
    try {
      const res = await api.post(`/api/v1/projects/${projectId}/tasks/merge`, {
        task_ids: taskIds,
        name: trimmedName,
        description: description.trim() || undefined,
        base_task_id: baseTaskId ?? plan.base_task_id,
        resource_group_id: resourceGroupId,
        resolutions,
        startup_mode_choice: startupModeChoice,
        custom_timestamp_ms:
          startupModeChoice === "custom_timestamp" ? customTimestampMs : undefined,
      });
      onMerged(res.task, res.summary);
    } catch (e: any) {
      setFetchError(e?.message || "合并任务失败");
    } finally {
      setSubmitting(false);
    }
  };

  const severityColor = (sev: string) =>
    sev === "high" ? "red" : sev === "medium" ? "orange" : "default";
  const severityLabel = (sev: string) =>
    sev === "high" ? "高优先级" : sev === "medium" ? "中优先级" : "低优先级";

  return (
    <Modal
      open={open}
      title={
        <Space size={8}>
          <MergeCellsOutlined style={{ color: "#1677ff" }} />
          <span>合并实时同步任务（{taskIds.length} 个源任务）</span>
        </Space>
      }
      width={880}
      onCancel={onClose}
      destroyOnClose
      footer={
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 12,
          }}
        >
          <Text type="secondary" style={{ fontSize: 12 }}>
            安全保障：合并仅生成全新的「未发布草稿」任务，不修改、不停用也不删除任何原任务。
          </Text>
          <Space>
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button
              type="primary"
              icon={<MergeCellsOutlined />}
              loading={submitting}
              disabled={loading || !plan?.can_merge || !name.trim()}
              onClick={handleConfirmMerge}
            >
              确认生成合并草稿
            </Button>
          </Space>
        </div>
      }
    >
      <Spin spinning={loading && !plan} tip="正在计算合并方案与冲突检测...">
        <div style={{ display: "flex", flexDirection: "column", gap: 12, maxHeight: "68vh", overflowY: "auto", paddingRight: 4 }}>
          {fetchError && (
            <Alert type="error" showIcon message="合并预检/执行异常" description={fetchError} />
          )}

          {plan && (
            <>
              {plan.errors.length > 0 && (
                <Alert
                  type="error"
                  showIcon
                  message="存在阻断项，无法合并"
                  description={
                    <ul style={{ margin: "4px 0 0 18px", padding: 0 }}>
                      {plan.errors.map((err, i) => (
                        <li key={i}>{err}</li>
                      ))}
                    </ul>
                  }
                />
              )}

              {plan.warnings.length > 0 && (
                <Alert
                  type="warning"
                  showIcon
                  message={`检测到 ${plan.warnings.length} 项合并提示`}
                  description={
                    <ul style={{ margin: "4px 0 0 18px", padding: 0, fontSize: 12 }}>
                      {plan.warnings.map((w, i) => (
                        <li key={i}>{w}</li>
                      ))}
                    </ul>
                  }
                />
              )}

              <Card size="small" styles={{ body: { padding: "10px 14px" } }}>
                <Descriptions size="small" column={3}>
                  <Descriptions.Item label="共享链路" span={2}>
                    <Space size={6}>
                      <Tag color="blue">{plan.source_data_source_name}</Tag>
                      <span>→</span>
                      <Tag color="green">{plan.target_data_source_name}</Tag>
                      <Text type="secondary" style={{ fontSize: 12 }}>
                        ({plan.source_engine.toUpperCase()} → {plan.target_engine.toUpperCase()})
                      </Text>
                    </Space>
                  </Descriptions.Item>
                  <Descriptions.Item label="合并范围">
                    {plan.scope_mode === "selected_tables"
                      ? `指定表 · ${plan.summary.selected_table_count} 张`
                      : `按库正则 · ${plan.summary.database_rule_count} 条`}
                  </Descriptions.Item>
                  <Descriptions.Item label="基准目标库">
                    <code>{plan.summary.primary_target_db}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="跨目标库覆盖">
                    {plan.summary.cross_target_db_table_count > 0 ? (
                      <Tag color="geekblue">
                        自动生成 {plan.summary.cross_target_db_table_count} 张表级覆盖
                      </Tag>
                    ) : (
                      <Text type="secondary">无需跨库覆盖</Text>
                    )}
                  </Descriptions.Item>
                  <Descriptions.Item label="去重 / 差异">
                    <Space size={4}>
                      <span>去重 {plan.summary.duplicate_table_count} 张</span>
                      <span>·</span>
                      <span>
                        配置差异{" "}
                        <Text type={plan.summary.conflict_count > 0 ? "warning" : "secondary"}>
                          {plan.summary.conflict_count}
                        </Text>{" "}
                        项
                      </span>
                    </Space>
                  </Descriptions.Item>
                </Descriptions>
              </Card>

              <Card
                size="small"
                title="新任务基础配置与切流位点"
                styles={{ body: { padding: "12px 14px" } }}
              >
                <Row gutter={[12, 10]}>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>
                      合并后任务名称 <span style={{ color: "#ff4d4f" }}>*</span>
                    </div>
                    <Input
                      size="small"
                      value={name}
                      maxLength={160}
                      placeholder="请输入合并后的新任务名称"
                      onChange={(e) => {
                        setNameTouched(true);
                        setName(e.target.value);
                      }}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>基准任务（冲突项与目标库默认来源）</div>
                    <Select
                      size="small"
                      style={{ width: "100%" }}
                      value={baseTaskId ?? plan.base_task_id}
                      onChange={(val) => setBaseTaskId(val)}
                      options={plan.source_tasks.map((st) => ({
                        value: st.id,
                        label: `#${st.id} ${st.name}（${st.table_count} ${
                          st.scope_mode === "selected_tables" ? "张表" : "条规则"
                        } · 目标库 ${st.target_db}）`,
                      }))}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>集成资源组</div>
                    <Select
                      size="small"
                      allowClear
                      style={{ width: "100%" }}
                      value={resourceGroupId}
                      onChange={(val) => {
                        rgTouchedRef.current = true;
                        setResourceGroupId(val);
                      }}
                      placeholder="默认沿用基准任务资源组"
                      options={resourceGroups.map((rg) => ({
                        value: rg.id,
                        label: rg.name,
                      }))}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>任务描述</div>
                    <Input
                      size="small"
                      value={description}
                      maxLength={500}
                      onChange={(e) => {
                        setDescTouched(true);
                        setDescription(e.target.value);
                      }}
                    />
                  </Col>
                  <Col span={24}>
                    <div style={{ fontSize: 12, marginBottom: 6 }}>启动 / 切流位点策略</div>
                    <Space direction="vertical" size={8} style={{ width: "100%" }}>
                      <Radio.Group
                        size="small"
                        value={startupModeChoice}
                        onChange={(e) => setStartupModeChoice(e.target.value)}
                      >
                        <Radio value="auto_earliest">
                          自动沿用最早位点
                          {plan.earliest_timestamp_ms
                            ? ` (${formatTsMs(plan.earliest_timestamp_ms)})`
                            : " (沿用基准任务)"}
                        </Radio>
                        <Radio value="custom_timestamp">指定增量时间点</Radio>
                        <Radio value="latest">从最新位点增量</Radio>
                        <Radio value="initial">全量 + 增量</Radio>
                      </Radio.Group>
                      {startupModeChoice === "custom_timestamp" && (
                        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                          <Text type="secondary" style={{ fontSize: 12 }}>
                            增量起始时间（精确到秒）：
                          </Text>
                          <DateTimeSecondPicker
                            size="small"
                            value={customTimestampMs}
                            onChange={(ms) => setCustomTimestampMs(ms)}
                          />
                        </div>
                      )}
                    </Space>
                  </Col>
                </Row>
              </Card>

              {plan.conflicts.length > 0 && (
                <Card
                  size="small"
                  title={
                    <Space size={6}>
                      <WarningOutlined style={{ color: "#faad14" }} />
                      <span>配置差异裁决（{plan.conflicts.length} 项）</span>
                    </Space>
                  }
                  styles={{ body: { padding: "10px 14px", display: "flex", flexDirection: "column", gap: 10 } }}
                >
                  {plan.conflicts.map((c) => (
                    <div
                      key={c.field}
                      style={{
                        border: "1px solid var(--rcdc-border, #f0f0f0)",
                        borderRadius: 6,
                        padding: "8px 10px",
                      }}
                    >
                      <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 4 }}>
                        <Text strong style={{ fontSize: 13 }}>
                          {c.label}
                        </Text>
                        <Tag color={severityColor(c.severity)} style={{ marginRight: 0 }}>
                          {severityLabel(c.severity)}
                        </Tag>
                        <Text type="secondary" style={{ fontSize: 12 }}>
                          {c.hint}
                        </Text>
                      </div>
                      <Radio.Group
                        value={c.selected_option_key}
                        onChange={(e) => {
                          const picked = c.options.find(
                            (o) => o.option_key === e.target.value,
                          );
                          if (!picked) return;
                          setResolutions((prev) => ({
                            ...prev,
                            [c.field]: picked.value,
                          }));
                        }}
                      >
                        <Space direction="vertical" size={4}>
                          {c.options.map((opt) => (
                            <Radio key={opt.option_key} value={opt.option_key}>
                              <span style={{ fontSize: 12 }}>{opt.label}</span>
                              <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                                来自：{opt.task_names.slice(0, 3).join("、")}
                                {opt.task_names.length > 3
                                  ? ` 等 ${opt.task_names.length} 个任务`
                                  : ""}
                              </Text>
                            </Radio>
                          ))}
                        </Space>
                      </Radio.Group>
                    </div>
                  ))}
                </Card>
              )}

              {(plan.duplicate_source_tables.length > 0 || plan.target_collisions.length > 0) && (
                <Collapse
                  size="small"
                  items={[
                    ...(plan.target_collisions.length > 0
                      ? [
                          {
                            key: "collisions",
                            label: `目标表同名碰撞明细（${plan.target_collisions.length} 组）`,
                            children: (
                              <Table
                                size="small"
                                pagination={false}
                                rowKey={(r) => `${r.target_db}.${r.target_table}`}
                                dataSource={plan.target_collisions}
                                columns={[
                                  {
                                    title: "冲突目标表",
                                    render: (_, r) => (
                                      <code>
                                        {r.target_db}.{r.target_table}
                                      </code>
                                    ),
                                  },
                                  {
                                    title: "来源源表与原任务",
                                    render: (_, r) =>
                                      r.sources
                                        .map(
                                          (s) =>
                                            `${s.source_db}.${s.source_table}（${s.from_task}）`,
                                        )
                                        .join(" ； "),
                                  },
                                ]}
                              />
                            ),
                          },
                        ]
                      : []),
                    ...(plan.duplicate_source_tables.length > 0
                      ? [
                          {
                            key: "dups",
                            label: `自动去重的重复源表（${plan.duplicate_source_tables.length} 张）`,
                            children: (
                              <Table
                                size="small"
                                pagination={false}
                                rowKey={(r) => `${r.database}.${r.table}`}
                                dataSource={plan.duplicate_source_tables}
                                columns={[
                                  {
                                    title: "重复源表",
                                    render: (_, r) => (
                                      <code>
                                        {r.database}.{r.table}
                                      </code>
                                    ),
                                  },
                                  {
                                    title: "涉及任务",
                                    render: (_, r) => r.from_tasks.join("、"),
                                  },
                                ]}
                              />
                            ),
                          },
                        ]
                      : []),
                  ]}
                />
              )}

              <Card size="small" title="参与合并的原任务清单" styles={{ body: { padding: "6px 10px" } }}>
                <Table
                  size="small"
                  pagination={false}
                  rowKey="id"
                  dataSource={plan.source_tasks}
                  columns={[
                    { title: "ID", dataIndex: "id", width: 54 },
                    {
                      title: "原任务名称",
                      dataIndex: "name",
                      render: (v: string, r) => (
                        <Space size={6}>
                          <span>{v}</span>
                          {r.is_base && <Tag color="blue">基准</Tag>}
                        </Space>
                      ),
                    },
                    { title: "状态", dataIndex: "status", width: 120 },
                    {
                      title: "表 / 规则数",
                      dataIndex: "table_count",
                      width: 96,
                    },
                    {
                      title: "原目标库",
                      dataIndex: "target_db",
                      render: (v: string) => <code>{v}</code>,
                    },
                  ]}
                />
              </Card>
            </>
          )}
        </div>
      </Spin>
    </Modal>
  );
};
