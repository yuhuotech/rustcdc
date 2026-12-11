import React, { useEffect, useState } from "react";
import {
  Alert,
  App as AntdApp,
  Button,
  Checkbox,
  Collapse,
  Input,
  InputNumber,
  Modal,
  Select,
  Space,
  Spin,
  Table,
  Tag,
  Typography,
} from "antd";
import {
  DiffOutlined,
  ExclamationCircleOutlined,
  SendOutlined,
  ToolOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";

export interface ReconcileDetailItem {
  source_db: string;
  source_table: string;
  target_db?: string;
  target_table?: string;
  pk_columns?: string[];
  diff_keys?: string[];
  sample_diff_keys?: string[];
  extra_target_keys?: string[];
  schema_diffs?: string[];
  index_diffs?: string[];
}

export function extractDiffKeys(d: ReconcileDetailItem): string[] {
  const base = Array.isArray(d.sample_diff_keys) && d.sample_diff_keys.length > 0
    ? d.sample_diff_keys
    : Array.isArray(d.diff_keys)
    ? d.diff_keys
    : [];
  const extra = Array.isArray(d.extra_target_keys) ? d.extra_target_keys : [];
  const merged = [...base];
  for (const k of extra) {
    if (!merged.includes(k) && !merged.includes(`tgt_only:${k}`)) {
      merged.push(`tgt_only:${k}`);
    }
  }
  return merged;
}

export interface ReconcileFieldDiffModalProps {
  projectId: number | null;
  taskId: number | null;
  detail: ReconcileDetailItem | null;
  open: boolean;
  onClose: () => void;
}

export const ReconcileFieldDiffModal: React.FC<ReconcileFieldDiffModalProps> = ({
  projectId,
  taskId,
  detail,
  open,
  onClose,
}) => {
  const [loading, setLoading] = useState(false);
  const [items, setItems] = useState<any[]>([]);
  const [errMsg, setErrMsg] = useState<string | null>(null);

  useEffect(() => {
    if (!open || !projectId || !taskId || !detail) {
      setLoading(false);
      setItems([]);
      setErrMsg(null);
      return;
    }
    let cancelled = false;
    setItems([]);
    setErrMsg(null);
    const keys = extractDiffKeys(detail);
    if (keys.length === 0) {
      setLoading(false);
      return;
    }
    setLoading(true);
    api
      .post(`/api/v1/projects/${projectId}/tasks/${taskId}/reconcile/diff-detail`, {
        source_db: detail.source_db,
        source_table: detail.source_table,
        target_db: detail.target_db || detail.source_db,
        target_table: detail.target_table || detail.source_table,
        pk_columns: detail.pk_columns && detail.pk_columns.length > 0 ? detail.pk_columns : [],
        diff_keys: keys.slice(0, 30),
      })
      .then((res) => {
        if (!cancelled) setItems(res?.items || []);
      })
      .catch((e: any) => {
        if (!cancelled) setErrMsg(e?.message || "读取字段级差异明细失败");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [open, projectId, taskId, detail]);

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={<Button onClick={onClose}>关闭</Button>}
      width={920}
      title={
        <Space size={8}>
          <DiffOutlined style={{ color: "#2563eb" }} />
          <span>
            差异字段值实时对比
            {detail ? ` · ${detail.source_db}.${detail.source_table}` : ""}
          </span>
        </Space>
      }
    >
      {loading ? (
        <div style={{ padding: "48px 0", textAlign: "center" }}>
          <Spin tip="正在实时查询源端与目标端对应主键行并进行逐字段值对比..." />
        </div>
      ) : errMsg ? (
        <Alert type="error" showIcon message="加载差异明细失败" description={errMsg} />
      ) : items.length === 0 ? (
        <Alert type="info" showIcon message="暂无可展示的差异主键明细" />
      ) : (
        <Collapse
          defaultActiveKey={items.slice(0, 3).map((it: any) => String(it.pk_key))}
          items={items.map((it: any) => {
            const changedCount = (it.fields || []).filter((f: any) => f.diff_kind !== "same").length;
            const statusColor =
              it.status === "missing_in_target"
                ? "orange"
                : it.status === "extra_in_target"
                ? "purple"
                : it.status === "changed"
                ? "red"
                : "green";
            const statusLabel =
              it.status === "missing_in_target"
                ? "目标缺失"
                : it.status === "extra_in_target"
                ? "目标多余行"
                : it.status === "changed"
                ? `值不一致 (${changedCount}列)`
                : "已一致";
            return {
              key: String(it.pk_key),
              label: (
                <Space>
                  <Typography.Text strong code>
                    PK = {it.pk_key}
                  </Typography.Text>
                  <Tag color={statusColor}>{statusLabel}</Tag>
                </Space>
              ),
              children: (
                <Table
                  size="small"
                  pagination={false}
                  rowKey="column"
                  dataSource={it.fields || []}
                  columns={[
                    {
                      title: "字段名",
                      dataIndex: "column",
                      width: 180,
                      render: (c: string, row: any) => (
                        <Typography.Text code strong={row.diff_kind !== "same"}>
                          {c}
                        </Typography.Text>
                      ),
                    },
                    {
                      title: "源端值",
                      dataIndex: "source_value",
                      render: (v: any, row: any) => (
                        <span
                          style={{
                            fontFamily: "monospace",
                            fontSize: 12,
                            color: row.diff_kind === "changed" ? "#16a34a" : undefined,
                            background:
                              row.diff_kind === "changed" ? "rgba(22,163,74,0.08)" : undefined,
                            padding: row.diff_kind === "changed" ? "1px 4px" : undefined,
                            borderRadius: 3,
                            wordBreak: "break-all",
                          }}
                        >
                          {v === null || v === undefined ? <Typography.Text type="secondary">NULL</Typography.Text> : String(v)}
                        </span>
                      ),
                    },
                    {
                      title: "目标端值",
                      dataIndex: "target_value",
                      render: (v: any, row: any) => (
                        <span
                          style={{
                            fontFamily: "monospace",
                            fontSize: 12,
                            color:
                              row.diff_kind === "changed" || row.diff_kind === "extra_in_target"
                                ? "#dc2626"
                                : undefined,
                            background:
                              row.diff_kind === "changed" || row.diff_kind === "extra_in_target"
                                ? "rgba(220,38,38,0.08)"
                                : undefined,
                            padding:
                              row.diff_kind === "changed" || row.diff_kind === "extra_in_target"
                                ? "1px 4px"
                                : undefined,
                            borderRadius: 3,
                            wordBreak: "break-all",
                          }}
                        >
                          {v === null || v === undefined ? <Typography.Text type="secondary">NULL</Typography.Text> : String(v)}
                        </span>
                      ),
                    },
                    {
                      title: "状态",
                      dataIndex: "diff_kind",
                      width: 100,
                      render: (k: string) =>
                        k === "same" ? (
                          <Tag color="green">一致</Tag>
                        ) : k === "changed" ? (
                          <Tag color="red">不一致</Tag>
                        ) : k === "missing_in_target" ? (
                          <Tag color="orange">目标缺失</Tag>
                        ) : (
                          <Tag color="purple">目标多余</Tag>
                        ),
                    },
                  ]}
                />
              ),
            };
          })}
        />
      )}
    </Modal>
  );
};

export interface ReconcileRepairModalProps {
  projectId: number | null;
  taskId: number | null;
  detail: ReconcileDetailItem | null;
  open: boolean;
  onClose: () => void;
  onRepaired?: () => void;
}

export const ReconcileRepairModal: React.FC<ReconcileRepairModalProps> = ({
  projectId,
  taskId,
  detail,
  open,
  onClose,
  onRepaired,
}) => {
  const { message } = AntdApp.useApp();
  const [allowReverseDelete, setAllowReverseDelete] = useState(false);
  const [maxRows, setMaxRows] = useState(100);
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (open) {
      // Safe by default: never pre-check reverse delete.
      setAllowReverseDelete(false);
      setMaxRows(100);
    }
  }, [open]);

  const keys = detail ? extractDiffKeys(detail) : [];
  const extraCount = detail
    ? (detail.extra_target_keys?.length || 0) +
      keys.filter((k) => String(k).startsWith("tgt_only:")).length
    : 0;

  const handleConfirm = async () => {
    if (!projectId || !taskId || !detail) return;
    setSubmitting(true);
    try {
      const res = await api.post(
        `/api/v1/projects/${projectId}/tasks/${taskId}/reconcile/repair`,
        {
          source_db: detail.source_db,
          source_table: detail.source_table,
          target_db: detail.target_db || detail.source_db,
          target_table: detail.target_table || detail.source_table,
          pk_columns: detail.pk_columns && detail.pk_columns.length > 0 ? detail.pk_columns : [],
          diff_keys: keys,
          allow_reverse_delete: allowReverseDelete,
          max_rows: maxRows,
        },
      );
      const failedCount = Array.isArray(res?.failed_keys) ? res.failed_keys.length : 0;
      message.success(
        `修复完成：Upsert ${res?.repaired_upserts || 0} 条，Delete ${res?.repaired_deletes || 0} 条${
          failedCount > 0 ? `，跳过/失败 ${failedCount} 条` : ""
        }`,
      );
      onRepaired?.();
      onClose();
    } catch (e: any) {
      message.error(e?.message || "差异数据修复失败");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal
      open={open}
      onCancel={onClose}
      width={560}
      title={
        <Space size={8}>
          <ToolOutlined style={{ color: "#2563eb" }} />
          <span>安全差异数据修复确认</span>
        </Space>
      }
      okText={allowReverseDelete ? "确认修复（含反向删除）" : "确认按源端值补写 (Upsert)"}
      okButtonProps={{ danger: allowReverseDelete, loading: submitting }}
      onOk={() => void handleConfirm()}
    >
      {detail && (
        <Space direction="vertical" size={14} style={{ width: "100%" }}>
          <div>
            将对{" "}
            <Typography.Text code strong>
              {detail.source_db}.{detail.source_table}
            </Typography.Text>{" "}
            →{" "}
            <Typography.Text code strong>
              {detail.target_db || detail.source_db}.{detail.target_table || detail.source_table}
            </Typography.Text>{" "}
            的 <Tag color="blue">{keys.length}</Tag> 条差异主键按源端最新权威数据执行修复。
          </div>

          {extraCount > 0 && (
            <Alert
              type="error"
              showIcon
              icon={<WarningOutlined />}
              message="高危提示：检测到目标端存在源端已不存在的多余行"
              description="默认仅执行安全的 Upsert 补写并自动跳过目标多余行。如需清理目标端多余记录，请明确勾选下方「授权反向删除目标多余行」。"
            />
          )}

          <div
            style={{
              padding: "10px 12px",
              borderRadius: 6,
              border: allowReverseDelete ? "1px solid #ef4444" : "1px solid var(--rcdc-divider)",
              background: allowReverseDelete ? "rgba(239,68,68,0.06)" : undefined,
            }}
          >
            <Checkbox
              checked={allowReverseDelete}
              onChange={(e) => setAllowReverseDelete(e.target.checked)}
            >
              <Typography.Text type={allowReverseDelete ? "danger" : undefined} strong={allowReverseDelete}>
                授权反向删除目标库多余行（源端查无记录时执行 DELETE）
              </Typography.Text>
            </Checkbox>
          </div>

          <Space align="center">
            <Typography.Text>单次最大修复行数上限：</Typography.Text>
            <InputNumber
              min={1}
              max={500}
              value={maxRows}
              onChange={(v) => setMaxRows(Number(v || 100))}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              （防误操作安全上限，范围 1~500）
            </Typography.Text>
          </Space>
        </Space>
      )}
    </Modal>
  );
};

export interface DirtyRecordReplayModalProps {
  projectId: number | null;
  taskId: number | null;
  dirtyRecord: any | null;
  open: boolean;
  onClose: () => void;
  onReplayed?: () => void;
}

export const DirtyRecordReplayModal: React.FC<DirtyRecordReplayModalProps> = ({
  projectId,
  taskId,
  dirtyRecord,
  open,
  onClose,
  onReplayed,
}) => {
  const { message } = AntdApp.useApp();
  const [targetDb, setTargetDb] = useState("");
  const [targetTable, setTargetTable] = useState("");
  const [op, setOp] = useState<"insert" | "update" | "delete">("insert");
  const [jsonText, setJsonText] = useState("{}");
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (!open || !dirtyRecord) return;
    setTargetDb("");
    setTargetTable("");
    setOp("insert");
    let raw = dirtyRecord.raw_sample;
    if (typeof raw === "string") {
      try {
        raw = JSON.parse(raw);
      } catch {
        raw = { raw_value: raw };
      }
    }
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      raw = {};
    }
    setJsonText(JSON.stringify(raw, null, 2));
  }, [open, dirtyRecord]);

  const handleReplay = async () => {
    if (!projectId || !taskId || !dirtyRecord) return;
    let parsed: Record<string, any>;
    try {
      const obj = JSON.parse(jsonText);
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
        message.error("行数据必须是 JSON 对象格式（{ \"col\": value }）");
        return;
      }
      parsed = obj;
    } catch (e: any) {
      message.error(`JSON 语法错误：${e?.message || "无法解析"}`);
      return;
    }
    setSubmitting(true);
    try {
      const res = await api.post(
        `/api/v1/projects/${projectId}/tasks/${taskId}/dirty-records/${dirtyRecord.id}/replay`,
        {
          target_db: targetDb.trim() || undefined,
          target_table: targetTable.trim() || undefined,
          op,
          edited_row: parsed,
        },
      );
      message.success(
        `重放成功：已直接写入 ${res.target_db}.${res.target_table}（${res.written_rows || 1} 行）`,
      );
      onReplayed?.();
      onClose();
    } catch (e: any) {
      message.error(e?.message || "单行重放失败");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal
      open={open}
      onCancel={onClose}
      width={680}
      title={
        <Space size={8}>
          <SendOutlined style={{ color: "#2563eb" }} />
          <span>脏数据单行编辑与直写重放</span>
        </Space>
      }
      okText="直接写入目标表重放"
      okButtonProps={{ loading: submitting }}
      onOk={() => void handleReplay()}
    >
      {dirtyRecord && (
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <Alert
            type="warning"
            showIcon
            icon={<ExclamationCircleOutlined />}
            message={`原始失败原因：${dirtyRecord.reason}`}
            description="编辑修正异常字段（如超长字符串、非法日期或空主键）后将直接按 Upsert 写入目标表，不会二次执行字段转换管线，任务停止状态下也可安全重放。"
          />
          <Space wrap style={{ width: "100%" }}>
            <Input
              style={{ width: 200 }}
              addonBefore="目标库"
              placeholder="留空自动解析"
              value={targetDb}
              onChange={(e) => setTargetDb(e.target.value)}
            />
            <Input
              style={{ width: 220 }}
              addonBefore="目标表"
              placeholder="留空自动解析"
              value={targetTable}
              onChange={(e) => setTargetTable(e.target.value)}
            />
            <Select
              style={{ width: 140 }}
              value={op}
              onChange={(v) => setOp(v)}
              options={[
                { value: "insert", label: "Upsert / Insert" },
                { value: "update", label: "Update" },
                { value: "delete", label: "Delete" },
              ]}
            />
          </Space>
          <div>
            <Typography.Text strong style={{ display: "block", marginBottom: 4 }}>
              编辑目标行字段（JSON 对象）：
            </Typography.Text>
            <Input.TextArea
              rows={12}
              value={jsonText}
              onChange={(e) => setJsonText(e.target.value)}
              style={{ fontFamily: "monospace", fontSize: 12.5 }}
            />
          </div>
        </Space>
      )}
    </Modal>
  );
};
