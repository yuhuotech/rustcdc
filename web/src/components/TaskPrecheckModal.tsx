import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  CheckCircleOutlined,
  CloseCircleOutlined,
  ExclamationCircleOutlined,
  InfoCircleOutlined,
  PlayCircleOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
} from "@ant-design/icons";
import { Alert, Button, Modal, Space, Spin, Table, Tag, Typography } from "antd";
import { api } from "../api/client";

export interface PrecheckItem {
  code: string;
  severity: "error" | "warn" | "info";
  table: string;
  column?: string | null;
  message: string;
  suggestion?: string | null;
}

export interface PrecheckResponse {
  ok: boolean;
  blocking_count: number;
  warning_count: number;
  items: PrecheckItem[];
}

export interface TaskPrecheckModalProps {
  projectId: number | null;
  taskId: number | null;
  taskName?: string;
  open: boolean;
  onClose: () => void;
  onProceedStart?: () => void | Promise<void>;
  proceedLabel?: string;
}

export const TaskPrecheckModal: React.FC<TaskPrecheckModalProps> = ({
  projectId,
  taskId,
  taskName,
  open,
  onClose,
  onProceedStart,
  proceedLabel = "忽略告警并启动",
}) => {
  const [loading, setLoading] = useState(false);
  const [report, setReport] = useState<PrecheckResponse | null>(null);
  const [errMsg, setErrMsg] = useState<string | null>(null);
  const [starting, setStarting] = useState(false);
  const reqSeqRef = useRef(0);

  const runCheck = useCallback(async () => {
    if (!projectId || !taskId) return;
    const seq = ++reqSeqRef.current;
    setLoading(true);
    setErrMsg(null);
    try {
      const res = await api.post<PrecheckResponse>(
        `/api/v1/projects/${projectId}/tasks/${taskId}/precheck`,
      );
      if (seq !== reqSeqRef.current) return;
      setReport(res);
    } catch (e: any) {
      if (seq !== reqSeqRef.current) return;
      setReport(null);
      setErrMsg(e?.message || "执行启动前兼容性预检失败");
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false);
      }
    }
  }, [projectId, taskId]);

  useEffect(() => {
    if (open && projectId && taskId) {
      void runCheck();
    } else {
      reqSeqRef.current += 1;
      setLoading(false);
      setReport(null);
      setErrMsg(null);
    }
    return () => {
      reqSeqRef.current += 1;
    };
  }, [open, projectId, taskId, runCheck]);

  const handleProceed = async () => {
    if (!onProceedStart) return;
    setStarting(true);
    try {
      await onProceedStart();
      onClose();
    } finally {
      setStarting(false);
    }
  };

  const canProceed = Boolean(onProceedStart && report && report.blocking_count === 0 && !loading);

  return (
    <Modal
      open={open}
      onCancel={onClose}
      width={860}
      title={
        <Space size={8}>
          <SafetyCertificateOutlined style={{ color: "#2563eb" }} />
          <span>启动前兼容性预检 (PreCheck){taskName ? ` · ${taskName}` : ""}</span>
        </Space>
      }
      footer={
        <Space>
          <Button icon={<ReloadOutlined />} onClick={() => void runCheck()} loading={loading}>
            重新检查
          </Button>
          <Button onClick={onClose}>关闭</Button>
          {onProceedStart && (
            <Button
              type="primary"
              icon={<PlayCircleOutlined />}
              disabled={!canProceed}
              loading={starting}
              onClick={() => void handleProceed()}
            >
              {report && report.warning_count === 0 ? "通过检查并启动" : proceedLabel}
            </Button>
          )}
        </Space>
      }
    >
      {loading ? (
        <div style={{ padding: "48px 0", textAlign: "center" }}>
          <Spin tip="正在探测源/目标表结构并校验字段类型、长度、主键与非空约束..." />
        </div>
      ) : errMsg ? (
        <Alert type="error" showIcon message="预检执行失败" description={errMsg} />
      ) : report ? (
        <Space direction="vertical" size={14} style={{ width: "100%" }}>
          {report.blocking_count > 0 ? (
            <Alert
              type="error"
              showIcon
              icon={<CloseCircleOutlined />}
              message={`发现 ${report.blocking_count} 项阻断级冲突，建议先修正字段映射或目标表结构`}
              description={`同时存在 ${report.warning_count} 项风险警告。阻断项未解除前禁止直接启动，避免运行时批量脏数据或写入崩溃。`}
            />
          ) : report.warning_count > 0 ? (
            <Alert
              type="warning"
              showIcon
              icon={<ExclamationCircleOutlined />}
              message={`无阻断错误，发现 ${report.warning_count} 项潜在风险提示`}
              description="包含可能的精度截断、UTF8MB4 字节扩容不足、保留关键字或无主键增量提示，确认可接受后可继续启动。"
            />
          ) : (
            <Alert
              type="success"
              showIcon
              icon={<CheckCircleOutlined />}
              message="所有结构与类型兼容性检查全部通过"
              description="未发现跨类型家族冲突、长度截断风险或未映射目标非空列。"
            />
          )}

          <Space size={8}>
            <Tag color={report.blocking_count > 0 ? "red" : "default"}>
              阻断错误：{report.blocking_count}
            </Tag>
            <Tag color={report.warning_count > 0 ? "orange" : "default"}>
              风险警告：{report.warning_count}
            </Tag>
            <Tag color="blue">总条目：{report.items.length}</Tag>
          </Space>

          {report.items.length > 0 && (
            <Table
              size="small"
              rowKey={(r, idx) => `${r.code}-${r.table}-${r.column || ""}-${idx}`}
              pagination={{ pageSize: 8, hideOnSinglePage: true }}
              dataSource={report.items}
              columns={[
                {
                  title: "级别",
                  dataIndex: "severity",
                  width: 82,
                  render: (sev: PrecheckItem["severity"]) =>
                    sev === "error" ? (
                      <Tag color="red" icon={<CloseCircleOutlined />}>
                        阻断
                      </Tag>
                    ) : sev === "warn" ? (
                      <Tag color="orange" icon={<ExclamationCircleOutlined />}>
                        警告
                      </Tag>
                    ) : (
                      <Tag color="blue" icon={<InfoCircleOutlined />}>
                        提示
                      </Tag>
                    ),
                },
                {
                  title: "规则",
                  dataIndex: "code",
                  width: 78,
                  render: (c: string) => <Tag>{c}</Tag>,
                },
                {
                  title: "库表 / 字段",
                  width: 210,
                  render: (_: any, r: PrecheckItem) => (
                    <div>
                      <Typography.Text code style={{ fontSize: 11.5 }}>
                        {r.table}
                      </Typography.Text>
                      {r.column && (
                        <div style={{ marginTop: 2 }}>
                          <Tag color="geekblue" style={{ fontSize: 11 }}>
                            {r.column}
                          </Tag>
                        </div>
                      )}
                    </div>
                  ),
                },
                {
                  title: "冲突说明与建议",
                  render: (_: any, r: PrecheckItem) => (
                    <div>
                      <div style={{ fontSize: 12.5 }}>{r.message}</div>
                      {r.suggestion && (
                        <Typography.Text type="secondary" style={{ fontSize: 11.5 }}>
                          建议：{r.suggestion}
                        </Typography.Text>
                      )}
                    </div>
                  ),
                },
              ]}
            />
          )}
        </Space>
      ) : null}
    </Modal>
  );
};
