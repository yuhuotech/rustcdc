import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  DownloadOutlined,
  FileTextOutlined,
  RedoOutlined,
  ReloadOutlined,
  StopOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Drawer,
  Input,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { subscribeRunLogsStream, type StreamLogItem } from "../utils/sseLogs";

export const RunsPage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const { message } = AntdApp.useApp();
  const [runs, setRuns] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [statusFilter, setStatusFilter] = useState("");

  // Log Drawer
  const [logOpen, setLogOpen] = useState(false);
  const [curRun, setCurRun] = useState<any | null>(null);
  const [logs, setLogs] = useState<StreamLogItem[]>([]);
  const [logLevel, setLogLevel] = useState("");
  const [logKw, setLogKw] = useState("");
  const [liveTail, setLiveTail] = useState(false);
  const unsubRef = useRef<(() => void) | null>(null);
  const logBoxRef = useRef<HTMLDivElement | null>(null);

  const stopStream = useCallback(() => {
    if (unsubRef.current) {
      unsubRef.current();
      unsubRef.current = null;
    }
  }, []);

  useEffect(() => {
    return () => stopStream();
  }, [stopStream]);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const qs = new URLSearchParams({ limit: "100" });
      if (statusFilter) qs.set("status", statusFilter);
      const res = await api.get(`/api/v1/projects/${currentProjectId}/runs?${qs.toString()}`);
      setRuns(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载运行记录失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, statusFilter, message]);

  useEffect(() => {
    load();
  }, [load]);

  const loadLogs = useCallback(
    async (run: any) => {
      if (!currentProjectId || !run) return;
      const qs = new URLSearchParams({ limit: "500" });
      if (logLevel) qs.set("level", logLevel);
      if (logKw) qs.set("keyword", logKw);
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/runs/${run.id}/logs?${qs.toString()}`,
      );
      setLogs(res.items || []);
    },
    [currentProjectId, logLevel, logKw],
  );

  useEffect(() => {
    if (logOpen && curRun) loadLogs(curRun);
  }, [logOpen, curRun, loadLogs]);

  // Live SSE streaming
  useEffect(() => {
    stopStream();
    if (!logOpen || !liveTail || !curRun || !currentProjectId) return;
    const afterId = logs.length > 0 ? logs[logs.length - 1].id : 0;
    unsubRef.current = subscribeRunLogsStream({
      projectId: currentProjectId,
      runId: curRun.id,
      afterId,
      level: logLevel || undefined,
      keyword: logKw || undefined,
      onBatch: (batch) => {
        setLogs((prev) => {
          const seen = new Set(prev.map((x) => x.id));
          const merged = [...prev];
          for (const item of batch) {
            if (!seen.has(item.id)) merged.push(item);
          }
          return merged.slice(-2000);
        });
        window.setTimeout(() => {
          if (logBoxRef.current) {
            logBoxRef.current.scrollTop = logBoxRef.current.scrollHeight;
          }
        }, 30);
      },
      onError: (err) => {
        message.warning(`SSE 日志流已断开: ${err.message}`);
        setLiveTail(false);
      },
      onEnd: () => setLiveTail(false),
    });
    return () => stopStream();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [logOpen, liveTail, curRun?.id, currentProjectId, logLevel, logKw]);

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <Space>
            <Typography.Title level={4} style={{ margin: 0 }}>
              运行实例与日志中心
            </Typography.Title>
            <Select
              allowClear
              placeholder="按状态筛选"
              style={{ width: 160 }}
              value={statusFilter || undefined}
              onChange={(v) => setStatusFilter(v || "")}
              options={[
                { value: "running_incremental", label: "实时增量中" },
                { value: "running_snapshot", label: "全量快照中" },
                { value: "starting", label: "启动中" },
                { value: "success", label: "成功" },
                { value: "failed", label: "失败" },
                { value: "retry_waiting", label: "等待重试" },
                { value: "stopped", label: "已停止" },
              ]}
            />
          </Space>
          <Button icon={<ReloadOutlined />} onClick={load}>
            刷新
          </Button>
        </div>
      </Card>

      <Card>
        <Table
          rowKey="id"
          loading={loading}
          dataSource={runs}
          columns={[
            { title: "Run ID", dataIndex: "id", width: 80 },
            {
              title: "所属任务",
              render: (_: any, r: any) => (
                <Space>
                  <Tag color={r.sync_mode === "realtime" ? "blue" : "purple"}>{r.sync_mode}</Tag>
                  <Typography.Text strong>{r.task_name}</Typography.Text>
                </Space>
              ),
            },
            { title: "触发类型", dataIndex: "run_type" },
            { title: "业务日期", dataIndex: "biz_date", render: (v: string) => v || "-" },
            {
              title: "状态",
              dataIndex: "status",
              render: (s: string) => (
                <Tag
                  color={
                    s === "success" || s.startsWith("running")
                      ? "green"
                      : s === "failed"
                      ? "red"
                      : "blue"
                  }
                >
                  {s}
                </Tag>
              ),
            },
            {
              title: "读写统计",
              render: (_: any, r: any) => (
                <span>
                  读 {r.rows_read} / 写 {r.rows_written} / 脏 {r.dirty_rows}
                </span>
              ),
            },
            { title: "开始时间", dataIndex: "started_at", width: 185 },
            {
              title: "操作",
              width: 220,
              render: (_: any, r: any) => (
                <Space size={4}>
                  <Button
                    size="small"
                    icon={<FileTextOutlined />}
                    onClick={() => {
                      setLiveTail(false);
                      setCurRun(r);
                      setLogOpen(true);
                    }}
                  >
                    日志
                  </Button>
                  {["pending", "starting", "running", "running_snapshot", "running_incremental"].includes(
                    r.status,
                  ) && (
                    <Button
                      size="small"
                      danger
                      icon={<StopOutlined />}
                      onClick={async () => {
                        await api.post(`/api/v1/projects/${currentProjectId}/runs/${r.id}/stop`);
                        message.success("已下发终止指令");
                        load();
                      }}
                    >
                      终止
                    </Button>
                  )}
                  {r.sync_mode === "offline" && (
                    <Button
                      size="small"
                      icon={<RedoOutlined />}
                      onClick={async () => {
                        try {
                          await api.post(`/api/v1/projects/${currentProjectId}/runs/${r.id}/retry`);
                          message.success("已发起重跑");
                          load();
                        } catch (e: any) {
                          message.error(e.message);
                        }
                      }}
                    >
                      重跑
                    </Button>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </Card>

      <Drawer
        title={`运行日志 - Run #${curRun?.id || ""} (${curRun?.task_name || ""})`}
        open={logOpen}
        onClose={() => {
          stopStream();
          setLiveTail(false);
          setLogOpen(false);
        }}
        width={920}
      >
        <Space style={{ marginBottom: 12 }} wrap>
          <Select
            allowClear
            placeholder="日志级别"
            style={{ width: 130 }}
            value={logLevel || undefined}
            onChange={(v) => setLogLevel(v || "")}
            options={["DEBUG", "INFO", "WARN", "ERROR"].map((l) => ({ value: l, label: l }))}
          />
          <Input.Search
            placeholder="关键字检索"
            style={{ width: 240 }}
            value={logKw}
            onChange={(e) => setLogKw(e.target.value)}
            onSearch={() => curRun && loadLogs(curRun)}
            allowClear
          />
          <Button icon={<ReloadOutlined />} onClick={() => curRun && loadLogs(curRun)}>
            刷新日志
          </Button>
          <Button
            icon={<DownloadOutlined />}
            disabled={logs.length === 0}
            onClick={() => {
              const content = logs
                .map((l) => `[${l.logged_at}] [${l.level}] ${l.message}`)
                .join("\n");
              const blob = new Blob([content], { type: "text/plain;charset=utf-8" });
              const url = URL.createObjectURL(blob);
              const a = document.createElement("a");
              a.href = url;
              a.download = `rustcdc-run-${curRun?.id || "logs"}.log`;
              a.click();
              URL.revokeObjectURL(url);
            }}
          >
            下载日志
          </Button>
          <Space size={6}>
            <Switch checked={liveTail} onChange={(c) => setLiveTail(c)} />
            <Typography.Text>
              SSE 实时追踪 {liveTail && <Tag color="processing">LIVE</Tag>}
            </Typography.Text>
          </Space>
        </Space>
        {curRun?.error_summary && (
          <Card size="small" style={{ marginBottom: 12, borderColor: "#ffccc7", background: "#fff2f0" }}>
            <Typography.Text type="danger">错误摘要：{curRun.error_summary}</Typography.Text>
          </Card>
        )}
        <div ref={logBoxRef} className="code-block" style={{ maxHeight: "70vh", overflowY: "auto" }}>
          {logs.length === 0
            ? "暂无日志记录"
            : logs.map((l) => `[${l.logged_at}] [${l.level}] ${l.message}`).join("\n")}
        </div>
      </Drawer>
    </Space>
  );
};
