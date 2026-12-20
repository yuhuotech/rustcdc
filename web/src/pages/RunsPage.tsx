import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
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
import { useI18n } from "../i18n";
import { subscribeRunLogsStream, type StreamLogItem } from "../utils/sseLogs";
import { formatLocalDateTime } from "../utils/time";

export const RunsPage: React.FC = () => {
  const { currentProjectId, hasProjectPerm } = useAuth();
  const canOperateTask = hasProjectPerm("task:operate");
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [runs, setRuns] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [statusFilter, setStatusFilter] = useState("");

  // Log Drawer
  const [logOpen, setLogOpen] = useState(false);
  const [curRun, setCurRun] = useState<any | null>(null);
  const [curRunProjectId, setCurRunProjectId] = useState<number | null>(null);
  const [logs, setLogs] = useState<StreamLogItem[]>([]);
  const [logLevel, setLogLevel] = useState("");
  const [logKw, setLogKw] = useState("");
  const [liveTail, setLiveTail] = useState(false);
  const unsubRef = useRef<(() => void) | null>(null);
  const logBoxRef = useRef<HTMLDivElement | null>(null);
  const reqSeqRef = useRef(0);
  const logReqSeqRef = useRef(0);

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
    const seq = ++reqSeqRef.current;
    setLoading(true);
    try {
      const qs = new URLSearchParams({ limit: "100" });
      if (statusFilter) qs.set("status", statusFilter);
      const res = await api.get(`/api/v1/projects/${currentProjectId}/runs?${qs.toString()}`);
      if (seq !== reqSeqRef.current) return;
      setRuns(res.items || []);
    } catch (e: any) {
      if (seq !== reqSeqRef.current) return;
      message.error(e.message || t("runs.loadFailed"));
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, statusFilter, message, t]);

  useEffect(() => {
    logReqSeqRef.current += 1;
    stopStream();
    setLogOpen(false);
    setCurRun(null);
    setCurRunProjectId(null);
    setLogs([]);
    setLiveTail(false);
  }, [currentProjectId, stopStream]);

  useEffect(() => {
    load();
    return () => {
      reqSeqRef.current += 1;
    };
  }, [load]);

  const loadLogs = useCallback(
    async (run: any, kwOverride?: string): Promise<StreamLogItem[] | null> => {
      if (!currentProjectId || !run) return null;
      const seq = ++logReqSeqRef.current;
      try {
        const qs = new URLSearchParams({ limit: "500" });
        if (logLevel) qs.set("level", logLevel);
        const kw = kwOverride !== undefined ? kwOverride : "";
        if (kw.trim()) qs.set("keyword", kw.trim());
        const res = await api.get(
          `/api/v1/projects/${currentProjectId}/runs/${run.id}/logs?${qs.toString()}`,
        );
        if (seq !== logReqSeqRef.current) return null;
        const list: StreamLogItem[] = res.items || [];
        setLogs(list);
        return list;
      } catch (e: any) {
        if (seq !== logReqSeqRef.current) return null;
        message.error(e?.message || "加载运行日志失败");
        return null;
      }
    },
    [currentProjectId, logLevel, message],
  );

  // Load initial logs and, once finished, start SSE stream from its last log ID (no race with loadLogs)
  useEffect(() => {
    stopStream();
    if (
      !logOpen ||
      !curRun ||
      !currentProjectId ||
      (curRunProjectId !== null && curRunProjectId !== currentProjectId)
    ) {
      return;
    }
    let cancelled = false;

    (async () => {
      const loaded = await loadLogs(curRun);
      if (cancelled || !liveTail) return;
      const afterId =
        loaded && loaded.length > 0 ? loaded[loaded.length - 1].id : 0;
      unsubRef.current = subscribeRunLogsStream({
        projectId: currentProjectId,
        runId: curRun.id,
        afterId,
        level: logLevel || undefined,
        onBatch: (batch) => {
          if (cancelled) return;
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
          if (cancelled) return;
          message.warning(t("runs.sseDisconnected", { msg: err.message }));
          setLiveTail(false);
        },
        onEnd: () => {
          if (!cancelled) setLiveTail(false);
        },
      });
    })();

    return () => {
      cancelled = true;
      logReqSeqRef.current += 1;
      stopStream();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [logOpen, liveTail, curRun?.id, curRunProjectId, currentProjectId, logLevel, loadLogs, stopStream]);

  const displayedLogs = useMemo(() => {
    const kw = logKw.trim().toLowerCase();
    if (!kw) return logs;
    return logs.filter(
      (l) =>
        String(l.message || "").toLowerCase().includes(kw) ||
        String(l.level || "").toLowerCase().includes(kw),
    );
  }, [logs, logKw]);

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "14px 18px" } }}>
        <div className="rustcdc-toolbar">
          <Space size={8}>
            <Select
              allowClear
              placeholder={t("runs.filterStatus")}
              style={{ width: 175 }}
              value={statusFilter || undefined}
              onChange={(v) => setStatusFilter(v || "")}
              options={[
                { value: "running_incremental", label: t("runs.statusIncremental") },
                { value: "running_snapshot", label: t("runs.statusSnapshot") },
                { value: "starting", label: t("runs.statusStarting") },
                { value: "success", label: t("runs.statusSuccess") },
                { value: "failed", label: t("runs.statusFailed") },
                { value: "retry_waiting", label: t("runs.statusRetryWaiting") },
                { value: "stopped", label: t("runs.statusStopped") },
              ]}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {t("runs.totalCount", { count: runs.length })}
            </Typography.Text>
          </Space>
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            {t("common.refresh")}
          </Button>
        </div>

        <Table
          rowKey="id"
          loading={loading}
          dataSource={runs}
          columns={[
            { title: t("runs.colRunId"), dataIndex: "id", width: 80 },
            {
              title: t("runs.colTask"),
              render: (_: any, r: any) => (
                <Space>
                  <Tag color={r.sync_mode === "realtime" ? "blue" : "purple"}>{r.sync_mode}</Tag>
                  <Typography.Text strong>{r.task_name}</Typography.Text>
                </Space>
              ),
            },
            { title: t("runs.colTriggerType"), dataIndex: "run_type" },
            { title: t("runs.colBizDate"), dataIndex: "biz_date", render: (v: string) => v || "-" },
            {
              title: t("common.status"),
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
              title: t("runs.colStats"),
              render: (_: any, r: any) => (
                <span>
                  {t("runs.statsFormat", {
                    read: r.rows_read,
                    written: r.rows_written,
                    dirty: r.dirty_rows,
                  })}
                </span>
              ),
            },
            {
              title: t("runs.colStartedAt"),
              dataIndex: "started_at",
              width: 185,
              render: (v: string) => formatLocalDateTime(v),
            },
            {
              title: t("common.actions"),
              width: 220,
              render: (_: any, r: any) => (
                <Space size={4}>
                  <Button
                    size="small"
                    icon={<FileTextOutlined />}
                    onClick={() => {
                      setLiveTail(false);
                      setCurRun(r);
                      setCurRunProjectId(currentProjectId);
                      setLogOpen(true);
                    }}
                  >
                    {t("common.logs")}
                  </Button>
                  {["pending", "starting", "running", "running_snapshot", "running_incremental"].includes(
                    r.status,
                  ) && (
                    <Button
                      size="small"
                      danger
                      icon={<StopOutlined />}
                      disabled={!canOperateTask}
                      onClick={async () => {
                        try {
                          await api.post(`/api/v1/projects/${currentProjectId}/runs/${r.id}/stop`);
                          message.success(t("runs.stopSuccess"));
                          load();
                        } catch (e: any) {
                          message.error(e?.message || "停止运行失败");
                        }
                      }}
                    >
                      {t("runs.stopBtn")}
                    </Button>
                  )}
                  {r.sync_mode === "offline" && (
                    <Button
                      size="small"
                      icon={<RedoOutlined />}
                      disabled={!canOperateTask}
                      onClick={async () => {
                        try {
                          await api.post(`/api/v1/projects/${currentProjectId}/runs/${r.id}/retry`);
                          message.success(t("runs.retrySuccess"));
                          load();
                        } catch (e: any) {
                          message.error(e.message);
                        }
                      }}
                    >
                      {t("runs.retryBtn")}
                    </Button>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </Card>

      <Drawer
        title={t("runs.drawerTitle", { id: curRun?.id || "", name: curRun?.task_name || "" })}
        open={logOpen}
        onClose={() => {
          stopStream();
          setLiveTail(false);
          setLogOpen(false);
        }}
        width="50vw"
      >
        <Space style={{ marginBottom: 12 }} wrap>
          <Select
            allowClear
            placeholder={t("runs.logLevelPlaceholder")}
            style={{ width: 130 }}
            value={logLevel || undefined}
            onChange={(v) => setLogLevel(v || "")}
            options={["DEBUG", "INFO", "WARN", "ERROR"].map((l) => ({ value: l, label: l }))}
          />
          <Input.Search
            placeholder={t("runs.logSearchPlaceholder")}
            style={{ width: 240 }}
            value={logKw}
            onChange={(e) => setLogKw(e.target.value)}
            onSearch={(val) => curRun && void loadLogs(curRun, val)}
            allowClear
          />
          <Button icon={<ReloadOutlined />} onClick={() => curRun && void loadLogs(curRun, logKw)}>
            {t("runs.refreshLogs")}
          </Button>
          <Button
            icon={<DownloadOutlined />}
            disabled={displayedLogs.length === 0}
            onClick={() => {
              const content = displayedLogs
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
            {t("runs.downloadLogs")}
          </Button>
          <Space size={6}>
            <Switch checked={liveTail} onChange={(c) => setLiveTail(c)} />
            <Typography.Text>
              {t("runs.sseLiveTail")} {liveTail && <Tag color="processing">LIVE</Tag>}
            </Typography.Text>
          </Space>
        </Space>
        {curRun?.error_summary && (
          <Card
            size="small"
            style={{
              marginBottom: 12,
              borderColor: "var(--rcdc-danger-border)",
              background: "var(--rcdc-danger-bg)",
            }}
          >
            <Typography.Text type="danger">
              {t("runs.errorSummary", { msg: curRun.error_summary })}
            </Typography.Text>
          </Card>
        )}
        <div ref={logBoxRef} className="code-block" style={{ maxHeight: "70vh", overflowY: "auto" }}>
          {displayedLogs.length === 0
            ? t("runs.emptyLogs")
            : displayedLogs.map((l) => `[${l.logged_at}] [${l.level}] ${l.message}`).join("\n")}
        </div>
      </Drawer>
    </div>
  );
};
