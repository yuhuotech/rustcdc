import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { App as AntdApp, Button, Input, Modal, Popconfirm, Select, Space, Switch } from "antd";
import {
  CloseOutlined,
  CopyOutlined,
  DiffOutlined,
  DownOutlined,
  EditOutlined,
  EyeOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  RightOutlined,
  RollbackOutlined,
  SafetyCertificateOutlined,
  SendOutlined,
  StopOutlined,
  SyncOutlined,
  ToolOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { subscribeRunLogsStream } from "../utils/sseLogs";
import { formatLocalDateTime } from "../utils/time";
import { MetricsChart } from "./MetricsChart";
import { DateTimeSecondPicker, normalizeTimestampToSecondMs } from "./DateTimeSecondPicker";
import {
  DynamicAddTablesDialog,
  type EngineCapabilityLite,
  type TableRefItem,
} from "./DynamicAddTablesDialog";
import {
  DirtyRecordReplayModal,
  extractDiffKeys,
  ReconcileFieldDiffModal,
  ReconcileRepairModal,
  type ReconcileDetailItem,
} from "./ReconcileDiffModals";
import { TaskPrecheckModal } from "./TaskPrecheckModal";
import { CheckpointViewer } from "./CheckpointViewer";

export type OpsTabKey =
  | "tables"
  | "logs"
  | "ddl"
  | "dirty"
  | "reconcile"
  | "checkpoint"
  | "metrics"
  | "versions";

export type ResetCheckpointMode =
  | "initial"
  | "latest_offset"
  | "timestamp"
  | "specific_offset"
  | "gtid";

const MAX_CACHED_LOGS = 1000;

const ACTIVE_STATUSES = new Set([
  "starting",
  "running",
  "running_snapshot",
  "running_incremental",
  "pausing",
  "recovering",
]);

const TASK_STATUS_META: Record<string, { label: string; tone: string }> = {
  draft: { label: "草稿", tone: "neutral" },
  submitted: { label: "已发布", tone: "blue" },
  starting: { label: "启动中", tone: "cyan" },
  running: { label: "运行中", tone: "emerald" },
  running_snapshot: { label: "全量初始化中", tone: "indigo" },
  running_incremental: { label: "实时增量中", tone: "emerald" },
  pausing: { label: "暂停中", tone: "amber" },
  paused: { label: "已暂停", tone: "amber" },
  recovering: { label: "异常恢复中", tone: "amber" },
  stopped: { label: "已停止", tone: "neutral" },
  failed: { label: "异常失败", tone: "red" },
};

const STAGE_META: Record<string, { label: string; tone: string; order: number }> = {
  snapshotting: { label: "全量同步中", tone: "indigo", order: 0 },
  failed: { label: "失败", tone: "red", order: 1 },
  paused_error: { label: "异常暂停", tone: "amber", order: 2 },
  pending_snapshot: { label: "待全量", tone: "neutral", order: 3 },
  streaming: { label: "实时增量中", tone: "emerald", order: 4 },
  incremental: { label: "实时增量中", tone: "emerald", order: 4 },
};

const FALLBACK_ENGINE_CAPS: Record<string, EngineCapabilityLite> = {
  mysql: {
    engine: "mysql",
    label: "MySQL / MariaDB / TiDB",
    supports_catalog_discovery: true,
    supports_dynamic_tables: true,
    supports_reconcile: true,
    namespace_label: "数据库",
    resource_label: "数据表",
  },
  doris: {
    engine: "doris",
    label: "Apache Doris / StarRocks",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: true,
    namespace_label: "数据库",
    resource_label: "数据表",
  },
  postgres: {
    engine: "postgres",
    label: "PostgreSQL",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: true,
    namespace_label: "Schema",
    resource_label: "数据表",
  },
  kingbase: {
    engine: "kingbase",
    label: "人大金仓 KingbaseES",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: true,
    namespace_label: "Schema",
    resource_label: "数据表",
  },
  oceanbase: {
    engine: "oceanbase",
    label: "OceanBase (MySQL 模式)",
    supports_catalog_discovery: true,
    supports_dynamic_tables: true,
    supports_reconcile: true,
    namespace_label: "数据库",
    resource_label: "数据表",
  },
  sqlserver: {
    engine: "sqlserver",
    label: "Microsoft SQL Server",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: true,
    namespace_label: "Schema",
    resource_label: "数据表",
  },
  rustsql: {
    engine: "rustsql",
    label: "RustSQL",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: true,
    namespace_label: "数据库",
    resource_label: "数据表",
  },
  elasticsearch: {
    engine: "elasticsearch",
    label: "Elasticsearch / OpenSearch",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: false,
    namespace_label: "命名空间",
    resource_label: "索引 (Index)",
  },
  kafka: {
    engine: "kafka",
    label: "Kafka / Redpanda",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: false,
    namespace_label: "命名空间",
    resource_label: "Topic",
  },
  mongodb: {
    engine: "mongodb",
    label: "MongoDB",
    supports_catalog_discovery: true,
    supports_dynamic_tables: false,
    supports_reconcile: false,
    namespace_label: "数据库",
    resource_label: "集合 (Collection)",
  },
  redis: {
    engine: "redis",
    label: "Redis",
    supports_catalog_discovery: false,
    supports_dynamic_tables: false,
    supports_reconcile: false,
    namespace_label: "DB 槽位",
    resource_label: "Key 模板",
  },
};

let cachedEnginesMap: Record<string, EngineCapabilityLite> | null = null;

function mergeRunLogs(prev: any[], incoming: any[]): any[] {
  if (!incoming || incoming.length === 0) return prev;
  const seen = new Set(prev.map((item) => item.id));
  const appended = incoming.filter((item) => !seen.has(item.id));
  if (appended.length === 0) return prev;
  const merged = [...prev, ...appended];
  return merged.length > MAX_CACHED_LOGS ? merged.slice(merged.length - MAX_CACHED_LOGS) : merged;
}

function formatBytes(bytes?: number | null): string {
  const b = Number(bytes || 0);
  if (b <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let idx = 0;
  let val = b;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  return `${val >= 100 || idx === 0 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

function formatDuration(secs?: number | null): string {
  const s = Math.max(0, Math.round(Number(secs || 0)));
  if (s < 60) return `${s}s`;
  if (s < 3600) {
    const m = Math.floor(s / 60);
    const rem = s % 60;
    return rem > 0 ? `${m}m ${rem}s` : `${m}m`;
  }
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  return m > 0 ? `${h}h ${m}m` : `${h}h`;
}

function formatLagMs(ms?: number | null): string {
  const n = Math.max(0, Number(ms || 0));
  if (n < 1000) return `${Math.round(n)} ms`;
  if (n < 60_000) return `${(n / 1000).toFixed(1)} s`;
  return formatDuration(n / 1000);
}

function formatRate(rps?: number | null, bps?: number | null): string {
  const parts: string[] = [];
  if (rps && rps > 0) parts.push(`${Math.round(rps).toLocaleString()} r/s`);
  if (bps && bps > 0) parts.push(`${formatBytes(bps)}/s`);
  return parts.join(" · ");
}

function formatTimeShort(ts?: string | null): string {
  return formatLocalDateTime(ts);
}

export interface RealtimeOpsDrawerProps {
  projectId: number | null;
  taskId: number | null;
  open: boolean;
  onClose: () => void;
  onChanged?: () => void;
  onOpenEdit?: (task: { id: number; name: string }) => void;
  onOpenVersionDiff?: (taskId: number, fromVer: number, toVer: number) => void;
  hideEditAction?: boolean;
}

export const RealtimeOpsDrawer: React.FC<RealtimeOpsDrawerProps> = ({
  projectId,
  taskId,
  open,
  onClose,
  onChanged,
  onOpenEdit,
  onOpenVersionDiff,
  hideEditAction = false,
}) => {
  const { message } = AntdApp.useApp();
  const { hasProjectPerm } = useAuth();
  const canOperateTask = hasProjectPerm("task:operate", projectId);
  const canWriteTask = hasProjectPerm("task:write", projectId);

  const [enginesMap, setEnginesMap] = useState<Record<string, EngineCapabilityLite>>(
    () => cachedEnginesMap || FALLBACK_ENGINE_CAPS,
  );
  const [task, setTask] = useState<any>(null);
  const [loading, setLoading] = useState(false);
  const [acting, setActing] = useState(false);
  const [activeTab, setActiveTab] = useState<OpsTabKey>("tables");

  const [tableStatuses, setTableStatuses] = useState<any[]>([]);
  const [tableFilter, setTableFilter] = useState("");
  const [runs, setRuns] = useState<any[]>([]);
  const [activeRunId, setActiveRunId] = useState<number | null>(null);
  const [runLogs, setRunLogs] = useState<any[]>([]);
  const [logLevelFilter, setLogLevelFilter] = useState<"ALL" | "INFO" | "WARN" | "ERROR">("ALL");
  const [logKeyword, setLogKeyword] = useState("");
  const [liveTail, setLiveTail] = useState(false);

  const [ddlLogs, setDdlLogs] = useState<any[]>([]);
  const [dirtyRecords, setDirtyRecords] = useState<any[]>([]);
  const [reconcileJobs, setReconcileJobs] = useState<any[]>([]);
  const [expandedReconcileId, setExpandedReconcileId] = useState<number | null>(null);
  const [progressDetailTableId, setProgressDetailTableId] = useState<number | null>(null);
  const [checkpoint, setCheckpoint] = useState<any>(null);
  const [checkpointLoading, setCheckpointLoading] = useState(false);
  const [taskMetrics, setTaskMetrics] = useState<any[]>([]);
  const [versions, setVersions] = useState<any[]>([]);
  const [diffFrom, setDiffFrom] = useState<number | undefined>(undefined);
  const [diffTo, setDiffTo] = useState<number | undefined>(undefined);

  // Dynamic add tables modal (dual-pane tree picker matching DDP)
  const [addModalOpen, setAddModalOpen] = useState(false);

  // PreCheck, Dirty Replay, 3-Column Diff & Safe Repair modals
  const [precheckOpen, setPrecheckOpen] = useState(false);
  const [replayRecord, setReplayRecord] = useState<any | null>(null);
  const [reconcileModeChoice, setReconcileModeChoice] = useState<string>("row_count");
  const [diffDetailTarget, setDiffDetailTarget] = useState<ReconcileDetailItem | null>(null);
  const [repairTarget, setRepairTarget] = useState<ReconcileDetailItem | null>(null);

  // Reset checkpoint 5-mode modal (matching DDP)
  const [resetModalOpen, setResetModalOpen] = useState(false);
  const [resetMode, setResetMode] = useState<ResetCheckpointMode>("initial");
  const [resetTimestampMs, setResetTimestampMs] = useState<number | null>(null);
  const [resetBinlogFile, setResetBinlogFile] = useState("");
  const [resetBinlogPos, setResetBinlogPos] = useState("");
  const [resetGtid, setResetGtid] = useState("");

  // Interrupting / destructive confirmation modal (matching DDP)
  const [confirmAction, setConfirmAction] = useState<{
    title: string;
    description: string;
    confirmLabel: string;
    destructive?: boolean;
    actionLabel: string;
    run: () => Promise<unknown>;
  } | null>(null);

  const requestSeqRef = useRef(0);
  const activeTabRef = useRef<OpsTabKey>("tables");
  activeTabRef.current = activeTab;
  const logRunIdRef = useRef<number | null>(null);
  const lastLogIdRef = useRef<number | null>(null);
  const activeTaskIdRef = useRef<number | null>(null);
  activeTaskIdRef.current = taskId;
  const openRef = useRef(open);
  openRef.current = open;
  const liveTailRef = useRef(liveTail);
  liveTailRef.current = liveTail;
  const logBoxRef = useRef<HTMLDivElement | null>(null);
  const sseUnsubRef = useRef<(() => void) | null>(null);

  const stopLogStream = useCallback(() => {
    if (sseUnsubRef.current) {
      sseUnsubRef.current();
      sseUnsubRef.current = null;
    }
  }, []);

  useEffect(() => {
    return () => stopLogStream();
  }, [stopLogStream]);

  // Load engine capability matrix once for gating dynamic tables / reconcile / catalog discovery
  useEffect(() => {
    if (cachedEnginesMap) return;
    let alive = true;
    api
      .get("/api/v1/engines")
      .then((res) => {
        if (!alive) return;
        const map: Record<string, EngineCapabilityLite> = { ...FALLBACK_ENGINE_CAPS };
        for (const item of res?.items || []) {
          if (item?.engine) map[item.engine] = item;
        }
        cachedEnginesMap = map;
        setEnginesMap(map);
      })
      .catch(() => {
        // fallback table already active
      });
    return () => {
      alive = false;
    };
  }, []);

  const fetchRunLogsIncremental = useCallback(
    async (tid: number, runId: number | null, seq: number, reset = false) => {
      if (!projectId) return;
      if (!runId) {
        if (seq === requestSeqRef.current && openRef.current && activeTaskIdRef.current === tid) {
          logRunIdRef.current = null;
          lastLogIdRef.current = null;
          setRunLogs([]);
        }
        return;
      }
      const isNewRun = reset || logRunIdRef.current !== runId;
      try {
        const qs = new URLSearchParams({ limit: "300" });
        if (isNewRun || lastLogIdRef.current == null) {
          qs.set("tail", "true");
        } else {
          qs.set("after_id", String(lastLogIdRef.current));
        }
        const res = await api.get(
          `/api/v1/projects/${projectId}/runs/${runId}/logs?${qs.toString()}`,
        );
        if (seq !== requestSeqRef.current || !openRef.current || activeTaskIdRef.current !== tid) {
          return;
        }
        const rows: any[] = res?.items || [];
        logRunIdRef.current = runId;
        if (isNewRun) {
          const sliced =
            rows.length > MAX_CACHED_LOGS ? rows.slice(rows.length - MAX_CACHED_LOGS) : rows;
          lastLogIdRef.current = sliced.length > 0 ? sliced[sliced.length - 1].id : null;
          setRunLogs(sliced);
        } else if (rows.length > 0) {
          lastLogIdRef.current = rows[rows.length - 1].id;
          setRunLogs((prev) => mergeRunLogs(prev, rows));
        }
      } catch {
        // keep existing logs on transient network error
      }
    },
    [projectId],
  );

  const loadAll = useCallback(
    async (tid: number, silent = false) => {
      if (!projectId) return;
      const seq = ++requestSeqRef.current;
      if (!silent) setLoading(true);
      try {
        const needCp = activeTabRef.current === "checkpoint";
        const [taskR, tsR, ddlR, dirtyR, recR, cpR, mR, vR, runsR] = await Promise.all([
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}`),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/table-statuses`),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/ddl-logs`),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/dirty-records`),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/reconcile-jobs`),
          needCp
            ? api.get(`/api/v1/projects/${projectId}/tasks/${tid}/checkpoint`)
            : Promise.resolve(undefined),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/metrics`),
          api.get(`/api/v1/projects/${projectId}/tasks/${tid}/versions`),
          api.get(`/api/v1/projects/${projectId}/runs?task_id=${tid}&limit=15`),
        ]);
        if (seq !== requestSeqRef.current || !openRef.current || activeTaskIdRef.current !== tid) {
          return;
        }
        setTask(taskR);
        setTableStatuses(tsR?.items || []);
        setDdlLogs(ddlR?.items || []);
        setDirtyRecords(dirtyR?.items || []);
        setReconcileJobs(recR?.items || []);
        if (cpR !== undefined) setCheckpoint(cpR);
        setTaskMetrics(mR?.items || []);
        setVersions(vR?.items || []);
        const runList: any[] = runsR?.items || [];
        setRuns(runList);

        const preferredRunId =
          logRunIdRef.current && runList.some((r) => r.id === logRunIdRef.current)
            ? logRunIdRef.current
            : taskR?.latest_run?.id ?? runList[0]?.id ?? null;
        setActiveRunId(preferredRunId);
        await fetchRunLogsIncremental(tid, preferredRunId, seq, !silent);
      } catch (e: any) {
        if (
          seq === requestSeqRef.current &&
          openRef.current &&
          activeTaskIdRef.current === tid &&
          !silent
        ) {
          message.error(e?.message || "加载实时运维信息失败");
        }
      } finally {
        if (seq === requestSeqRef.current && activeTaskIdRef.current === tid && !silent) {
          setLoading(false);
        }
      }
    },
    [projectId, fetchRunLogsIncremental, message],
  );

  const refreshActiveTabOnly = useCallback(
    async (tid: number, tab: OpsTabKey, runId?: number | null) => {
      if (!projectId) return;
      const seq = requestSeqRef.current;
      const isStillCurrent = () =>
        seq === requestSeqRef.current && openRef.current && activeTaskIdRef.current === tid;
      try {
        if (tab === "tables") {
          const tsR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/table-statuses`);
          if (isStillCurrent()) setTableStatuses(tsR?.items || []);
        } else if (tab === "logs") {
          if (!liveTailRef.current) {
            await fetchRunLogsIncremental(tid, runId ?? logRunIdRef.current, seq, false);
          }
        } else if (tab === "ddl") {
          const ddlR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/ddl-logs`);
          if (isStillCurrent()) setDdlLogs(ddlR?.items || []);
        } else if (tab === "dirty") {
          const dirtyR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/dirty-records`);
          if (isStillCurrent()) setDirtyRecords(dirtyR?.items || []);
        } else if (tab === "reconcile") {
          const recR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/reconcile-jobs`);
          if (isStillCurrent()) setReconcileJobs(recR?.items || []);
        } else if (tab === "checkpoint") {
          setCheckpointLoading(true);
          try {
            const cpR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/checkpoint`);
            if (isStillCurrent()) setCheckpoint(cpR);
          } finally {
            if (isStillCurrent()) setCheckpointLoading(false);
          }
        } else if (tab === "metrics") {
          const mR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/metrics`);
          if (isStillCurrent()) setTaskMetrics(mR?.items || []);
        } else if (tab === "versions") {
          const vR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/versions`);
          if (isStillCurrent()) setVersions(vR?.items || []);
        }
      } catch {
        // silent background tab refresh
      }
    },
    [projectId, fetchRunLogsIncremental],
  );

  const pollActive = useCallback(
    async (tid: number) => {
      if (!projectId) return;
      const seq = ++requestSeqRef.current;
      const isStillCurrent = () =>
        seq === requestSeqRef.current && openRef.current && activeTaskIdRef.current === tid;
      try {
        const taskR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}`);
        if (!isStillCurrent()) return;
        setTask(taskR);
        const tab = activeTabRef.current;
        if (tab === "tables") {
          const tsR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/table-statuses`);
          if (isStillCurrent()) setTableStatuses(tsR?.items || []);
        } else if (tab === "logs") {
          if (!liveTailRef.current) {
            await fetchRunLogsIncremental(
              tid,
              logRunIdRef.current ?? taskR?.latest_run?.id ?? null,
              seq,
              false,
            );
          }
        } else if (tab === "ddl") {
          const ddlR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/ddl-logs`);
          if (isStillCurrent()) setDdlLogs(ddlR?.items || []);
        } else if (tab === "dirty") {
          const dirtyR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/dirty-records`);
          if (isStillCurrent()) setDirtyRecords(dirtyR?.items || []);
        } else if (tab === "reconcile") {
          const recR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/reconcile-jobs`);
          if (isStillCurrent()) setReconcileJobs(recR?.items || []);
        } else if (tab === "checkpoint") {
          setCheckpointLoading(true);
          try {
            const cpR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/checkpoint`);
            if (isStillCurrent()) setCheckpoint(cpR);
          } finally {
            if (isStillCurrent()) setCheckpointLoading(false);
          }
        } else if (tab === "metrics") {
          const mR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/metrics`);
          if (isStillCurrent()) setTaskMetrics(mR?.items || []);
        } else if (tab === "versions") {
          const vR = await api.get(`/api/v1/projects/${projectId}/tasks/${tid}/versions`);
          if (isStillCurrent()) setVersions(vR?.items || []);
        }
      } catch {
        // silent background poll
      }
    },
    [projectId, fetchRunLogsIncremental],
  );

  // Reset state & load full snapshot whenever drawer opens or switches taskId
  useEffect(() => {
    requestSeqRef.current += 1;
    stopLogStream();
    setLiveTail(false);
    logRunIdRef.current = null;
    lastLogIdRef.current = null;
    setActing(false);
    setAddModalOpen(false);
    setResetModalOpen(false);
    setConfirmAction(null);
    setExpandedReconcileId(null);
    setProgressDetailTableId(null);
    setDiffFrom(undefined);
    setDiffTo(undefined);
    if (open && taskId) {
      setTask(null);
      setTableStatuses([]);
      setRuns([]);
      setActiveRunId(null);
      setRunLogs([]);
      setLogLevelFilter("ALL");
      setLogKeyword("");
      setDdlLogs([]);
      setDirtyRecords([]);
      setReconcileJobs([]);
      setCheckpoint(null);
      setCheckpointLoading(false);
      setTaskMetrics([]);
      setVersions([]);
      setActiveTab("tables");
      setTableFilter("");
      void loadAll(taskId);
    }
  }, [open, taskId, loadAll, stopLogStream]);

  // Auto-poll every 5s while drawer is open and task is active or crash-restarting (cancellable, pauses when tab hidden)
  const taskStatus = task?.status;
  const isAutoRestarting = Boolean(task?.auto_restarting);
  useEffect(() => {
    if (!open || !taskId || !taskStatus || (!ACTIVE_STATUSES.has(taskStatus) && !isAutoRestarting)) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const tick = async () => {
      if (cancelled) return;
      if (!document.hidden) {
        await pollActive(taskId);
      }
      if (!cancelled) {
        timer = setTimeout(() => {
          void tick();
        }, 5000);
      }
    };
    timer = setTimeout(() => {
      void tick();
    }, 5000);
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [open, taskId, taskStatus, isAutoRestarting, pollActive]);

  // Live SSE log stream subscription when toggled ON (always stream unfiltered logs and filter on display)
  useEffect(() => {
    stopLogStream();
    if (!open || !liveTail || !projectId || !activeRunId) return;
    const lastId = lastLogIdRef.current ?? (runLogs.length > 0 ? runLogs[runLogs.length - 1].id : 0);
    sseUnsubRef.current = subscribeRunLogsStream({
      projectId,
      runId: activeRunId,
      afterId: lastId,
      onBatch: (batch) => {
        if (batch.length > 0) {
          lastLogIdRef.current = batch[batch.length - 1].id;
        }
        setRunLogs((prev) => mergeRunLogs(prev, batch));
        window.setTimeout(() => {
          if (logBoxRef.current) {
            logBoxRef.current.scrollTop = logBoxRef.current.scrollHeight;
          }
        }, 30);
      },
      onError: (err) => {
        message.warning(`实时日志流已断开: ${err.message}`);
        setLiveTail(false);
      },
      onEnd: () => setLiveTail(false),
    });
    return () => stopLogStream();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, liveTail, projectId, activeRunId]);

  const doAction = async (label: string, fn: () => Promise<unknown>): Promise<boolean> => {
    if (!taskId || acting) return false;
    const capturedTaskId = taskId;
    setActing(true);
    try {
      await fn();
      message.success(`${label}指令已下发`);
      onChanged?.();
      if (openRef.current && activeTaskIdRef.current === capturedTaskId) {
        await loadAll(capturedTaskId, true);
      }
      return true;
    } catch (e: any) {
      message.error(e?.message || `${label}失败`);
      return false;
    } finally {
      if (activeTaskIdRef.current === capturedTaskId) {
        setActing(false);
      }
    }
  };

  const postTaskAction = (tid: number, action: string, body?: any) =>
    api.post(`/api/v1/projects/${projectId}/tasks/${tid}/${action}`, body || {});

  const handleAddTables = async (tables: TableRefItem[]): Promise<boolean> => {
    if (!taskId) return false;
    const capturedTaskId = taskId;
    if (tables.length === 0) {
      message.error("请至少选择一张需要动态加入的源表");
      return false;
    }
    return doAction(`动态新增 ${tables.length} 张表（自动全量→增量）`, () =>
      postTaskAction(capturedTaskId, "add-tables", { tables }),
    );
  };

  const handleResetCheckpoint = async () => {
    if (!taskId) return;
    const capturedTaskId = taskId;
    let binlogPos: number | null = null;
    let timestampMs: number | null = null;

    if (resetMode === "specific_offset") {
      if (!resetBinlogFile.trim()) {
        message.error("请输入 Binlog 文件名");
        return;
      }
      const parsedPos = Number(resetBinlogPos);
      if (!resetBinlogPos.trim() || !Number.isInteger(parsedPos) || parsedPos < 4) {
        message.error("请输入有效的 Binlog Position（>= 4 的整数）");
        return;
      }
      binlogPos = parsedPos;
    } else if (resetMode === "gtid") {
      if (!resetGtid.trim()) {
        message.error("请输入 GTID 集合");
        return;
      }
    } else if (resetMode === "timestamp") {
      const normalizedTs = normalizeTimestampToSecondMs(resetTimestampMs);
      if (normalizedTs === null) {
        message.error("请选择有效的起始日期时间");
        return;
      }
      timestampMs = normalizedTs;
    }

    const ok = await doAction("重置位点", () =>
      postTaskAction(capturedTaskId, "reset-checkpoint", {
        mode: resetMode,
        timestamp_ms: resetMode === "timestamp" ? timestampMs : null,
        binlog_file: resetMode === "specific_offset" ? resetBinlogFile.trim() : null,
        binlog_pos: resetMode === "specific_offset" ? binlogPos : null,
        gtid_set: resetMode === "gtid" ? resetGtid.trim() : null,
      }),
    );
    if (ok && openRef.current && activeTaskIdRef.current === capturedTaskId) {
      setResetModalOpen(false);
    }
  };

  const status = task?.status || "";
  const statusMeta = task
    ? TASK_STATUS_META[status] || { label: status || "-", tone: "neutral" }
    : null;
  const isRunning =
    status === "running" ||
    status === "running_snapshot" ||
    status === "running_incremental";
  const isStarting = status === "starting";
  const isPausing = status === "pausing";
  const isPaused = status === "paused";
  const isRecovering = status === "recovering";
  const isFailed = status === "failed";
  const isDraft = status === "draft";
  const isStoppedOrFailed = !isRunning && !isStarting && !isPausing && !isPaused && !isRecovering;

  const srcEngineMeta = task ? enginesMap[task.source_engine] || FALLBACK_ENGINE_CAPS[task.source_engine] || null : null;
  const tgtEngineMeta = task ? enginesMap[task.target_engine] || FALLBACK_ENGINE_CAPS[task.target_engine] || null : null;
  const supportsDynamicTableOps = Boolean(srcEngineMeta?.supports_dynamic_tables);
  const supportsReconcile = Boolean(
    srcEngineMeta?.supports_reconcile && tgtEngineMeta?.supports_reconcile,
  );
  const supportsBinlogReset =
    task?.source_engine === "mysql" || task?.source_engine === "oceanbase";

  const openResetModal = async () => {
    if (!canOperateTask) return;
    if (!supportsBinlogReset && (resetMode === "specific_offset" || resetMode === "gtid")) {
      setResetMode("initial");
    }
    let cp = checkpoint;
    if (!cp && projectId && taskId) {
      try {
        cp = await api.get(`/api/v1/projects/${projectId}/tasks/${taskId}/checkpoint`);
        setCheckpoint(cp);
      } catch {
        // fallback to empty prefill
      }
    }
    setResetBinlogFile(cp?.binlog_file || "");
    setResetBinlogPos(cp?.binlog_pos != null ? String(cp.binlog_pos) : "");
    setResetGtid(cp?.gtid_set || "");
    setResetModalOpen(true);
  };

  const streamingCnt = tableStatuses.filter(
    (t) => t.stage === "streaming" || t.stage === "incremental",
  ).length;
  const snapshottingCnt = tableStatuses.filter((t) => t.stage === "snapshotting").length;
  const pendingCnt = tableStatuses.filter((t) => t.stage === "pending_snapshot").length;
  const errCnt = tableStatuses.filter(
    (t) => t.stage === "failed" || t.stage === "paused_error",
  ).length;
  const pctDone =
    tableStatuses.length > 0 ? Math.round((streamingCnt / tableStatuses.length) * 100) : 0;

  const sortedTables = useMemo(() => {
    const kw = tableFilter.trim().toLowerCase();
    return [...tableStatuses]
      .filter((t) => !kw || `${t.source_db}.${t.source_table}`.toLowerCase().includes(kw))
      .sort((a, b) => (STAGE_META[a.stage]?.order ?? 9) - (STAGE_META[b.stage]?.order ?? 9));
  }, [tableFilter, tableStatuses]);

  const filteredLogs = useMemo(() => {
    const kw = logKeyword.trim().toLowerCase();
    return runLogs.filter((lg) => {
      if (logLevelFilter !== "ALL" && String(lg.level || "").toUpperCase() !== logLevelFilter) {
        return false;
      }
      if (kw && !String(lg.message || "").toLowerCase().includes(kw)) return false;
      return true;
    });
  }, [runLogs, logLevelFilter, logKeyword]);

  const detailTs = useMemo(
    () =>
      progressDetailTableId != null
        ? tableStatuses.find((t) => t.id === progressDetailTableId) ?? null
        : null,
    [progressDetailTableId, tableStatuses],
  );

  // KPI metrics matching DDP (cumulative vs session, extrapolated lag, drain rate, backlog & binlog scan speed)
  const latestRun = task?.latest_run || runs[0] || null;
  const cum = task?.cumulative_metrics || null;
  const telem = latestRun?.telemetry || {};

  const cumRowsRead = Number(cum?.rows_read ?? latestRun?.rows_read ?? 0);
  const sesRowsRead = Number(cum?.session_rows_read ?? latestRun?.rows_read ?? 0);
  const cumRowsWritten = Number(cum?.rows_written ?? latestRun?.rows_written ?? 0);
  const sesRowsWritten = Number(cum?.session_rows_written ?? latestRun?.rows_written ?? 0);
  const cumDirtyRows = Number(cum?.dirty_rows ?? latestRun?.dirty_rows ?? 0);
  const sesDirtyRows = Number(cum?.session_dirty_rows ?? latestRun?.dirty_rows ?? 0);

  const effLagMs = Number(latestRun?.effective_business_lag_ms ?? latestRun?.business_lag_ms ?? 0);
  const lagExtrap = Boolean(latestRun?.lag_extrapolated);
  const transportLagMs = Number(latestRun?.transport_lag_ms ?? 0);
  const rssMb = Number(latestRun?.rss_mb ?? 0);

  const rateText = isRunning ? formatRate(telem?.rows_per_sec, telem?.bytes_per_sec) : "";
  const backlogBytes = Number(telem?.binlog_backlog_bytes ?? telem?.backlog_bytes ?? 0);
  const consumeBps = Number(telem?.binlog_consume_bps ?? 0);
  const lagTrend = telem?.lag_trend;
  const catchupEta = telem?.catchup_eta_secs;
  const drainRate = telem?.lag_drain_rate;
  const thresholdSecs = Number(
    task?.lag_alert_threshold_secs ?? task?.config?.runtime?.lag_alert_threshold_secs ?? 600,
  );
  const isLagOver = thresholdSecs > 0 && effLagMs > thresholdSecs * 1000;

  let lagSub = "";
  let lagTone = "muted";
  if (status === "running_snapshot") {
    lagSub = backlogBytes > 0 ? `全量阶段 · 积压 ${formatBytes(backlogBytes)}` : "全量初始化阶段";
  } else if (lagExtrap && (isPaused || isRecovering)) {
    lagSub = "暂停/恢复期间持续累计";
    lagTone = "amber";
  } else if (lagTrend === "caught_up") {
    lagSub = "已追平";
    lagTone = "emerald";
  } else if (lagTrend === "draining" && catchupEta != null && catchupEta > 0) {
    lagSub = `预计约 ${formatDuration(catchupEta)} 追平`;
    lagTone = "blue";
  } else if (lagTrend === "growing") {
    const growPerMin =
      drainRate != null && drainRate < 0 ? Math.round(Math.abs(drainRate) * 60) : null;
    lagSub = growPerMin ? `延迟扩大中 (+${growPerMin}s/min)` : "延迟持续扩大";
    lagTone = "red";
  } else if (lagTrend === "steady") {
    lagSub = "持平未收敛";
    lagTone = "amber";
  } else if (effLagMs > 5000) {
    lagSub = "追平速率采样中…";
  }
  if (backlogBytes > 0 && status !== "running_snapshot") {
    lagSub = lagSub
      ? `${lagSub} · 积压 ${formatBytes(backlogBytes)}`
      : `积压 ${formatBytes(backlogBytes)}`;
  }
  const lagExtraSub =
    status === "running_incremental" && consumeBps > 0 && (backlogBytes > 0 || effLagMs > 5000)
      ? `Binlog 扫速 ${formatBytes(consumeBps)}/s`
      : null;

  // Snapshot aggregate progress banner (prefer telemetry fields, fallback to summing tableStatuses)
  const tsTotalRows = tableStatuses.reduce((acc, t) => acc + Number(t.snapshot_total_rows || 0), 0);
  const tsDoneRows = tableStatuses.reduce((acc, t) => acc + Number(t.snapshot_done_rows || 0), 0);
  const tsTotalBytes = tableStatuses.reduce(
    (acc, t) => acc + Number(t.snapshot_total_bytes || 0),
    0,
  );
  const tsDoneBytes = tableStatuses.reduce(
    (acc, t) => acc + Number(t.snapshot_done_bytes || 0),
    0,
  );
  const tsEtaList = tableStatuses
    .map((t) => Number(t.snapshot_eta_secs || 0))
    .filter((v) => v > 0);
  const snapTotalBytes = Number(telem?.snapshot_total_bytes ?? 0) || tsTotalBytes;
  const snapDoneBytes = Number(telem?.snapshot_done_bytes ?? 0) || tsDoneBytes;
  const snapTotalRows = Number(telem?.snapshot_total_rows ?? 0) || tsTotalRows;
  const snapDoneRows = Number(telem?.snapshot_done_rows ?? 0) || tsDoneRows;
  const snapEtaSecs =
    telem?.snapshot_eta_secs != null
      ? Number(telem.snapshot_eta_secs)
      : tsEtaList.length > 0
      ? Math.max(...tsEtaList)
      : null;
  const showSnapBanner =
    status === "running_snapshot" &&
    (snapTotalBytes > 0 || snapTotalRows > 0 || snapshottingCnt > 0 || pendingCnt > 0);
  const snapPct =
    snapTotalBytes > 0
      ? Math.min(99.9, Number(((snapDoneBytes * 100) / snapTotalBytes).toFixed(1)))
      : snapTotalRows > 0
      ? Math.min(99.9, Number(((snapDoneRows * 100) / snapTotalRows).toFixed(1)))
      : pctDone;

  const hasUnpublished = Boolean(
    task?.has_unpublished_changes ||
      (task?.published_version &&
        Number(task?.current_version || 0) > Number(task?.published_version || 0)),
  );

  const nodeDisplay =
    task?.assigned_node_name || (task?.assigned_node_id ? `#${task.assigned_node_id}` : "未分配");

  const tabs: Array<[OpsTabKey, string]> = [
    ["tables", `同步表进度 (${tableStatuses.length})`],
    ["logs", `运行日志 (${runLogs.length})`],
    ["ddl", `DDL 审计 (${ddlLogs.length})`],
    ["dirty", `脏数据 (${dirtyRecords.length})`],
    ["reconcile", `对账报告 (${reconcileJobs.length})`],
    ["checkpoint", "Checkpoint"],
    ["metrics", "监控趋势"],
    ["versions", `版本历史 (${versions.length})`],
  ];

  const getTablePct = (ts: any) => {
    if (ts.snapshot_pct != null) return Number(ts.snapshot_pct);
    if (ts.snapshot_total_rows > 0) {
      return Math.min(100, Math.round((Number(ts.snapshot_done_rows || 0) * 100) / ts.snapshot_total_rows));
    }
    return ts.stage === "streaming" || ts.stage === "incremental" ? 100 : 0;
  };

  return (
    <>
      <div className="ddp-ops-drawer-root">
        {/* Top Sheet Header */}
        <div className="ddp-ops-header">
          <div className="ddp-ops-header-top">
            <div className="ddp-ops-title-group">
              <h3 className="ddp-ops-title" title={task?.name || ""}>
                {task?.name || "实时同步运维"}
              </h3>
              {statusMeta && (
                <span className={`ddp-ops-badge ddp-ops-badge--${statusMeta.tone}`}>
                  {statusMeta.label}
                </span>
              )}
              {isAutoRestarting && (
                <span className="ddp-ops-badge ddp-ops-badge--amber">
                  后台退避重启中
                </span>
              )}
            </div>
            <div className="ddp-ops-header-right">
              {taskId && (
                <Button
                  size="small"
                  icon={<ReloadOutlined spin={loading} />}
                  disabled={loading}
                  onClick={() => void loadAll(taskId)}
                >
                  刷新
                </Button>
              )}
              <button
                type="button"
                className="ddp-ops-close-btn"
                onClick={() => {
                  stopLogStream();
                  setLiveTail(false);
                  onClose();
                }}
                aria-label="关闭"
              >
                <CloseOutlined />
              </button>
            </div>
          </div>
          <div className="ddp-ops-subtitle">
            {task
              ? `ID: ${task.id} · 节点: ${nodeDisplay} · PID: ${latestRun?.worker_pid || "-"} · Fencing: #${task.fencing_token ?? 0}`
              : "正在加载任务状态..."}
          </div>
        </div>

        {/* Main Flex Body */}
        <div className="ddp-ops-body">
          {!task ? (
            <div className="ddp-ops-empty">{loading ? "加载中..." : "未找到任务信息"}</div>
          ) : (
            <>
              {hasUnpublished && (
                <div className="ddp-ops-amber-banner">
                  当前线上 v{task.published_version} · 有未提交草稿 v{task.current_version}
                  （当前运行与启动均按线上已发布版本 v{task.published_version} 执行）
                </div>
              )}

              {/* Dynamic Ops Action Bar (Engine-capability & status gated, matching DDP) */}
              <div className="ddp-ops-actions">
                {isStoppedOrFailed && !isDraft && (
                  <Button
                    size="small"
                    type="primary"
                    icon={<PlayCircleOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      setConfirmAction({
                        title: "确认启动实时同步任务？",
                        description: `将调度节点拉起任务「${task.name}」并按当前已发布版本开始实时同步。`,
                        confirmLabel: "确认启动",
                        actionLabel: "启动",
                        run: () => postTaskAction(task.id, "start"),
                      })
                    }
                  >
                    启动
                  </Button>
                )}
                {(isPaused || isRecovering) && (
                  <Button
                    size="small"
                    type="primary"
                    icon={<PlayCircleOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      setConfirmAction({
                        title: isRecovering ? "确认立即恢复实时同步任务？" : "确认恢复实时同步任务？",
                        description: `将从上次保存的 Checkpoint 位点恢复任务「${task.name}」的实时消费。`,
                        confirmLabel: isRecovering ? "确认立即恢复" : "确认恢复",
                        actionLabel: "恢复",
                        run: () => postTaskAction(task.id, "resume"),
                      })
                    }
                  >
                    {isRecovering ? "立即恢复" : "恢复"}
                  </Button>
                )}
                {(isRunning || isFailed) && (
                  <Button
                    size="small"
                    icon={<PauseCircleOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      setConfirmAction({
                        title: "确认暂停实时同步任务？",
                        description: isFailed
                          ? `任务「${task.name}」当前处于异常状态，暂停后将立即终止后台自动重启与频繁重启告警，保留当前同步位点并置为已暂停，排查修复后可点击「恢复」继续。`
                          : `任务「${task.name}」将落盘当前同步位点并平滑停止消费，暂停期间同步延迟会增长，后续需手动点击「恢复」继续。`,
                        confirmLabel: "确认暂停",
                        actionLabel: "暂停",
                        run: () => postTaskAction(task.id, "pause"),
                      })
                    }
                  >
                    暂停
                  </Button>
                )}
                {isPausing && (
                  <Button size="small" icon={<PauseCircleOutlined />} disabled>
                    暂停中…
                  </Button>
                )}
                {(isRunning || isStarting || isPaused) && (
                  <Button
                    size="small"
                    icon={<RollbackOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      setConfirmAction({
                        title: "确认重启实时同步任务？",
                        description: `将停止当前 Worker 并重新拉起任务「${task.name}」（从最新 Checkpoint 位点续传，累计行数不清零），重启期间同步会短暂中断。`,
                        confirmLabel: "确认重启",
                        actionLabel: "重启",
                        run: () => postTaskAction(task.id, "restart"),
                      })
                    }
                  >
                    重启
                  </Button>
                )}
                {(isRunning || isStarting || isPausing || isPaused || isRecovering || isFailed) && (
                  <Button
                    size="small"
                    danger
                    icon={<StopOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      setConfirmAction({
                        title: "确认停止实时同步任务？",
                        description: isFailed
                          ? `停止后将立即终止任务「${task.name}」的异常自动重启并彻底下线，不再继续拉起或触发频繁重启告警，后续须手动点击「启动」。`
                          : `停止后任务「${task.name}」将下线，节点重启或故障恢复均不会自动拉起，后续须手动点击「启动」。`,
                        confirmLabel: "确认停止",
                        destructive: true,
                        actionLabel: "停止",
                        run: () => postTaskAction(task.id, "stop"),
                      })
                    }
                  >
                    停止
                  </Button>
                )}
                {isRunning && supportsDynamicTableOps && (
                  <Button
                    size="small"
                    icon={<PlusOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() => setAddModalOpen(true)}
                  >
                    动态加表
                  </Button>
                )}
                {!isDraft && !isStarting && !isPausing && !isRecovering && supportsReconcile && (
                  <Button
                    size="small"
                    icon={<SyncOutlined />}
                    disabled={acting || !canOperateTask}
                    onClick={() =>
                      void doAction("数据对账", () =>
                        postTaskAction(task.id, "reconcile", {
                          mode: reconcileModeChoice || task.config?.reconcile?.mode || "row_count",
                        }),
                      )
                    }
                  >
                    立即对账
                  </Button>
                )}
                <Button
                  size="small"
                  icon={<SafetyCertificateOutlined />}
                  disabled={acting}
                  onClick={() => setPrecheckOpen(true)}
                >
                  兼容预检
                </Button>
                {!hideEditAction && onOpenEdit && (
                  <Button
                    size="small"
                    icon={ACTIVE_STATUSES.has(status) ? <EyeOutlined /> : <EditOutlined />}
                    onClick={() => {
                      stopLogStream();
                      setLiveTail(false);
                      onClose();
                      onOpenEdit({ id: task.id, name: task.name });
                    }}
                  >
                    {ACTIVE_STATUSES.has(status) ? "查看配置" : "编辑配置"}
                  </Button>
                )}
                {(isPaused || (isStoppedOrFailed && !isDraft)) && (
                  <Button size="small" type="text" disabled={acting || !canOperateTask} onClick={openResetModal}>
                    重置位点
                  </Button>
                )}
              </div>

              {/* 5-Column Compact KPI Strip (Cumulative + Session + Lag Trend + Binlog Scan Speed) */}
              <div className="ddp-ops-kpi-grid">
                <div className="ddp-ops-kpi-card">
                  <div className="ddp-ops-kpi-label" title="累计读取行数">
                    累计读取行数
                  </div>
                  <div className="ddp-ops-kpi-val">{cumRowsRead.toLocaleString()}</div>
                  <div className="ddp-ops-kpi-sub">本次 {sesRowsRead.toLocaleString()}</div>
                </div>

                <div className="ddp-ops-kpi-card">
                  <div
                    className="ddp-ops-kpi-label"
                    title="订阅表写入目标端累计行数及写入速率（不含未订阅表跳过的 Binlog）"
                  >
                    累计写入行数
                  </div>
                  <div className="ddp-ops-kpi-val">{cumRowsWritten.toLocaleString()}</div>
                  <div
                    className="ddp-ops-kpi-sub"
                    title={
                      rateText
                        ? `本次 ${sesRowsWritten.toLocaleString()} · ${rateText}`
                        : `本次 ${sesRowsWritten.toLocaleString()}`
                    }
                  >
                    {rateText
                      ? `本次 ${sesRowsWritten.toLocaleString()} · ${rateText}`
                      : `本次 ${sesRowsWritten.toLocaleString()}`}
                  </div>
                </div>

                <div className="ddp-ops-kpi-card">
                  <div
                    className="ddp-ops-kpi-label"
                    title="当前正在消费的源端事件距今时间差（数据新鲜度延迟），并非剩余追平耗时"
                  >
                    {thresholdSecs > 0
                      ? `业务延迟（阈值 ${formatDuration(thresholdSecs)}）`
                      : "业务延迟"}
                  </div>
                  <div className={`ddp-ops-kpi-val ${isLagOver ? "ddp-ops-text-red" : ""}`}>
                    {lagExtrap ? "≈ " : ""}
                    {formatLagMs(effLagMs)}
                  </div>
                  {lagSub && (
                    <div className={`ddp-ops-kpi-sub ddp-ops-text-${lagTone}`} title={lagSub}>
                      {lagSub}
                    </div>
                  )}
                  {lagExtraSub && (
                    <div className="ddp-ops-kpi-sub" title={lagExtraSub}>
                      {lagExtraSub}
                    </div>
                  )}
                </div>

                <div className="ddp-ops-kpi-card">
                  <div className="ddp-ops-kpi-label">累计脏数据</div>
                  <div className={`ddp-ops-kpi-val ${cumDirtyRows > 0 ? "ddp-ops-text-amber" : ""}`}>
                    {cumDirtyRows.toLocaleString()}
                  </div>
                  <div className="ddp-ops-kpi-sub">本次 {sesDirtyRows.toLocaleString()}</div>
                </div>

                <div className="ddp-ops-kpi-card">
                  <div className="ddp-ops-kpi-label">Worker 内存 RSS</div>
                  <div className="ddp-ops-kpi-val">{rssMb.toFixed(1)} MB</div>
                  {transportLagMs > 0 && (
                    <div className="ddp-ops-kpi-sub">
                      传输耗时 {(transportLagMs / 1000).toFixed(1)} s
                    </div>
                  )}
                </div>
              </div>

              {/* Snapshot Progress Banner */}
              {showSnapBanner && (
                <div className="ddp-ops-snap-banner">
                  <div className="ddp-ops-snap-top">
                    <div className="ddp-ops-snap-left">
                      <span className="ddp-ops-snap-title">全量同步估算进度 {snapPct}%</span>
                      <span className="ddp-ops-snap-meta">
                        {snapTotalBytes > 0
                          ? `${formatBytes(snapDoneBytes)} / ${formatBytes(snapTotalBytes)}`
                          : `${snapDoneRows.toLocaleString()} / ${snapTotalRows.toLocaleString()} 行`}
                      </span>
                      {rateText && <span className="ddp-ops-snap-meta">· {rateText}</span>}
                    </div>
                    <div className="ddp-ops-snap-eta">
                      {snapEtaSecs != null && snapEtaSecs > 0
                        ? `预计剩余约 ${formatDuration(snapEtaSecs)}（估算）`
                        : "正在采样估算剩余时间…"}
                    </div>
                  </div>
                  <div className="ddp-ops-snap-track">
                    <div
                      className="ddp-ops-snap-fill"
                      style={{ width: `${Math.max(1, Math.min(100, snapPct))}%` }}
                    />
                  </div>
                </div>
              )}

              {isAutoRestarting && (
                <div className="ddp-ops-amber-banner">
                  节点仍在按指数退避策略自动重试拉起 Worker
                  {latestRun?.restart_count ? `（已自动重启 ${latestRun.restart_count} 次）` : ""}
                  ，期间可能持续触发频繁重启告警；如需终止重试，请点击上方「暂停」或「停止」。
                </div>
              )}

              {/* Last Error Box */}
              {task.last_error && (
                <div className="ddp-ops-error-box">最近异常：{task.last_error}</div>
              )}

              {/* Unified Bordered Tab Container */}
              <div className="ddp-ops-panel">
                <div className="ddp-ops-tabs-bar">
                  {tabs.map(([k, label]) => (
                    <button
                      key={k}
                      type="button"
                      className={`ddp-ops-tab-btn ${activeTab === k ? "ddp-ops-tab-btn--active" : ""}`}
                      onClick={() => {
                        setActiveTab(k);
                        if (taskId) {
                          void refreshActiveTabOnly(taskId, k, activeRunId ?? task?.latest_run?.id ?? null);
                        }
                      }}
                    >
                      {label}
                    </button>
                  ))}
                </div>

                <div className="ddp-ops-tab-content">
                  {/* Tab 1: 同步表进度 */}
                  {activeTab === "tables" && (
                    <div className="ddp-ops-tab-flex">
                      {tableStatuses.length > 0 && (
                        <div className="ddp-ops-summary-bar">
                          <div className="ddp-ops-summary-stats">
                            <span className="ddp-ops-summary-main">
                              全量完成 {streamingCnt}/{tableStatuses.length} 张表（{pctDone}%）
                            </span>
                            {snapshottingCnt > 0 && (
                              <span className="ddp-ops-text-indigo">全量中 {snapshottingCnt}</span>
                            )}
                            {pendingCnt > 0 && (
                              <span className="ddp-ops-text-muted">待全量 {pendingCnt}</span>
                            )}
                            {errCnt > 0 && (
                              <span className="ddp-ops-text-red">异常 {errCnt}</span>
                            )}
                          </div>
                          <Input
                            size="small"
                            allowClear
                            value={tableFilter}
                            onChange={(e) => setTableFilter(e.target.value)}
                            placeholder="筛选表名…"
                            style={{ width: 176 }}
                          />
                        </div>
                      )}
                      <div className="ddp-ops-table-wrap">
                        <table className="ddp-ops-table">
                          <colgroup>
                            <col style={{ width: "24%" }} />
                            <col style={{ width: "24%" }} />
                            <col style={{ width: "13%" }} />
                            <col style={{ width: "20%" }} />
                            <col style={{ width: "8%" }} />
                            <col style={{ width: "11%" }} />
                          </colgroup>
                          <thead>
                            <tr>
                              <th>源表</th>
                              <th>目标表</th>
                              <th>阶段</th>
                              <th>全量进度</th>
                              <th className="is-right">增量</th>
                              <th className="is-right">操作</th>
                            </tr>
                          </thead>
                          <tbody>
                            {sortedTables.map((ts) => {
                              const sm = STAGE_META[ts.stage] || {
                                label: ts.stage,
                                tone: "neutral",
                                order: 9,
                              };
                              const srcFull = `${ts.source_db}.${ts.source_table}`;
                              const tgtFull = `${ts.target_db}.${ts.target_table}`;
                              const pct = getTablePct(ts);
                              const baseProgress = `${Number(ts.snapshot_done_rows || 0).toLocaleString()} / ${Number(ts.snapshot_total_rows || 0).toLocaleString()} (${pct}%)`;
                              const etaPart =
                                ts.stage === "snapshotting" &&
                                ts.snapshot_eta_secs != null &&
                                ts.snapshot_eta_secs > 0
                                  ? ` · 剩约 ${formatDuration(ts.snapshot_eta_secs)}`
                                  : "";
                              const sizePart =
                                Number(ts.snapshot_total_bytes || 0) > 0
                                  ? ` · ${formatBytes(ts.snapshot_total_bytes)}`
                                  : "";
                              const progressText = `${baseProgress}${etaPart}`;
                              const progressTitle = `${baseProgress}${etaPart}${sizePart}${
                                ts.last_error ? ` · 异常：${ts.last_error}` : ""
                              }（点击查看全部）`;
                              return (
                                <tr key={ts.id}>
                                  <td>
                                    <div className="ddp-ops-mono-cell" title={srcFull}>
                                      {srcFull}
                                    </div>
                                  </td>
                                  <td>
                                    <div className="ddp-ops-mono-cell" title={tgtFull}>
                                      {tgtFull}
                                    </div>
                                  </td>
                                  <td className="is-nowrap">
                                    <span className={`ddp-ops-badge ddp-ops-badge--${sm.tone}`}>
                                      {sm.label}
                                    </span>
                                  </td>
                                  <td>
                                    <button
                                      type="button"
                                      className="ddp-ops-progress-link"
                                      title={progressTitle}
                                      onClick={() => setProgressDetailTableId(ts.id)}
                                    >
                                      {progressText}
                                    </button>
                                    {ts.last_error && (
                                      <button
                                        type="button"
                                        className="ddp-ops-progress-err"
                                        title={ts.last_error}
                                        onClick={() => setProgressDetailTableId(ts.id)}
                                      >
                                        {ts.last_error}
                                      </button>
                                    )}
                                  </td>
                                  <td className="is-right is-num is-nowrap">
                                    {Number(ts.inc_rows || 0).toLocaleString()}
                                  </td>
                                  <td className="is-right is-nowrap">
                                    {isRunning && supportsDynamicTableOps ? (
                                      <span className="ddp-ops-row-links">
                                        {ts.stage === "paused_error" && (
                                          <button
                                            type="button"
                                            className="ddp-ops-link ddp-ops-link--emerald"
                                            disabled={acting || !canOperateTask}
                                            onClick={() =>
                                              void doAction("单表恢复", () =>
                                                postTaskAction(task.id, "tables/recover", {
                                                  source_db: ts.source_db,
                                                  source_table: ts.source_table,
                                                }),
                                              )
                                            }
                                          >
                                            恢复
                                          </button>
                                        )}
                                        <button
                                          type="button"
                                          className="ddp-ops-link ddp-ops-link--blue"
                                          disabled={acting || !canOperateTask}
                                          onClick={() =>
                                            setConfirmAction({
                                              title: "确认重建目标表并重跑全量？",
                                              description: `将按源表 ${srcFull} 最新结构重建目标表并重刷存量与期间增量（Doris/MySQL 独享目标表走影子表原子切换，期间查询无空窗；多源/分库分表合流表保持原表结构覆盖重刷）。大表耗时较长，请确认后再执行。`,
                                              confirmLabel: "确认重建并重跑",
                                              destructive: true,
                                              actionLabel: "重跑全量",
                                              run: () =>
                                                postTaskAction(task.id, "tables/resnapshot", {
                                                  source_db: ts.source_db,
                                                  source_table: ts.source_table,
                                                }),
                                            })
                                          }
                                        >
                                          重跑全量
                                        </button>
                                      </span>
                                    ) : (
                                      <span
                                        className="ddp-ops-text-muted"
                                        title={
                                          isRunning && !supportsDynamicTableOps
                                            ? "当前源引擎暂不支持单表恢复/重刷全量"
                                            : undefined
                                        }
                                      >
                                        -
                                      </span>
                                    )}
                                  </td>
                                </tr>
                              );
                            })}
                            {sortedTables.length === 0 && (
                              <tr>
                                <td colSpan={6} className="ddp-ops-table-empty">
                                  {tableStatuses.length === 0
                                    ? "启动任务后将实时上报每张表的全量与增量状态"
                                    : "无匹配的表名"}
                                </td>
                              </tr>
                            )}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  )}

                  {/* Tab 2: 运行日志 (DDP pills + Incremental tail + SSE Live stream) */}
                  {activeTab === "logs" && (
                    <div className="ddp-ops-tab-flex">
                      <div className="ddp-ops-log-toolbar">
                        <div className="ddp-ops-pill-group">
                          {(["ALL", "INFO", "WARN", "ERROR"] as const).map((lvl) => (
                            <button
                              key={lvl}
                              type="button"
                              className={`ddp-ops-filter-pill ${logLevelFilter === lvl ? "ddp-ops-filter-pill--active" : ""}`}
                              onClick={() => setLogLevelFilter(lvl)}
                            >
                              {lvl === "ALL" ? `全部 (${runLogs.length})` : lvl}
                            </button>
                          ))}
                        </div>
                        <div className="ddp-ops-log-controls">
                          {runs.length > 0 && (
                            <Select
                              size="small"
                              style={{ width: 150 }}
                              value={activeRunId ?? undefined}
                              onChange={(rid) => {
                                stopLogStream();
                                setLiveTail(false);
                                setActiveRunId(rid);
                                logRunIdRef.current = null;
                                lastLogIdRef.current = null;
                                if (taskId) {
                                  void fetchRunLogsIncremental(
                                    taskId,
                                    rid,
                                    requestSeqRef.current,
                                    true,
                                  );
                                }
                              }}
                              options={runs.map((r) => ({
                                value: r.id,
                                label: `Run #${r.id} (${r.status})`,
                              }))}
                            />
                          )}
                          <Input
                            size="small"
                            allowClear
                            style={{ width: 140 }}
                            placeholder="关键字筛选…"
                            value={logKeyword}
                            onChange={(e) => setLogKeyword(e.target.value)}
                          />
                          <Space size={4}>
                            <span className="ddp-ops-item-meta">实时流</span>
                            <Switch
                              size="small"
                              checked={liveTail}
                              disabled={!activeRunId}
                              onChange={setLiveTail}
                            />
                          </Space>
                        </div>
                      </div>
                      <div ref={logBoxRef} className="ddp-ops-terminal">
                        {filteredLogs.length === 0 ? (
                          <div className="ddp-ops-terminal-empty">暂无匹配日志</div>
                        ) : (
                          filteredLogs.map((lg) => (
                            <div key={lg.id} className="ddp-ops-log-line">
                              <span className="ddp-ops-log-ts">{formatTimeShort(lg.logged_at)}</span>
                              <span
                                className={`ddp-ops-log-lvl ddp-ops-log-lvl--${String(lg.level || "INFO").toLowerCase()}`}
                              >
                                [{lg.level}]
                              </span>
                              <span>{lg.message}</span>
                            </div>
                          ))
                        )}
                      </div>
                    </div>
                  )}

                  {/* Tab 3: DDL 审计 */}
                  {activeTab === "ddl" && (
                    <div className="ddp-ops-scroll-stack">
                      {ddlLogs.length === 0 ? (
                        <div className="ddp-ops-empty">暂无 DDL 变更审计记录</div>
                      ) : (
                        ddlLogs.map((d) => {
                          const isIdempotent = d.status === "applied_idempotent";
                          const isIsolated = d.status === "paused_isolated";
                          const isHardFail = d.status === "failed" || d.status === "error_stop";
                          const isIgnored =
                            d.status === "ignored" ||
                            d.status === "ignored_error" ||
                            d.status === "skipped_unsupported";
                          const statusBadge =
                            d.status === "applied"
                              ? { label: "已同步", tone: "emerald" }
                              : isIdempotent
                                ? { label: "已幂等跳过", tone: "cyan" }
                                : isIsolated
                                  ? { label: "已隔离单表并告警", tone: "amber" }
                                  : isHardFail
                                    ? {
                                        label: d.status === "error_stop" ? "策略阻断" : "执行失败",
                                        tone: "red",
                                      }
                                    : isIgnored
                                      ? {
                                          label:
                                            d.status === "ignored_error" ? "已忽略错误" : "已忽略",
                                          tone: "neutral",
                                        }
                                      : { label: d.status, tone: "neutral" };
                          const cardModifier = isIsolated
                            ? " ddp-ops-item-card--amber"
                            : isHardFail
                              ? " ddp-ops-item-card--red"
                              : "";
                          return (
                            <div key={d.id} className={`ddp-ops-item-card${cardModifier}`}>
                              <div className="ddp-ops-item-head">
                                <span className="ddp-ops-item-title">
                                  {d.source_db}.{d.source_table} · {d.ddl_type}
                                </span>
                                <span className="ddp-ops-item-meta ddp-ops-item-meta--inline">
                                  <span
                                    className={`ddp-ops-badge ddp-ops-badge--${statusBadge.tone}`}
                                  >
                                    {statusBadge.label}
                                  </span>
                                  <span>
                                    {d.policy_applied} / {d.status}
                                    {d.created_at || d.executed_at
                                      ? ` · ${formatTimeShort(d.created_at || d.executed_at)}`
                                      : ""}
                                  </span>
                                </span>
                              </div>
                              <div className="ddp-ops-sql-box">{d.source_ddl}</div>
                              {d.target_ddl && (
                                <div className="ddp-ops-sql-target">目标执行：{d.target_ddl}</div>
                              )}
                              {d.error_message &&
                                (isIdempotent ? (
                                  <div className="ddp-ops-ddl-note">
                                    目标表已具备该变更，已幂等放行（原始返回：{d.error_message}）
                                  </div>
                                ) : isIsolated ? (
                                  <div className="ddp-ops-ddl-note ddp-ops-ddl-note--amber">
                                    {d.error_message}
                                  </div>
                                ) : isIgnored ? (
                                  <div className="ddp-ops-text-muted" style={{ fontSize: 11 }}>
                                    {d.error_message}
                                  </div>
                                ) : (
                                  <div className="ddp-ops-text-red">{d.error_message}</div>
                                ))}
                            </div>
                          );
                        })
                      )}
                    </div>
                  )}

                  {/* Tab 4: 脏数据 */}
                  {activeTab === "dirty" && (
                    <div className="ddp-ops-scroll-stack">
                      {dirtyRecords.length === 0 ? (
                        <div className="ddp-ops-empty">暂无脏数据 / 写入异常记录</div>
                      ) : (
                        dirtyRecords.map((dr) => {
                          const isReplayed = dr.replay_status === "replayed";
                          return (
                            <div key={dr.id} className="ddp-ops-dirty-card">
                              <div className="ddp-ops-item-head">
                                <span className="ddp-ops-dirty-title">
                                  {dr.source_db}.{dr.source_table}: {dr.reason}
                                </span>
                                <Space size={8}>
                                  <span
                                    className={`ddp-ops-badge ddp-ops-badge--${
                                      isReplayed ? "emerald" : "amber"
                                    }`}
                                  >
                                    {isReplayed ? "已重放" : "待处理"}
                                  </span>
                                  {dr.created_at && (
                                    <span className="ddp-ops-item-meta">
                                      {formatTimeShort(dr.created_at)}
                                    </span>
                                  )}
                                  <Button
                                    size="small"
                                    type="link"
                                    icon={<SendOutlined />}
                                    disabled={!canOperateTask}
                                    onClick={() => setReplayRecord(dr)}
                                  >
                                    {isReplayed ? "再次重放" : "编辑并重放"}
                                  </Button>
                                </Space>
                              </div>
                              {dr.raw_sample != null && (
                                <pre className="ddp-ops-dirty-pre">
                                  {typeof dr.raw_sample === "string"
                                    ? dr.raw_sample
                                    : JSON.stringify(dr.raw_sample, null, 2)}
                                </pre>
                              )}
                              {dr.replayed_at && (
                                <div className="ddp-ops-item-meta">
                                  最近重放时间：{formatTimeShort(dr.replayed_at)}
                                </div>
                              )}
                              {(dr.external_error_url || dr.doris_error_url) && (
                                <div className="ddp-ops-item-meta" style={{ wordBreak: "break-all" }}>
                                  ErrorURL: {dr.external_error_url || dr.doris_error_url}
                                </div>
                              )}
                            </div>
                          );
                        })
                      )}
                    </div>
                  )}

                  {/* Tab 5: 对账报告 (DDP accordion + Checksum/Schema/Index + 3-col Diff + Safe Repair) */}
                  {activeTab === "reconcile" && (
                    <div className="ddp-ops-scroll-stack">
                      {supportsReconcile && !isDraft && (
                        <div className="ddp-ops-summary-bar" style={{ marginBottom: 8 }}>
                          <Space size={8}>
                            <span className="ddp-ops-item-meta">对账模式：</span>
                            <Select
                              size="small"
                              style={{ width: 150 }}
                              value={reconcileModeChoice}
                              onChange={setReconcileModeChoice}
                              options={[
                                { value: "row_count", label: "行数比对" },
                                { value: "checksum", label: "聚合校验和" },
                                { value: "sample_row_diff", label: "抽样主键差异" },
                                { value: "schema_diff", label: "表结构比对" },
                                { value: "index_diff", label: "索引比对" },
                              ]}
                            />
                            <Button
                              size="small"
                              type="primary"
                              icon={<SyncOutlined />}
                              disabled={acting || !canOperateTask}
                              onClick={() =>
                                void doAction("数据对账", () =>
                                  postTaskAction(task.id, "reconcile", {
                                    mode: reconcileModeChoice,
                                  }),
                                )
                              }
                            >
                              按所选模式执行对账
                            </Button>
                          </Space>
                        </div>
                      )}
                      {reconcileJobs.length === 0 ? (
                        <div className="ddp-ops-empty">
                          {supportsReconcile
                            ? "暂无对账记录，可点击上方「立即对账」触发"
                            : "当前同步链路暂不支持在线数据对账"}
                        </div>
                      ) : (
                        reconcileJobs.map((j) => {
                          const expanded = expandedReconcileId === j.id;
                          const details: any[] = Array.isArray(j.details)
                            ? j.details
                            : Array.isArray(j.details?.tables)
                            ? j.details.tables
                            : [];
                          const showChecksumCol =
                            j.mode === "checksum" ||
                            details.some(
                              (d) =>
                                Boolean(d.checksum_source ?? d.source_checksum) ||
                                Boolean(d.checksum_target ?? d.target_checksum),
                            );
                          const tone =
                            j.status === "matched" ||
                            (j.status === "completed" && Number(j.diff_tables || 0) === 0)
                              ? "emerald"
                              : j.status === "diff_found" ||
                                j.status === "failed" ||
                                Number(j.diff_tables || 0) > 0
                              ? "red"
                              : "amber";
                          return (
                            <div key={j.id} className="ddp-ops-accordion">
                              <button
                                type="button"
                                className="ddp-ops-accordion-head"
                                onClick={() => setExpandedReconcileId(expanded ? null : j.id)}
                              >
                                <div className="ddp-ops-accordion-left">
                                  <span className="ddp-ops-accordion-arrow">
                                    {expanded ? <DownOutlined /> : <RightOutlined />}
                                  </span>
                                  <div>
                                    <div className="ddp-ops-item-title">
                                      对账批次 #{j.id} ({j.mode}) · {j.trigger_type || "manual"}
                                    </div>
                                    <div className="ddp-ops-item-meta" style={{ marginTop: 2 }}>
                                      总表 {j.total_tables} / 一致 {j.matched_tables} / 差异{" "}
                                      {j.diff_tables}
                                      {j.finished_at ? ` · ${formatTimeShort(j.finished_at)}` : ""}
                                    </div>
                                  </div>
                                </div>
                                <span className={`ddp-ops-badge ddp-ops-badge--${tone}`}>
                                  {j.status}
                                </span>
                              </button>

                              {expanded && (
                                <div className="ddp-ops-accordion-body">
                                  {details.length === 0 ? (
                                    <div className="ddp-ops-empty" style={{ padding: "12px 0" }}>
                                      暂无逐表对账明细
                                    </div>
                                  ) : (
                                    <div className="ddp-ops-table-wrap">
                                      <table className="ddp-ops-table ddp-ops-table--mini">
                                        <thead>
                                          <tr>
                                            <th>源表</th>
                                            <th className="is-right">源行数</th>
                                            <th className="is-right">目标行数</th>
                                            <th className="is-right">差异</th>
                                            {showChecksumCol && <th>源 / 目标校验和</th>}
                                            <th>抽样差异主键 / 错误</th>
                                            <th className="is-right">修复</th>
                                          </tr>
                                        </thead>
                                        <tbody>
                                          {details.map((d: any, idx: number) => {
                                            const diffNum =
                                              d.diff_count != null
                                                ? Number(d.diff_count)
                                                : d.source_count != null && d.target_count != null
                                                ? Math.abs(
                                                    Number(d.source_count) - Number(d.target_count),
                                                  )
                                                : null;
                                            const srcCs =
                                              d.checksum_source ?? d.source_checksum ?? null;
                                            const tgtCs =
                                              d.checksum_target ?? d.target_checksum ?? null;
                                            const csMismatch =
                                              Boolean(srcCs || tgtCs) && srcCs !== tgtCs;
                                            const keys: string[] = extractDiffKeys(d);
                                            const structDiffs: string[] = [
                                              ...(Array.isArray(d.schema_diffs) ? d.schema_diffs : []),
                                              ...(Array.isArray(d.index_diffs) ? d.index_diffs : []),
                                            ];
                                            return (
                                              <tr key={`${d.source_db || ""}.${d.source_table || idx}`}>
                                                <td className="ddp-ops-mono-cell">
                                                  {d.source_db
                                                    ? `${d.source_db}.${d.source_table}`
                                                    : d.source_table || "-"}
                                                </td>
                                                <td className="is-right is-num">
                                                  {d.source_count != null
                                                    ? Number(d.source_count).toLocaleString()
                                                    : "-"}
                                                </td>
                                                <td className="is-right is-num">
                                                  {d.target_count != null
                                                    ? Number(d.target_count).toLocaleString()
                                                    : "-"}
                                                </td>
                                                <td
                                                  className={`is-right is-num ${
                                                    d.matched === false || (diffNum ?? 0) !== 0
                                                      ? "ddp-ops-text-red"
                                                      : "ddp-ops-text-emerald"
                                                  }`}
                                                >
                                                  {diffNum != null
                                                    ? diffNum.toLocaleString()
                                                    : d.matched
                                                    ? "0"
                                                    : "-"}
                                                </td>
                                                {showChecksumCol && (
                                                  <td className="ddp-ops-mono-cell" style={{ maxWidth: 170 }}>
                                                    {srcCs || tgtCs ? (
                                                      <div
                                                        className={
                                                          csMismatch
                                                            ? "ddp-ops-text-red"
                                                            : "ddp-ops-text-emerald"
                                                        }
                                                        style={{ fontSize: 10, lineHeight: 1.4 }}
                                                        title={`源: ${srcCs ?? "-"}\n目标: ${tgtCs ?? "-"}`}
                                                      >
                                                        <div className="ddp-ops-mono-cell">
                                                          源: {srcCs ?? "-"}
                                                        </div>
                                                        <div className="ddp-ops-mono-cell">
                                                          目: {tgtCs ?? "-"}
                                                        </div>
                                                      </div>
                                                    ) : (
                                                      <span className="ddp-ops-text-muted">-</span>
                                                    )}
                                                  </td>
                                                )}
                                                <td className="ddp-ops-mono-cell">
                                                  {d.error ? (
                                                    <span className="ddp-ops-text-red">{d.error}</span>
                                                  ) : structDiffs.length > 0 ? (
                                                    <div className="ddp-ops-text-red" style={{ fontSize: 11 }}>
                                                      {structDiffs.slice(0, 4).map((msg, si) => (
                                                        <div key={si}>• {msg}</div>
                                                      ))}
                                                      {structDiffs.length > 4 && (
                                                        <span>…共 {structDiffs.length} 项差异</span>
                                                      )}
                                                    </div>
                                                  ) : keys.length > 0 ? (
                                                    <span className="ddp-ops-text-amber">
                                                      {keys.slice(0, 10).join(", ")}
                                                    </span>
                                                  ) : (
                                                    <span className="ddp-ops-text-muted">-</span>
                                                  )}
                                                </td>
                                                <td className="is-right is-nowrap">
                                                  {keys.length > 0 ? (
                                                    <Space size={8}>
                                                      <button
                                                        type="button"
                                                        className="ddp-ops-link"
                                                        onClick={() => setDiffDetailTarget(d)}
                                                      >
                                                        <DiffOutlined style={{ marginRight: 3 }} />
                                                        字段明细
                                                      </button>
                                                      <button
                                                        type="button"
                                                        className="ddp-ops-link ddp-ops-link--blue"
                                                        disabled={!canOperateTask}
                                                        onClick={() => setRepairTarget(d)}
                                                      >
                                                        <ToolOutlined style={{ marginRight: 3 }} />
                                                        安全修复
                                                      </button>
                                                    </Space>
                                                  ) : (
                                                    <span className="ddp-ops-text-muted">-</span>
                                                  )}
                                                </td>
                                              </tr>
                                            );
                                          })}
                                        </tbody>
                                      </table>
                                    </div>
                                  )}
                                </div>
                              )}
                            </div>
                          );
                        })
                      )}
                    </div>
                  )}

                  {/* Tab 6: Checkpoint */}
                  {activeTab === "checkpoint" && (
                    <div className="ddp-ops-tab-flex">
                      {(isPaused || (isStoppedOrFailed && !isDraft)) && (
                        <div className="ddp-ops-summary-bar">
                          <span className="ddp-ops-item-meta">
                            当前位点（暂停或停止状态下可按模式重置，重置后累计行数将归零）
                          </span>
                          <Button size="small" disabled={acting || !canOperateTask} onClick={openResetModal}>
                            重置位点
                          </Button>
                        </div>
                      )}
                      {projectId && taskId && (
                        <CheckpointViewer
                          projectId={projectId}
                          taskId={taskId}
                          checkpoint={checkpoint}
                          loading={checkpointLoading}
                        />
                      )}
                    </div>
                  )}

                  {/* Tab 7: 监控趋势 */}
                  {activeTab === "metrics" && (
                    <div className="ddp-ops-scroll-stack">
                      <div className="ddp-ops-chart-card">
                        <div className="ddp-ops-chart-title">吞吐速率趋势 (RPS &amp; MB/s)</div>
                        <MetricsChart
                          height={210}
                          timestamps={taskMetrics.map((m) => String(m.ts || ""))}
                          leftAxisName="RPS"
                          rightAxisName="MB/s"
                          series={[
                            {
                              name: "写入 RPS",
                              unit: "rows/s",
                              data: taskMetrics.map((m) => Number((m.rps || 0).toFixed(1))),
                              color: "#2563eb",
                              area: true,
                              yAxisIndex: 0,
                            },
                            {
                              name: "吞吐 MB/s",
                              unit: "MB/s",
                              data: taskMetrics.map((m) =>
                                Number(((m.bps || 0) / 1048576).toFixed(2)),
                              ),
                              color: "#059669",
                              yAxisIndex: 1,
                            },
                          ]}
                        />
                      </div>
                      <div className="ddp-ops-chart-card">
                        <div className="ddp-ops-chart-title">延迟与背压趋势 (秒 &amp; %)</div>
                        <MetricsChart
                          height={210}
                          timestamps={taskMetrics.map((m) => String(m.ts || ""))}
                          leftAxisName="秒 (s)"
                          rightAxisName="%"
                          series={[
                            {
                              name: "业务延迟",
                              unit: "s",
                              data: taskMetrics.map((m) =>
                                Number(((m.business_lag_ms || 0) / 1000).toFixed(1)),
                              ),
                              color: "#d97706",
                              yAxisIndex: 0,
                            },
                            {
                              name: "传输延迟",
                              unit: "s",
                              data: taskMetrics.map((m) =>
                                Number(((m.transport_lag_ms || 0) / 1000).toFixed(1)),
                              ),
                              color: "#7c3aed",
                              yAxisIndex: 0,
                            },
                            {
                              name: "背压比例",
                              unit: "%",
                              data: taskMetrics.map((m) =>
                                Number((m.backpressure_pct || 0).toFixed(1)),
                              ),
                              color: "#dc2626",
                              area: true,
                              yAxisIndex: 1,
                            },
                          ]}
                        />
                      </div>
                    </div>
                  )}

                  {/* Tab 8: 版本历史 */}
                  {activeTab === "versions" && (
                    <div className="ddp-ops-tab-flex">
                      {versions.length >= 2 && onOpenVersionDiff && (
                        <div className="ddp-ops-summary-bar">
                          <span className="ddp-ops-item-meta">任意两版配置对比：</span>
                          <Space size={6}>
                            <Select
                              size="small"
                              style={{ width: 82 }}
                              placeholder="源版"
                              value={diffFrom}
                              onChange={setDiffFrom}
                              options={versions.map((v) => ({
                                value: v.version,
                                label: `v${v.version}`,
                              }))}
                            />
                            <span className="ddp-ops-text-muted">→</span>
                            <Select
                              size="small"
                              style={{ width: 82 }}
                              placeholder="目标版"
                              value={diffTo}
                              onChange={setDiffTo}
                              options={versions.map((v) => ({
                                value: v.version,
                                label: `v${v.version}`,
                              }))}
                            />
                            <Button
                              size="small"
                              icon={<DiffOutlined />}
                              disabled={!diffFrom || !diffTo}
                              onClick={() =>
                                diffFrom &&
                                diffTo &&
                                onOpenVersionDiff(task.id, diffFrom, diffTo)
                              }
                            >
                              对比
                            </Button>
                          </Space>
                        </div>
                      )}
                      <div className="ddp-ops-table-wrap">
                        <table className="ddp-ops-table">
                          <thead>
                            <tr>
                              <th>版本</th>
                              <th>状态</th>
                              <th>提交说明</th>
                              <th>操作人</th>
                              <th>时间</th>
                              <th className="is-right">操作</th>
                            </tr>
                          </thead>
                          <tbody>
                            {versions.map((v) => (
                              <tr key={v.id}>
                                <td className="ddp-ops-mono-cell">v{v.version}</td>
                                <td>
                                  <span
                                    className={`ddp-ops-badge ddp-ops-badge--${v.is_submitted ? "emerald" : "neutral"}`}
                                  >
                                    {v.is_submitted ? "已发布" : "草稿"}
                                  </span>
                                </td>
                                <td>{v.commit_message || "-"}</td>
                                <td>{v.created_by_name || "-"}</td>
                                <td className="is-num is-nowrap">{formatTimeShort(v.created_at)}</td>
                                <td className="is-right is-nowrap">
                                  <span className="ddp-ops-row-links">
                                    {v.version !== task.current_version && onOpenVersionDiff && (
                                      <button
                                        type="button"
                                        className="ddp-ops-link ddp-ops-link--blue"
                                        onClick={() =>
                                          onOpenVersionDiff(task.id, v.version, task.current_version)
                                        }
                                      >
                                        Diff
                                      </button>
                                    )}
                                    <Popconfirm
                                      title={`确认基于 v${v.version} 回滚生成新版本？`}
                                      disabled={acting || !canWriteTask}
                                      onConfirm={() =>
                                        void doAction("版本回滚", () =>
                                          postTaskAction(task.id, `versions/${v.version}/rollback`),
                                        )
                                      }
                                    >
                                      <button
                                        type="button"
                                        className="ddp-ops-link ddp-ops-link--blue"
                                        disabled={acting || !canWriteTask}
                                      >
                                        回滚
                                      </button>
                                    </Popconfirm>
                                  </span>
                                </td>
                              </tr>
                            ))}
                            {versions.length === 0 && (
                              <tr>
                                <td colSpan={6} className="ddp-ops-table-empty">
                                  暂无历史版本记录
                                </td>
                              </tr>
                            )}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  )}
                </div>
              </div>
            </>
          )}
        </div>
      </div>

      {/* Dual-Pane Dynamic Add Tables Modal (Exact DDP interaction) */}
      <DynamicAddTablesDialog
        open={addModalOpen}
        onClose={() => setAddModalOpen(false)}
        projectId={projectId}
        task={task}
        tableStatuses={tableStatuses}
        srcEngineMeta={srcEngineMeta}
        acting={acting}
        onSubmit={handleAddTables}
      />

      {/* 5-Mode Reset Checkpoint Modal (Exact DDP interaction) */}
      <Modal
        open={resetModalOpen}
        width={500}
        closable={!acting}
        maskClosable={!acting}
        onCancel={() => {
          if (!acting) setResetModalOpen(false);
        }}
        title={supportsBinlogReset ? "重置 Binlog / 同步位点" : "重置同步位点"}
        footer={
          <Space>
            <Button size="small" disabled={acting} onClick={() => setResetModalOpen(false)}>
              取消
            </Button>
            <Button
              type="primary"
              size="small"
              loading={acting}
              disabled={acting}
              onClick={() => void handleResetCheckpoint()}
            >
              {acting ? "重置中..." : "确认重置"}
            </Button>
          </Space>
        }
      >
        <div className="ddp-ops-reset-body">
          <div className="ddp-ops-reset-desc">
            请确保任务已处于暂停或停止状态后再重置位点，重置后任务累计行数将归零重新统计。
          </div>
          <div
            style={{
              display: "flex",
              alignItems: "center",
              gap: 8,
              flexWrap: "nowrap",
            }}
          >
            <Select
              size="small"
              style={
                resetMode === "timestamp"
                  ? { width: 140, flexShrink: 0 }
                  : { width: "100%" }
              }
              value={
                !supportsBinlogReset && (resetMode === "specific_offset" || resetMode === "gtid")
                  ? "initial"
                  : resetMode
              }
              onChange={(val) => setResetMode(val as ResetCheckpointMode)}
              options={[
                { value: "initial", label: "重新全量 + 增量 (initial)" },
                { value: "latest_offset", label: "从最新位点继续增量 (latest_offset)" },
                { value: "timestamp", label: "指定时间" },
                ...(supportsBinlogReset
                  ? [
                      { value: "specific_offset", label: "指定 Binlog File + Position" },
                      { value: "gtid", label: "指定 GTID 集合" },
                    ]
                  : []),
              ]}
            />
            {resetMode === "timestamp" && (
              <DateTimeSecondPicker
                size="small"
                value={resetTimestampMs}
                onChange={setResetTimestampMs}
                placeholder="选择日期时间"
                style={{ flex: 1, minWidth: 0 }}
              />
            )}
          </div>
          {supportsBinlogReset && resetMode === "specific_offset" && (
            <div className="ddp-ops-reset-grid">
              <Input
                size="small"
                value={resetBinlogFile}
                onChange={(e) => setResetBinlogFile(e.target.value)}
                placeholder="mysql-bin.000123"
                style={{ fontFamily: "var(--rcdc-mono)" }}
              />
              <Input
                size="small"
                type="number"
                min={4}
                value={resetBinlogPos}
                onChange={(e) => setResetBinlogPos(e.target.value)}
                placeholder="Position (>= 4)"
                style={{ fontFamily: "var(--rcdc-mono)" }}
              />
            </div>
          )}
          {supportsBinlogReset && resetMode === "gtid" && (
            <Input
              size="small"
              value={resetGtid}
              onChange={(e) => setResetGtid(e.target.value)}
              placeholder="uuid:1-100"
              style={{ fontFamily: "var(--rcdc-mono)" }}
            />
          )}
        </div>
      </Modal>

      {/* Per-table Snapshot Progress Detail Modal (Auto-updates during 5s poll) */}
      {(() => {
        const pct = detailTs ? getTablePct(detailTs) : 0;
        const sm = detailTs
          ? STAGE_META[detailTs.stage] || { label: detailTs.stage, tone: "neutral", order: 9 }
          : null;
        const detailBase = detailTs
          ? `${Number(detailTs.snapshot_done_rows || 0).toLocaleString()} / ${Number(detailTs.snapshot_total_rows || 0).toLocaleString()} (${pct}%)`
          : "";
        const detailEta =
          detailTs &&
          detailTs.stage === "snapshotting" &&
          detailTs.snapshot_eta_secs != null &&
          detailTs.snapshot_eta_secs > 0
            ? ` · 剩约 ${formatDuration(detailTs.snapshot_eta_secs)}`
            : "";
        const detailSize =
          detailTs && Number(detailTs.snapshot_total_bytes || 0) > 0
            ? ` · ${
                Number(detailTs.snapshot_done_bytes || 0) > 0
                  ? `${formatBytes(detailTs.snapshot_done_bytes)} / `
                  : ""
              }${formatBytes(detailTs.snapshot_total_bytes)}`
            : "";
        const detailFullText = `${detailBase}${detailEta}${detailSize}`;

        return (
          <Modal
            open={!!detailTs}
            width={520}
            title="全量进度详情"
            onCancel={() => setProgressDetailTableId(null)}
            footer={
              <Space>
                <Button
                  size="small"
                  icon={<CopyOutlined />}
                  onClick={async () => {
                    try {
                      await navigator.clipboard.writeText(detailFullText);
                      message.success("已复制全量进度文本");
                    } catch {
                      message.error("复制失败，请手动选中上方文本复制");
                    }
                  }}
                >
                  复制全文
                </Button>
                <Button
                  size="small"
                  type="primary"
                  onClick={() => setProgressDetailTableId(null)}
                >
                  关闭
                </Button>
              </Space>
            }
          >
            {detailTs && sm && (
              <div className="ddp-ops-detail-modal">
                <div className="ddp-ops-detail-route">
                  {detailTs.source_db}.{detailTs.source_table} → {detailTs.target_db}.
                  {detailTs.target_table}
                </div>
                <div className="ddp-ops-detail-fulltext">{detailFullText}</div>
                <div className="ddp-ops-detail-grid">
                  <div className="ddp-ops-detail-cell">
                    <div className="ddp-ops-detail-label">当前阶段</div>
                    <div style={{ marginTop: 4 }}>
                      <span className={`ddp-ops-badge ddp-ops-badge--${sm.tone}`}>{sm.label}</span>
                    </div>
                  </div>
                  <div className="ddp-ops-detail-cell">
                    <div className="ddp-ops-detail-label">累计增量行数</div>
                    <div className="ddp-ops-detail-val">
                      {Number(detailTs.inc_rows || 0).toLocaleString()}
                    </div>
                  </div>
                  <div className="ddp-ops-detail-cell">
                    <div className="ddp-ops-detail-label">全量行数</div>
                    <div className="ddp-ops-detail-val">{detailBase}</div>
                  </div>
                  <div className="ddp-ops-detail-cell">
                    <div className="ddp-ops-detail-label">
                      {detailTs.stage === "snapshotting" ? "预计剩余耗时" : "全量数据量"}
                    </div>
                    <div className="ddp-ops-detail-val">
                      {detailTs.stage === "snapshotting"
                        ? detailTs.snapshot_eta_secs != null && detailTs.snapshot_eta_secs > 0
                          ? formatDuration(detailTs.snapshot_eta_secs)
                          : "估算中"
                        : Number(detailTs.snapshot_total_bytes || 0) > 0
                        ? formatBytes(detailTs.snapshot_total_bytes)
                        : "-"}
                    </div>
                  </div>
                </div>
                {detailTs.stage === "snapshotting" && Number(detailTs.snapshot_total_bytes || 0) > 0 && (
                  <div className="ddp-ops-item-meta">
                    数据量：
                    {Number(detailTs.snapshot_done_bytes || 0) > 0
                      ? `${formatBytes(detailTs.snapshot_done_bytes)} / ${formatBytes(detailTs.snapshot_total_bytes)}`
                      : formatBytes(detailTs.snapshot_total_bytes)}
                  </div>
                )}
                {detailTs.last_error && (
                  <div className="ddp-ops-error-box">最近异常：{detailTs.last_error}</div>
                )}
              </div>
            )}
          </Modal>
        );
      })()}

      {/* Interrupting / Destructive Confirmation Modal */}
      <Modal
        open={!!confirmAction}
        width={440}
        closable={!acting}
        maskClosable={!acting}
        title={confirmAction?.title}
        onCancel={() => {
          if (!acting) setConfirmAction(null);
        }}
        footer={
          <Space>
            <Button size="small" disabled={acting} onClick={() => setConfirmAction(null)}>
              取消
            </Button>
            <Button
              size="small"
              type="primary"
              danger={confirmAction?.destructive}
              loading={acting}
              disabled={acting}
              onClick={async () => {
                if (!confirmAction || !taskId) return;
                const capturedTaskId = taskId;
                const target = confirmAction;
                const ok = await doAction(target.actionLabel, target.run);
                if (ok && openRef.current && activeTaskIdRef.current === capturedTaskId) {
                  setConfirmAction(null);
                }
              }}
            >
              {acting ? "执行中..." : confirmAction?.confirmLabel || "确认"}
            </Button>
          </Space>
        }
      >
        <div style={{ fontSize: 13, lineHeight: 1.6, color: "var(--rcdc-text-secondary)" }}>
          {confirmAction?.description}
        </div>
      </Modal>

      <TaskPrecheckModal
        projectId={projectId}
        taskId={taskId}
        taskName={task?.name}
        open={precheckOpen}
        onClose={() => setPrecheckOpen(false)}
        onProceedStart={
          canOperateTask && isStoppedOrFailed && !isDraft && task
            ? async () => {
                await doAction("启动", () => postTaskAction(task.id, "start"));
              }
            : undefined
        }
      />

      <DirtyRecordReplayModal
        projectId={projectId}
        taskId={taskId}
        dirtyRecord={replayRecord}
        open={Boolean(replayRecord)}
        onClose={() => setReplayRecord(null)}
        onReplayed={() => {
          if (taskId) void refreshActiveTabOnly(taskId, "dirty");
        }}
      />

      <ReconcileFieldDiffModal
        projectId={projectId}
        taskId={taskId}
        detail={diffDetailTarget}
        open={Boolean(diffDetailTarget)}
        onClose={() => setDiffDetailTarget(null)}
      />

      <ReconcileRepairModal
        projectId={projectId}
        taskId={taskId}
        detail={repairTarget}
        open={Boolean(repairTarget)}
        onClose={() => setRepairTarget(null)}
        onRepaired={() => {
          if (taskId) void refreshActiveTabOnly(taskId, "reconcile");
        }}
      />
    </>
  );
};
