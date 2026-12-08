import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  CheckOutlined,
  ControlOutlined,
  CopyOutlined,
  DeleteOutlined,
  DiffOutlined,
  DownloadOutlined,
  EditOutlined,
  EyeOutlined,
  LockOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  StopOutlined,
  SwapOutlined,
  SyncOutlined,
  ThunderboltOutlined,
  ToolOutlined,
  UnlockOutlined,
  UploadOutlined,
} from "@ant-design/icons";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Checkbox,
  Col,
  Descriptions,
  Divider,
  Drawer,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Progress,
  Row,
  Select,
  Space,
  Statistic,
  Steps,
  Switch,
  Table,
  Tabs,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import { api } from "../api/client";
import { FieldMapperEditor, type FieldMappingRow } from "../components/FieldMapperEditor";
import { MetricsChart } from "../components/MetricsChart";
import { useAuth } from "../context/AuthContext";
import { subscribeRunLogsStream, type StreamLogItem } from "../utils/sseLogs";

const STATUS_MAP: Record<string, { color: string; text: string }> = {
  draft: { color: "default", text: "草稿" },
  submitted: { color: "cyan", text: "已发布" },
  starting: { color: "blue", text: "启动中" },
  running_snapshot: { color: "processing", text: "全量快照中" },
  running_incremental: { color: "green", text: "实时增量中" },
  running: { color: "green", text: "运行中" },
  pausing: { color: "orange", text: "暂停中" },
  paused: { color: "default", text: "已暂停" },
  stopped: { color: "default", text: "已停止" },
  recovering: { color: "orange", text: "故障漂移中" },
  failed: { color: "red", text: "运行失败" },
};

const DDL_ACTION_OPTIONS = [
  { value: "auto_apply", label: "自动同步" },
  { value: "ignore", label: "忽略" },
  { value: "error_stop", label: "报错停止" },
];

const DDL_ITEMS = [
  { key: "create_table", label: "新建表 (CREATE TABLE)" },
  { key: "drop_table", label: "删表 (DROP TABLE)" },
  { key: "rename_table", label: "重命名表 (RENAME TABLE)" },
  { key: "truncate_table", label: "清空表 (TRUNCATE)" },
  { key: "add_column", label: "新增列 (ADD COLUMN)" },
  { key: "drop_column", label: "删除列 (DROP COLUMN)" },
  { key: "rename_column", label: "重命名列 (RENAME COL)" },
  { key: "modify_column_type", label: "修改列类型 (MODIFY)" },
  { key: "sync_default_value", label: "同步列默认值" },
];

interface TableOverrideRow {
  source_db: string;
  source_table: string;
  target_db: string;
  target_table: string;
  custom_primary_keys: string;
  buckets: string;
  excluded_columns: string;
  where_filter: string;
  field_mappings: FieldMappingRow[];
}

interface AdvParamRow {
  scope: "source" | "target" | "runtime";
  key: string;
  value: string;
}

export const RealtimePage: React.FC = () => {
  const { currentProjectId, user } = useAuth();
  const { message } = AntdApp.useApp();
  const [tasks, setTasks] = useState<any[]>([]);
  const [dataSources, setDataSources] = useState<any[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [alertRules, setAlertRules] = useState<any[]>([]);
  const [paramCatalog, setParamCatalog] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // 6-Step Wizard Modal
  const [wizardOpen, setWizardOpen] = useState(false);
  const [step, setStep] = useState(0);
  const [editingTask, setEditingTask] = useState<any | null>(null);
  const [saving, setSaving] = useState(false);
  const [form] = Form.useForm();
  const watchTaskType = Form.useWatch("task_type", form);
  const watchSourceDsId = Form.useWatch("source_ds_id", form);
  const watchTargetDsId = Form.useWatch("target_ds_id", form);
  const watchScopeMode = Form.useWatch("scope_mode", form);
  const watchStartupMode = Form.useWatch("startup_mode", form);
  const watchSysMetaEnabled = Form.useWatch("sys_meta_enabled", form);
  const watchCustomDbName = Form.useWatch("custom_db_name", form);

  // Interactive Catalog Picker in Step 2
  const [srcNamespaces, setSrcNamespaces] = useState<string[]>([]);
  const [pickerNs, setPickerNs] = useState<string>("");
  const [srcTables, setSrcTables] = useState<string[]>([]);
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [selectedTables, setSelectedTables] = useState<{ database: string; table: string }[]>([]);

  // Step 3 table overrides, global/per-table field mappings & mapping preview
  const [tableOverrides, setTableOverrides] = useState<TableOverrideRow[]>([]);
  const [globalFieldMappings, setGlobalFieldMappings] = useState<FieldMappingRow[]>([]);
  const [overrideMapperIdx, setOverrideMapperIdx] = useState<number | null>(null);
  const [previewItems, setPreviewItems] = useState<any[]>([]);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [batchCreating, setBatchCreating] = useState(false);
  const [ddlModalText, setDdlModalText] = useState<string | null>(null);

  // Step 6 advanced params
  const [advParams, setAdvParams] = useState<AdvParamRow[]>([]);

  // Import / Export Modals
  const [exportJson, setExportJson] = useState<string | null>(null);
  const [exportName, setExportName] = useState<string>("task");
  const [importOpen, setImportOpen] = useState(false);
  const [importForm] = Form.useForm();
  const [importing, setImporting] = useState(false);

  // Ops Drawer
  const [opsOpen, setOpsOpen] = useState(false);
  const [opsTask, setOpsTask] = useState<any | null>(null);
  const [opsTab, setOpsTab] = useState("metrics");
  const [taskMetrics, setTaskMetrics] = useState<any[]>([]);
  const [tableStatuses, setTableStatuses] = useState<any[]>([]);
  const [checkpoint, setCheckpoint] = useState<any>(null);
  const [ddlLogs, setDdlLogs] = useState<any[]>([]);
  const [dirtyRecords, setDirtyRecords] = useState<any[]>([]);
  const [reconcileJobs, setReconcileJobs] = useState<any[]>([]);
  const [reconcileMode, setReconcileMode] = useState<string>("row_count");
  const [versions, setVersions] = useState<any[]>([]);
  const [runs, setRuns] = useState<any[]>([]);
  const [activeRunId, setActiveRunId] = useState<number | undefined>(undefined);
  const [runLogs, setRunLogs] = useState<StreamLogItem[]>([]);
  const [logLevel, setLogLevel] = useState<string>("");
  const [logKeyword, setLogKeyword] = useState<string>("");
  const [liveTail, setLiveTail] = useState<boolean>(false);
  const sseUnsubRef = useRef<(() => void) | null>(null);
  const logBoxRef = useRef<HTMLDivElement | null>(null);

  // Version Diff Modal
  const [diffOpen, setDiffOpen] = useState(false);
  const [diffLoading, setDiffLoading] = useState(false);
  const [diffData, setDiffData] = useState<any | null>(null);
  const [diffFrom, setDiffFrom] = useState<number | undefined>(undefined);
  const [diffTo, setDiffTo] = useState<number | undefined>(undefined);

  // Online Add Tables Modal
  const [addTablesText, setAddTablesText] = useState("");
  const [addTablesOpen, setAddTablesOpen] = useState(false);

  // Checkpoint Manual Edit / Reset Modal
  const [cpResetOpen, setCpResetOpen] = useState(false);
  const [cpForm] = Form.useForm();

  const stopLogStream = useCallback(() => {
    if (sseUnsubRef.current) {
      sseUnsubRef.current();
      sseUnsubRef.current = null;
    }
  }, []);

  useEffect(() => {
    return () => stopLogStream();
  }, [stopLogStream]);

  const loadAll = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const [tRes, dsRes, rgRes, ruleRes, catRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/tasks?sync_mode=realtime`),
        api.get(`/api/v1/projects/${currentProjectId}/data-sources`),
        api.get("/api/v1/resource-groups"),
        api.get(`/api/v1/projects/${currentProjectId}/alert-rules`).catch(() => ({ items: [] })),
        api.get("/api/v1/advanced-param-catalog").catch(() => ({ items: [] })),
      ]);
      setTasks(tRes.items || []);
      setDataSources(dsRes.items || []);
      setResourceGroups(rgRes.items || []);
      setAlertRules(ruleRes.items || []);
      setParamCatalog(catRes.items || []);
    } catch (e: any) {
      message.error(e.message || "加载实时任务失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    loadAll();
  }, [loadAll]);

  const fetchRunLogs = useCallback(
    async (runId: number, lvl?: string, kw?: string) => {
      if (!currentProjectId) return;
      const qs = new URLSearchParams({ limit: "300" });
      if (lvl) qs.set("level", lvl);
      if (kw) qs.set("keyword", kw);
      try {
        const res = await api.get(
          `/api/v1/projects/${currentProjectId}/runs/${runId}/logs?${qs.toString()}`,
        );
        setRunLogs(res.items || []);
      } catch (e: any) {
        message.error(e.message || "加载运行日志失败");
      }
    },
    [currentProjectId, message],
  );

  // Manage live SSE subscription when toggle is active
  useEffect(() => {
    stopLogStream();
    if (!opsOpen || !liveTail || !currentProjectId || !activeRunId) return;
    const lastId = runLogs.length > 0 ? runLogs[runLogs.length - 1].id : 0;
    sseUnsubRef.current = subscribeRunLogsStream({
      projectId: currentProjectId,
      runId: activeRunId,
      afterId: lastId,
      level: logLevel || undefined,
      keyword: logKeyword || undefined,
      onBatch: (batch) => {
        setRunLogs((prev) => {
          const seen = new Set(prev.map((x) => x.id));
          const merged = [...prev];
          for (const item of batch) {
            if (!seen.has(item.id)) merged.push(item);
          }
          return merged.slice(-1500);
        });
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
  }, [opsOpen, liveTail, currentProjectId, activeRunId, logLevel, logKeyword]);

  const loadOpsData = useCallback(
    async (task: any) => {
      if (!currentProjectId || !task) return;
      try {
        const [mRes, ts, cp, ddl, dirty, rec, vers, runRes] = await Promise.all([
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/metrics`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/table-statuses`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/checkpoint`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/ddl-logs`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/dirty-records`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/reconcile-jobs`),
          api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/versions`),
          api.get(`/api/v1/projects/${currentProjectId}/runs?task_id=${task.id}&limit=15`),
        ]);
        setTaskMetrics(mRes.items || []);
        setTableStatuses(ts.items || []);
        setCheckpoint(cp);
        setDdlLogs(ddl.items || []);
        setDirtyRecords(dirty.items || []);
        setReconcileJobs(rec.items || []);
        setVersions(vers.items || []);
        const runList = runRes.items || [];
        setRuns(runList);
        if (runList.length > 0) {
          const rid = runList[0].id;
          setActiveRunId(rid);
          await fetchRunLogs(rid, logLevel, logKeyword);
        } else {
          setActiveRunId(undefined);
          setRunLogs([]);
        }
      } catch (e: any) {
        message.error(e.message || "加载运维数据失败");
      }
    },
    [currentProjectId, fetchRunLogs, logKeyword, logLevel, message],
  );

  // Step 2: Load namespaces & resources from source DS
  const loadSourceNamespaces = async () => {
    if (!currentProjectId || !watchSourceDsId) {
      message.warning("请先在第 1 步选择源数据源");
      return;
    }
    setCatalogLoading(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${watchSourceDsId}/namespaces`,
      );
      setSrcNamespaces(res.items || []);
      message.success(`已探测到 ${(res.items || []).length} 个库/命名空间`);
    } catch (e: any) {
      message.error(e.message || "探测源库失败");
    } finally {
      setCatalogLoading(false);
    }
  };

  const loadSourceTables = async (ns: string) => {
    if (!currentProjectId || !watchSourceDsId || !ns) return;
    setPickerNs(ns);
    setCatalogLoading(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${watchSourceDsId}/resources?namespace=${encodeURIComponent(ns)}`,
      );
      setSrcTables(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载源表失败");
    } finally {
      setCatalogLoading(false);
    }
  };

  const buildTargetConfigForApi = (vals: any) => {
    const tgtDs = dataSources.find((d) => d.id === vals.target_ds_id);
    const targetAdv: Record<string, string> = {};
    for (const row of advParams) {
      if (row.scope === "target" && row.key.trim()) targetAdv[row.key.trim()] = row.value;
    }
    return {
      engine_type: tgtDs?.engine_type || "doris",
      data_source_id: vals.target_ds_id,
      write_mode: vals.write_mode || "upsert",
      db_match_strategy: vals.db_match_strategy || "same_as_source",
      custom_db_name: vals.custom_db_name || null,
      table_match_strategy: vals.table_match_strategy || "same_as_source",
      custom_table_template: vals.custom_table_template || null,
      case_strategy: vals.case_strategy || "keep_source",
      system_metadata: {
        enabled: Boolean(vals.sys_meta_enabled),
        include_processing_time: Boolean(vals.sys_meta_processing_time),
        processing_time_column: vals.sys_meta_processing_time_col || "_rustcdc_ingest_time",
        include_op_type: Boolean(vals.sys_meta_op_type),
        include_event_time: Boolean(vals.sys_meta_event_time),
        include_source_db: Boolean(vals.sys_meta_source_db),
        include_source_table: Boolean(vals.sys_meta_source_table),
        include_source_ds_id: Boolean(vals.sys_meta_source_ds_id),
      },
      table_overrides: tableOverrides
        .filter((o) => o.source_db && o.source_table)
        .map((o) => ({
          source_db: o.source_db.trim(),
          source_table: o.source_table.trim(),
          target_db: o.target_db?.trim() || null,
          target_table: o.target_table?.trim() || null,
          custom_primary_keys: o.custom_primary_keys
            ? o.custom_primary_keys.split(",").map((s) => s.trim()).filter(Boolean)
            : [],
          column_type_overrides: {},
          excluded_columns: o.excluded_columns
            ? o.excluded_columns.split(",").map((s) => s.trim()).filter(Boolean)
            : [],
          buckets: o.buckets?.trim() || null,
          where_filter: o.where_filter?.trim() || null,
          field_mappings: (o.field_mappings || []).filter((m) => m.target_column?.trim()),
        })),
      field_mappings: globalFieldMappings.filter((m) => m.target_column?.trim()),
      advanced_params: targetAdv,
    };
  };

  const resolvePreviewTables = (vals: any): [string, string][] => {
    if (selectedTables.length > 0) {
      return selectedTables.map((t) => [t.database, t.table]);
    }
    if (pickerNs && srcTables.length > 0) {
      return srcTables.slice(0, 50).map((t) => [pickerNs, t]);
    }
    if (vals.source_db && vals.table_regex && !vals.table_regex.includes("*")) {
      return [[vals.source_db, vals.table_regex]];
    }
    return [];
  };

  const handlePreviewMapping = async () => {
    if (!currentProjectId) return;
    const vals = form.getFieldsValue(true);
    if (!vals.source_ds_id || !vals.target_ds_id) {
      message.warning("请先选择源和目标数据源");
      return;
    }
    const tables = resolvePreviewTables(vals);
    if (tables.length === 0) {
      message.warning("请先在第 2 步使用库表选择器勾选至少一张源表，再执行映射预览");
      return;
    }
    setPreviewLoading(true);
    try {
      const res = await api.post(`/api/v1/projects/${currentProjectId}/preview-mapping`, {
        source_ds_id: vals.source_ds_id,
        target_ds_id: vals.target_ds_id,
        tables,
        target_config: buildTargetConfigForApi(vals),
      });
      setPreviewItems(res.items || []);
      message.success(`已预览 ${(res.items || []).length} 张表的目标映射与建表 DDL`);
    } catch (e: any) {
      message.error(e.message || "映射预览失败");
    } finally {
      setPreviewLoading(false);
    }
  };

  const handleBatchCreateTables = async () => {
    if (!currentProjectId) return;
    const vals = form.getFieldsValue(true);
    const tables = resolvePreviewTables(vals);
    if (tables.length === 0) {
      message.warning("请先勾选至少一张源表");
      return;
    }
    setBatchCreating(true);
    try {
      const res = await api.post(`/api/v1/projects/${currentProjectId}/batch-create-tables`, {
        source_ds_id: vals.source_ds_id,
        target_ds_id: vals.target_ds_id,
        tables,
        target_config: buildTargetConfigForApi(vals),
      });
      message.success(
        `批量建表完成：成功 ${res.success_count} / 失败 ${res.failed_count}（总计 ${res.total}）`,
      );
      handlePreviewMapping();
    } catch (e: any) {
      message.error(e.message || "批量建表失败");
    } finally {
      setBatchCreating(false);
    }
  };

  const openCreateWizard = () => {
    setEditingTask(null);
    setStep(0);
    setSrcNamespaces([]);
    setPickerNs("");
    setSrcTables([]);
    setSelectedTables([]);
    setTableOverrides([]);
    setGlobalFieldMappings([]);
    setOverrideMapperIdx(null);
    setPreviewItems([]);
    setAdvParams([]);
    form.resetFields();
    form.setFieldsValue({
      task_type: "whole_db",
      resource_group_id: resourceGroups[0]?.id,
      extra_data_source_ids: [],
      scope_mode: "selected_databases",
      source_db: "",
      table_regex: ".*",
      exclude_table_regex: "",
      filtered_ops: [],
      read_mode: "full_and_incremental",
      startup_mode: "initial",
      consistency: "at_least_once",
      timezone: "Asia/Shanghai",
      sync_ghost_temp_tables: false,
      write_mode: "upsert",
      db_match_strategy: "same_as_source",
      table_match_strategy: "same_as_source",
      case_strategy: "keep_source",
      sys_meta_enabled: true,
      sys_meta_processing_time: true,
      sys_meta_processing_time_col: "_rustcdc_ingest_time",
      sys_meta_op_type: false,
      sys_meta_event_time: false,
      sys_meta_source_db: false,
      sys_meta_source_table: false,
      sys_meta_source_ds_id: false,
      ddl_create_table: "auto_apply",
      ddl_drop_table: "ignore",
      ddl_rename_table: "ignore",
      ddl_truncate_table: "ignore",
      ddl_add_column: "auto_apply",
      ddl_drop_column: "ignore",
      ddl_rename_column: "auto_apply",
      ddl_modify_column_type: "auto_apply",
      ddl_sync_default_value: "auto_apply",
      ddl_error_policy: "ignore_if_compatible",
      reconcile_enabled: false,
      reconcile_mode: "row_count",
      reconcile_schedule_cron: "",
      reconcile_lag_tolerance_secs: 120,
      reconcile_max_concurrency: 2,
      alert_rule_ids: [],
      write_error_policy: "restart",
      checkpoint_interval_secs: 10,
      max_restart_attempts: -1,
      lag_alert_threshold_secs: 600,
      snapshot_parallelism: 2,
      incremental_parallelism: 2,
    });
    setWizardOpen(true);
  };

  const openEditWizard = (task: any) => {
    setEditingTask(task);
    setStep(0);
    setSrcNamespaces([]);
    setPickerNs("");
    setSrcTables([]);
    setPreviewItems([]);
    const c = task.config || {};
    const rule = c.source?.database_rules?.[0] || {};
    const dp = c.runtime?.ddl_policy || {};
    const sm = c.target?.system_metadata || {};
    const rec = c.reconcile || {};

    setSelectedTables(
      (c.source?.selected_tables || []).map((t: any) => ({
        database: t.database,
        table: t.table,
      })),
    );
    setTableOverrides(
      (c.target?.table_overrides || []).map((o: any) => ({
        source_db: o.source_db || "",
        source_table: o.source_table || "",
        target_db: o.target_db || "",
        target_table: o.target_table || "",
        custom_primary_keys: (o.custom_primary_keys || []).join(","),
        buckets: o.buckets || "",
        excluded_columns: (o.excluded_columns || []).join(","),
        where_filter: o.where_filter || "",
        field_mappings: Array.isArray(o.field_mappings) ? o.field_mappings : [],
      })),
    );
    setGlobalFieldMappings(
      Array.isArray(c.target?.field_mappings) ? c.target.field_mappings : [],
    );
    setOverrideMapperIdx(null);

    const parsedAdv: AdvParamRow[] = [];
    for (const [scope, map] of [
      ["source", c.source?.advanced_params || {}],
      ["target", c.target?.advanced_params || {}],
      ["runtime", c.runtime?.advanced_params || {}],
    ] as const) {
      for (const [k, v] of Object.entries(map)) {
        parsedAdv.push({ scope, key: k, value: String(v) });
      }
    }
    setAdvParams(parsedAdv);

    form.setFieldsValue({
      name: task.name,
      description: task.description,
      task_type: task.task_type || c.task_type || "whole_db",
      source_ds_id: task.source_ds_id,
      extra_data_source_ids: c.source?.extra_data_source_ids || [],
      target_ds_id: task.target_ds_id,
      resource_group_id: task.resource_group_id,
      scope_mode: c.source?.scope_mode || "selected_databases",
      source_db: rule.database || "",
      table_regex: rule.table_regex || ".*",
      exclude_table_regex: rule.exclude_table_regex || "",
      filtered_ops: c.source?.filtered_ops || [],
      read_mode: c.source?.read_mode || "full_and_incremental",
      startup_mode: c.source?.startup_position?.mode || "initial",
      startup_timestamp_ms: c.source?.startup_position?.timestamp_ms,
      startup_binlog_file: c.source?.startup_position?.binlog_file,
      startup_binlog_pos: c.source?.startup_position?.binlog_pos,
      startup_gtid_set: c.source?.startup_position?.gtid_set,
      consistency: c.source?.consistency || "at_least_once",
      timezone: c.source?.timezone || "Asia/Shanghai",
      sync_ghost_temp_tables: Boolean(c.source?.sync_ghost_temp_tables),
      write_mode: c.target?.write_mode || "upsert",
      db_match_strategy: c.target?.db_match_strategy || "same_as_source",
      custom_db_name: c.target?.custom_db_name || "",
      table_match_strategy: c.target?.table_match_strategy || "same_as_source",
      custom_table_template: c.target?.custom_table_template || "",
      case_strategy: c.target?.case_strategy || "keep_source",
      sys_meta_enabled: Boolean(sm.enabled),
      sys_meta_processing_time: sm.include_processing_time ?? true,
      sys_meta_processing_time_col: sm.processing_time_column || "_rustcdc_ingest_time",
      sys_meta_op_type: Boolean(sm.include_op_type),
      sys_meta_event_time: Boolean(sm.include_event_time),
      sys_meta_source_db: Boolean(sm.include_source_db),
      sys_meta_source_table: Boolean(sm.include_source_table),
      sys_meta_source_ds_id: Boolean(sm.include_source_ds_id),
      ddl_create_table: dp.create_table || "auto_apply",
      ddl_drop_table: dp.drop_table || "ignore",
      ddl_rename_table: dp.rename_table || "ignore",
      ddl_truncate_table: dp.truncate_table || "ignore",
      ddl_add_column: dp.add_column || "auto_apply",
      ddl_drop_column: dp.drop_column || "ignore",
      ddl_rename_column: dp.rename_column || "auto_apply",
      ddl_modify_column_type: dp.modify_column_type || "auto_apply",
      ddl_sync_default_value: dp.sync_default_value || "auto_apply",
      ddl_error_policy: dp.error_policy || "ignore_if_compatible",
      reconcile_enabled: Boolean(rec.enabled),
      reconcile_mode: rec.mode || "row_count",
      reconcile_schedule_cron: rec.schedule_cron || "",
      reconcile_lag_tolerance_secs: rec.lag_tolerance_secs ?? 120,
      reconcile_max_concurrency: rec.max_concurrency ?? 2,
      alert_rule_ids: Array.isArray(task.alert_rule_ids) ? task.alert_rule_ids : [],
      write_error_policy: c.runtime?.write_error_policy || "restart",
      checkpoint_interval_secs: c.runtime?.checkpoint_interval_secs ?? 10,
      max_restart_attempts: c.runtime?.max_restart_attempts ?? -1,
      lag_alert_threshold_secs: c.runtime?.lag_alert_threshold_secs ?? 600,
      snapshot_parallelism: c.runtime?.snapshot_resource?.parallelism ?? 2,
      incremental_parallelism: c.runtime?.incremental_resource?.parallelism ?? 2,
    });
    setWizardOpen(true);
  };

  const saveWizard = async (andSubmit: boolean) => {
    if (!currentProjectId) return;
    const vals = await form.validateFields();
    const srcDs = dataSources.find((d) => d.id === vals.source_ds_id);

    const sourceAdv: Record<string, string> = {};
    const runtimeAdv: Record<string, string> = {};
    for (const row of advParams) {
      if (!row.key.trim()) continue;
      if (row.scope === "source") sourceAdv[row.key.trim()] = row.value;
      if (row.scope === "runtime") runtimeAdv[row.key.trim()] = row.value;
    }

    const scopeMode =
      vals.scope_mode || (selectedTables.length > 0 ? "selected_tables" : "selected_databases");

    const config = {
      task_type: vals.task_type || "whole_db",
      source: {
        engine_type: srcDs?.engine_type || "mysql",
        data_source_id: vals.source_ds_id,
        extra_data_source_ids: vals.task_type === "sharding" ? vals.extra_data_source_ids || [] : [],
        scope_mode: scopeMode,
        database_rules:
          scopeMode === "selected_databases" && vals.source_db
            ? [
                {
                  database: vals.source_db,
                  table_regex: vals.table_regex || ".*",
                  exclude_table_regex: vals.exclude_table_regex || null,
                },
              ]
            : [],
        selected_tables:
          scopeMode === "selected_tables"
            ? selectedTables.map((t) => ({ database: t.database, table: t.table }))
            : [],
        read_mode: vals.read_mode,
        startup_position: {
          mode: vals.startup_mode,
          timestamp_ms: vals.startup_mode === "timestamp" ? vals.startup_timestamp_ms || null : null,
          binlog_file:
            vals.startup_mode === "specific_offset" ? vals.startup_binlog_file || null : null,
          binlog_pos:
            vals.startup_mode === "specific_offset" ? vals.startup_binlog_pos || null : null,
          gtid_set: vals.startup_mode === "gtid" ? vals.startup_gtid_set || null : null,
        },
        consistency: vals.consistency,
        filtered_ops: vals.filtered_ops || [],
        timezone: vals.timezone || "Asia/Shanghai",
        sync_ghost_temp_tables: Boolean(vals.sync_ghost_temp_tables),
        advanced_params: sourceAdv,
      },
      target: buildTargetConfigForApi(vals),
      reconcile: {
        enabled: Boolean(vals.reconcile_enabled),
        mode: vals.reconcile_mode || "row_count",
        schedule_cron: vals.reconcile_schedule_cron?.trim() || null,
        lag_tolerance_secs: vals.reconcile_lag_tolerance_secs ?? 120,
        max_concurrency: vals.reconcile_max_concurrency ?? 2,
        table_overrides: [],
      },
      runtime: {
        resource_alloc_mode: "by_phase",
        snapshot_resource: {
          manager_spec: 1.0,
          worker_spec: 1.5,
          parallelism: vals.snapshot_parallelism ?? 2,
        },
        incremental_resource: {
          manager_spec: 1.0,
          worker_spec: 1.5,
          parallelism: vals.incremental_parallelism ?? 2,
        },
        checkpoint_interval_secs: vals.checkpoint_interval_secs ?? 10,
        write_error_policy: vals.write_error_policy || "restart",
        max_restart_attempts: vals.max_restart_attempts ?? -1,
        lag_alert_threshold_secs: vals.lag_alert_threshold_secs ?? 600,
        ddl_policy: {
          create_table: vals.ddl_create_table || "auto_apply",
          drop_table: vals.ddl_drop_table || "ignore",
          rename_table: vals.ddl_rename_table || "ignore",
          truncate_table: vals.ddl_truncate_table || "ignore",
          add_column: vals.ddl_add_column || "auto_apply",
          drop_column: vals.ddl_drop_column || "ignore",
          rename_column: vals.ddl_rename_column || "auto_apply",
          modify_column_type: vals.ddl_modify_column_type || "auto_apply",
          sync_default_value: vals.ddl_sync_default_value || "auto_apply",
          error_policy: vals.ddl_error_policy || "ignore_if_compatible",
        },
        advanced_params: runtimeAdv,
      },
    };

    const payload = {
      name: vals.name,
      description: vals.description,
      sync_mode: "realtime",
      task_type: vals.task_type || "whole_db",
      source_ds_id: vals.source_ds_id,
      target_ds_id: vals.target_ds_id,
      resource_group_id: vals.resource_group_id,
      alert_rule_ids: vals.alert_rule_ids || [],
      config,
    };

    setSaving(true);
    try {
      let taskId = editingTask?.id;
      if (editingTask) {
        await api.put(`/api/v1/projects/${currentProjectId}/tasks/${editingTask.id}`, payload);
      } else {
        const created = await api.post(`/api/v1/projects/${currentProjectId}/tasks`, payload);
        taskId = created.id;
      }
      if (andSubmit && taskId) {
        await api.post(`/api/v1/projects/${currentProjectId}/tasks/${taskId}/submit`, {
          commit_message: "向导配置提交上线",
        });
      }
      message.success(andSubmit ? "任务已保存并提交发布" : "任务草稿已保存");
      setWizardOpen(false);
      loadAll();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
    }
  };

  const taskAction = async (task: any, action: string, label: string, body?: any) => {
    if (!currentProjectId) return;
    try {
      await api.post(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/${action}`, body || {});
      message.success(`${label}操作成功`);
      loadAll();
      if (opsTask && opsTask.id === task.id) loadOpsData(task);
    } catch (e: any) {
      message.error(e.message || `${label}失败`);
    }
  };

  const handleExportTask = async (task: any) => {
    if (!currentProjectId) return;
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/export`);
      setExportName(task.name || `task-${task.id}`);
      setExportJson(JSON.stringify(res, null, 2));
    } catch (e: any) {
      message.error(e.message || "导出失败");
    }
  };

  const handleImportSubmit = async () => {
    if (!currentProjectId) return;
    const vals = await importForm.validateFields();
    let parsed: any;
    try {
      parsed = JSON.parse(vals.json_text);
    } catch {
      message.error("导入内容必须是合法 JSON");
      return;
    }
    setImporting(true);
    try {
      await api.post(`/api/v1/projects/${currentProjectId}/tasks/import`, {
        name: vals.name || parsed.name || "imported_realtime_task",
        description: parsed.description || "JSON 导入",
        sync_mode: "realtime",
        task_type: parsed.task_type || "whole_db",
        source_ds_id: vals.source_ds_id,
        target_ds_id: vals.target_ds_id,
        resource_group_id: resourceGroups[0]?.id,
        config: parsed.config || parsed,
      });
      message.success("任务已成功导入");
      setImportOpen(false);
      importForm.resetFields();
      loadAll();
    } catch (e: any) {
      message.error(e.message || "导入失败");
    } finally {
      setImporting(false);
    }
  };

  const openVersionDiff = async (fromVer: number, toVer: number) => {
    if (!currentProjectId || !opsTask) return;
    setDiffFrom(fromVer);
    setDiffTo(toVer);
    setDiffOpen(true);
    setDiffLoading(true);
    setDiffData(null);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/tasks/${opsTask.id}/versions/diff?from=${fromVer}&to=${toVer}`,
      );
      setDiffData(res);
    } catch (e: any) {
      message.error(e.message || "加载版本差异失败");
    } finally {
      setDiffLoading(false);
    }
  };

  const handleRepairDiff = async (detail: any) => {
    if (!currentProjectId || !opsTask) return;
    const hide = message.loading(
      `正在修复 ${detail.source_db}.${detail.source_table} 的 ${(detail.diff_keys || []).length} 条差异主键...`,
      0,
    );
    try {
      const res = await api.post(
        `/api/v1/projects/${currentProjectId}/tasks/${opsTask.id}/reconcile/repair`,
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

  const insertParamFromCatalog = (doc: any) => {
    const scope: "source" | "target" | "runtime" =
      doc.scope === "source" ? "source" : doc.scope === "runtime" ? "runtime" : "target";
    setAdvParams((prev) => {
      const idx = prev.findIndex((p) => p.scope === scope && p.key === doc.key);
      if (idx >= 0) return prev;
      return [...prev, { scope, key: doc.key, value: doc.default_value || "" }];
    });
    message.info(`已插入参数 ${doc.key} (${scope})`);
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 12 }}>
          <div>
            <Typography.Title level={4} style={{ margin: 0 }}>
              实时同步 (CDC) 中心
            </Typography.Title>
            <Typography.Text type="secondary">
              支持无锁全量快照、MySQL Binlog / PG pgoutput / MongoDB Change Streams / Kafka 增量流、映射预览一键建表与在线动态加表
            </Typography.Text>
          </div>
          <Space wrap>
            <Button icon={<ReloadOutlined />} onClick={loadAll}>
              刷新
            </Button>
            <Button icon={<UploadOutlined />} onClick={() => setImportOpen(true)}>
              导入 JSON
            </Button>
            <Button type="primary" icon={<PlusOutlined />} onClick={openCreateWizard}>
              新建实时任务
            </Button>
          </Space>
        </div>
      </Card>

      <Card>
        <Table
          rowKey="id"
          loading={loading}
          dataSource={tasks}
          columns={[
            {
              title: "任务名称",
              dataIndex: "name",
              render: (v: string, r: any) => (
                <Space direction="vertical" size={2}>
                  <Space size={6}>
                    <Typography.Text strong>{v}</Typography.Text>
                    {r.lock_username && (
                      <Tooltip title={`编辑锁过期时间: ${r.lock_expires_at || "-"}`}>
                        <Tag color="gold" icon={<LockOutlined />}>
                          {r.lock_username}
                        </Tag>
                      </Tooltip>
                    )}
                  </Space>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    {r.task_uid} · v{r.current_version}
                    {r.published_version ? ` (已发布 v${r.published_version})` : " (未发布)"}
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: "同步链路",
              render: (_: any, r: any) => (
                <Tag color="geekblue">
                  {r.source_engine?.toUpperCase()} → {r.target_engine?.toUpperCase()}
                </Tag>
              ),
            },
            {
              title: "状态",
              dataIndex: "status",
              render: (s: string) => {
                const info = STATUS_MAP[s] || { color: "default", text: s };
                return <Tag color={info.color}>{info.text}</Tag>;
              },
            },
            {
              title: "吞吐 / 延迟",
              render: (_: any, r: any) => {
                const lr = r.latest_run;
                if (!lr) return <Typography.Text type="secondary">-</Typography.Text>;
                const rps = Math.round(lr.telemetry?.rows_per_sec || 0);
                const lagSec = Math.round((lr.business_lag_ms || 0) / 1000);
                return (
                  <Space direction="vertical" size={0}>
                    <span>
                      {rps} 行/秒 · 已写 {lr.rows_written} 行
                    </span>
                    <Typography.Text type={lagSec > 60 ? "warning" : "secondary"} style={{ fontSize: 12 }}>
                      业务延迟 {lagSec}s · RSS {(lr.rss_mb || 0).toFixed(1)} MB
                    </Typography.Text>
                  </Space>
                );
              },
            },
            {
              title: "操作",
              width: 460,
              render: (_: any, r: any) => {
                const active = ["starting", "running", "running_snapshot", "running_incremental"].includes(
                  r.status,
                );
                const isLockedByMe = r.lock_user_id && user && r.lock_user_id === user.id;
                return (
                  <Space size={4} wrap>
                    {!r.is_submitted && (
                      <Button
                        size="small"
                        type="primary"
                        ghost
                        icon={<CheckOutlined />}
                        onClick={() => taskAction(r, "submit", "提交发布")}
                      >
                        发布
                      </Button>
                    )}
                    {!active ? (
                      <Button
                        size="small"
                        type="primary"
                        icon={<PlayCircleOutlined />}
                        onClick={() =>
                          taskAction(r, r.status === "paused" ? "resume" : "start", "启动")
                        }
                      >
                        {r.status === "paused" ? "恢复" : "启动"}
                      </Button>
                    ) : (
                      <>
                        <Button
                          size="small"
                          icon={<PauseCircleOutlined />}
                          onClick={() => taskAction(r, "pause", "暂停")}
                        >
                          暂停
                        </Button>
                        <Button
                          size="small"
                          danger
                          icon={<StopOutlined />}
                          onClick={() => taskAction(r, "stop", "停止")}
                        >
                          停止
                        </Button>
                      </>
                    )}
                    <Button
                      size="small"
                      icon={<ControlOutlined />}
                      onClick={() => {
                        setOpsTask(r);
                        setLiveTail(false);
                        setOpsOpen(true);
                        loadOpsData(r);
                      }}
                    >
                      运维台
                    </Button>
                    <Tooltip title="编辑配置">
                      <Button
                        size="small"
                        icon={<EditOutlined />}
                        onClick={() => openEditWizard(r)}
                        disabled={active}
                      />
                    </Tooltip>
                    <Tooltip title={r.lock_username ? "释放编辑锁" : "申请编辑锁"}>
                      <Button
                        size="small"
                        icon={r.lock_username ? <UnlockOutlined /> : <LockOutlined />}
                        onClick={() =>
                          taskAction(
                            r,
                            r.lock_username ? "unlock" : "lock",
                            r.lock_username ? "解锁" : "加锁",
                          )
                        }
                        disabled={Boolean(r.lock_username && !isLockedByMe && !user?.is_super_admin)}
                      />
                    </Tooltip>
                    <Tooltip title="导出 JSON">
                      <Button
                        size="small"
                        icon={<DownloadOutlined />}
                        onClick={() => handleExportTask(r)}
                      />
                    </Tooltip>
                    <Tooltip title="复制任务">
                      <Button
                        size="small"
                        icon={<CopyOutlined />}
                        onClick={() => taskAction(r, "copy", "复制")}
                      />
                    </Tooltip>
                    <Popconfirm
                      title="确认删除该实时任务？"
                      onConfirm={async () => {
                        try {
                          await api.delete(`/api/v1/projects/${currentProjectId}/tasks/${r.id}`);
                          message.success("已删除");
                          loadAll();
                        } catch (e: any) {
                          message.error(e.message || "删除失败");
                        }
                      }}
                    >
                      <Button size="small" danger icon={<DeleteOutlined />} disabled={active} />
                    </Popconfirm>
                  </Space>
                );
              },
            },
          ]}
        />
      </Card>

      {/* 6-Step Realtime Wizard Modal */}
      <Modal
        title={editingTask ? `编辑实时同步任务 - ${editingTask.name}` : "新建实时同步 (CDC) 向导"}
        open={wizardOpen}
        width={940}
        onCancel={() => setWizardOpen(false)}
        footer={
          <Space>
            {step > 0 && <Button onClick={() => setStep(step - 1)}>上一步</Button>}
            {step < 5 ? (
              <Button type="primary" onClick={() => setStep(step + 1)}>
                下一步
              </Button>
            ) : (
              <>
                <Button loading={saving} onClick={() => saveWizard(false)}>
                  保存草稿
                </Button>
                <Button type="primary" loading={saving} onClick={() => saveWizard(true)}>
                  保存并提交发布
                </Button>
              </>
            )}
          </Space>
        }
      >
        <Steps
          current={step}
          size="small"
          onChange={setStep}
          style={{ marginBottom: 20 }}
          items={[
            { title: "基础与链路" },
            { title: "源端选表与位点" },
            { title: "映射与建表" },
            { title: "DDL 策略" },
            { title: "对账与告警" },
            { title: "运行时与高参" },
          ]}
        />

        <Form form={form} layout="vertical">
          {/* Step 0: Basic & Topology */}
          <div style={{ display: step === 0 ? "block" : "none" }}>
            <Row gutter={12}>
              <Col span={14}>
                <Form.Item name="name" label="任务名称" rules={[{ required: true }]}>
                  <Input placeholder="例如：orders-mysql-to-doris-realtime" />
                </Form.Item>
              </Col>
              <Col span={10}>
                <Form.Item name="task_type" label="同步拓扑">
                  <Select
                    options={[
                      { value: "whole_db", label: "整库同步 (Whole DB)" },
                      { value: "single_table", label: "单表同步 (Single Table)" },
                      { value: "sharding", label: "多库分库分表合流 (Sharding)" },
                    ]}
                  />
                </Form.Item>
              </Col>
            </Row>
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="source_ds_id" label="主源数据源" rules={[{ required: true }]}>
                  <Select
                    showSearch
                    optionFilterProp="label"
                    options={dataSources.map((d) => ({
                      value: d.id,
                      label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                    }))}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="target_ds_id" label="目标数据源" rules={[{ required: true }]}>
                  <Select
                    showSearch
                    optionFilterProp="label"
                    options={dataSources.map((d) => ({
                      value: d.id,
                      label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                    }))}
                  />
                </Form.Item>
              </Col>
            </Row>
            {watchTaskType === "sharding" && (
              <Form.Item
                name="extra_data_source_ids"
                label="附加分片源数据源（多实例合流至同一目标表）"
              >
                <Select
                  mode="multiple"
                  showSearch
                  optionFilterProp="label"
                  placeholder="选择其余分片数据源"
                  options={dataSources
                    .filter((d) => d.id !== watchSourceDsId)
                    .map((d) => ({
                      value: d.id,
                      label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                    }))}
                />
              </Form.Item>
            )}
            <Row gutter={12}>
              <Col span={12}>
                <Form.Item name="resource_group_id" label="执行资源组">
                  <Select
                    options={resourceGroups.map((rg) => ({
                      value: rg.id,
                      label: `${rg.name} (${rg.online_node_count}/${rg.node_count} 在线)`,
                    }))}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="description" label="任务备注">
                  <Input placeholder="同步业务域与负责人说明" />
                </Form.Item>
              </Col>
            </Row>
          </div>

          {/* Step 1: Source Scope & Position */}
          <div style={{ display: step === 1 ? "block" : "none" }}>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="scope_mode" label="源表匹配方式">
                  <Select
                    options={[
                      { value: "selected_databases", label: "按库 + 正则匹配" },
                      { value: "selected_tables", label: "显式勾选源表" },
                      { value: "all_databases", label: "全实例整库匹配" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="read_mode" label="读取模式">
                  <Select
                    options={[
                      { value: "full_and_incremental", label: "全量快照 + 实时增量" },
                      { value: "incremental_only", label: "仅实时增量" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="consistency" label="一致性语义">
                  <Select
                    options={[
                      { value: "at_least_once", label: "At-Least-Once (高性能)" },
                      { value: "exactly_once", label: "Exactly-Once (Doris 2PC)" },
                    ]}
                  />
                </Form.Item>
              </Col>
            </Row>

            {watchScopeMode !== "all_databases" && (
              <Card
                size="small"
                title="交互式源端元数据选择器"
                extra={
                  <Button
                    size="small"
                    loading={catalogLoading}
                    icon={<ReloadOutlined />}
                    onClick={loadSourceNamespaces}
                  >
                    加载源端库列表
                  </Button>
                }
                style={{ marginBottom: 14 }}
              >
                <Row gutter={12}>
                  <Col span={8}>
                    <Select
                      showSearch
                      style={{ width: "100%" }}
                      placeholder="1. 选择数据库 / Schema"
                      value={pickerNs || undefined}
                      onChange={(ns) => {
                        form.setFieldValue("source_db", ns);
                        loadSourceTables(ns);
                      }}
                      options={srcNamespaces.map((n) => ({ value: n, label: n }))}
                    />
                  </Col>
                  <Col span={16}>
                    <Select
                      mode="multiple"
                      showSearch
                      style={{ width: "100%" }}
                      placeholder="2. 勾选具体表加入同步清单（用于显式选表或映射预览）"
                      value={selectedTables
                        .filter((t) => t.database === pickerNs)
                        .map((t) => t.table)}
                      onChange={(vals: string[]) => {
                        const others = selectedTables.filter((t) => t.database !== pickerNs);
                        setSelectedTables([
                          ...others,
                          ...vals.map((tbl) => ({ database: pickerNs, table: tbl })),
                        ]);
                      }}
                      options={srcTables.map((t) => ({ value: t, label: t }))}
                    />
                  </Col>
                </Row>
                {selectedTables.length > 0 && (
                  <div style={{ marginTop: 8 }}>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      已选源表 ({selectedTables.length})：
                    </Typography.Text>
                    <Space wrap size={4} style={{ marginTop: 4 }}>
                      {selectedTables.map((t) => (
                        <Tag
                          key={`${t.database}.${t.table}`}
                          closable
                          onClose={() =>
                            setSelectedTables((prev) =>
                              prev.filter(
                                (x) => !(x.database === t.database && x.table === t.table),
                              ),
                            )
                          }
                        >
                          {t.database}.{t.table}
                        </Tag>
                      ))}
                    </Space>
                  </div>
                )}
              </Card>
            )}

            {watchScopeMode === "selected_databases" && (
              <Row gutter={12}>
                <Col span={8}>
                  <Form.Item name="source_db" label="源库 / Schema">
                    <Input placeholder="例如：orders" />
                  </Form.Item>
                </Col>
                <Col span={8}>
                  <Form.Item name="table_regex" label="表名包含正则">
                    <Input placeholder=".*" />
                  </Form.Item>
                </Col>
                <Col span={8}>
                  <Form.Item name="exclude_table_regex" label="表名排除正则">
                    <Input placeholder="例如：.*_bak$" />
                  </Form.Item>
                </Col>
              </Row>
            )}

            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="startup_mode" label="增量启动位点">
                  <Select
                    options={[
                      { value: "initial", label: "初始位点" },
                      { value: "latest_offset", label: "最新位点" },
                      { value: "timestamp", label: "指定时间戳 (ms)" },
                      { value: "specific_offset", label: "指定 Binlog File+Pos" },
                      { value: "gtid", label: "指定 GTID 集合" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="timezone" label="源库时区">
                  <Input placeholder="Asia/Shanghai" />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item
                  name="sync_ghost_temp_tables"
                  label="同步 gh-ost 影子表"
                  valuePropName="checked"
                >
                  <Switch />
                </Form.Item>
              </Col>
            </Row>

            {watchStartupMode === "timestamp" && (
              <Form.Item name="startup_timestamp_ms" label="启动毫秒时间戳 (epoch ms)">
                <InputNumber style={{ width: "100%" }} placeholder="例如：1735689600000" />
              </Form.Item>
            )}
            {watchStartupMode === "specific_offset" && (
              <Row gutter={12}>
                <Col span={14}>
                  <Form.Item name="startup_binlog_file" label="Binlog 文件名">
                    <Input placeholder="mysql-bin.000012" />
                  </Form.Item>
                </Col>
                <Col span={10}>
                  <Form.Item name="startup_binlog_pos" label="Binlog Position">
                    <InputNumber style={{ width: "100%" }} min={4} />
                  </Form.Item>
                </Col>
              </Row>
            )}
            {watchStartupMode === "gtid" && (
              <Form.Item name="startup_gtid_set" label="GTID 集合">
                <Input placeholder="uuid:1-100" />
              </Form.Item>
            )}

            <Form.Item name="filtered_ops" label="DML 过滤（勾选表示丢弃该类型变更，留空同步全部）">
              <Checkbox.Group
                options={[
                  { label: "过滤 INSERT", value: "insert" },
                  { label: "过滤 UPDATE", value: "update" },
                  { label: "过滤 DELETE（目标保留历史删数）", value: "delete" },
                ]}
              />
            </Form.Item>
          </div>

          {/* Step 2: Target Mapping, System Metadata, Overrides & Batch Create */}
          <div style={{ display: step === 2 ? "block" : "none" }}>
            <Row gutter={12}>
              <Col span={6}>
                <Form.Item name="write_mode" label="目标写入模式">
                  <Select
                    options={[
                      { value: "upsert", label: "Upsert" },
                      { value: "append", label: "Append" },
                      { value: "replace", label: "Replace" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="case_strategy" label="标识符大小写策略">
                  <Select
                    options={[
                      { value: "keep_source", label: "保持源端原样" },
                      { value: "lower", label: "全部转小写" },
                      { value: "upper", label: "全部转大写" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="db_match_strategy" label="目标库名映射">
                  <Select
                    options={[
                      { value: "same_as_source", label: "与源库同名" },
                      { value: "custom", label: "指定目标库名" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={6}>
                <Form.Item name="custom_db_name" label="自定义目标库名">
                  <Input placeholder="如 ods_orders" />
                </Form.Item>
              </Col>
            </Row>

            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="table_match_strategy" label="目标表名映射">
                  <Select
                    options={[
                      { value: "same_as_source", label: "与源表同名" },
                      { value: "custom", label: "命名模板" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={16}>
                <Form.Item name="custom_table_template" label="目标表名模板">
                  <Input placeholder="例如：ods_${source_db}_${source_table}" />
                </Form.Item>
              </Col>
            </Row>

            <Card
              size="small"
              title="6 项系统元数据列注入 (System Metadata)"
              extra={
                <Form.Item name="sys_meta_enabled" valuePropName="checked" style={{ marginBottom: 0 }}>
                  <Switch checkedChildren="已启用" unCheckedChildren="关闭" />
                </Form.Item>
              }
              style={{ marginBottom: 14 }}
            >
              {watchSysMetaEnabled && (
                <Row gutter={[12, 4]}>
                  <Col span={8}>
                    <Form.Item name="sys_meta_processing_time" valuePropName="checked" style={{ marginBottom: 4 }}>
                      <Checkbox>入库处理时间列</Checkbox>
                    </Form.Item>
                  </Col>
                  <Col span={16}>
                    <Form.Item name="sys_meta_processing_time_col" style={{ marginBottom: 4 }}>
                      <Input size="small" addonBefore="列名" placeholder="_rustcdc_ingest_time" />
                    </Form.Item>
                  </Col>
                  <Col span={8}>
                    <Form.Item name="sys_meta_op_type" valuePropName="checked" style={{ marginBottom: 0 }}>
                      <Checkbox>操作类型 (_rustcdc_op)</Checkbox>
                    </Form.Item>
                  </Col>
                  <Col span={8}>
                    <Form.Item name="sys_meta_event_time" valuePropName="checked" style={{ marginBottom: 0 }}>
                      <Checkbox>源端事件时间</Checkbox>
                    </Form.Item>
                  </Col>
                  <Col span={8}>
                    <Form.Item name="sys_meta_source_db" valuePropName="checked" style={{ marginBottom: 0 }}>
                      <Checkbox>源库名 (_source_db)</Checkbox>
                    </Form.Item>
                  </Col>
                  <Col span={8}>
                    <Form.Item name="sys_meta_source_table" valuePropName="checked" style={{ marginBottom: 0 }}>
                      <Checkbox>源表名 (_source_table)</Checkbox>
                    </Form.Item>
                  </Col>
                  <Col span={8}>
                    <Form.Item name="sys_meta_source_ds_id" valuePropName="checked" style={{ marginBottom: 0 }}>
                      <Checkbox>源数据源 ID（合流溯源）</Checkbox>
                    </Form.Item>
                  </Col>
                </Row>
              )}
            </Card>

            <Card
              size="small"
              title={`单表定制覆写与按表字段映射 (${tableOverrides.length})`}
              extra={
                <Space size={6}>
                  {selectedTables.length > 0 && (
                    <Button
                      size="small"
                      onClick={() => {
                        setTableOverrides((prev) => {
                          const existing = new Set(
                            prev.map((o) => `${o.source_db}.${o.source_table}`.toLowerCase()),
                          );
                          const additions: TableOverrideRow[] = selectedTables
                            .filter(
                              (t) =>
                                !existing.has(`${t.database}.${t.table}`.toLowerCase()),
                            )
                            .map((t) => ({
                              source_db: t.database,
                              source_table: t.table,
                              target_db: "",
                              target_table: "",
                              custom_primary_keys: "",
                              buckets: "",
                              excluded_columns: "",
                              where_filter: "",
                              field_mappings: [],
                            }));
                          return [...prev, ...additions];
                        });
                      }}
                    >
                      导入已选表 ({selectedTables.length})
                    </Button>
                  )}
                  <Button
                    size="small"
                    icon={<PlusOutlined />}
                    onClick={() =>
                      setTableOverrides((prev) => [
                        ...prev,
                        {
                          source_db: pickerNs || form.getFieldValue("source_db") || "",
                          source_table: "",
                          target_db: "",
                          target_table: "",
                          custom_primary_keys: "",
                          buckets: "",
                          excluded_columns: "",
                          where_filter: "",
                          field_mappings: [],
                        },
                      ])
                    }
                  >
                    添加单表覆写
                  </Button>
                </Space>
              }
              style={{ marginBottom: 14 }}
            >
              {tableOverrides.length > 0 && (
                <Table
                  rowKey={(_, i) => String(i)}
                  size="small"
                  pagination={false}
                  scroll={{ x: 820 }}
                  dataSource={tableOverrides}
                  columns={[
                    {
                      title: "源库",
                      width: 110,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          value={r.source_db}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], source_db: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "源表",
                      width: 120,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          value={r.source_table}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], source_table: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "自定义主键(逗号)",
                      width: 130,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          placeholder="id,tenant_id"
                          value={r.custom_primary_keys}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], custom_primary_keys: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "Doris分桶",
                      width: 85,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          placeholder="10/auto"
                          value={r.buckets}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], buckets: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "排除列(逗号)",
                      width: 130,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          placeholder="secret_col"
                          value={r.excluded_columns}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], excluded_columns: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "行过滤 WHERE",
                      width: 150,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Input
                          size="small"
                          placeholder="status = 1"
                          value={r.where_filter}
                          onChange={(e) => {
                            const n = [...tableOverrides];
                            n[i] = { ...n[i], where_filter: e.target.value };
                            setTableOverrides(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "字段映射",
                      width: 112,
                      render: (_: any, r: TableOverrideRow, i: number) => (
                        <Button
                          size="small"
                          type={r.field_mappings?.length ? "primary" : "default"}
                          ghost={Boolean(r.field_mappings?.length)}
                          icon={<SwapOutlined />}
                          onClick={() => setOverrideMapperIdx(i)}
                        >
                          {r.field_mappings?.length ? `已配 ${r.field_mappings.length} 列` : "配置映射"}
                        </Button>
                      ),
                    },
                    {
                      title: "",
                      width: 44,
                      render: (_: any, __: any, i: number) => (
                        <Button
                          size="small"
                          danger
                          icon={<DeleteOutlined />}
                          onClick={() =>
                            setTableOverrides(tableOverrides.filter((_, idx) => idx !== i))
                          }
                        />
                      ),
                    },
                  ]}
                />
              )}
            </Card>

            <Card
              size="small"
              title={`全局字段映射与清洗（共 ${globalFieldMappings.length} 列；多表场景优先使用上方单表映射）`}
              style={{ marginBottom: 14 }}
            >
              <FieldMapperEditor
                compact
                projectId={currentProjectId || undefined}
                sourceDsId={watchSourceDsId}
                sourceDb={selectedTables[0]?.database || pickerNs || form.getFieldValue("source_db") || "_default"}
                sourceTable={selectedTables[0]?.table || srcTables[0] || ""}
                sourceEngine={dataSources.find((d) => d.id === watchSourceDsId)?.engine_type}
                targetDsId={watchTargetDsId}
                targetDb={watchCustomDbName || selectedTables[0]?.database || pickerNs || "_default"}
                targetTable={selectedTables[0]?.table || srcTables[0] || ""}
                targetEngine={dataSources.find((d) => d.id === watchTargetDsId)?.engine_type}
                value={globalFieldMappings}
                onChange={setGlobalFieldMappings}
              />
            </Card>

            {/* Per-Table Field Mapping Drawer */}
            <Drawer
              title={
                overrideMapperIdx !== null && tableOverrides[overrideMapperIdx]
                  ? `按表字段映射 - ${tableOverrides[overrideMapperIdx].source_db || "_default"}.${tableOverrides[overrideMapperIdx].source_table || "(未填表名)"}`
                  : "按表字段映射"
              }
              open={overrideMapperIdx !== null}
              width={960}
              onClose={() => setOverrideMapperIdx(null)}
              extra={
                <Button type="primary" onClick={() => setOverrideMapperIdx(null)}>
                  完成
                </Button>
              }
            >
              {overrideMapperIdx !== null && tableOverrides[overrideMapperIdx] && (
                <FieldMapperEditor
                  projectId={currentProjectId || undefined}
                  sourceDsId={watchSourceDsId}
                  sourceDb={tableOverrides[overrideMapperIdx].source_db || "_default"}
                  sourceTable={tableOverrides[overrideMapperIdx].source_table}
                  sourceEngine={dataSources.find((d) => d.id === watchSourceDsId)?.engine_type}
                  targetDsId={watchTargetDsId}
                  targetDb={
                    tableOverrides[overrideMapperIdx].target_db ||
                    watchCustomDbName ||
                    tableOverrides[overrideMapperIdx].source_db ||
                    "_default"
                  }
                  targetTable={
                    tableOverrides[overrideMapperIdx].target_table ||
                    tableOverrides[overrideMapperIdx].source_table
                  }
                  targetEngine={dataSources.find((d) => d.id === watchTargetDsId)?.engine_type}
                  value={tableOverrides[overrideMapperIdx].field_mappings || []}
                  onChange={(nextRows) => {
                    setTableOverrides((prev) =>
                      prev.map((row, idx) =>
                        idx === overrideMapperIdx ? { ...row, field_mappings: nextRows } : row,
                      ),
                    );
                  }}
                  defaultWhereFilter={tableOverrides[overrideMapperIdx].where_filter || ""}
                />
              )}
            </Drawer>

            <Card
              size="small"
              title="表结构映射预览与目标一键批量建表"
              extra={
                <Space>
                  <Button
                    size="small"
                    icon={<EyeOutlined />}
                    loading={previewLoading}
                    onClick={handlePreviewMapping}
                  >
                    预览映射与 DDL
                  </Button>
                  <Button
                    size="small"
                    type="primary"
                    icon={<ThunderboltOutlined />}
                    loading={batchCreating}
                    onClick={handleBatchCreateTables}
                  >
                    一键批量建表
                  </Button>
                </Space>
              }
            >
              {previewItems.length > 0 ? (
                <Table
                  rowKey={(r) => `${r.source_db}.${r.source_table}`}
                  size="small"
                  pagination={{ pageSize: 5 }}
                  dataSource={previewItems}
                  columns={[
                    { title: "源表", render: (_: any, r: any) => `${r.source_db}.${r.source_table}` },
                    { title: "目标表", render: (_: any, r: any) => `${r.target_db}.${r.target_table}` },
                    { title: "目标模型", dataIndex: "target_model" },
                    { title: "列数", dataIndex: "column_count", width: 65 },
                    {
                      title: "目标表状态",
                      dataIndex: "target_exists",
                      render: (ex: boolean) => (
                        <Tag color={ex ? "green" : "orange"}>{ex ? "已存在" : "待创建"}</Tag>
                      ),
                    },
                    {
                      title: "DDL",
                      width: 80,
                      render: (_: any, r: any) => (
                        <Button size="small" onClick={() => setDdlModalText(r.ddl)}>
                          查看 DDL
                        </Button>
                      ),
                    },
                  ]}
                />
              ) : (
                <Typography.Text type="secondary">
                  点击右上角“预览映射与 DDL”可实时读取源端表结构，自动转换目标引擎建表 DDL 并支持一键批量建表。
                </Typography.Text>
              )}
            </Card>
          </div>

          {/* Step 3: Complete 9-Item DDL Policy */}
          <div style={{ display: step === 3 ? "block" : "none" }}>
            <Alert
              type="info"
              showIcon
              style={{ marginBottom: 16 }}
              message="完整 9 项 DDL 实时演进策略（支持针对破坏性 DDL 单独忽略或停机保护）"
            />
            <Row gutter={12}>
              {DDL_ITEMS.map((item) => (
                <Col span={8} key={item.key}>
                  <Form.Item name={`ddl_${item.key}`} label={item.label}>
                    <Select options={DDL_ACTION_OPTIONS} />
                  </Form.Item>
                </Col>
              ))}
            </Row>
            <Form.Item name="ddl_error_policy" label="DDL 执行异常兜底策略">
              <Select
                options={[
                  { value: "all_error", label: "全部报错停止（最严格）" },
                  { value: "ignore_if_consistent", label: "若目标表结构已与源端一致则忽略" },
                  { value: "ignore_if_compatible", label: "若属兼容变更（如幂等加列）则忽略（推荐）" },
                  { value: "ignore_all", label: "全部忽略继续同步" },
                ]}
              />
            </Form.Item>
          </div>

          {/* Step 4: Reconciliation & Alert Binding */}
          <div style={{ display: step === 4 ? "block" : "none" }}>
            <Card size="small" title="定时数据一致性对账配置" style={{ marginBottom: 16 }}>
              <Row gutter={12}>
                <Col span={6}>
                  <Form.Item name="reconcile_enabled" label="启用自动定时对账" valuePropName="checked">
                    <Switch />
                  </Form.Item>
                </Col>
                <Col span={6}>
                  <Form.Item name="reconcile_mode" label="对账模式">
                    <Select
                      options={[
                        { value: "row_count", label: "行数比对 (RowCount)" },
                        { value: "checksum", label: "聚合校验和 (Checksum)" },
                        { value: "sample_row_diff", label: "抽样主键差异 (Diff Keys)" },
                      ]}
                    />
                  </Form.Item>
                </Col>
                <Col span={12}>
                  <Form.Item
                    name="reconcile_schedule_cron"
                    label="定时 Cron（5/6段，如每天凌晨3点: 0 3 * * *）"
                  >
                    <Input placeholder="留空仅手动触发" />
                  </Form.Item>
                </Col>
              </Row>
              <Row gutter={12}>
                <Col span={12}>
                  <Form.Item name="reconcile_lag_tolerance_secs" label="允许实时延迟容忍窗口 (秒)">
                    <InputNumber min={0} max={3600} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
                <Col span={12}>
                  <Form.Item name="reconcile_max_concurrency" label="对账表级并发数">
                    <InputNumber min={1} max={16} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
              </Row>
            </Card>

            <Card size="small" title="绑定独立告警规则">
              <Form.Item
                name="alert_rule_ids"
                label="关联告警规则（留空默认适用当前项目启用的实时规则）"
              >
                <Select
                  mode="multiple"
                  placeholder="选择项目告警规则"
                  options={alertRules.map((r) => ({
                    value: r.id,
                    label: `${r.name} [${r.scope}]`,
                  }))}
                />
              </Form.Item>
            </Card>
          </div>

          {/* Step 5: Runtime & Advanced Param Catalog */}
          <div style={{ display: step === 5 ? "block" : "none" }}>
            <Row gutter={12}>
              <Col span={8}>
                <Form.Item name="write_error_policy" label="写入异常处理策略">
                  <Select
                    options={[
                      { value: "restart", label: "异常自动重启" },
                      { value: "partial_stop", label: "单表隔离暂停（不阻断他表）" },
                      { value: "ignore", label: "跳过并写入脏数据表" },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="checkpoint_interval_secs" label="Checkpoint 周期 (秒)">
                  <InputNumber min={5} max={600} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="lag_alert_threshold_secs" label="业务延迟告警阈值 (秒)">
                  <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="max_restart_attempts" label="最大自动重启次数 (-1 无限)">
                  <InputNumber min={-1} max={100} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="snapshot_parallelism" label="全量快照并发数">
                  <InputNumber min={1} max={32} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
              <Col span={8}>
                <Form.Item name="incremental_parallelism" label="增量写入并发数">
                  <InputNumber min={1} max={32} style={{ width: "100%" }} />
                </Form.Item>
              </Col>
            </Row>

            <Divider orientation="left">高级引擎参数 (Advanced Params)</Divider>
            <Row gutter={12}>
              <Col span={13}>
                <Space style={{ marginBottom: 8 }}>
                  <Button
                    size="small"
                    icon={<PlusOutlined />}
                    onClick={() =>
                      setAdvParams((prev) => [...prev, { scope: "target", key: "", value: "" }])
                    }
                  >
                    新增自定义参数
                  </Button>
                </Space>
                <Table
                  rowKey={(_, i) => String(i)}
                  size="small"
                  pagination={false}
                  dataSource={advParams}
                  locale={{ emptyText: "可从右侧参数目录一键插入或手动添加" }}
                  columns={[
                    {
                      title: "作用域",
                      width: 95,
                      render: (_: any, r: AdvParamRow, i: number) => (
                        <Select
                          size="small"
                          style={{ width: 85 }}
                          value={r.scope}
                          options={[
                            { value: "source", label: "source" },
                            { value: "target", label: "target" },
                            { value: "runtime", label: "runtime" },
                          ]}
                          onChange={(val) => {
                            const n = [...advParams];
                            n[i] = { ...n[i], scope: val };
                            setAdvParams(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "Key",
                      render: (_: any, r: AdvParamRow, i: number) => (
                        <Input
                          size="small"
                          value={r.key}
                          onChange={(e) => {
                            const n = [...advParams];
                            n[i] = { ...n[i], key: e.target.value };
                            setAdvParams(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "Value",
                      width: 110,
                      render: (_: any, r: AdvParamRow, i: number) => (
                        <Input
                          size="small"
                          value={r.value}
                          onChange={(e) => {
                            const n = [...advParams];
                            n[i] = { ...n[i], value: e.target.value };
                            setAdvParams(n);
                          }}
                        />
                      ),
                    },
                    {
                      title: "",
                      width: 38,
                      render: (_: any, __: any, i: number) => (
                        <Button
                          size="small"
                          danger
                          icon={<DeleteOutlined />}
                          onClick={() => setAdvParams(advParams.filter((_, idx) => idx !== i))}
                        />
                      ),
                    },
                  ]}
                />
              </Col>
              <Col span={11}>
                <Card
                  size="small"
                  title="官方高级参数快捷目录"
                  styles={{ body: { maxHeight: 240, overflowY: "auto", padding: 8 } }}
                >
                  <Space direction="vertical" size={6} style={{ width: "100%" }}>
                    {paramCatalog.map((doc) => (
                      <div
                        key={doc.key}
                        style={{
                          display: "flex",
                          justifyContent: "space-between",
                          alignItems: "center",
                          borderBottom: "1px solid #f0f0f0",
                          paddingBottom: 6,
                          gap: 8,
                        }}
                      >
                        <div style={{ minWidth: 0 }}>
                          <div>
                            <Tag style={{ marginRight: 4 }}>{doc.scope}</Tag>
                            <Typography.Text code style={{ fontSize: 11 }}>
                              {doc.key}
                            </Typography.Text>
                          </div>
                          <Typography.Text type="secondary" style={{ fontSize: 11 }}>
                            {doc.description}（默认: {doc.default_value || "空"}）
                          </Typography.Text>
                        </div>
                        <Button
                          size="small"
                          type="link"
                          onClick={() => insertParamFromCatalog(doc)}
                        >
                          插入
                        </Button>
                      </div>
                    ))}
                  </Space>
                </Card>
              </Col>
            </Row>
          </div>
        </Form>
      </Modal>

      {/* DDL Preview Modal */}
      <Modal
        title="自动生成的目标端建表 DDL"
        open={ddlModalText !== null}
        width={700}
        onCancel={() => setDdlModalText(null)}
        footer={
          <Space>
            <Button
              onClick={() => {
                if (ddlModalText) navigator.clipboard?.writeText(ddlModalText);
                message.success("已复制 DDL");
              }}
            >
              复制 DDL
            </Button>
            <Button type="primary" onClick={() => setDdlModalText(null)}>
              关闭
            </Button>
          </Space>
        }
      >
        <div className="code-block" style={{ maxHeight: 420, overflowY: "auto" }}>
          {ddlModalText}
        </div>
      </Modal>

      {/* Export JSON Modal */}
      <Modal
        title={`导出任务 JSON - ${exportName}`}
        open={exportJson !== null}
        width={680}
        onCancel={() => setExportJson(null)}
        footer={
          <Space>
            <Button
              onClick={() => {
                if (!exportJson) return;
                navigator.clipboard?.writeText(exportJson);
                message.success("已复制到剪贴板");
              }}
            >
              复制 JSON
            </Button>
            <Button
              type="primary"
              onClick={() => {
                if (!exportJson) return;
                const blob = new Blob([exportJson], { type: "application/json" });
                const url = URL.createObjectURL(blob);
                const a = document.createElement("a");
                a.href = url;
                a.download = `${exportName}.rustcdc.json`;
                a.click();
                URL.revokeObjectURL(url);
              }}
            >
              下载文件
            </Button>
          </Space>
        }
      >
        <div className="code-block" style={{ maxHeight: 420, overflowY: "auto" }}>
          {exportJson}
        </div>
      </Modal>

      {/* Import JSON Modal */}
      <Modal
        title="导入实时同步任务 JSON"
        open={importOpen}
        width={640}
        onCancel={() => setImportOpen(false)}
        onOk={handleImportSubmit}
        confirmLoading={importing}
      >
        <Form form={importForm} layout="vertical">
          <Form.Item name="name" label="新任务名称（留空沿用 JSON 中名称）">
            <Input placeholder="可选覆盖名称" />
          </Form.Item>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="source_ds_id" label="绑定源数据源" rules={[{ required: true }]}>
                <Select
                  options={dataSources.map((d) => ({
                    value: d.id,
                    label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                  }))}
                />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="target_ds_id" label="绑定目标数据源" rules={[{ required: true }]}>
                <Select
                  options={dataSources.map((d) => ({
                    value: d.id,
                    label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                  }))}
                />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="json_text" label="粘贴导出的任务 JSON" rules={[{ required: true }]}>
            <Input.TextArea rows={8} style={{ fontFamily: "monospace" }} />
          </Form.Item>
        </Form>
      </Modal>

      {/* Realtime Ops Drawer */}
      <Drawer
        title={`实时同步运维台 - ${opsTask?.name || ""}`}
        open={opsOpen}
        onClose={() => {
          stopLogStream();
          setLiveTail(false);
          setOpsOpen(false);
        }}
        width={1040}
        extra={
          opsTask && (
            <Space>
              <Button size="small" onClick={() => setAddTablesOpen(true)}>
                在线动态加表
              </Button>
              <Select
                size="small"
                style={{ width: 120 }}
                value={reconcileMode}
                onChange={setReconcileMode}
                options={[
                  { value: "row_count", label: "行数对账" },
                  { value: "checksum", label: "校验和对账" },
                  { value: "sample_row_diff", label: "抽样主键差异" },
                ]}
              />
              <Button
                size="small"
                icon={<SyncOutlined />}
                onClick={() =>
                  taskAction(opsTask, "reconcile", "发起数据对账", { mode: reconcileMode })
                }
              >
                立即对账
              </Button>
              <Button size="small" icon={<ReloadOutlined />} onClick={() => loadOpsData(opsTask)}>
                刷新
              </Button>
            </Space>
          )
        }
      >
        <Tabs
          activeKey={opsTab}
          onChange={setOpsTab}
          items={[
            {
              key: "metrics",
              label: "监控趋势",
              children: (() => {
                const latestRun = runs[0] || opsTask?.latest_run;
                const telem = latestRun?.telemetry || {};
                const lagTrend = String(telem.lag_trend || "caught_up");
                const trendColor =
                  lagTrend === "caught_up"
                    ? "green"
                    : lagTrend === "draining"
                    ? "cyan"
                    : lagTrend === "growing"
                    ? "red"
                    : "orange";
                const etaSecs = telem.catchup_eta_secs;
                const backlogBytes = Number(telem.backlog_bytes || 0);
                const backlogText =
                  backlogBytes >= 1024 * 1024
                    ? `${(backlogBytes / (1024 * 1024)).toFixed(2)} MB`
                    : backlogBytes >= 1024
                    ? `${(backlogBytes / 1024).toFixed(1)} KB`
                    : `${backlogBytes} B`;
                return (
                  <Space direction="vertical" size={16} style={{ width: "100%" }}>
                    <Row gutter={12}>
                      <Col span={6}>
                        <Card size="small">
                          <Statistic
                            title="延迟收敛趋势"
                            value={lagTrend}
                            valueRender={() => <Tag color={trendColor}>{lagTrend.toUpperCase()}</Tag>}
                          />
                        </Card>
                      </Col>
                      <Col span={6}>
                        <Card size="small">
                          <Statistic
                            title="预计追平 ETA"
                            value={etaSecs != null ? `${etaSecs}s` : "已追平"}
                          />
                        </Card>
                      </Col>
                      <Col span={6}>
                        <Card size="small">
                          <Statistic title="Binlog 积压字节" value={backlogText} />
                        </Card>
                      </Col>
                      <Col span={6}>
                        <Card size="small">
                          <Statistic
                            title="Worker RSS 内存"
                            value={(latestRun?.rss_mb || 0).toFixed(1)}
                            suffix="MB"
                          />
                        </Card>
                      </Col>
                    </Row>
                    <Card size="small" title="吞吐速率趋势 (RPS & KB/s)">
                      <MetricsChart
                        height={220}
                        timestamps={taskMetrics.map((m) => m.ts)}
                        leftAxisName="RPS"
                        rightAxisName="KB/s"
                        series={[
                          {
                            name: "吞吐行数",
                            unit: "行/s",
                            data: taskMetrics.map((m) => Number((m.rps || 0).toFixed(1))),
                            color: "#1677ff",
                            area: true,
                            yAxisIndex: 0,
                          },
                          {
                            name: "写入带宽",
                            unit: "KB/s",
                            data: taskMetrics.map((m) => Number(((m.bps || 0) / 1024).toFixed(1))),
                            color: "#52c41a",
                            yAxisIndex: 1,
                          },
                        ]}
                      />
                    </Card>
                    <Card size="small" title="延迟与背压趋势 (秒 & %)">
                      <MetricsChart
                        height={220}
                        timestamps={taskMetrics.map((m) => m.ts)}
                        leftAxisName="延迟(s)"
                        rightAxisName="背压(%)"
                        series={[
                          {
                            name: "业务延迟",
                            unit: "s",
                            data: taskMetrics.map((m) =>
                              Number(((m.business_lag_ms || 0) / 1000).toFixed(1)),
                            ),
                            color: "#faad14",
                            yAxisIndex: 0,
                          },
                          {
                            name: "传输延迟",
                            unit: "s",
                            data: taskMetrics.map((m) =>
                              Number(((m.transport_lag_ms || 0) / 1000).toFixed(1)),
                            ),
                            color: "#722ed1",
                            yAxisIndex: 0,
                          },
                          {
                            name: "背压比例",
                            unit: "%",
                            data: taskMetrics.map((m) => Number((m.backpressure_pct || 0).toFixed(1))),
                            color: "#ff4d4f",
                            area: true,
                            yAxisIndex: 1,
                          },
                        ]}
                      />
                    </Card>
                  </Space>
                );
              })(),
            },
            {
              key: "tables",
              label: `表级状态 (${tableStatuses.length})`,
              children: (
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={tableStatuses}
                  columns={[
                    { title: "源表", render: (_: any, r: any) => `${r.source_db}.${r.source_table}` },
                    { title: "目标表", render: (_: any, r: any) => `${r.target_db}.${r.target_table}` },
                    { title: "阶段", dataIndex: "stage", render: (s: string) => <Tag color="blue">{s}</Tag> },
                    {
                      title: "全量进度",
                      render: (_: any, r: any) => {
                        const pct = r.snapshot_total_rows
                          ? Math.min(100, Math.round((r.snapshot_done_rows * 100) / r.snapshot_total_rows))
                          : r.stage === "streaming"
                          ? 100
                          : 0;
                        return <Progress percent={pct} size="small" />;
                      },
                    },
                    { title: "增量行数", dataIndex: "inc_rows" },
                    {
                      title: "单表操作",
                      render: (_: any, r: any) => (
                        <Space size={4}>
                          <Button
                            size="small"
                            onClick={() =>
                              taskAction(opsTask, "tables/recover", "单表恢复", {
                                source_db: r.source_db,
                                source_table: r.source_table,
                              })
                            }
                          >
                            恢复
                          </Button>
                          <Button
                            size="small"
                            onClick={() =>
                              taskAction(opsTask, "tables/resnapshot", "单表重刷快照", {
                                source_db: r.source_db,
                                source_table: r.source_table,
                              })
                            }
                          >
                            重刷全量
                          </Button>
                        </Space>
                      ),
                    },
                  ]}
                />
              ),
            },
            {
              key: "checkpoint",
              label: "断点 Checkpoint",
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <Descriptions bordered size="small" column={2}>
                    <Descriptions.Item label="阶段">{checkpoint?.phase || "-"}</Descriptions.Item>
                    <Descriptions.Item label="Fencing Token">
                      {checkpoint?.fencing_token ?? "-"}
                    </Descriptions.Item>
                    <Descriptions.Item label="Binlog File">
                      {checkpoint?.binlog_file || "-"}
                    </Descriptions.Item>
                    <Descriptions.Item label="Binlog Pos">
                      {checkpoint?.binlog_pos ?? "-"}
                    </Descriptions.Item>
                    <Descriptions.Item label="GTID Set" span={2}>
                      {checkpoint?.gtid_set || "-"}
                    </Descriptions.Item>
                  </Descriptions>
                  <Space>
                    <Button
                      size="small"
                      icon={<EditOutlined />}
                      onClick={() => {
                        cpForm.setFieldsValue({
                          phase: "incremental",
                          binlog_file: checkpoint?.binlog_file || "",
                          binlog_pos: checkpoint?.binlog_pos ?? undefined,
                          gtid_set: checkpoint?.gtid_set || "",
                        });
                        setCpResetOpen(true);
                      }}
                    >
                      编辑 / 定点重置位点
                    </Button>
                    <Popconfirm
                      title="彻底清空断点后下次启动将重新从头同步，确认重置？"
                      onConfirm={() =>
                        taskAction(opsTask, "reset-checkpoint", "清空重置断点", { phase: "reset" })
                      }
                    >
                      <Button danger size="small">
                        清空断点位点
                      </Button>
                    </Popconfirm>
                  </Space>
                  <div className="code-block">
                    {JSON.stringify(checkpoint?.checkpoint || {}, null, 2)}
                  </div>
                </Space>
              ),
            },
            {
              key: "logs",
              label: `运行日志 (${runLogs.length})`,
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <Space wrap>
                    <Select
                      size="small"
                      style={{ width: 220 }}
                      placeholder="选择运行实例"
                      value={activeRunId}
                      onChange={(rid) => {
                        setLiveTail(false);
                        setActiveRunId(rid);
                        fetchRunLogs(rid, logLevel, logKeyword);
                      }}
                      options={runs.map((r) => ({
                        value: r.id,
                        label: `Run #${r.id} [${r.status}]`,
                      }))}
                    />
                    <Select
                      size="small"
                      allowClear
                      placeholder="级别"
                      style={{ width: 110 }}
                      value={logLevel || undefined}
                      onChange={(v) => {
                        const next = v || "";
                        setLogLevel(next);
                        if (activeRunId) fetchRunLogs(activeRunId, next, logKeyword);
                      }}
                      options={[
                        { value: "INFO", label: "INFO" },
                        { value: "WARN", label: "WARN" },
                        { value: "ERROR", label: "ERROR" },
                      ]}
                    />
                    <Input.Search
                      size="small"
                      placeholder="关键字过滤"
                      style={{ width: 200 }}
                      value={logKeyword}
                      onChange={(e) => setLogKeyword(e.target.value)}
                      onSearch={() => activeRunId && fetchRunLogs(activeRunId, logLevel, logKeyword)}
                    />
                    <Space size={6}>
                      <Switch
                        size="small"
                        checked={liveTail}
                        disabled={!activeRunId}
                        onChange={(checked) => setLiveTail(checked)}
                      />
                      <Typography.Text style={{ fontSize: 12 }}>
                        SSE 实时追踪 {liveTail && <Tag color="processing">LIVE</Tag>}
                      </Typography.Text>
                    </Space>
                  </Space>
                  <div
                    ref={logBoxRef}
                    className="code-block"
                    style={{ maxHeight: 460, overflowY: "auto" }}
                  >
                    {runLogs.length === 0
                      ? "暂无运行日志"
                      : runLogs
                          .map((l) => `[${l.logged_at}] [${l.level}] ${l.message}`)
                          .join("\n")}
                  </div>
                </Space>
              ),
            },
            {
              key: "ddl",
              label: `DDL 审计 (${ddlLogs.length})`,
              children: (
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={ddlLogs}
                  columns={[
                    { title: "时间", dataIndex: "created_at", width: 180 },
                    { title: "表", render: (_: any, r: any) => `${r.source_db}.${r.source_table}` },
                    { title: "类型", dataIndex: "ddl_type" },
                    { title: "状态", dataIndex: "status", render: (s: string) => <Tag>{s}</Tag> },
                    { title: "源 DDL", dataIndex: "source_ddl", ellipsis: true },
                  ]}
                />
              ),
            },
            {
              key: "dirty",
              label: `脏数据 (${dirtyRecords.length})`,
              children: (
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={dirtyRecords}
                  columns={[
                    { title: "时间", dataIndex: "created_at", width: 170 },
                    { title: "表", render: (_: any, r: any) => `${r.source_db}.${r.source_table}` },
                    { title: "原因", dataIndex: "reason", ellipsis: true },
                    {
                      title: "原始样本",
                      dataIndex: "raw_sample",
                      render: (v: any) => <code>{JSON.stringify(v || {}).slice(0, 120)}</code>,
                    },
                  ]}
                />
              ),
            },
            {
              key: "reconcile",
              label: `数据对账 (${reconcileJobs.length})`,
              children: (
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={reconcileJobs}
                  expandable={{
                    expandedRowRender: (job: any) => {
                      const details = Array.isArray(job.details)
                        ? job.details
                        : Array.isArray(job.details?.tables)
                        ? job.details.tables
                        : [];
                      if (details.length === 0) {
                        return <Typography.Text type="secondary">暂无表级对账明细</Typography.Text>;
                      }
                      return (
                        <Table
                          rowKey={(d: any, idx?: number) =>
                            `${d.source_db}.${d.source_table}.${idx ?? 0}`
                          }
                          size="small"
                          pagination={false}
                          dataSource={details}
                          columns={[
                            {
                              title: "表名",
                              render: (_: any, d: any) => `${d.source_db}.${d.source_table}`,
                            },
                            { title: "源行数", dataIndex: "source_count" },
                            { title: "目标行数", dataIndex: "target_count" },
                            {
                              title: "结果",
                              dataIndex: "matched",
                              render: (ok: boolean) => (
                                <Tag color={ok ? "green" : "red"}>{ok ? "一致" : "存在差异"}</Tag>
                              ),
                            },
                            {
                              title: "差异主键样本",
                              dataIndex: "diff_keys",
                              render: (keys: any[]) =>
                                Array.isArray(keys) && keys.length > 0
                                  ? `${keys.slice(0, 5).join(", ")} (共${keys.length}条)`
                                  : "-",
                            },
                            {
                              title: "修复",
                              render: (_: any, d: any) =>
                                Array.isArray(d.diff_keys) && d.diff_keys.length > 0 ? (
                                  <Popconfirm
                                    title={`确认按源库最新数据修复 ${d.diff_keys.length} 条差异主键？`}
                                    onConfirm={() => handleRepairDiff(d)}
                                  >
                                    <Button size="small" type="primary" icon={<ToolOutlined />}>
                                      一键修复差异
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
                    { title: "开始时间", dataIndex: "started_at" },
                    { title: "触发方式", dataIndex: "trigger_type" },
                    { title: "模式", dataIndex: "mode" },
                    { title: "状态", dataIndex: "status", render: (s: string) => <Tag>{s}</Tag> },
                    { title: "总表数", dataIndex: "total_tables" },
                    { title: "一致", dataIndex: "matched_tables" },
                    {
                      title: "差异表",
                      dataIndex: "diff_tables",
                      render: (n: number) => <Tag color={n > 0 ? "red" : "green"}>{n}</Tag>,
                    },
                  ]}
                />
              ),
            },
            {
              key: "versions",
              label: `版本历史 (${versions.length})`,
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  {versions.length >= 2 && (
                    <Space>
                      <Typography.Text type="secondary">任意两版对比：</Typography.Text>
                      <Select
                        size="small"
                        style={{ width: 95 }}
                        placeholder="源版本"
                        value={diffFrom}
                        onChange={setDiffFrom}
                        options={versions.map((v) => ({ value: v.version, label: `v${v.version}` }))}
                      />
                      <span>→</span>
                      <Select
                        size="small"
                        style={{ width: 95 }}
                        placeholder="目标版本"
                        value={diffTo}
                        onChange={setDiffTo}
                        options={versions.map((v) => ({ value: v.version, label: `v${v.version}` }))}
                      />
                      <Button
                        size="small"
                        icon={<DiffOutlined />}
                        disabled={!diffFrom || !diffTo}
                        onClick={() => diffFrom && diffTo && openVersionDiff(diffFrom, diffTo)}
                      >
                        执行 Diff
                      </Button>
                    </Space>
                  )}
                  <Table
                    rowKey="id"
                    size="small"
                    dataSource={versions}
                    columns={[
                      { title: "版本", dataIndex: "version", render: (v: number) => `v${v}` },
                      {
                        title: "状态",
                        dataIndex: "is_submitted",
                        render: (s: boolean) => (
                          <Tag color={s ? "green" : "default"}>{s ? "已发布" : "草稿"}</Tag>
                        ),
                      },
                      { title: "提交说明", dataIndex: "commit_message" },
                      { title: "操作人", dataIndex: "created_by_name" },
                      { title: "时间", dataIndex: "created_at" },
                      {
                        title: "操作",
                        width: 190,
                        render: (_: any, r: any) => (
                          <Space size={4}>
                            {opsTask && r.version !== opsTask.current_version && (
                              <Button
                                size="small"
                                icon={<DiffOutlined />}
                                onClick={() => openVersionDiff(r.version, opsTask.current_version)}
                              >
                                与当前 Diff
                              </Button>
                            )}
                            <Popconfirm
                              title={`确认基于 v${r.version} 回滚生成新版本？`}
                              onConfirm={() =>
                                taskAction(opsTask, `versions/${r.version}/rollback`, "版本回滚")
                              }
                            >
                              <Button size="small">回滚此版</Button>
                            </Popconfirm>
                          </Space>
                        ),
                      },
                    ]}
                  />
                </Space>
              ),
            },
          ]}
        />
      </Drawer>

      {/* Version Diff Modal */}
      <Modal
        title={`版本配置差异对比 (v${diffFrom ?? "?"} → v${diffTo ?? "?"})`}
        open={diffOpen}
        width={820}
        onCancel={() => setDiffOpen(false)}
        footer={<Button onClick={() => setDiffOpen(false)}>关闭</Button>}
      >
        <Table
          rowKey={(r: any, idx?: number) => `${r.path}-${idx ?? 0}`}
          size="small"
          loading={diffLoading}
          pagination={false}
          dataSource={diffData?.diffs || []}
          locale={{ emptyText: "两个版本配置完全一致，无字段变更" }}
          columns={[
            { title: "变更字段路径", dataIndex: "path", render: (p: string) => <code>{p}</code> },
            {
              title: "类型",
              dataIndex: "kind",
              width: 90,
              render: (k: string) => (
                <Tag color={k === "added" ? "green" : k === "removed" ? "red" : "blue"}>{k}</Tag>
              ),
            },
            {
              title: `变更前 (v${diffFrom ?? ""})`,
              dataIndex: "before",
              render: (v: any) => <code style={{ color: "#cf1322" }}>{JSON.stringify(v)}</code>,
            },
            {
              title: `变更后 (v${diffTo ?? ""})`,
              dataIndex: "after",
              render: (v: any) => <code style={{ color: "#389e0d" }}>{JSON.stringify(v)}</code>,
            },
          ]}
        />
      </Modal>

      <Modal
        title="运行中在线动态加表"
        open={addTablesOpen}
        onCancel={() => setAddTablesOpen(false)}
        onOk={async () => {
          const lines = addTablesText
            .split("\n")
            .map((s) => s.trim())
            .filter(Boolean);
          const tables = lines.map((line) => {
            const [database, table] = line.split(".");
            return { database, table };
          });
          if (tables.some((t) => !t.database || !t.table)) {
            message.error("每行请按 db.table 格式输入");
            return;
          }
          await taskAction(opsTask, "add-tables", "动态加表", { tables });
          setAddTablesOpen(false);
          setAddTablesText("");
        }}
      >
        <Typography.Paragraph type="secondary">
          每行输入一张待新增的源表（格式：<code>database.table</code>），老表实时增量流零中断，新表后台自动全量快照并无缝追平。
        </Typography.Paragraph>
        <Input.TextArea
          rows={5}
          placeholder={"orders.t_order_item\norders.t_payment"}
          value={addTablesText}
          onChange={(e) => setAddTablesText(e.target.value)}
        />
      </Modal>

      <Modal
        title="手动编辑 / 定点重置断点位点（任务需处于停止状态）"
        open={cpResetOpen}
        onCancel={() => setCpResetOpen(false)}
        onOk={async () => {
          const v = await cpForm.validateFields();
          await taskAction(opsTask, "reset-checkpoint", "定点重置断点", {
            phase: v.phase || "incremental",
            binlog_file: v.binlog_file?.trim() || null,
            binlog_pos: v.binlog_pos ?? null,
            gtid_set: v.gtid_set?.trim() || null,
          });
          setCpResetOpen(false);
        }}
      >
        <Form form={cpForm} layout="vertical">
          <Form.Item name="phase" label="目标阶段">
            <Select
              options={[
                { value: "incremental", label: "incremental (直接从指定位点增量续传)" },
                { value: "reset", label: "reset (清空从头重新全量+增量)" },
              ]}
            />
          </Form.Item>
          <Row gutter={12}>
            <Col span={14}>
              <Form.Item name="binlog_file" label="Binlog 文件名（可选）">
                <Input placeholder="mysql-bin.000018" />
              </Form.Item>
            </Col>
            <Col span={10}>
              <Form.Item name="binlog_pos" label="Binlog Position（可选）">
                <InputNumber style={{ width: "100%" }} min={4} />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="gtid_set" label="GTID Set（可选，优先生效）">
            <Input.TextArea rows={2} placeholder="uuid:1-2048" />
          </Form.Item>
        </Form>
      </Modal>
    </Space>
  );
};
