import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  CheckOutlined,
  CopyOutlined,
  DeleteOutlined,
  DownOutlined,
  DownloadOutlined,
  EllipsisOutlined,
  LockOutlined,
  MergeCellsOutlined,
  PauseCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  RollbackOutlined,
  SafetyCertificateOutlined,
  SearchOutlined,
  StopOutlined,
  SwapOutlined,
  UnlockOutlined,
  UploadOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Col,
  Drawer,
  Dropdown,
  Form,
  Input,
  Modal,
  Row,
  Select,
  Space,
  Table,
  Tag,
  Tooltip,
} from "antd";
import { api } from "../api/client";
import { normalizeTimestampToSecondMs } from "../components/DateTimeSecondPicker";
import { type FieldMappingRow } from "../components/FieldMapperEditor";
import { MigrationAssistantModal } from "../components/MigrationAssistantModal";
import { RealtimeMergeModal } from "../components/RealtimeMergeModal";
import { RealtimeOpsDrawer } from "../components/RealtimeOpsDrawer";
import { RealtimeTaskWizard } from "../components/RealtimeTaskWizard";
import { TaskPrecheckModal } from "../components/TaskPrecheckModal";
import { useAuth } from "../context/AuthContext";
import { useTabActive, useTabs } from "../context/TabsContext";
import { useI18n, type MessageKey } from "../i18n";
import { formatLocalDateTime } from "../utils/time";

const ACTIVE_LIST_STATUSES = new Set([
  "starting",
  "running",
  "running_snapshot",
  "running_incremental",
  "pausing",
  "recovering",
]);

const STATUS_MAP: Record<string, { tone: string; labelKey: MessageKey }> = {
  draft: { tone: "neutral", labelKey: "overview.status.draft" },
  submitted: { tone: "blue", labelKey: "overview.status.submitted" },
  starting: { tone: "cyan", labelKey: "overview.status.starting" },
  running_snapshot: { tone: "indigo", labelKey: "runs.statusSnapshot" },
  running_incremental: { tone: "emerald", labelKey: "runs.statusIncremental" },
  running: { tone: "emerald", labelKey: "overview.status.running" },
  pausing: { tone: "amber", labelKey: "overview.status.pausing" },
  paused: { tone: "amber", labelKey: "overview.status.paused" },
  stopped: { tone: "neutral", labelKey: "overview.status.stopped" },
  recovering: { tone: "amber", labelKey: "overview.status.recovering" },
  failed: { tone: "red", labelKey: "overview.status.failed" },
};

const ENGINE_SHORT_LABELS: Record<string, string> = {
  mysql: "MySQL",
  doris: "Doris",
  postgres: "PostgreSQL",
  kingbase: "KingbaseES",
  oceanbase: "OceanBase",
  sqlserver: "SQL Server",
  rustsql: "RustSQL",
  elasticsearch: "Elasticsearch",
  kafka: "Kafka",
  mongodb: "MongoDB",
  redis: "Redis",
  clickhouse: "ClickHouse",
  hdfs: "HDFS",
  snowflake: "Snowflake",
  cos: "COS / S3",
  s3: "S3",
};

function formatEngineLabel(engine?: string | null): string {
  if (!engine) return "-";
  return ENGINE_SHORT_LABELS[engine.toLowerCase()] || engine;
}

function formatSyncScope(task: any): { text: string; title: string } {
  const src = task?.config?.source;
  if (!src) return { text: "-", title: "-" };
  if (src.scope_mode === "all_databases") {
    return { text: "全部库", title: "同步源实例下全部业务库" };
  }
  if (src.scope_mode === "selected_tables") {
    const list: any[] = Array.isArray(src.selected_tables) ? src.selected_tables : [];
    const preview = list
      .slice(0, 8)
      .map((item) => `${item?.database || ""}.${item?.table || ""}`)
      .join("、");
    return {
      text: `指定表 (${list.length} 张)`,
      title: list.length > 0 ? `${preview}${list.length > 8 ? ` 等共 ${list.length} 张` : ""}` : "未指定表",
    };
  }
  const rules: any[] = Array.isArray(src.database_rules) ? src.database_rules : [];
  if (rules.length === 1 && rules[0]?.database) {
    const r0 = rules[0];
    const rx = r0.table_regex && r0.table_regex !== ".*" ? ` (${r0.table_regex})` : "";
    return {
      text: `库正则：${r0.database}`,
      title: `${r0.database}${rx}`,
    };
  }
  if (rules.length > 1) {
    return {
      text: `按库正则 (${rules.length} 条)`,
      title: rules.map((r) => `${r.database || "*"}: ${r.table_regex || ".*"}`).join("\n"),
    };
  }
  return { text: "-", title: "-" };
}

function formatCompactRows(n: number): string {
  if (n >= 100_000_000) return `${(n / 100_000_000).toFixed(2)}亿`;
  if (n >= 10_000) return `${(n / 10_000).toFixed(1)}万`;
  return n.toLocaleString();
}

function formatDurationShort(secs?: number | null): string {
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

function formatLagCompact(ms?: number | null): string {
  const n = Math.max(0, Number(ms || 0));
  if (n < 1000) return `${Math.round(n)}ms`;
  if (n < 60_000) return `${(n / 1000).toFixed(1)}s`;
  return formatDurationShort(n / 1000);
}

function formatTimeCompact(ts?: string | null): string {
  return formatLocalDateTime(ts);
}

interface TableOverrideRow {
  source_db: string;
  source_table: string;
  target_db: string;
  target_table: string;
  custom_primary_keys: string;
  column_type_overrides?: Record<string, string>;
  buckets: string;
  excluded_columns: string;
  where_filter: string;
  custom_sql?: string;
  custom_sql_pk_column?: string;
  field_mappings: FieldMappingRow[];
}

interface AdvParamRow {
  scope: "source" | "target" | "runtime";
  key: string;
  value: string;
}

export const RealtimePage: React.FC = () => {
  const { currentProjectId, user, hasProjectPerm } = useAuth();
  const canWriteTask = hasProjectPerm("task:write");
  const canOperateTask = hasProjectPerm("task:operate");
  const { dataRevision } = useTabs();
  const isTabActive = useTabActive();
  const { t } = useI18n();
  const { message, modal } = AntdApp.useApp();
  const [tasks, setTasks] = useState<any[]>([]);
  const [dataSources, setDataSources] = useState<any[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [alertRules, setAlertRules] = useState<any[]>([]);
  const [paramCatalog, setParamCatalog] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // 6-Step Wizard Modal
  const [wizardOpen, setWizardOpen] = useState(false);
  const [wizardSessionKey, setWizardSessionKey] = useState(0);
  const [step, setStep] = useState(0);
  const [editingTask, setEditingTask] = useState<any | null>(null);
  const [wizardInitialValues, setWizardInitialValues] = useState<Record<string, any>>({});
  const [saving, setSaving] = useState(false);
  const [form] = Form.useForm();
  const watchSourceDsId = Form.useWatch("source_ds_id", form);

  // Interactive Catalog Picker in Step 2
  const [srcNamespaces, setSrcNamespaces] = useState<string[]>([]);
  const [pickerNs, setPickerNs] = useState<string>("");
  const [srcTables, setSrcTables] = useState<string[]>([]);
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [selectedTables, setSelectedTables] = useState<
    { data_source_id?: number | null; database: string; table: string }[]
  >([]);

  // Step 3 table overrides, global/per-table field mappings & mapping preview
  const [tableOverrides, setTableOverrides] = useState<TableOverrideRow[]>([]);
  const [globalFieldMappings, setGlobalFieldMappings] = useState<FieldMappingRow[]>([]);
  const [overrideMapperIdx, setOverrideMapperIdx] = useState<number | null>(null);
  const [previewItems, setPreviewItems] = useState<any[]>([]);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [batchCreating, setBatchCreating] = useState(false);
  const [ddlModalText, setDdlModalText] = useState<string | null>(null);
  const [migrationOpen, setMigrationOpen] = useState(false);

  // Step 6 advanced params
  const [advParams, setAdvParams] = useState<AdvParamRow[]>([]);

  // Import / Export Modals
  const [exportJson, setExportJson] = useState<string | null>(null);
  const [exportName, setExportName] = useState<string>("task");
  const [importOpen, setImportOpen] = useState(false);
  const [importForm] = Form.useForm();
  const [importing, setImporting] = useState(false);

  // List Filters
  const [searchKeyword, setSearchKeyword] = useState("");
  const [pipelineFilter, setPipelineFilter] = useState<string | undefined>(undefined);
  const [statusFilter, setStatusFilter] = useState<string | undefined>(undefined);
  const [publishFilter, setPublishFilter] = useState<string>("all");

  // Ops Drawer
  const [opsOpen, setOpsOpen] = useState(false);
  const [opsTaskId, setOpsTaskId] = useState<number | null>(null);
  const [precheckTarget, setPrecheckTarget] = useState<any | null>(null);

  // Task Merge selection & modal
  const [selectedMergeIds, setSelectedMergeIds] = useState<number[]>([]);
  const [mergeModalOpen, setMergeModalOpen] = useState(false);

  // Version Diff Modal
  const [diffOpen, setDiffOpen] = useState(false);
  const [diffLoading, setDiffLoading] = useState(false);
  const [diffData, setDiffData] = useState<any | null>(null);
  const [diffFrom, setDiffFrom] = useState<number | undefined>(undefined);
  const [diffTo, setDiffTo] = useState<number | undefined>(undefined);
  const loadSeqRef = useRef(0);

  const loadAll = useCallback(async () => {
    if (!currentProjectId) return;
    const seq = ++loadSeqRef.current;
    setLoading(true);
    try {
      const [tRes, dsRes, rgRes, ruleRes, catRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/tasks?sync_mode=realtime`),
        api.get(`/api/v1/projects/${currentProjectId}/data-sources`),
        api.get("/api/v1/resource-groups"),
        api.get(`/api/v1/projects/${currentProjectId}/alert-rules`).catch(() => ({ items: [] })),
        api.get("/api/v1/advanced-param-catalog").catch(() => ({ items: [] })),
      ]);
      if (seq !== loadSeqRef.current) return;
      setTasks(tRes.items || []);
      setDataSources(dsRes.items || []);
      setResourceGroups(rgRes.items || []);
      setAlertRules(ruleRes.items || []);
      setParamCatalog(catRes.items || []);
    } catch (e: any) {
      if (seq !== loadSeqRef.current) return;
      message.error(e.message || "加载实时任务失败");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    loadSeqRef.current += 1;
    setOpsOpen(false);
    setOpsTaskId(null);
    setWizardOpen(false);
    setEditingTask(null);
    setMergeModalOpen(false);
    setSelectedMergeIds([]);
    setDiffOpen(false);
    setPrecheckTarget(null);
    setImportOpen(false);
    setMigrationOpen(false);
    setExportJson(null);
  }, [currentProjectId]);

  useEffect(() => {
    loadAll();
    return () => {
      loadSeqRef.current += 1;
    };
  }, [loadAll, dataRevision.realtime_tasks, dataRevision.datasources]);

  const hasActiveTask = useMemo(
    () => tasks.some((item) => ACTIVE_LIST_STATUSES.has(item.status) || Boolean(item.auto_restarting)),
    [tasks],
  );

  // Silent background list refresh every 10s when any realtime task is active and Ops Drawer is closed
  useEffect(() => {
    if (!currentProjectId || !hasActiveTask || !isTabActive || opsOpen || wizardOpen) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const poll = async () => {
      if (cancelled) return;
      if (!document.hidden) {
        try {
          const tRes = await api.get(
            `/api/v1/projects/${currentProjectId}/tasks?sync_mode=realtime`,
          );
          if (!cancelled) setTasks(tRes.items || []);
        } catch {
          // keep polling quietly
        }
      }
      if (!cancelled) {
        timer = setTimeout(() => {
          void poll();
        }, 10000);
      }
    };
    timer = setTimeout(() => {
      void poll();
    }, 10000);
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [currentProjectId, hasActiveTask, isTabActive, opsOpen, wizardOpen]);

  const dsNameById = useMemo(() => {
    const map = new Map<number, string>();
    for (const ds of dataSources) {
      map.set(ds.id, ds.name);
    }
    return map;
  }, [dataSources]);

  const pipelineOptions = useMemo(() => {
    const seen = new Map<string, string>();
    for (const item of tasks) {
      if (!item.source_engine || !item.target_engine) continue;
      const key = `${item.source_engine}->${item.target_engine}`;
      if (!seen.has(key)) {
        seen.set(
          key,
          `${formatEngineLabel(item.source_engine)} → ${formatEngineLabel(item.target_engine)}`,
        );
      }
    }
    return Array.from(seen.entries()).map(([value, label]) => ({ value, label }));
  }, [tasks]);

  const filteredTasks = useMemo(() => {
    const kw = searchKeyword.trim().toLowerCase();
    return tasks.filter((item) => {
      if (pipelineFilter) {
        const key = `${item.source_engine}->${item.target_engine}`;
        if (key !== pipelineFilter) return false;
      }
      if (statusFilter && item.status !== statusFilter) return false;
      if (publishFilter === "submitted" && !item.is_submitted) return false;
      if (publishFilter === "draft" && item.is_submitted) return false;
      if (kw) {
        const hay = `${item.id ?? ""} ${item.name || ""} ${item.task_uid || ""} ${item.creator_name || ""} ${item.description || ""}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [tasks, searchKeyword, pipelineFilter, statusFilter, publishFilter]);

  const hasActiveFilters = Boolean(
    searchKeyword.trim() || pipelineFilter || statusFilter || publishFilter !== "all",
  );

  // Merge compatibility helpers: group same (source_ds_id, target_ds_id, scope_mode) realtime tasks
  const getMergeGroupKey = useCallback((task: any): string | null => {
    const src = task?.config?.source;
    if (!task?.source_ds_id || !task?.target_ds_id) return null;
    const extraIds = src?.extra_data_source_ids;
    if (Array.isArray(extraIds) && extraIds.length > 0) return null;
    const scopeMode = String(src?.scope_mode || "selected_databases").trim().toLowerCase();
    if (scopeMode === "all_databases") return null;
    return `${task.source_ds_id}::${task.target_ds_id}::${scopeMode}`;
  }, []);

  const mergeableGroups = useMemo(() => {
    const byKey = new Map<
      string,
      {
        key: string;
        sourceDsId: number;
        targetDsId: number;
        sourceDsName: string;
        targetDsName: string;
        scopeMode: string;
        tasks: any[];
      }
    >();
    for (const item of tasks) {
      const k = getMergeGroupKey(item);
      if (!k) continue;
      const scopeMode = String(item?.config?.source?.scope_mode || "selected_databases")
        .trim()
        .toLowerCase();
      let g = byKey.get(k);
      if (!g) {
        g = {
          key: k,
          sourceDsId: item.source_ds_id,
          targetDsId: item.target_ds_id,
          sourceDsName: dsNameById.get(item.source_ds_id) || `#${item.source_ds_id}`,
          targetDsName: dsNameById.get(item.target_ds_id) || `#${item.target_ds_id}`,
          scopeMode,
          tasks: [],
        };
        byKey.set(k, g);
      }
      g.tasks.push(item);
    }
    return Array.from(byKey.values())
      .filter((g) => g.tasks.length >= 2)
      .sort((a, b) => b.tasks.length - a.tasks.length);
  }, [tasks, dsNameById, getMergeGroupKey]);

  const mergeAnchorTask = useMemo(() => {
    if (selectedMergeIds.length === 0) return null;
    return tasks.find((x) => x.id === selectedMergeIds[0]) || null;
  }, [tasks, selectedMergeIds]);

  const mergeAnchorKey = useMemo(
    () => (mergeAnchorTask ? getMergeGroupKey(mergeAnchorTask) : null),
    [mergeAnchorTask, getMergeGroupKey],
  );

  // Drop stale selected IDs if tasks reload/delete
  useEffect(() => {
    const validIds = new Set(tasks.map((x) => x.id));
    setSelectedMergeIds((prev) => {
      const next = prev.filter((id) => validIds.has(id));
      return next.length === prev.length ? prev : next;
    });
  }, [tasks]);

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
          column_type_overrides: o.column_type_overrides || {},
          excluded_columns: o.excluded_columns
            ? o.excluded_columns.split(",").map((s) => s.trim()).filter(Boolean)
            : [],
          buckets: o.buckets?.trim() || null,
          where_filter: o.where_filter?.trim() || null,
          custom_sql: o.custom_sql?.trim() || null,
          custom_sql_pk_column: o.custom_sql_pk_column?.trim() || null,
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
    const rules = Array.isArray(vals.database_rules) ? vals.database_rules : [];
    const firstLiteral = rules.find(
      (r: any) => r?.database?.trim() && r?.table_regex?.trim() && !String(r.table_regex).includes("*"),
    );
    if (firstLiteral) {
      return [[String(firstLiteral.database).trim(), String(firstLiteral.table_regex).trim()]];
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
    const defaults = {
      task_type: "whole_db",
      resource_group_id: resourceGroups[0]?.id,
      extra_data_source_ids: [],
      scope_mode: "selected_databases",
      database_rules: [{ database: "", table_regex: ".*", exclude_table_regex: "" }],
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
      reconcile_schedule_interval_mins: null,
      reconcile_source_filter: "",
      reconcile_target_filter: "",
      reconcile_lag_tolerance_secs: 120,
      reconcile_max_concurrency: 2,
      alert_rule_ids: [],
      write_error_policy: "restart",
      column_not_match_policy: "stop",
      max_dirty_rows: 0,
      checkpoint_interval_secs: 10,
      max_restart_attempts: -1,
      lag_alert_threshold_secs: 600,
      snapshot_parallelism: 2,
      incremental_parallelism: 2,
    };
    setWizardInitialValues(defaults);
    setWizardSessionKey((k) => k + 1);
    setWizardOpen(true);
  };

  const openEditWizard = (task: any, initialStep = 0) => {
    setEditingTask(task);
    setStep(initialStep);
    setSrcNamespaces([]);
    setPickerNs("");
    setSrcTables([]);
    setPreviewItems([]);
    const c = task.config || {};
    const dp = c.runtime?.ddl_policy || {};
    const sm = c.target?.system_metadata || {};
    const rec = c.reconcile || {};

    setSelectedTables(
      (c.source?.selected_tables || []).map((t: any) => ({
        ...(t.data_source_id != null ? { data_source_id: t.data_source_id } : {}),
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
        column_type_overrides:
          o.column_type_overrides && typeof o.column_type_overrides === "object"
            ? o.column_type_overrides
            : {},
        buckets: o.buckets || "",
        excluded_columns: (o.excluded_columns || []).join(","),
        where_filter: o.where_filter || "",
        custom_sql: o.custom_sql || "",
        custom_sql_pk_column: o.custom_sql_pk_column || "",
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

    setWizardInitialValues({
      name: task.name,
      description: task.description,
      task_type: task.task_type || c.task_type || "whole_db",
      source_ds_id: task.source_ds_id,
      extra_data_source_ids: c.source?.extra_data_source_ids || [],
      target_ds_id: task.target_ds_id,
      resource_group_id: task.resource_group_id,
      scope_mode: c.source?.scope_mode || "selected_databases",
      database_rules:
        Array.isArray(c.source?.database_rules) && c.source.database_rules.length > 0
          ? c.source.database_rules.map((r: any) => ({
              ...(r.data_source_id != null ? { data_source_id: r.data_source_id } : {}),
              database: r.database || "",
              table_regex: r.table_regex || ".*",
              exclude_table_regex: r.exclude_table_regex || "",
            }))
          : [{ database: "", table_regex: ".*", exclude_table_regex: "" }],
      filtered_ops: c.source?.filtered_ops || [],
      read_mode: c.source?.read_mode || "full_and_incremental",
      startup_mode: c.source?.startup_position?.mode || "initial",
      startup_timestamp_ms: normalizeTimestampToSecondMs(
        c.source?.startup_position?.timestamp_ms,
      ),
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
      reconcile_schedule_interval_mins: rec.schedule_interval_mins ?? null,
      reconcile_source_filter: rec.source_filter || "",
      reconcile_target_filter: rec.target_filter || "",
      reconcile_lag_tolerance_secs: rec.lag_tolerance_secs ?? 120,
      reconcile_max_concurrency: rec.max_concurrency ?? 2,
      alert_rule_ids: Array.isArray(task.alert_rule_ids) ? task.alert_rule_ids : [],
      write_error_policy: c.runtime?.write_error_policy || "restart",
      column_not_match_policy: c.runtime?.column_not_match_policy || "stop",
      max_dirty_rows: c.runtime?.max_dirty_rows ?? 0,
      checkpoint_interval_secs: c.runtime?.checkpoint_interval_secs ?? 10,
      max_restart_attempts: c.runtime?.max_restart_attempts ?? -1,
      lag_alert_threshold_secs: c.runtime?.lag_alert_threshold_secs ?? 600,
      snapshot_parallelism: c.runtime?.snapshot_resource?.parallelism ?? 2,
      incremental_parallelism: c.runtime?.incremental_resource?.parallelism ?? 2,
    });
    setWizardSessionKey((k) => k + 1);
    setWizardOpen(true);
  };

  const saveWizard = async (andSubmit: boolean) => {
    if (!currentProjectId) return;
    let validatedVals: any;
    try {
      validatedVals = await form.validateFields();
    } catch (err: any) {
      const firstErr = err?.errorFields?.[0]?.errors?.[0];
      message.warning(firstErr || "请先补全必填项（任务名称、源数据源、目标数据源）");
      return;
    }
    const vals = { ...wizardInitialValues, ...form.getFieldsValue(true), ...validatedVals };
    const srcDs = dataSources.find((d) => d.id === vals.source_ds_id);
    const existingSource = editingTask?.config?.source || {};
    const existingRuntime = editingTask?.config?.runtime || {};

    const sourceAdv: Record<string, string> = {};
    const runtimeAdv: Record<string, string> = {};
    for (const row of advParams) {
      const k = row.key.trim();
      if (!k) continue;
      const v = k.startsWith("kafka.") || k.startsWith("json.") ? row.value.trim() : row.value;
      if (row.scope === "source") {
        if (v !== "" || !(k.startsWith("kafka.") || k.startsWith("json."))) {
          sourceAdv[k] = v;
        }
      }
      if (row.scope === "runtime") runtimeAdv[k] = row.value;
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
          scopeMode === "selected_databases"
            ? (Array.isArray(vals.database_rules) ? vals.database_rules : []).flatMap((r: any) =>
                String(r?.database || "")
                  .split(",")
                  .map((s: string) => s.trim())
                  .filter(Boolean)
                  .map((dbName: string) => ({
                    ...(r?.data_source_id != null ? { data_source_id: r.data_source_id } : {}),
                    database: dbName,
                    table_regex: String(r?.table_regex || "").trim() || ".*",
                    exclude_table_regex: String(r?.exclude_table_regex || "").trim() || null,
                  })),
              )
            : [],
        selected_tables:
          scopeMode === "selected_tables"
            ? selectedTables.map((t) => ({
                ...(t.data_source_id != null ? { data_source_id: t.data_source_id } : {}),
                database: t.database,
                table: t.table,
              }))
            : [],
        read_mode: vals.read_mode,
        startup_position: {
          mode: vals.startup_mode,
          timestamp_ms:
            vals.startup_mode === "timestamp"
              ? normalizeTimestampToSecondMs(vals.startup_timestamp_ms)
              : null,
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
        ...(existingSource.snapshot_fetch_size != null
          ? { snapshot_fetch_size: existingSource.snapshot_fetch_size }
          : {}),
        ...(existingSource.doris_incremental != null
          ? { doris_incremental: existingSource.doris_incremental }
          : {}),
        advanced_params: sourceAdv,
      },
      target: buildTargetConfigForApi(vals),
      reconcile: {
        enabled: Boolean(vals.reconcile_enabled),
        mode: vals.reconcile_mode || "row_count",
        schedule_cron: vals.reconcile_schedule_cron?.trim() || null,
        schedule_interval_mins:
          vals.reconcile_schedule_interval_mins != null &&
          Number(vals.reconcile_schedule_interval_mins) > 0
            ? Number(vals.reconcile_schedule_interval_mins)
            : null,
        source_filter: vals.reconcile_source_filter?.trim() || null,
        target_filter: vals.reconcile_target_filter?.trim() || null,
        lag_tolerance_secs: vals.reconcile_lag_tolerance_secs ?? 120,
        max_concurrency: vals.reconcile_max_concurrency ?? 2,
        table_overrides: editingTask?.config?.reconcile?.table_overrides || [],
      },
      runtime: {
        resource_alloc_mode: existingRuntime.resource_alloc_mode || "by_phase",
        snapshot_resource: {
          manager_spec: existingRuntime.snapshot_resource?.manager_spec ?? 1.0,
          worker_spec: existingRuntime.snapshot_resource?.worker_spec ?? 1.5,
          parallelism: vals.snapshot_parallelism ?? 2,
        },
        incremental_resource: {
          manager_spec: existingRuntime.incremental_resource?.manager_spec ?? 1.0,
          worker_spec: existingRuntime.incremental_resource?.worker_spec ?? 1.5,
          parallelism: vals.incremental_parallelism ?? 2,
        },
        checkpoint_interval_secs: vals.checkpoint_interval_secs ?? 10,
        write_error_policy: vals.write_error_policy || "restart",
        column_not_match_policy: vals.column_not_match_policy || "stop",
        max_dirty_rows: Number(vals.max_dirty_rows || 0),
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
      description: String(vals.description ?? "").trim() || null,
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
        setEditingTask(created);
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
    } catch (e: any) {
      message.error(e.message || `${label}失败`);
    }
  };

  const confirmTaskAction = (
    task: any,
    action: string,
    opts: {
      title: string;
      content: string;
      okText: string;
      label: string;
      danger?: boolean;
      body?: any;
    },
  ) => {
    modal.confirm({
      title: opts.title,
      content: opts.content,
      okText: opts.okText,
      cancelText: "取消",
      okButtonProps: opts.danger ? { danger: true } : undefined,
      onOk: () => taskAction(task, action, opts.label, opts.body),
    });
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
    let vals: any;
    try {
      vals = await importForm.validateFields();
    } catch {
      return;
    }
    let parsed: any;
    try {
      parsed = JSON.parse(vals.json_text);
    } catch {
      message.error("导入内容必须是合法 JSON");
      return;
    }
    setImporting(true);
    try {
      const srcDs = dataSources.find((d) => d.id === vals.source_ds_id);
      const tgtDs = dataSources.find((d) => d.id === vals.target_ds_id);
      const rawCfg = parsed.config || parsed;
      const normalizedConfig =
        rawCfg && typeof rawCfg === "object"
          ? {
              ...rawCfg,
              source:
                rawCfg.source && typeof rawCfg.source === "object"
                  ? {
                      ...rawCfg.source,
                      data_source_id: vals.source_ds_id,
                      ...(srcDs?.engine_type ? { engine_type: srcDs.engine_type } : {}),
                    }
                  : rawCfg.source,
              target:
                rawCfg.target && typeof rawCfg.target === "object"
                  ? {
                      ...rawCfg.target,
                      data_source_id: vals.target_ds_id,
                      ...(tgtDs?.engine_type ? { engine_type: tgtDs.engine_type } : {}),
                    }
                  : rawCfg.target,
            }
          : rawCfg;
      await api.post(`/api/v1/projects/${currentProjectId}/tasks/import`, {
        name: vals.name || parsed.name || "imported_realtime_task",
        description: parsed.description || "JSON 导入",
        sync_mode: "realtime",
        task_type: parsed.task_type || "whole_db",
        source_ds_id: vals.source_ds_id,
        target_ds_id: vals.target_ds_id,
        resource_group_id: resourceGroups[0]?.id,
        config: normalizedConfig,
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

  const openVersionDiff = async (taskId: number, fromVer: number, toVer: number) => {
    if (!currentProjectId) return;
    setDiffFrom(fromVer);
    setDiffTo(toVer);
    setDiffOpen(true);
    setDiffLoading(true);
    setDiffData(null);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/tasks/${taskId}/versions/diff?from=${fromVer}&to=${toVer}`,
      );
      setDiffData(res);
    } catch (e: any) {
      message.error(e.message || "加载版本差异失败");
    } finally {
      setDiffLoading(false);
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
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "14px 16px" } }}>
        <div className="rt-filter-bar">
          <div className="rt-filter-left">
            <Input
              size="small"
              allowClear
              prefix={<SearchOutlined style={{ color: "var(--rcdc-text-muted)" }} />}
              placeholder="搜索任务 ID / 名称 / 创建人…"
              value={searchKeyword}
              onChange={(e) => setSearchKeyword(e.target.value)}
              style={{ width: 215, height: 28 }}
            />
            <Select
              size="small"
              allowClear
              placeholder="同步链路"
              value={pipelineFilter}
              onChange={setPipelineFilter}
              style={{ width: 158 }}
              options={pipelineOptions}
            />
            <Select
              size="small"
              allowClear
              placeholder="运行状态"
              value={statusFilter}
              onChange={setStatusFilter}
              style={{ width: 126 }}
              options={Object.entries(STATUS_MAP).map(([val, meta]) => ({
                value: val,
                label: t(meta.labelKey),
              }))}
            />
            <Select
              size="small"
              value={publishFilter}
              onChange={setPublishFilter}
              style={{ width: 108 }}
              options={[
                { value: "all", label: "全部版本" },
                { value: "submitted", label: "已发布" },
                { value: "draft", label: "未发布草稿" },
              ]}
            />
            {hasActiveFilters && (
              <Button
                size="small"
                type="link"
                style={{ padding: "0 4px", fontSize: 12 }}
                onClick={() => {
                  setSearchKeyword("");
                  setPipelineFilter(undefined);
                  setStatusFilter(undefined);
                  setPublishFilter("all");
                }}
              >
                重置
              </Button>
            )}
            <span className="rt-filter-count">
              {hasActiveFilters
                ? `匹配 ${filteredTasks.length} / ${tasks.length} 条`
                : t("realtime.totalCount", { count: tasks.length })}
            </span>
          </div>
          <div className="rt-filter-right">
            {mergeableGroups.length > 0 && (
              <Dropdown
                trigger={["click"]}
                placement="bottomRight"
                menu={{
                  items: mergeableGroups.map((g) => {
                    const groupIds = g.tasks.map((x) => x.id);
                    const isGroupSelected =
                      selectedMergeIds.length === groupIds.length &&
                      groupIds.every((id) => selectedMergeIds.includes(id));
                    return {
                      key: g.key,
                      label: (
                        <div
                          style={{
                            display: "flex",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: 14,
                            minWidth: 240,
                          }}
                        >
                          <span style={{ fontWeight: isGroupSelected ? 600 : 400 }}>
                            {isGroupSelected ? "✓ " : ""}
                            {g.sourceDsName} → {g.targetDsName}
                          </span>
                          <Space size={4}>
                            <Tag style={{ margin: 0, fontSize: 11 }}>
                              {g.scopeMode === "selected_tables" ? "指定表" : "按库正则"}
                            </Tag>
                            <Tag color="blue" style={{ margin: 0, fontSize: 11 }}>
                              {g.tasks.length} 个
                            </Tag>
                          </Space>
                        </div>
                      ),
                      onClick: () => {
                        setSelectedMergeIds(isGroupSelected ? [] : groupIds);
                      },
                    };
                  }),
                }}
              >
                <Button size="small" icon={<MergeCellsOutlined />}>
                  可合并分组 ({mergeableGroups.length}) <DownOutlined style={{ fontSize: 10 }} />
                </Button>
              </Dropdown>
            )}
            {selectedMergeIds.length > 0 && (
              <>
                <Button
                  size="small"
                  type="link"
                  style={{ padding: "0 4px", fontSize: 12 }}
                  onClick={() => setSelectedMergeIds([])}
                >
                  清空
                </Button>
                <Tooltip
                  title={
                    selectedMergeIds.length >= 2
                      ? `合并已选的 ${selectedMergeIds.length} 个同源同目标实时任务为 1 个草稿`
                      : "至少勾选 2 个同源同目标任务即可合并"
                  }
                >
                  <Button
                    size="small"
                    icon={<MergeCellsOutlined />}
                    disabled={!canWriteTask || selectedMergeIds.length < 2}
                    type="primary"
                    onClick={() => setMergeModalOpen(true)}
                  >
                    合并任务 ({selectedMergeIds.length})
                  </Button>
                </Tooltip>
              </>
            )}
            <Button size="small" icon={<ReloadOutlined />} onClick={loadAll} loading={loading}>
              {t("common.refresh")}
            </Button>
            <Button size="small" icon={<SwapOutlined />} disabled={!canWriteTask} onClick={() => setMigrationOpen(true)}>
              迁移助手
            </Button>
            <Button size="small" icon={<UploadOutlined />} disabled={!canWriteTask} onClick={() => setImportOpen(true)}>
              {t("realtime.importJson")}
            </Button>
            <Button size="small" type="primary" icon={<PlusOutlined />} disabled={!canWriteTask} onClick={openCreateWizard}>
              {t("realtime.createBtn")}
            </Button>
          </div>
        </div>
        <Table
          className="rt-list-table"
          rowKey="id"
          size="small"
          loading={loading}
          dataSource={filteredTasks}
          rowSelection={{
            selectedRowKeys: selectedMergeIds,
            onChange: (keys) => {
              const ids = keys.map((k) => Number(k)).filter((n) => Number.isFinite(n));
              if (ids.length === 0) {
                setSelectedMergeIds([]);
                return;
              }
              const first = tasks.find((x) => x.id === ids[0]);
              const anchor = first ? getMergeGroupKey(first) : null;
              if (!anchor) {
                setSelectedMergeIds([]);
                return;
              }
              setSelectedMergeIds(
                ids.filter((id) => {
                  const row = tasks.find((x) => x.id === id);
                  return row && getMergeGroupKey(row) === anchor;
                }),
              );
            },
            getCheckboxProps: (r: any) => {
              const rowKey = getMergeGroupKey(r);
              if (!rowKey) {
                const isMulti =
                  Array.isArray(r?.config?.source?.extra_data_source_ids) &&
                  r.config.source.extra_data_source_ids.length > 0;
                return {
                  disabled: true,
                  title: isMulti
                    ? "多源分库分表合流任务暂不支持合并"
                    : "「全部库」同步范围任务无需合并",
                };
              }
              if (mergeAnchorKey && rowKey !== mergeAnchorKey) {
                return {
                  disabled: true,
                  title: "与已选任务的源/目标数据源或范围模式不一致，不可合并",
                };
              }
              return { disabled: false };
            },
          }}
          scroll={{ x: 1180 }}
          pagination={{
            pageSize: 12,
            showSizeChanger: true,
            size: "small",
            showTotal: (total) => t("datasources.paginationTotal", { total }),
          }}
          columns={[
            {
              title: "ID",
              dataIndex: "id",
              width: 44,
              align: "center",
              className: "rt-id-col",
              render: (id: number) => <span className="rt-id-cell">{id}</span>,
            },
            {
              title: "任务名称",
              dataIndex: "name",
              width: 225,
              render: (v: string, r: any) => (
                <div className="rt-task-cell">
                  <div className="rt-task-title-row">
                    <button
                      type="button"
                      className="rt-task-name-btn"
                      title={`${v}（点击查看配置详情）`}
                      onClick={() => openEditWizard(r, 5)}
                    >
                      {v}
                    </button>
                        {r.lock_username && (
                          <Tooltip
                            title={t("realtime.lockExpiresTip", { time: r.lock_expires_at || "-" })}
                          >
                            <span className="rt-lock-chip">
                              <LockOutlined style={{ fontSize: 10 }} />
                              {r.lock_username}
                            </span>
                          </Tooltip>
                        )}
                      </div>
                      {(r.description || r.creator_name) && (
                        <div className="rt-sub-meta" title={r.description || r.creator_name}>
                          {r.description || `创建人：${r.creator_name}`}
                        </div>
                      )}
                    </div>
                  ),
                },
                {
                  title: t("realtime.colPipeline"),
                  width: 178,
                  render: (_: any, r: any) => {
                    const srcDs = dsNameById.get(r.source_ds_id);
                    const tgtDs = dsNameById.get(r.target_ds_id);
                    const dsChain =
                      srcDs || tgtDs
                        ? `${srcDs || `#${r.source_ds_id}`} → ${tgtDs || `#${r.target_ds_id}`}`
                        : undefined;
                    return (
                      <Tooltip title={dsChain}>
                        <div>
                          <span className="rt-pipeline-cell">
                            <span>{formatEngineLabel(r.source_engine)}</span>
                            <span className="rt-pipeline-arrow">→</span>
                            <span>{formatEngineLabel(r.target_engine)}</span>
                          </span>
                          {dsChain && (
                            <div
                              className="rt-sub-meta"
                              style={{
                                maxWidth: 164,
                                overflow: "hidden",
                                textOverflow: "ellipsis",
                                whiteSpace: "nowrap",
                              }}
                            >
                              {dsChain}
                            </div>
                          )}
                        </div>
                      </Tooltip>
                    );
                  },
                },
                {
                  title: "同步范围",
                  width: 140,
                  render: (_: any, r: any) => {
                    const scope = formatSyncScope(r);
                    return (
                      <Tooltip title={scope.title}>
                        <div className="rt-scope-cell">{scope.text}</div>
                      </Tooltip>
                    );
                  },
                },
                {
                  title: t("common.status"),
                  dataIndex: "status",
                  width: 148,
                  render: (s: string, r: any) => {
                    const info = STATUS_MAP[s] || { tone: "neutral", labelKey: null };
                    const lr = r.latest_run;
                    const telem = lr?.telemetry;
                    const effLagMs = Number(
                      lr?.effective_business_lag_ms ?? lr?.business_lag_ms ?? 0,
                    );
                    const snapEta = telem?.snapshot_eta_secs;
                    const trend = telem?.lag_trend;
                    const catchupEta = telem?.catchup_eta_secs;
                    const hasUnpub = Boolean(
                      r.has_unpublished_changes ||
                        (r.published_version &&
                          Number(r.current_version || 0) > Number(r.published_version || 0)),
                    );
                    return (
                      <div className="rt-status-cell">
                        <div className="rt-status-top">
                          <span className={`ddp-ops-badge ddp-ops-badge--${info.tone}`}>
                            {info.labelKey ? t(info.labelKey) : s}
                          </span>
                          {r.auto_restarting && (
                            <span className="ddp-ops-badge ddp-ops-badge--amber">
                              退避重启中
                            </span>
                          )}
                          {r.is_submitted && (
                            <span className="rt-ver-pill">
                              v{r.published_version ?? r.current_version}
                            </span>
                          )}
                          {hasUnpub && (
                            <span className="rt-draft-chip">草稿 v{r.current_version}</span>
                          )}
                        </div>
                        {s === "running_snapshot" && snapEta && snapEta > 0 ? (
                          <div className="rt-sub-meta ddp-ops-text-indigo">
                            全量剩约 {formatDurationShort(snapEta)}
                          </div>
                        ) : (s === "running_incremental" || s === "paused" || s === "recovering") &&
                          effLagMs > 5000 ? (
                          <div
                            className={`rt-sub-meta ${
                              trend === "growing" ? "ddp-ops-text-red" : "ddp-ops-text-amber"
                            }`}
                          >
                            延迟 {lr?.lag_extrapolated ? "≈" : ""}
                            {formatLagCompact(effLagMs)}
                            {trend === "draining" && catchupEta
                              ? ` · 约 ${formatDurationShort(catchupEta)} 追平`
                              : ""}
                            {trend === "growing" ? " · 扩大中" : ""}
                          </div>
                        ) : null}
                      </div>
                    );
                  },
                },
                {
                  title: t("realtime.colMetrics"),
                  width: 175,
                  render: (_: any, r: any) => {
                    const lr = r.latest_run;
                    const cum = r.cumulative_metrics;
                    if (!lr && !cum) return <span className="rt-sub-meta">-</span>;
                    const rps = Math.round(Number(lr?.telemetry?.rows_per_sec || 0));
                    const totalWritten = Number(cum?.rows_written ?? lr?.rows_written ?? 0);
                    const effLagMs = Number(
                      lr?.effective_business_lag_ms ?? lr?.business_lag_ms ?? 0,
                    );
                    const rssMb = Number(lr?.rss_mb || 0);
                    const lagWarn = effLagMs > 60_000;
                    return (
                      <Tooltip
                        title={`实时速率 ${rps.toLocaleString()} 行/s · 累计写入 ${totalWritten.toLocaleString()} 行 · 业务延迟 ${formatLagCompact(effLagMs)} · RSS ${rssMb.toFixed(1)} MB`}
                      >
                        <div className="rt-metrics-cell">
                          <div className="rt-metrics-main">
                            {rps.toLocaleString()} 行/s · 累计 {formatCompactRows(totalWritten)}
                          </div>
                          <div
                            className={`rt-metrics-sub ${lagWarn ? "ddp-ops-text-amber" : ""}`}
                          >
                            延迟 {lr?.lag_extrapolated ? "≈" : ""}
                            {formatLagCompact(effLagMs)} · RSS {rssMb.toFixed(1)} MB
                          </div>
                        </div>
                      </Tooltip>
                    );
                  },
                },
                {
                  title: "运行节点 / 更新时间",
                  width: 158,
                  render: (_: any, r: any) => {
                    const nodeText =
                      r.assigned_node_name ||
                      (r.assigned_node_id ? `#${r.assigned_node_id}` : "未分配");
                    const ts = formatTimeCompact(r.last_run_at || r.updated_at || r.created_at);
                    return (
                      <div className="rt-node-cell">
                        <div
                          className={`rt-node-name ${
                            !r.assigned_node_name && !r.assigned_node_id ? "ddp-ops-text-muted" : ""
                          }`}
                          title={nodeText}
                        >
                          {nodeText}
                        </div>
                        <div className="rt-sub-meta">{ts}</div>
                      </div>
                    );
                  },
                },
                {
                  title: t("common.actions"),
                  width: 168,
                  align: "center",
                  fixed: "right",
                  render: (_: any, r: any) => {
                    const active = ACTIVE_LIST_STATUSES.has(r.status);
                    const isRunning = ["running", "running_snapshot", "running_incremental"].includes(
                      r.status,
                    );
                    const isPaused = r.status === "paused";
                    const isRecovering = r.status === "recovering";
                    const isPausing = r.status === "pausing";
                    const isFailed = r.status === "failed";
                    const isDraft = r.status === "draft";
                    const isLockedByMe = r.lock_user_id && user && r.lock_user_id === user.id;
                    const hasUnpub = Boolean(
                      !r.is_submitted ||
                        r.has_unpublished_changes ||
                        (r.published_version &&
                          Number(r.current_version || 0) > Number(r.published_version || 0)),
                    );

                    return (
                      <div className="rt-row-actions">
                        {isRunning ? (
                          <button
                            type="button"
                            className="rt-action-link rt-action-link--warn"
                            disabled={!canOperateTask}
                            onClick={() =>
                              confirmTaskAction(r, "pause", {
                                title: "确认暂停实时同步任务？",
                                content: `任务「${r.name}」将落盘当前同步位点并平滑停止消费，暂停期间同步延迟会持续增长。`,
                                okText: "确认暂停",
                                label: t("realtime.pauseBtn"),
                              })
                            }
                          >
                            {t("realtime.pauseBtn")}
                          </button>
                        ) : isPaused || isRecovering ? (
                          <button
                            type="button"
                            className="rt-action-link"
                            disabled={!canOperateTask}
                            onClick={() =>
                              confirmTaskAction(r, "resume", {
                                title: "确认恢复实时同步任务？",
                                content: `将从上次保存的 Checkpoint 位点恢复任务「${r.name}」的实时同步。`,
                                okText: "确认恢复",
                                label: t("realtime.resumeBtn"),
                              })
                            }
                          >
                            {t("realtime.resumeBtn")}
                          </button>
                        ) : (
                          <button
                            type="button"
                            className="rt-action-link"
                            disabled={!canOperateTask || isDraft || isPausing || r.status === "starting"}
                            title={isDraft ? "请先提交发布后再启动任务" : undefined}
                            onClick={() =>
                              confirmTaskAction(r, "start", {
                                title: "确认启动实时同步任务？",
                                content: `将调度运行节点拉起任务「${r.name}」并按线上已发布版本开始同步。`,
                                okText: "确认启动",
                                label: t("common.start"),
                              })
                            }
                          >
                            {t("common.start")}
                          </button>
                        )}
                        <button
                          type="button"
                          className="rt-action-link"
                          onClick={() => {
                            setOpsTaskId(r.id);
                            setOpsOpen(true);
                          }}
                        >
                          {t("realtime.opsBtn")}
                        </button>
                        <button
                          type="button"
                          className="rt-action-link"
                          onClick={() => openEditWizard(r, active || !canWriteTask ? 5 : 0)}
                        >
                          {active || !canWriteTask ? "查看" : t("common.edit")}
                        </button>
                        <Dropdown
                          placement="bottomRight"
                          menu={{
                            items: [
                              ...(hasUnpub
                                ? [
                                    {
                                      key: "submit",
                                      icon: <CheckOutlined />,
                                      label: t("realtime.submitRelease"),
                                      disabled: !canWriteTask,
                                      onClick: () =>
                                        confirmTaskAction(r, "submit", {
                                          title: "确认提交发布任务版本？",
                                          content: `将当前草稿 v${r.current_version} 发布为任务「${r.name}」的线上版本，后续启动或重启将按新版本生效。`,
                                          okText: "确认发布",
                                          label: t("realtime.wizardPublish"),
                                        }),
                                    },
                                  ]
                                : []),
                              ...(isRunning || r.status === "starting" || isPaused
                                ? [
                                    {
                                      key: "restart",
                                      icon: <RollbackOutlined />,
                                      label: "重启任务",
                                      disabled: !canOperateTask,
                                      onClick: () =>
                                        confirmTaskAction(r, "restart", {
                                          title: "确认重启实时同步任务？",
                                          content: `将停止当前 Worker 并重新拉起任务「${r.name}」（从最新 Checkpoint 续传），重启期间同步会短暂中断。`,
                                          okText: "确认重启",
                                          label: "重启",
                                        }),
                                    },
                                  ]
                                : []),
                              ...(isFailed
                                ? [
                                    {
                                      key: "pause",
                                      icon: <PauseCircleOutlined />,
                                      label: t("realtime.pauseBtn"),
                                      disabled: !canOperateTask,
                                      onClick: () =>
                                        confirmTaskAction(r, "pause", {
                                          title: "确认暂停实时同步任务？",
                                          content: `任务「${r.name}」当前处于异常状态，暂停后将立即终止后台自动重启与频繁重启告警，保留当前同步位点并置为已暂停。`,
                                          okText: "确认暂停",
                                          label: t("realtime.pauseBtn"),
                                        }),
                                    },
                                  ]
                                : []),
                              ...(active || isPaused || isFailed
                                ? [
                                    {
                                      key: "stop",
                                      icon: <StopOutlined />,
                                      label: t("realtime.stopTask"),
                                      danger: true,
                                      disabled: !canOperateTask,
                                      onClick: () =>
                                        confirmTaskAction(r, "stop", {
                                          title: "确认停止实时同步任务？",
                                          content: isFailed
                                            ? `停止后将立即终止任务「${r.name}」的异常自动重启并彻底下线，不再继续拉起或触发频繁重启告警，后续须手动点击「启动」。`
                                            : `停止后任务「${r.name}」将下线，故障恢复不会自动拉起，后续需手动点击「启动」。`,
                                          okText: "确认停止",
                                          label: t("common.stop"),
                                          danger: true,
                                        }),
                                    },
                                  ]
                                : []),
                              {
                                key: "precheck",
                                icon: <SafetyCertificateOutlined />,
                                label: "启动前兼容预检",
                                onClick: () => setPrecheckTarget(r),
                              },
                              {
                                key: "lock",
                                icon: r.lock_username ? <UnlockOutlined /> : <LockOutlined />,
                                label: r.lock_username
                                  ? t("realtime.releaseLock")
                                  : t("realtime.acquireLock"),
                                disabled:
                                  !canWriteTask ||
                                  Boolean(
                                    r.lock_username && !isLockedByMe && !user?.is_super_admin,
                                  ),
                                onClick: () =>
                                  taskAction(
                                    r,
                                    r.lock_username ? "unlock" : "lock",
                                    r.lock_username
                                      ? t("realtime.releaseLock")
                                      : t("realtime.acquireLock"),
                                  ),
                              },
                              {
                                key: "export",
                                icon: <DownloadOutlined />,
                                label: t("realtime.exportJson"),
                                onClick: () => handleExportTask(r),
                              },
                              {
                                key: "copy",
                                icon: <CopyOutlined />,
                                label: t("realtime.cloneTask"),
                                disabled: !canWriteTask,
                                onClick: () => taskAction(r, "copy", t("common.copy")),
                              },
                              { type: "divider" },
                              {
                                key: "delete",
                                icon: <DeleteOutlined />,
                                label: t("realtime.deleteTask"),
                                danger: true,
                                disabled: !canWriteTask || active,
                                onClick: () => {
                                  modal.confirm({
                                    title: t("realtime.deleteConfirmTitle", { name: r.name }),
                                    content: "删除后将无法恢复。",
                                    okText: "确认删除",
                                    cancelText: "取消",
                                    okButtonProps: { danger: true },
                                    onOk: async () => {
                                      try {
                                        await api.delete(
                                          `/api/v1/projects/${currentProjectId}/tasks/${r.id}`,
                                        );
                                        message.success("已删除");
                                        loadAll();
                                      } catch (e: any) {
                                        message.error(e.message || "删除失败");
                                      }
                                    },
                                  });
                                },
                              },
                            ],
                          }}
                        >
                          <button type="button" className="rt-action-more" aria-label="更多操作">
                            <EllipsisOutlined />
                          </button>
                        </Dropdown>
                      </div>
                    );
                  },
                },
              ]}
            />
          </Card>

      {/* Realtime Task Create / Edit / Config Preview Drawer (50vw Half-Screen) */}
      <Drawer
        title={null}
        closable={false}
        open={wizardOpen}
        onClose={() => setWizardOpen(false)}
        width="50vw"
        styles={{
          header: { display: "none" },
          body: {
            padding: 0,
            display: "flex",
            flexDirection: "column",
            height: "100%",
            overflow: "hidden",
          },
        }}
      >
        <RealtimeTaskWizard
          key={wizardSessionKey}
          drawerMode
          form={form}
          initialValues={wizardInitialValues}
          step={step}
          setStep={setStep}
          editingTask={editingTask}
          saving={saving}
          currentProjectId={currentProjectId}
          dataSources={dataSources}
          resourceGroups={resourceGroups}
          alertRules={alertRules}
          paramCatalog={paramCatalog}
          srcNamespaces={srcNamespaces}
          pickerNs={pickerNs}
          srcTables={srcTables}
          catalogLoading={catalogLoading}
          selectedTables={selectedTables}
          setSelectedTables={setSelectedTables}
          tableOverrides={tableOverrides}
          setTableOverrides={setTableOverrides}
          globalFieldMappings={globalFieldMappings}
          setGlobalFieldMappings={setGlobalFieldMappings}
          overrideMapperIdx={overrideMapperIdx}
          setOverrideMapperIdx={setOverrideMapperIdx}
          previewItems={previewItems}
          setPreviewItems={setPreviewItems}
          previewLoading={previewLoading}
          batchCreating={batchCreating}
          advParams={advParams}
          setAdvParams={setAdvParams}
          onLoadSourceNamespaces={loadSourceNamespaces}
          onLoadSourceTables={loadSourceTables}
          onPreviewMapping={handlePreviewMapping}
          onBatchCreateTables={handleBatchCreateTables}
          onShowDdl={(ddl) => setDdlModalText(ddl)}
          onInsertParamFromCatalog={insertParamFromCatalog}
          onSave={saveWizard}
          onBack={() => setWizardOpen(false)}
          onOpenOps={
            editingTask
              ? () => {
                  const tid = editingTask.id;
                  setWizardOpen(false);
                  setOpsTaskId(tid);
                  setOpsOpen(true);
                }
              : undefined
          }
        />
      </Drawer>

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
                  options={dataSources
                    .filter((d) => d.allowed_role !== "target_only")
                    .map((d) => ({
                      value: d.id,
                      label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                    }))}
                />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="target_ds_id" label="绑定目标数据源" rules={[{ required: true }]}>
                <Select
                  options={dataSources
                    .filter((d) => d.allowed_role !== "source_only")
                    .map((d) => ({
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

      {/* Realtime Ops Drawer (DDP Replica Layout & Interactions, 50vw Half-Screen) */}
      <Drawer
        title={null}
        closable={false}
        open={opsOpen}
        onClose={() => setOpsOpen(false)}
        width="50vw"
        styles={{
          header: { display: "none" },
          body: {
            padding: 0,
            display: "flex",
            flexDirection: "column",
            height: "100%",
            overflow: "hidden",
          },
        }}
      >
        <RealtimeOpsDrawer
          projectId={currentProjectId}
          taskId={opsTaskId}
          open={opsOpen}
          onClose={() => setOpsOpen(false)}
          onChanged={loadAll}
          onOpenEdit={(target) => {
            const matched = tasks.find((x) => x.id === target.id);
            if (matched) {
              openEditWizard(matched, ACTIVE_LIST_STATUSES.has(matched.status) ? 5 : 0);
            } else if (currentProjectId) {
              api
                .get(`/api/v1/projects/${currentProjectId}/tasks/${target.id}`)
                .then((res) => {
                  openEditWizard(res, ACTIVE_LIST_STATUSES.has(res.status) ? 5 : 0);
                })
                .catch((e: any) => message.error(e?.message || "加载任务详情失败"));
            }
          }}
          onOpenVersionDiff={openVersionDiff}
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

      <TaskPrecheckModal
        projectId={currentProjectId}
        taskId={precheckTarget?.id ?? null}
        taskName={precheckTarget?.name}
        open={Boolean(precheckTarget)}
        onClose={() => setPrecheckTarget(null)}
        onProceedStart={
          canOperateTask &&
          precheckTarget &&
          !ACTIVE_LIST_STATUSES.has(precheckTarget.status) &&
          precheckTarget.status !== "draft"
            ? async () => {
                try {
                  await api.post(
                    `/api/v1/projects/${currentProjectId}/tasks/${precheckTarget.id}/start`,
                    {},
                  );
                  message.success("任务启动指令已下发");
                  loadAll();
                } catch (e: any) {
                  message.error(e.message || "启动任务失败");
                }
              }
            : undefined
        }
      />

      <RealtimeMergeModal
        open={mergeModalOpen}
        projectId={currentProjectId}
        taskIds={selectedMergeIds}
        resourceGroups={resourceGroups}
        onClose={() => setMergeModalOpen(false)}
        onMerged={(createdTask, summary) => {
          setMergeModalOpen(false);
          setSelectedMergeIds([]);
          message.success(
            `已生成合并草稿「${createdTask?.name || ""}」（共 ${
              summary?.selected_table_count || summary?.database_rule_count || 0
            } 项），原任务未受影响`,
          );
          loadAll();
          if (createdTask?.id) {
            openEditWizard(createdTask, 5);
          }
        }}
      />

      <MigrationAssistantModal
        open={migrationOpen}
        projectId={currentProjectId}
        defaultSyncMode="realtime"
        onClose={() => setMigrationOpen(false)}
        onImported={() => {
          loadAll();
        }}
      />
    </div>
  );
};
