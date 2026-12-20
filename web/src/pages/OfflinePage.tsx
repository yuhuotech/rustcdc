import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AutoComplete,
  App as AntdApp,
  Button,
  Card,
  Col,
  DatePicker,
  Drawer,
  Dropdown,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Row,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Tooltip,
} from "antd";
import {
  BranchesOutlined,
  CheckOutlined,
  CloseOutlined,
  CopyOutlined,
  DeleteOutlined,
  EllipsisOutlined,
  HistoryOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
  SearchOutlined,
  SendOutlined,
  SwapOutlined,
  TableOutlined,
  ThunderboltOutlined,
  UnorderedListOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { FieldMapperEditor, type FieldMappingRow } from "../components/FieldMapperEditor";
import {
  KAFKA_DECODE_KEYS,
  KafkaDecodeConfigCard,
  readKafkaDecodeParams,
  stripKafkaDecodeAliasKeys,
  type KafkaDecodeKey,
} from "../components/KafkaDecodeConfigCard";
import { MigrationAssistantModal } from "../components/MigrationAssistantModal";
import { SourceTablePicker, type TableRefItem } from "../components/SourceTablePicker";
import { TaskPrecheckModal } from "../components/TaskPrecheckModal";
import { useAuth } from "../context/AuthContext";
import { useTabs } from "../context/TabsContext";
import { useI18n } from "../i18n";
import { formatLocalDateTime, formatLocalMonthDayTime } from "../utils/time";

type OfflineEditorTab = "basic" | "mapping" | "schedule" | "script" | "preview";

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
  cos: "COS / S3",
  s3: "S3",
  snowflake: "Snowflake",
  stream: "Stream",
  file: "File / FTP / SFTP",
};

const CYCLE_LABELS: Record<string, string> = {
  minute: "每5分钟",
  hour: "每小时",
  day: "每天",
  week: "每周",
  month: "每月",
};

const RUN_STATUS_META: Record<string, { label: string; tone: string }> = {
  success: { label: "成功", tone: "emerald" },
  failed: { label: "失败", tone: "red" },
  running: { label: "运行中", tone: "indigo" },
  pending: { label: "排队中", tone: "cyan" },
  cancelled: { label: "已取消", tone: "neutral" },
  killed: { label: "已终止", tone: "amber" },
};

function formatEngineLabel(engine?: string | null): string {
  if (!engine) return "-";
  return ENGINE_SHORT_LABELS[engine.toLowerCase()] || engine;
}

function formatCompactRows(n: number): string {
  if (n >= 100_000_000) return `${(n / 100_000_000).toFixed(2)}亿`;
  if (n >= 10_000) return `${(n / 10_000).toFixed(1)}万`;
  return n.toLocaleString();
}

function formatTimeShort(ts?: string | null): string {
  return formatLocalDateTime(ts);
}

function formatScheduleBrief(sched: any): string {
  if (!sched) return "手动 / 单次";
  if (sched.cron_expression) return `Cron: ${sched.cron_expression}`;
  if (sched.schedule_type === "once") return "仅手动 / 单次";
  const cLabel = CYCLE_LABELS[sched.cycle] || sched.cycle || "每天";
  return sched.execution_time ? `${cLabel} ${sched.execution_time}` : cLabel;
}

export const OfflinePage: React.FC = () => {
  const { currentProjectId, hasProjectPerm } = useAuth();
  const canWriteTask = hasProjectPerm("task:write");
  const canOperateTask = hasProjectPerm("task:operate");
  const { dataRevision, notifyDataChanged } = useTabs();
  const { t } = useI18n();
  const { message, modal } = AntdApp.useApp();
  const [tasks, setTasks] = useState<any[]>([]);
  const [dataSources, setDataSources] = useState<any[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // List Filters (aligned with RealtimePage)
  const [searchKeyword, setSearchKeyword] = useState("");
  const [pipelineFilter, setPipelineFilter] = useState<string | undefined>(undefined);
  const [scheduleFilter, setScheduleFilter] = useState<string>("all");
  const [runStatusFilter, setRunStatusFilter] = useState<string | undefined>(undefined);

  // Offline Editor / Preview Drawer (50vw)
  const [editorOpen, setEditorOpen] = useState(false);
  const [editorTab, setEditorTab] = useState<OfflineEditorTab>("basic");
  const [editing, setEditing] = useState<any | null>(null);
  const [editorInitialVals, setEditorInitialVals] = useState<Record<string, any>>({});
  const [saving, setSaving] = useState(false);
  const [configMode, setConfigMode] = useState<"form" | "script">("form");
  const [scriptText, setScriptText] = useState<string>("");
  const [form] = Form.useForm();
  const [fieldMappings, setFieldMappings] = useState<FieldMappingRow[]>([]);

  const watchedVals = Form.useWatch([], form);
  const allVals = useMemo(
    () => ({ ...editorInitialVals, ...(watchedVals || {}) }),
    [editorInitialVals, watchedVals],
  );
  const watchSrcDsId = allVals.source_ds_id;
  const watchSrcDb = allVals.source_db;
  const watchSrcTable = allVals.source_table;
  const watchTgtDsId = allVals.target_ds_id;
  const watchTgtDb = allVals.target_db;
  const watchTgtTable = allVals.target_table;
  const watchWhereClause = allVals.where_clause;

  // Live Catalog discovery states for Source & Target
  const [srcNamespaces, setSrcNamespaces] = useState<string[]>([]);
  const [srcTables, setSrcTables] = useState<string[]>([]);
  const [tgtNamespaces, setTgtNamespaces] = useState<string[]>([]);
  const [tgtTables, setTgtTables] = useState<string[]>([]);
  const [probingSide, setProbingSide] = useState<"source" | "target" | null>(null);
  const [kafkaDecodeParams, setKafkaDecodeParams] = useState<Record<string, string>>({});
  const [baseSourceAdv, setBaseSourceAdv] = useState<Record<string, any>>({});
  const [baseTargetAdv, setBaseTargetAdv] = useState<Record<string, any>>({});
  const loadSeqRef = useRef(0);

  // Backfill Modal
  const [backfillOpen, setBackfillOpen] = useState(false);
  const [backfillTask, setBackfillTask] = useState<any | null>(null);
  const [backfillRange, setBackfillRange] = useState<[any, any] | null>(null);

  // Batch Create Modal (using dual-pane SourceTablePicker) & History Drawer
  const [batchOpen, setBatchOpen] = useState(false);
  const [batchForm] = Form.useForm();
  const [batchSelectedTables, setBatchSelectedTables] = useState<TableRefItem[]>([]);
  const [batchSubmitting, setBatchSubmitting] = useState(false);
  const watchBatchSrcDsId = Form.useWatch("source_ds_id", batchForm);

  const [batchJobsOpen, setBatchJobsOpen] = useState(false);
  const [batchJobs, setBatchJobs] = useState<any[]>([]);
  const [batchJobsLoading, setBatchJobsLoading] = useState(false);

  // Version History Drawer & Diff Modal
  const [verOpen, setVerOpen] = useState(false);
  const [verTask, setVerTask] = useState<any | null>(null);
  const [migrationOpen, setMigrationOpen] = useState(false);
  const [versions, setVersions] = useState<any[]>([]);
  const [diffOpen, setDiffOpen] = useState(false);
  const [diffData, setDiffData] = useState<any | null>(null);
  const [diffLabel, setDiffLabel] = useState<string>("");
  const [precheckTarget, setPrecheckTarget] = useState<any | null>(null);

  const loadAll = useCallback(async () => {
    if (!currentProjectId) return;
    const seq = ++loadSeqRef.current;
    setLoading(true);
    try {
      const [tRes, dsRes, rgRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/tasks?sync_mode=offline`),
        api.get(`/api/v1/projects/${currentProjectId}/data-sources`),
        api.get("/api/v1/resource-groups"),
      ]);
      if (seq !== loadSeqRef.current) return;
      setTasks(tRes.items || []);
      setDataSources(dsRes.items || []);
      setResourceGroups(rgRes.items || []);
    } catch (e: any) {
      if (seq !== loadSeqRef.current) return;
      message.error(e.message || "加载离线任务失败");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    loadSeqRef.current += 1;
    setEditorOpen(false);
    setEditing(null);
    setBackfillOpen(false);
    setBackfillTask(null);
    setBatchOpen(false);
    setBatchJobsOpen(false);
    setVerOpen(false);
    setVerTask(null);
    setDiffOpen(false);
    setMigrationOpen(false);
    setPrecheckTarget(null);
  }, [currentProjectId]);

  useEffect(() => {
    loadAll();
    return () => {
      loadSeqRef.current += 1;
    };
  }, [loadAll, dataRevision.datasources]);

  const dsNameById = useMemo(() => {
    const map = new Map<number, string>();
    for (const ds of dataSources) map.set(ds.id, ds.name);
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
      if (scheduleFilter === "active" && !item.is_submitted) return false;
      if (scheduleFilter === "draft" && item.is_submitted) return false;
      if (runStatusFilter) {
        const st = item.latest_run?.status;
        if (runStatusFilter === "none" ? Boolean(st) : st !== runStatusFilter) return false;
      }
      if (kw) {
        const srcFull = `${item.config?.source?.database || ""}.${item.config?.source?.table || ""}`;
        const tgtFull = `${item.config?.target?.database || ""}.${item.config?.target?.table || ""}`;
        const hay = `${item.id ?? ""} ${item.name || ""} ${srcFull} ${tgtFull} ${item.creator_name || ""} ${item.description || ""}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [tasks, searchKeyword, pipelineFilter, scheduleFilter, runStatusFilter]);

  const hasActiveFilters = Boolean(
    searchKeyword.trim() || pipelineFilter || scheduleFilter !== "all" || runStatusFilter,
  );

  const buildConfigAndScheduleFromForm = (v: any) => {
    const srcDs = dataSources.find((d) => d.id === v.source_ds_id);
    const tgtDs = dataSources.find((d) => d.id === v.target_ds_id);
    const sourceAdv: Record<string, any> = {
      ...baseSourceAdv,
    };
    if (srcDs?.engine_type === "kafka") {
      for (const k of KAFKA_DECODE_KEYS) {
        stripKafkaDecodeAliasKeys(sourceAdv, k);
        const val = (kafkaDecodeParams[k] || "").trim();
        if (val) {
          sourceAdv[k] = val;
        }
      }
    }
    const targetAdv: Record<string, any> = {
      ...baseTargetAdv,
    };
    if (v.atomic_swap) {
      targetAdv["sink.atomic-swap"] = "true";
    } else {
      delete targetAdv["sink.atomic-swap"];
    }
    if (v.doris_atomic_partition_overwrite) {
      targetAdv["autoPartitionOverwriteMode"] = "atomic";
      if (v.doris_overwrite_partitions?.trim()) {
        targetAdv["doris.overwrite.partitions"] = v.doris_overwrite_partitions.trim();
      } else {
        delete targetAdv["doris.overwrite.partitions"];
      }
    } else {
      delete targetAdv["autoPartitionOverwriteMode"];
      delete targetAdv["doris.overwrite.partitions"];
    }
    return {
      config: {
        source: {
          engine_type: srcDs?.engine_type || "mysql",
          data_source_id: v.source_ds_id,
          database: v.source_db,
          table: v.source_table,
          split_pk: v.split_pk || null,
          split_factor: v.split_factor ? Number(v.split_factor) : null,
          where_clause: v.where_clause || null,
          row_filter: v.row_filter?.trim() || null,
          custom_sql: v.custom_sql?.trim() || null,
          mandatory_encoding: v.mandatory_encoding?.trim() || null,
          advanced_params: sourceAdv,
        },
        target: {
          engine_type: tgtDs?.engine_type || "doris",
          data_source_id: v.target_ds_id,
          database: v.target_db,
          table: v.target_table,
          write_mode: v.write_mode,
          truncate_before_write: Boolean(v.truncate_before_write),
          auto_create_table: Boolean(v.auto_create_table),
          empty_as_null: Boolean(v.empty_as_null),
          pre_sql: v.pre_sql || null,
          post_sql: v.post_sql || null,
          advanced_params: targetAdv,
        },
        field_mappings: fieldMappings,
        channel: {
          concurrency: v.concurrency || 2,
          dirty_threshold: v.dirty_threshold || 0,
          rate_limit: v.rate_limit ?? -1,
          rate_limit_rows_per_sec:
            v.rate_limit_rows_per_sec > 0 ? Number(v.rate_limit_rows_per_sec) : null,
          rate_limit_mb_per_sec:
            v.rate_limit_mb_per_sec > 0 ? Number(v.rate_limit_mb_per_sec) : null,
          batch_byte_size_mb: v.batch_byte_size_mb ?? 32,
          channel_queue_capacity: v.channel_queue_capacity ?? 4,
          split_max_retries: v.split_max_retries ?? 3,
        },
      },
      schedule: {
        schedule_type: v.schedule_type,
        cycle: v.cycle,
        execution_time: v.execution_time,
        cron_expression: v.cron_expression || null,
        self_dependency: v.self_dependency,
        max_retries: v.max_retries ?? 3,
        retry_wait_minutes: editing?.schedule?.retry_wait_minutes ?? 5,
        callback_webhook_url: v.callback_webhook_url?.trim() || null,
        callback_webhook_secret: v.callback_webhook_secret?.trim() || null,
      },
    };
  };

  const openEditor = (task?: any, initialTab?: OfflineEditorTab) => {
    setEditing(task || null);
    setSrcNamespaces([]);
    setSrcTables([]);
    setTgtNamespaces([]);
    setTgtTables([]);
    form.resetFields();

    if (task) {
      const c = task.config || {};
      const s = task.schedule || {};
      const atomicSwap =
        c.target?.advanced_params?.["sink.atomic-swap"] === "true" ||
        c.target?.advanced_params?.["sink.atomic-swap"] === true;
      const dorisAtomicPart =
        String(c.target?.advanced_params?.["autoPartitionOverwriteMode"] || "").toLowerCase() ===
        "atomic";
      const dorisOverwritePartitions =
        c.target?.advanced_params?.["doris.overwrite.partitions"] || "";
      const vals = {
        name: task.name,
        description: task.description || "",
        source_ds_id: task.source_ds_id,
        target_ds_id: task.target_ds_id,
        resource_group_id: task.resource_group_id,
        source_db: c.source?.database,
        source_table: c.source?.table,
        split_pk: c.source?.split_pk,
        split_factor: c.source?.split_factor ?? undefined,
        where_clause: c.source?.where_clause,
        row_filter: c.source?.row_filter || "",
        custom_sql: c.source?.custom_sql || "",
        mandatory_encoding: c.source?.mandatory_encoding || "",
        target_db: c.target?.database,
        target_table: c.target?.table,
        write_mode: c.target?.write_mode || "upsert",
        truncate_before_write: Boolean(c.target?.truncate_before_write),
        auto_create_table: c.target?.auto_create_table ?? true,
        empty_as_null: Boolean(c.target?.empty_as_null),
        atomic_swap: atomicSwap,
        doris_atomic_partition_overwrite: dorisAtomicPart,
        doris_overwrite_partitions: dorisOverwritePartitions,
        pre_sql: c.target?.pre_sql,
        post_sql: c.target?.post_sql,
        concurrency: c.channel?.concurrency || 2,
        dirty_threshold: c.channel?.dirty_threshold || 0,
        rate_limit: c.channel?.rate_limit ?? -1,
        rate_limit_rows_per_sec: c.channel?.rate_limit_rows_per_sec ?? undefined,
        rate_limit_mb_per_sec: c.channel?.rate_limit_mb_per_sec ?? undefined,
        batch_byte_size_mb: c.channel?.batch_byte_size_mb ?? 32,
        channel_queue_capacity: c.channel?.channel_queue_capacity ?? 4,
        split_max_retries: c.channel?.split_max_retries ?? 3,
        schedule_type: s.schedule_type || "periodic",
        cycle: s.cycle || "day",
        execution_time: s.execution_time || "01:00",
        cron_expression: s.cron_expression || "",
        self_dependency: s.self_dependency || "serial_on_success",
        max_retries: s.max_retries ?? 3,
        callback_webhook_url: s.callback_webhook_url || "",
        callback_webhook_secret: s.callback_webhook_secret || "",
      };
      setEditorInitialVals(vals);
      form.setFieldsValue(vals);
      setFieldMappings(c.field_mappings || []);
      setBaseSourceAdv({ ...(c.source?.advanced_params || {}) });
      setBaseTargetAdv({ ...(c.target?.advanced_params || {}) });
      setKafkaDecodeParams(readKafkaDecodeParams(c.source?.advanced_params));
      const mode = task.config_mode === "script" ? "script" : "form";
      setConfigMode(mode);
      setScriptText(JSON.stringify({ config: c, schedule: s }, null, 2));
      setEditorTab(initialTab || (mode === "script" ? "script" : "basic"));
    } else {
      const defaults = {
        name: "",
        description: "",
        resource_group_id: resourceGroups[0]?.id,
        write_mode: "upsert",
        truncate_before_write: false,
        auto_create_table: true,
        empty_as_null: false,
        atomic_swap: false,
        doris_atomic_partition_overwrite: false,
        doris_overwrite_partitions: "",
        concurrency: 2,
        dirty_threshold: 0,
        rate_limit: -1,
        batch_byte_size_mb: 32,
        channel_queue_capacity: 4,
        split_max_retries: 3,
        schedule_type: "periodic",
        cycle: "day",
        execution_time: "01:00",
        self_dependency: "serial_on_success",
        max_retries: 3,
      };
      setEditorInitialVals(defaults);
      form.setFieldsValue(defaults);
      setFieldMappings([]);
      setBaseSourceAdv({});
      setBaseTargetAdv({});
      setKafkaDecodeParams({});
      setConfigMode("form");
      setScriptText("{}");
      setEditorTab(initialTab || "basic");
    }
    setEditorOpen(true);
  };

  const switchEditorTab = (nextTab: OfflineEditorTab) => {
    if (nextTab === editorTab) return;
    // Sync form -> script when entering JSON script tab
    if (nextTab === "script" && configMode === "form") {
      const v = { ...editorInitialVals, ...form.getFieldsValue(true) };
      const { config, schedule } = buildConfigAndScheduleFromForm(v);
      setScriptText(JSON.stringify({ config, schedule }, null, 2));
      setConfigMode("script");
      setEditorTab("script");
      return;
    }
    // Sync script -> form when leaving script tab or switching into a form tab from preview in script mode
    const enteringFormTab =
      nextTab === "basic" || nextTab === "mapping" || nextTab === "schedule";
    if (
      (configMode === "script" && enteringFormTab) ||
      (editorTab === "script" && nextTab !== "script")
    ) {
      try {
        const parsed = JSON.parse(scriptText || "{}");
        const c = parsed.config || {};
        const s = parsed.schedule || {};
        const synced = {
          source_db: c.source?.database,
          source_table: c.source?.table,
          split_pk: c.source?.split_pk,
          split_factor: c.source?.split_factor ?? undefined,
          where_clause: c.source?.where_clause,
          row_filter: c.source?.row_filter || "",
          custom_sql: c.source?.custom_sql || "",
          mandatory_encoding: c.source?.mandatory_encoding || "",
          target_db: c.target?.database,
          target_table: c.target?.table,
          write_mode: c.target?.write_mode || "upsert",
          truncate_before_write: Boolean(c.target?.truncate_before_write),
          auto_create_table: c.target?.auto_create_table ?? true,
          empty_as_null: Boolean(c.target?.empty_as_null),
          atomic_swap:
            c.target?.advanced_params?.["sink.atomic-swap"] === "true" ||
            c.target?.advanced_params?.["sink.atomic-swap"] === true,
          doris_atomic_partition_overwrite:
            String(c.target?.advanced_params?.["autoPartitionOverwriteMode"] || "").toLowerCase() ===
            "atomic",
          doris_overwrite_partitions:
            c.target?.advanced_params?.["doris.overwrite.partitions"] || "",
          pre_sql: c.target?.pre_sql,
          post_sql: c.target?.post_sql,
          concurrency: c.channel?.concurrency || 2,
          dirty_threshold: c.channel?.dirty_threshold || 0,
          rate_limit: c.channel?.rate_limit ?? -1,
          rate_limit_rows_per_sec: c.channel?.rate_limit_rows_per_sec ?? undefined,
          rate_limit_mb_per_sec: c.channel?.rate_limit_mb_per_sec ?? undefined,
          batch_byte_size_mb: c.channel?.batch_byte_size_mb ?? 32,
          channel_queue_capacity: c.channel?.channel_queue_capacity ?? 4,
          split_max_retries: c.channel?.split_max_retries ?? 3,
          schedule_type: s.schedule_type || "periodic",
          cycle: s.cycle || "day",
          execution_time: s.execution_time || "01:00",
          cron_expression: s.cron_expression || "",
          self_dependency: s.self_dependency || "serial_on_success",
          max_retries: s.max_retries ?? 3,
          callback_webhook_url: s.callback_webhook_url || "",
          callback_webhook_secret: s.callback_webhook_secret || "",
        };
        form.setFieldsValue(synced);
        setEditorInitialVals((prev) => ({ ...prev, ...synced }));
        if (Array.isArray(c.field_mappings)) {
          setFieldMappings(c.field_mappings);
        }
        setBaseSourceAdv({ ...(c.source?.advanced_params || {}) });
        setBaseTargetAdv({ ...(c.target?.advanced_params || {}) });
        setKafkaDecodeParams(readKafkaDecodeParams(c.source?.advanced_params));
        if (enteringFormTab) {
          setConfigMode("form");
        }
      } catch {
        message.error("JSON 脚本格式无效，请修正后再切换页签");
        return;
      }
    }
    setEditorTab(nextTab);
  };

  // Live Catalog loaders
  const loadNamespacesFor = async (side: "source" | "target") => {
    if (!currentProjectId) return;
    const dsId = form.getFieldValue(side === "source" ? "source_ds_id" : "target_ds_id");
    if (!dsId) {
      message.warning(`请先选择${side === "source" ? "源" : "目标"}数据源`);
      return;
    }
    setProbingSide(side);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${dsId}/namespaces`,
      );
      if (side === "source") setSrcNamespaces(res.items || []);
      else setTgtNamespaces(res.items || []);
      message.success(`已获取 ${(res.items || []).length} 个库/命名空间`);
    } catch (e: any) {
      message.error(e.message || "拉取库列表失败");
    } finally {
      setProbingSide(null);
    }
  };

  const loadTablesFor = async (side: "source" | "target", nsVal?: string) => {
    if (!currentProjectId) return;
    const dsId = form.getFieldValue(side === "source" ? "source_ds_id" : "target_ds_id");
    const ns = nsVal ?? form.getFieldValue(side === "source" ? "source_db" : "target_db");
    if (!dsId || !ns) return;
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${dsId}/resources?namespace=${encodeURIComponent(ns)}`,
      );
      if (side === "source") setSrcTables(res.items || []);
      else setTgtTables(res.items || []);
    } catch (e: any) {
      message.error(e.message || "拉取表列表失败");
    }
  };

  const handleSave = async (andSubmit: boolean) => {
    if (!currentProjectId) return;
    let payload: any;
    const useScript = editorTab === "script" || configMode === "script";
    if (useScript) {
      let v: any;
      try {
        v = await form.validateFields(["name", "source_ds_id", "target_ds_id"]);
      } catch {
        setEditorTab("basic");
        return;
      }
      let parsed: any;
      try {
        parsed = JSON.parse(scriptText || "{}");
      } catch {
        message.error("JSON 脚本语法错误，请检查");
        return;
      }
      payload = {
        name: v.name,
        description: form.getFieldValue("description"),
        sync_mode: "offline",
        task_type: "single_table",
        config_mode: "script",
        source_ds_id: v.source_ds_id,
        target_ds_id: v.target_ds_id,
        resource_group_id: form.getFieldValue("resource_group_id"),
        config: parsed.config || parsed,
        schedule: parsed.schedule || null,
      };
    } else {
      let v: any;
      try {
        v = await form.validateFields();
      } catch {
        setEditorTab("basic");
        return;
      }
      const merged = { ...editorInitialVals, ...form.getFieldsValue(true), ...v };
      const { config, schedule } = buildConfigAndScheduleFromForm(merged);
      payload = {
        name: merged.name,
        description: String(merged.description ?? "").trim() || null,
        sync_mode: "offline",
        task_type: "single_table",
        config_mode: "form",
        source_ds_id: merged.source_ds_id,
        target_ds_id: merged.target_ds_id,
        resource_group_id: merged.resource_group_id,
        config,
        schedule,
      };
    }

    setSaving(true);
    try {
      let tid = editing?.id;
      if (editing) {
        await api.put(`/api/v1/projects/${currentProjectId}/tasks/${editing.id}`, payload);
      } else {
        const res = await api.post(`/api/v1/projects/${currentProjectId}/tasks`, payload);
        tid = res.id;
        setEditing(res);
      }
      if (andSubmit && tid) {
        await api.post(`/api/v1/projects/${currentProjectId}/tasks/${tid}/submit`, {
          commit_message: "离线任务发布上线",
        });
      }
      message.success(andSubmit ? "离线任务已发布并加入定时调度" : "草稿已保存");
      setEditorOpen(false);
      loadAll();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
    }
  };

  const openBatchJobs = async () => {
    if (!currentProjectId) return;
    setBatchJobsOpen(true);
    setBatchJobsLoading(true);
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/batch-create-jobs`);
      setBatchJobs(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载批量创建历史失败");
    } finally {
      setBatchJobsLoading(false);
    }
  };

  const openVersionsDrawer = async (task: any) => {
    if (!currentProjectId) return;
    setVerTask(task);
    setVerOpen(true);
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/versions`);
      setVersions(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载版本历史失败");
    }
  };

  const openDiff = async (fromVer: number, toVer: number) => {
    if (!currentProjectId || !verTask) return;
    setDiffLabel(`v${fromVer} → v${toVer}`);
    setDiffOpen(true);
    setDiffData(null);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/tasks/${verTask.id}/versions/diff?from=${fromVer}&to=${toVer}`,
      );
      setDiffData(res);
    } catch (e: any) {
      message.error(e.message || "加载差异失败");
    }
  };

  const srcDsObj = dataSources.find((d) => d.id === watchSrcDsId);
  const tgtDsObj = dataSources.find((d) => d.id === watchTgtDsId);
  const drawerLinkLabel = `${formatEngineLabel(srcDsObj?.engine_type || editing?.source_engine)} → ${formatEngineLabel(tgtDsObj?.engine_type || editing?.target_engine)}`;

  const batchSrcDsObj = dataSources.find((d) => d.id === watchBatchSrcDsId);

  const previewSections: Array<{
    title: string;
    editTab: OfflineEditorTab;
    rows: Array<[string, string]>;
  }> = [
    {
      title: "基本信息",
      editTab: "basic",
      rows: [
        ["任务名称", allVals.name?.trim() || "（未填写）"],
        ["同步链路", drawerLinkLabel],
        [
          "执行资源组",
          resourceGroups.find((g) => g.id === allVals.resource_group_id)?.name || "默认资源组",
        ],
        ["配置模式", configMode === "script" ? "JSON 脚本" : "可视化表单"],
        ["任务描述", allVals.description?.trim() || "-"],
      ],
    },
    {
      title: "源端与目标配置",
      editTab: "basic",
      rows: [
        ["源数据源", srcDsObj ? `${srcDsObj.name} (${formatEngineLabel(srcDsObj.engine_type)})` : "（未选择）"],
        ["源表对象", watchSrcDb || watchSrcTable ? `${watchSrcDb || ""}.${watchSrcTable || ""}` : "-"],
        ["分片切分键", allVals.split_pk?.trim() || "自动探测主键"],
        ["过滤 WHERE", watchWhereClause?.trim() || "全表读取"],
        ["目标数据源", tgtDsObj ? `${tgtDsObj.name} (${formatEngineLabel(tgtDsObj.engine_type)})` : "（未选择）"],
        ["目标表对象", watchTgtDb || watchTgtTable ? `${watchTgtDb || ""}.${watchTgtTable || ""}` : "-"],
        [
          "写入策略",
          `${allVals.write_mode || "upsert"} · ${allVals.truncate_before_write ? "写前清空" : "增量追加"} · ${allVals.auto_create_table ? "自动建表" : "不建表"}${allVals.atomic_swap ? " · 原子换表" : ""}`,
        ],
        ["前置 / 后置 SQL", `${allVals.pre_sql?.trim() || "-"} / ${allVals.post_sql?.trim() || "-"}`],
      ],
    },
    {
      title: "字段映射",
      editTab: "mapping",
      rows: [
        [
          "映射规则数",
          fieldMappings.length > 0 ? `已配置 ${fieldMappings.length} 列显式映射 / 转换` : "按同名列自动透传",
        ],
      ],
    },
    {
      title: "调度与通道",
      editTab: "schedule",
      rows: [
        ["调度计划", formatScheduleBrief(allVals)],
        [
          "自依赖 / 重试",
          `${allVals.self_dependency || "serial_on_success"} · 失败最多重试 ${allVals.max_retries ?? 3} 次`,
        ],
        [
          "通道并发 / 限流",
          (() => {
            const parts: string[] = [];
            if (Number(allVals.rate_limit_rows_per_sec) > 0) {
              parts.push(`${allVals.rate_limit_rows_per_sec} 行/s`);
            }
            if (Number(allVals.rate_limit_mb_per_sec) > 0) {
              parts.push(`${allVals.rate_limit_mb_per_sec} MB/s`);
            }
            const rateStr =
              parts.length > 0
                ? parts.join(" + ")
                : allVals.rate_limit != null && Number(allVals.rate_limit) > 0
                ? `${allVals.rate_limit} 行/s`
                : "不限速";
            return `${allVals.concurrency ?? 2} 并发 · 脏数据容忍 ${allVals.dirty_threshold ?? 0} 行 · 限流 ${rateStr}`;
          })(),
        ],
        ["完成回调", allVals.callback_webhook_url?.trim() || "未配置"],
      ],
    },
  ];

  const editorTabs: Array<[OfflineEditorTab, string]> = [
    ["basic", "基础与库表"],
    ["mapping", `字段映射${fieldMappings.length > 0 ? ` (${fieldMappings.length})` : ""}`],
    ["schedule", "调度与通道"],
    ["script", "JSON 脚本"],
    ["preview", "配置预览"],
  ];

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "14px 16px" } }}>
        {/* Unified Multi-Dimensional Filter Bar (matching RealtimePage) */}
        <div className="rt-filter-bar">
          <div className="rt-filter-left">
            <Input
              size="small"
              allowClear
              prefix={<SearchOutlined style={{ color: "var(--rcdc-text-muted)" }} />}
              placeholder="搜索任务 ID / 名称 / 库表 / 创建人…"
              value={searchKeyword}
              onChange={(e) => setSearchKeyword(e.target.value)}
              style={{ width: 225, height: 28 }}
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
              value={scheduleFilter}
              onChange={setScheduleFilter}
              style={{ width: 112 }}
              options={[
                { value: "all", label: "全部调度" },
                { value: "active", label: "调度生效中" },
                { value: "draft", label: "未发布草稿" },
              ]}
            />
            <Select
              size="small"
              allowClear
              placeholder="最近结果"
              value={runStatusFilter}
              onChange={setRunStatusFilter}
              style={{ width: 112 }}
              options={[
                { value: "success", label: "成功" },
                { value: "running", label: "运行中" },
                { value: "failed", label: "失败" },
                { value: "none", label: "未运行" },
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
                  setScheduleFilter("all");
                  setRunStatusFilter(undefined);
                }}
              >
                重置
              </Button>
            )}
            <span className="rt-filter-count">
              {hasActiveFilters
                ? `匹配 ${filteredTasks.length} / ${tasks.length} 条`
                : t("offline.totalCount", { count: tasks.length })}
            </span>
          </div>
          <div className="rt-filter-right">
            <Button size="small" icon={<ReloadOutlined />} onClick={loadAll} loading={loading}>
              {t("common.refresh")}
            </Button>
            <Button size="small" icon={<SwapOutlined />} disabled={!canWriteTask} onClick={() => setMigrationOpen(true)}>
              迁移助手
            </Button>
            <Button size="small" icon={<UnorderedListOutlined />} onClick={openBatchJobs}>
              {t("offline.batchHistory")}
            </Button>
            <Button
              size="small"
              icon={<TableOutlined />}
              disabled={!canWriteTask}
              onClick={() => {
                batchForm.resetFields();
                setBatchSelectedTables([]);
                setBatchOpen(true);
              }}
            >
              {t("offline.batchCreate")}
            </Button>
            <Button size="small" type="primary" icon={<PlusOutlined />} disabled={!canWriteTask} onClick={() => openEditor()}>
              {t("offline.createBtn")}
            </Button>
          </div>
        </div>

        {/* Unified 7-Column Compact Table (matching RealtimePage) */}
        <Table
          className="rt-list-table"
          rowKey="id"
          size="small"
          loading={loading}
          dataSource={filteredTasks}
          scroll={{ x: 1080 }}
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
              title: t("offline.colName"),
              dataIndex: "name",
              width: 220,
              render: (v: string, r: any) => (
                <div className="rt-task-cell">
                  <div className="rt-task-title-row">
                    <button
                      type="button"
                      className="rt-task-name-btn"
                      title={`${v}（点击查看配置详情）`}
                      onClick={() => openEditor(r, "preview")}
                    >
                      {v}
                    </button>
                    <span className="ddp-ops-badge ddp-ops-badge--neutral" style={{ padding: "0 5px", fontSize: 10.5 }}>
                      {r.config_mode === "script" ? "脚本" : "表单"}
                    </span>
                    <span className="rt-sub-meta">v{r.current_version}</span>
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
              title: "同步链路",
              width: 144,
              render: (_: any, r: any) => {
                const srcDs = dsNameById.get(r.source_ds_id);
                const tgtDs = dsNameById.get(r.target_ds_id);
                const tip =
                  srcDs || tgtDs
                    ? `${srcDs || `#${r.source_ds_id}`} → ${tgtDs || `#${r.target_ds_id}`}`
                    : undefined;
                return (
                  <Tooltip title={tip}>
                    <span className="rt-pipeline-cell">
                      <span>{formatEngineLabel(r.source_engine)}</span>
                      <span className="rt-pipeline-arrow">→</span>
                      <span>{formatEngineLabel(r.target_engine)}</span>
                    </span>
                  </Tooltip>
                );
              },
            },
            {
              title: "源表 → 目标表",
              width: 215,
              render: (_: any, r: any) => {
                const srcTbl =
                  r.config?.source?.database || r.config?.source?.table
                    ? `${r.config?.source?.database || ""}.${r.config?.source?.table || ""}`
                    : "-";
                const tgtTbl =
                  r.config?.target?.database || r.config?.target?.table
                    ? `${r.config?.target?.database || ""}.${r.config?.target?.table || ""}`
                    : "-";
                const wm = r.config?.target?.write_mode || "upsert";
                return (
                  <Tooltip title={`${srcTbl} → ${tgtTbl}（写入模式：${wm}）`}>
                    <div className="rt-node-cell">
                      <div className="rt-node-name" style={{ maxWidth: 200 }}>
                        {srcTbl}
                      </div>
                      <div className="rt-sub-meta is-mono" style={{ maxWidth: 200 }}>
                        → {tgtTbl}
                      </div>
                    </div>
                  </Tooltip>
                );
              },
            },
            {
              title: "调度计划",
              width: 162,
              render: (_: any, r: any) => (
                <div className="rt-status-cell">
                  <div className="rt-status-top">
                    <span
                      className={`ddp-ops-badge ddp-ops-badge--${r.is_submitted ? "emerald" : "neutral"}`}
                    >
                      {r.is_submitted ? "调度中" : "草稿"}
                    </span>
                    <span className="rt-sub-meta">{formatScheduleBrief(r.schedule)}</span>
                  </div>
                  <div className="rt-sub-meta">
                    下次 {r.next_run_at ? formatTimeShort(r.next_run_at) : "-"}
                  </div>
                </div>
              ),
            },
            {
              title: t("offline.colLatestRun"),
              width: 164,
              render: (_: any, r: any) => {
                const lr = r.latest_run;
                if (!lr) {
                  return <span className="ddp-ops-badge ddp-ops-badge--neutral">未运行</span>;
                }
                const meta = RUN_STATUS_META[lr.status] || { label: lr.status, tone: "blue" };
                const written = Number(lr.rows_written || 0);
                const dirty = Number(lr.dirty_rows || 0);
                const telem = lr.telemetry || {};
                const filtered = Number(telem.rows_filtered || 0);
                const splitRetries = Number(telem.split_retries || 0);
                const hasTiming =
                  Number(telem.read_ms || 0) +
                    Number(telem.transform_ms || 0) +
                    Number(telem.write_ms || 0) >
                  0;
                const timingTip = hasTiming
                  ? ` · 耗时(读${telem.read_ms || 0}ms / 转${telem.transform_ms || 0}ms / 写${telem.write_ms || 0}ms / 等读${telem.wait_reader_ms || 0}ms / 等写${telem.wait_writer_ms || 0}ms)`
                  : "";
                return (
                  <Tooltip
                    title={`Run #${lr.id} · 写入 ${written.toLocaleString()} 行${filtered > 0 ? ` · 过滤 ${filtered.toLocaleString()} 行` : ""} · 脏数据 ${dirty.toLocaleString()} 行${splitRetries > 0 ? ` · 分片重试 ${splitRetries} 次` : ""}${timingTip}${lr.started_at ? ` · 开始 ${formatTimeShort(lr.started_at)}` : ""}`}
                  >
                    <div className="rt-metrics-cell">
                      <div className="rt-status-top">
                        <span className={`ddp-ops-badge ddp-ops-badge--${meta.tone}`}>
                          {meta.label}
                        </span>
                        {lr.started_at && (
                          <span className="rt-sub-meta">
                            {formatLocalMonthDayTime(lr.started_at)}
                          </span>
                        )}
                      </div>
                      <div className="rt-metrics-sub">
                        写入 {formatCompactRows(written)} · 脏数据{" "}
                        <span className={dirty > 0 ? "ddp-ops-text-amber" : undefined}>
                          {dirty.toLocaleString()}
                        </span>
                      </div>
                    </div>
                  </Tooltip>
                );
              },
            },
            {
              title: t("common.actions"),
              width: 160,
              align: "center",
              fixed: "right",
              render: (_: any, r: any) => (
                <div className="rt-row-actions">
                  <button
                    type="button"
                    className="rt-action-link"
                    disabled={!canOperateTask}
                    onClick={() => {
                      modal.confirm({
                        title: "确认立即触发一次离线执行？",
                        content: `将立即下发任务「${r.name}」的一次手动批次运行。`,
                        okText: "确认执行",
                        cancelText: "取消",
                        onOk: async () => {
                          try {
                            await api.post(
                              `/api/v1/projects/${currentProjectId}/tasks/${r.id}/run-now`,
                              {},
                            );
                            message.success(t("offline.runNowSuccess"));
                            loadAll();
                          } catch (e: any) {
                            message.error(e.message || "触发执行失败");
                          }
                        },
                      });
                    }}
                  >
                    执行
                  </button>
                  <button
                    type="button"
                    className="rt-action-link"
                    onClick={() => openEditor(r, canWriteTask ? undefined : "preview")}
                  >
                    {canWriteTask ? t("common.edit") : "查看"}
                  </button>
                  <button
                    type="button"
                    className="rt-action-link"
                    disabled={!canOperateTask}
                    onClick={() => {
                      setBackfillTask(r);
                      setBackfillRange(null);
                      setBackfillOpen(true);
                    }}
                  >
                    补数
                  </button>
                  <Dropdown
                    placement="bottomRight"
                    menu={{
                      items: [
                        ...(!r.is_submitted
                          ? [
                              {
                                key: "submit",
                                icon: <CheckOutlined />,
                                label: t("offline.submitSchedule"),
                                disabled: !canWriteTask,
                                onClick: () => {
                                  modal.confirm({
                                    title: "确认提交发布并启用定时调度？",
                                    content: `将当前版本 v${r.current_version} 发布上线，任务「${r.name}」将按调度计划自动执行。`,
                                    okText: "确认发布",
                                    cancelText: "取消",
                                    onOk: async () => {
                                      try {
                                        await api.post(
                                          `/api/v1/projects/${currentProjectId}/tasks/${r.id}/submit`,
                                          {},
                                        );
                                        message.success(t("offline.submitSuccess"));
                                        loadAll();
                                      } catch (e: any) {
                                        message.error(e.message || "发布失败");
                                      }
                                    },
                                  });
                                },
                              },
                            ]
                          : []),
                        {
                          key: "precheck",
                          icon: <SafetyCertificateOutlined />,
                          label: "结构兼容预检",
                          onClick: () => setPrecheckTarget(r),
                        },
                        {
                          key: "promote-realtime",
                          icon: <ThunderboltOutlined />,
                          label: "一键转为实时任务",
                          disabled: !canWriteTask,
                          onClick: () => {
                            modal.confirm({
                              title: "将离线任务升级为实时 CDC 任务？",
                              content: `将基于「${r.name}」的源目标表、字段映射与过滤条件生成一条新的实时任务草稿，并默认使用无损全量+增量锚点（StartupMode=initial），不会丢失切换期间事务。`,
                              okText: "确认转换",
                              cancelText: "取消",
                              onOk: async () => {
                                try {
                                  const created = await api.post(
                                    `/api/v1/projects/${currentProjectId}/tasks/${r.id}/promote-realtime`,
                                    {},
                                  );
                                  notifyDataChanged("realtime_tasks");
                                  message.success(`已生成实时任务草稿：${created.name} (#${created.id})，请前往「实时同步」查看与发布`);
                                } catch (e: any) {
                                  message.error(e.message || "转为实时任务失败");
                                }
                              },
                            });
                          },
                        },
                        {
                          key: "versions",
                          icon: <BranchesOutlined />,
                          label: t("offline.versions"),
                          onClick: () => openVersionsDrawer(r),
                        },
                        {
                          key: "copy",
                          icon: <CopyOutlined />,
                          label: "复制为新任务",
                          disabled: !canWriteTask,
                          onClick: async () => {
                            try {
                              await api.post(
                                `/api/v1/projects/${currentProjectId}/tasks/${r.id}/copy`,
                                {},
                              );
                              message.success("已复制任务草稿");
                              loadAll();
                            } catch (e: any) {
                              message.error(e.message || "复制失败");
                            }
                          },
                        },
                        { type: "divider" },
                        {
                          key: "delete",
                          icon: <DeleteOutlined />,
                          label: t("offline.deleteTask"),
                          danger: true,
                          disabled: !canWriteTask,
                          onClick: () => {
                            modal.confirm({
                              title: t("offline.deleteConfirmTitle", { name: r.name }),
                              content: t("offline.deleteConfirmContent"),
                              okText: t("datasources.confirmDelete"),
                              cancelText: "取消",
                              okButtonProps: { danger: true },
                              onOk: async () => {
                                try {
                                  await api.delete(
                                    `/api/v1/projects/${currentProjectId}/tasks/${r.id}`,
                                  );
                                  message.success(t("cluster.deleted"));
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
              ),
            },
          ]}
        />
      </Card>

      {/* Offline Task Create / Edit / Config Preview Drawer (50vw Half-Screen, matching Realtime Drawer) */}
      <Drawer
        title={null}
        closable={false}
        open={editorOpen}
        onClose={() => setEditorOpen(false)}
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
        <div className="ddp-wizard-drawer">
          {/* Custom Clean Header */}
          <div className="ddp-ops-header">
            <div className="ddp-ops-header-top">
              <div className="ddp-ops-title-group">
                <h3 className="ddp-ops-title" title={editing?.name || allVals.name || ""}>
                  {editing
                    ? `${editorTab === "preview" ? "任务详情" : "编辑任务"} · ${editing.name}`
                    : allVals.name?.trim() || "新建离线同步任务"}
                </h3>
                <span className="ddp-ops-badge ddp-ops-badge--blue">{drawerLinkLabel}</span>
              </div>
              <div className="ddp-ops-header-right">
                {editing && (
                  <Button
                    size="small"
                    icon={<HistoryOutlined />}
                    onClick={() => {
                      const target = editing;
                      setEditorOpen(false);
                      void openVersionsDrawer(target);
                    }}
                  >
                    版本
                  </Button>
                )}
                <Button size="small" loading={saving} disabled={!canWriteTask} onClick={() => void handleSave(false)}>
                  保存草稿
                </Button>
                <Button
                  size="small"
                  type="primary"
                  icon={<SendOutlined />}
                  loading={saving}
                  disabled={!canWriteTask}
                  onClick={() => void handleSave(true)}
                >
                  提交调度
                </Button>
                <button
                  type="button"
                  className="ddp-ops-close-btn"
                  onClick={() => setEditorOpen(false)}
                  aria-label="关闭"
                >
                  <CloseOutlined />
                </button>
              </div>
            </div>
            {editing && (
              <div className="ddp-ops-subtitle">
                ID: {editing.id} · 当前 v{editing.current_version}
                {editing.is_submitted ? " · 调度生效中" : " · 草稿"} · 下次执行{" "}
                {editing.next_run_at ? formatTimeShort(editing.next_run_at) : "-"}
              </div>
            )}
          </div>

          {/* Non-jitter Underline Tab Bar (identical to Ops Drawer) */}
          <div className="ddp-ops-tabs-bar">
            {editorTabs.map(([k, label]) => (
              <button
                key={k}
                type="button"
                className={`ddp-ops-tab-btn ${editorTab === k ? "ddp-ops-tab-btn--active" : ""}`}
                onClick={() => switchEditorTab(k)}
              >
                {label}
              </button>
            ))}
          </div>

          {/* Scrollable Body */}
          <div className="ddp-wizard-drawer-scroll">
            <Form form={form} component="div">
              <div className="ddp-wizard-body">
                {/* Tab 1: 基础与库表 */}
                <div style={{ display: editorTab === "basic" ? "flex" : "none", flexDirection: "column", gap: 14 }}>
                  <div className="ddp-row">
                    <label className="ddp-label">
                      任务名称 <span style={{ color: "#dc2626" }}>*</span>
                    </label>
                    <Form.Item
                      name="name"
                      rules={[{ required: true, message: "请输入任务名称" }]}
                      style={{ marginBottom: 0 }}
                    >
                      <Input placeholder="例如：offline_orders_daily_sync" />
                    </Form.Item>
                  </div>

                  <div className="ddp-row">
                    <label className="ddp-label">执行资源组</label>
                    <Form.Item name="resource_group_id" style={{ marginBottom: 0 }}>
                      <Select
                        style={{ maxWidth: 320 }}
                        placeholder="默认资源组"
                        options={resourceGroups.map((g) => ({ value: g.id, label: g.name }))}
                      />
                    </Form.Item>
                  </div>

                  <div className="ddp-row">
                    <label className="ddp-label">任务描述</label>
                    <Form.Item name="description" style={{ marginBottom: 0 }}>
                      <Input placeholder="可选，简要说明业务用途" />
                    </Form.Item>
                  </div>

                  {/* Source Block */}
                  <div className="ddp-section-block">
                    <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
                      <h4 className="ddp-section-heading">源端配置 (Source)</h4>
                      <button
                        type="button"
                        className="ddp-picker-refresh-btn"
                        disabled={probingSide === "source"}
                        onClick={() => void loadNamespacesFor("source")}
                      >
                        <ReloadOutlined spin={probingSide === "source"} />
                        <span>拉取源库</span>
                      </button>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">
                        源数据源 <span style={{ color: "#dc2626" }}>*</span>
                      </label>
                      <Form.Item
                        name="source_ds_id"
                        rules={[{ required: true, message: "请选择源数据源" }]}
                        style={{ marginBottom: 0 }}
                      >
                        <Select
                          showSearch
                          optionFilterProp="label"
                          placeholder="选择源数据源"
                          options={dataSources
                            .filter((d) => d.allowed_role !== "target_only")
                            .map((d) => ({
                              value: d.id,
                              label: `${d.name} (${formatEngineLabel(d.engine_type)})`,
                            }))}
                        />
                      </Form.Item>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">
                        源库 / 表 <span style={{ color: "#dc2626" }}>*</span>
                      </label>
                      <div className="off-pair-grid">
                        <Form.Item
                          name="source_db"
                          rules={[{ required: true, message: "请输入源库" }]}
                          style={{ marginBottom: 0 }}
                        >
                          <AutoComplete
                            options={srcNamespaces.map((n) => ({ value: n }))}
                            onSelect={(ns) => void loadTablesFor("source", ns)}
                            onBlur={() => void loadTablesFor("source")}
                            placeholder="源库 / Schema"
                          />
                        </Form.Item>
                        <Form.Item
                          name="source_table"
                          rules={[{ required: true, message: "请输入源表" }]}
                          style={{ marginBottom: 0 }}
                        >
                          <AutoComplete
                            options={srcTables.map((tb) => ({ value: tb }))}
                            placeholder="源表 / 路径（支持分表展开 orders_[00-63]）"
                          />
                        </Form.Item>
                      </div>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">分片切分 / 超切</label>
                      <Space size={8} wrap>
                        <Form.Item name="split_pk" style={{ marginBottom: 0 }}>
                          <Input placeholder="切分键（整型 / UUID 字符串 / 时间戳）" style={{ width: 250 }} />
                        </Form.Item>
                        <Form.Item name="split_factor" style={{ marginBottom: 0 }}>
                          <InputNumber min={1} max={64} placeholder="5" style={{ width: 108 }} addonBefore="超切" />
                        </Form.Item>
                        <Form.Item name="mandatory_encoding" style={{ marginBottom: 0 }}>
                          <Input placeholder="脏编码抢救如 GBK" style={{ width: 138 }} />
                        </Form.Item>
                      </Space>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">源端 WHERE</label>
                      <div>
                        <Form.Item name="where_clause" style={{ marginBottom: 0 }}>
                          <Input.TextArea
                            rows={2}
                            style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                            placeholder="updated_at >= '${yyyy-MM-dd-1d} 00:00:00'"
                          />
                        </Form.Item>
                        <div className="ddp-hint">下推至源库 SQL；支持 ${"{yyyyMMdd-1d}"}、${"{yyyy-MM-dd-1d}"} 等业务日期宏变量</div>
                      </div>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">引擎行过滤</label>
                      <div>
                        <Form.Item name="row_filter" style={{ marginBottom: 0 }}>
                          <Input
                            style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                            placeholder="可选：status = 'PAID' AND amount > 0（适用于 COS/HDFS/File/Kafka 或映射后过滤）"
                          />
                        </Form.Item>
                        <div className="ddp-hint">独立计入过滤行数（不计入脏数据），同时支持过滤源列与转换后的目标列</div>
                      </div>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">自定义 SQL 源</label>
                      <div>
                        <Form.Item name="custom_sql" style={{ marginBottom: 0 }}>
                          <Input.TextArea
                            rows={3}
                            style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                            placeholder="可选：填写只读 SELECT / WITH 多表关联查询，留空则按上方单表抽取"
                          />
                        </Form.Item>
                        <div className="ddp-hint">仅允许单条只读 SELECT / WITH 查询（AST 安全校验禁止 DML/DDL）；填写后将以子查询流式抽取结果集</div>
                      </div>
                    </div>

                    {srcDsObj?.engine_type === "kafka" && (
                      <div className="ddp-row">
                        <label className="ddp-label">Kafka 解析</label>
                        <KafkaDecodeConfigCard
                          mode="offline"
                          dsDefaultFormat={srcDsObj?.extra_config?.format || srcDsObj?.extra_config?.codec || "json"}
                          params={kafkaDecodeParams}
                          onChangeKey={(key: KafkaDecodeKey, val: string) => {
                            setKafkaDecodeParams((prev) => {
                              const next = { ...prev };
                              if (val !== "") next[key] = val;
                              else delete next[key];
                              return next;
                            });
                          }}
                        />
                      </div>
                    )}
                  </div>

                  {/* Target Block */}
                  <div className="ddp-section-block">
                    <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
                      <h4 className="ddp-section-heading">目标端配置 (Target)</h4>
                      <button
                        type="button"
                        className="ddp-picker-refresh-btn"
                        disabled={probingSide === "target"}
                        onClick={() => void loadNamespacesFor("target")}
                      >
                        <ReloadOutlined spin={probingSide === "target"} />
                        <span>拉取目标库</span>
                      </button>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">
                        目标数据源 <span style={{ color: "#dc2626" }}>*</span>
                      </label>
                      <Form.Item
                        name="target_ds_id"
                        rules={[{ required: true, message: "请选择目标数据源" }]}
                        style={{ marginBottom: 0 }}
                      >
                        <Select
                          showSearch
                          optionFilterProp="label"
                          placeholder="选择目标数据源"
                          options={dataSources
                            .filter((d) => d.allowed_role !== "source_only")
                            .map((d) => ({
                              value: d.id,
                              label: `${d.name} (${formatEngineLabel(d.engine_type)})`,
                            }))}
                        />
                      </Form.Item>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">
                        目标库 / 表 <span style={{ color: "#dc2626" }}>*</span>
                      </label>
                      <div className="off-pair-grid">
                        <Form.Item
                          name="target_db"
                          rules={[{ required: true, message: "请输入目标库" }]}
                          style={{ marginBottom: 0 }}
                        >
                          <AutoComplete
                            options={tgtNamespaces.map((n) => ({ value: n }))}
                            onSelect={(ns) => void loadTablesFor("target", ns)}
                            onBlur={() => void loadTablesFor("target")}
                            placeholder="目标库 / Schema"
                          />
                        </Form.Item>
                        <Form.Item
                          name="target_table"
                          rules={[{ required: true, message: "请输入目标表" }]}
                          style={{ marginBottom: 0 }}
                        >
                          <AutoComplete
                            options={tgtTables.map((tb) => ({ value: tb }))}
                            placeholder="目标表 / 索引 / 路径"
                          />
                        </Form.Item>
                      </div>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">写入模式</label>
                      <div className="off-write-row">
                        <Form.Item name="write_mode" style={{ marginBottom: 0, width: 132 }}>
                          <Select
                            options={[
                              { value: "upsert", label: "Upsert" },
                              { value: "append", label: "Append" },
                              { value: "replace", label: "Replace" },
                            ]}
                          />
                        </Form.Item>
                        <div className="off-switch-bar">
                          <label className="off-switch-item">
                            <span>写前清空</span>
                            <Form.Item name="truncate_before_write" valuePropName="checked" noStyle>
                              <Switch size="small" />
                            </Form.Item>
                          </label>
                          <label className="off-switch-item">
                            <span>自动建表</span>
                            <Form.Item name="auto_create_table" valuePropName="checked" noStyle>
                              <Switch size="small" />
                            </Form.Item>
                          </label>
                          <label className="off-switch-item">
                            <span>原子换表</span>
                            <Form.Item name="atomic_swap" valuePropName="checked" noStyle>
                              <Switch size="small" />
                            </Form.Item>
                          </label>
                          <Tooltip title="Doris INSERT OVERWRITE 原子覆写分区（写临时分区后原子切换），不影响其他分区查询">
                            <label className="off-switch-item">
                              <span>原子覆写分区</span>
                              <Form.Item
                                name="doris_atomic_partition_overwrite"
                                valuePropName="checked"
                                noStyle
                              >
                                <Switch size="small" />
                              </Form.Item>
                            </label>
                          </Tooltip>
                          <label className="off-switch-item">
                            <span>空串转NULL</span>
                            <Form.Item name="empty_as_null" valuePropName="checked" noStyle>
                              <Switch size="small" />
                            </Form.Item>
                          </label>
                        </div>
                      </div>
                    </div>

                    {Boolean(allVals.doris_atomic_partition_overwrite) && (
                      <div className="ddp-row">
                        <label className="ddp-label">覆写分区名</label>
                        <Form.Item name="doris_overwrite_partitions" style={{ marginBottom: 0 }}>
                          <Input
                            placeholder="选填，逗号分隔指定 Doris 分区名（如 p20261201,p20261202）；留空自动按写入数据动态覆写对应分区"
                            style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }}
                          />
                        </Form.Item>
                      </div>
                    )}

                    <div className="ddp-row">
                      <label className="ddp-label">前置 SQL</label>
                      <Form.Item name="pre_sql" style={{ marginBottom: 0 }}>
                        <Input placeholder="可选，支持 @table 自动绑定目标表与 ${yyyyMMdd} 宏（启动前 AST 校验）" style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }} />
                      </Form.Item>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">后置 SQL</label>
                      <Form.Item name="post_sql" style={{ marginBottom: 0 }}>
                        <Input placeholder="可选，支持 @table 占位符，写入完成并原子换表后执行" style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12 }} />
                      </Form.Item>
                    </div>
                  </div>
                </div>

                {/* Tab 2: 字段映射 */}
                <div style={{ display: editorTab === "mapping" ? "block" : "none" }}>
                  <FieldMapperEditor
                    projectId={currentProjectId || undefined}
                    sourceDsId={watchSrcDsId}
                    sourceDb={watchSrcDb}
                    sourceTable={watchSrcTable}
                    sourceEngine={srcDsObj?.engine_type}
                    targetDsId={watchTgtDsId}
                    targetDb={watchTgtDb}
                    targetTable={watchTgtTable}
                    targetEngine={tgtDsObj?.engine_type}
                    value={fieldMappings}
                    onChange={setFieldMappings}
                    defaultWhereFilter={watchWhereClause || ""}
                  />
                </div>

                {/* Tab 3: 调度与通道 */}
                <div style={{ display: editorTab === "schedule" ? "flex" : "none", flexDirection: "column", gap: 14 }}>
                  <h4 className="ddp-section-heading">定时调度</h4>

                  <div className="ddp-row">
                    <label className="ddp-label">调度类型</label>
                    <div className="off-sched-grid">
                      <Form.Item name="schedule_type" style={{ marginBottom: 0 }}>
                        <Select
                          options={[
                            { value: "periodic", label: "周期调度" },
                            { value: "once", label: "仅手动 / 单次" },
                          ]}
                        />
                      </Form.Item>
                      <Form.Item name="cycle" style={{ marginBottom: 0 }}>
                        <Select
                          options={[
                            { value: "minute", label: "每 5 分钟" },
                            { value: "hour", label: "每小时" },
                            { value: "day", label: "每天" },
                            { value: "week", label: "每周" },
                            { value: "month", label: "每月" },
                          ]}
                        />
                      </Form.Item>
                      <Form.Item name="execution_time" style={{ marginBottom: 0 }}>
                        <Input placeholder="01:00" />
                      </Form.Item>
                    </div>
                  </div>

                  <div className="ddp-row">
                    <label className="ddp-label">自定义 Cron</label>
                    <div>
                      <Form.Item name="cron_expression" style={{ marginBottom: 0 }}>
                        <Input
                          placeholder="0 30 2 * * ? *（填写后优先于上方周期配置）"
                          style={{ fontFamily: "var(--rcdc-mono)", fontSize: 12, maxWidth: 360 }}
                        />
                      </Form.Item>
                    </div>
                  </div>

                  <div className="ddp-row">
                    <label className="ddp-label">自依赖策略</label>
                    <Form.Item name="self_dependency" style={{ marginBottom: 0 }}>
                      <Select
                        style={{ maxWidth: 260 }}
                        options={[
                          { value: "serial_on_success", label: "上一周期成功才执行" },
                          { value: "wait_previous_finish", label: "等待上一周期结束" },
                          { value: "parallel", label: "允许并发" },
                        ]}
                      />
                    </Form.Item>
                  </div>

                  <div className="ddp-section-block">
                    <h4 className="ddp-section-heading">通道与容错</h4>

                    <div className="ddp-row">
                      <label className="ddp-label">并发 / 容错</label>
                      <Space size={10} wrap>
                        <Form.Item name="concurrency" style={{ marginBottom: 0 }}>
                          <InputNumber min={1} max={32} style={{ width: 92 }} addonAfter="线程" />
                        </Form.Item>
                        <span className="ddp-ops-item-meta">分片局部重试</span>
                        <Form.Item name="split_max_retries" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} max={10} style={{ width: 84 }} addonAfter="次" />
                        </Form.Item>
                        <span className="ddp-ops-item-meta">任务重试</span>
                        <Form.Item name="max_retries" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} max={10} style={{ width: 84 }} addonAfter="次" />
                        </Form.Item>
                      </Space>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">批控 / 缓冲</label>
                      <Space size={10} wrap>
                        <Form.Item name="batch_byte_size_mb" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} max={512} style={{ width: 122 }} addonAfter="MiB/批" />
                        </Form.Item>
                        <span className="ddp-ops-item-meta">异步通道深度</span>
                        <Form.Item name="channel_queue_capacity" style={{ marginBottom: 0 }}>
                          <InputNumber min={1} max={64} style={{ width: 92 }} addonAfter="批" />
                        </Form.Item>
                      </Space>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">双限流 / 脏数</label>
                      <Space size={10} wrap>
                        <Form.Item name="rate_limit_rows_per_sec" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} placeholder="不限" style={{ width: 122 }} addonAfter="行/s" />
                        </Form.Item>
                        <Form.Item name="rate_limit_mb_per_sec" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} step={0.5} placeholder="不限" style={{ width: 124 }} addonAfter="MB/s" />
                        </Form.Item>
                        <span className="ddp-ops-item-meta">脏数据容忍</span>
                        <Form.Item name="dirty_threshold" style={{ marginBottom: 0 }}>
                          <InputNumber min={0} style={{ width: 108 }} addonAfter="行" />
                        </Form.Item>
                      </Space>
                    </div>
                  </div>

                  <div className="ddp-section-block">
                    <h4 className="ddp-section-heading">完成回调 (Webhook)</h4>

                    <div className="ddp-row">
                      <label className="ddp-label">回调地址</label>
                      <Form.Item name="callback_webhook_url" style={{ marginBottom: 0 }}>
                        <Input placeholder="https://scheduler.internal/hooks/rustcdc-done（可选）" />
                      </Form.Item>
                    </div>

                    <div className="ddp-row">
                      <label className="ddp-label">签名密钥</label>
                      <Form.Item name="callback_webhook_secret" style={{ marginBottom: 0 }}>
                        <Input.Password
                          placeholder="通过 X-RustCDC-Webhook-Secret 请求头发送（可选）"
                          style={{ maxWidth: 360 }}
                        />
                      </Form.Item>
                    </div>
                  </div>
                </div>

                {/* Tab 4: JSON 脚本 */}
                <div style={{ display: editorTab === "script" ? "flex" : "none", flexDirection: "column", gap: 10 }}>
                  <div className="ddp-ops-item-meta">
                    高级 JSON 脚本模式（包含完整 config 与 schedule 对象，支持双向切换回表单模式）：
                  </div>
                  <Input.TextArea
                    rows={22}
                    className="off-script-editor"
                    value={scriptText}
                    onChange={(e) => setScriptText(e.target.value)}
                  />
                </div>

                {/* Tab 5: 配置预览 (Detail View matching Realtime Task Wizard) */}
                <div style={{ display: editorTab === "preview" ? "flex" : "none", flexDirection: "column", gap: 16 }}>
                  {previewSections.map((sec) => (
                    <div
                      key={sec.title}
                      style={{
                        paddingBottom: 14,
                        borderBottom: "1px solid var(--rcdc-divider)",
                      }}
                    >
                      <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 10 }}>
                        <h3 className="ddp-section-heading">{sec.title}</h3>
                        <button
                          type="button"
                          className="rt-action-link"
                          onClick={() => switchEditorTab(sec.editTab)}
                        >
                          编辑
                        </button>
                      </div>
                      <div className="ddp-preview-grid">
                        {sec.rows.map(([k, v]) => (
                          <div key={k} className="ddp-preview-item">
                            <span style={{ color: "var(--rcdc-text-muted)" }}>{k}</span>
                            <span style={{ color: "var(--rcdc-text)", fontWeight: 500, wordBreak: "break-all" }}>
                              {v}
                            </span>
                          </div>
                        ))}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            </Form>
          </div>

          {/* Sticky Bottom Footer */}
          <div className="ddp-wizard-footer">
            <span className="ddp-ops-item-meta">
              当前模式：{editorTab === "script" || configMode === "script" ? "JSON 脚本" : "可视化表单"}
            </span>
            <Space size={8}>
              <Button size="small" onClick={() => setEditorOpen(false)}>
                取消
              </Button>
              <Button size="small" loading={saving} disabled={!canWriteTask} onClick={() => void handleSave(false)}>
                保存草稿
              </Button>
              <Button
                size="small"
                type="primary"
                loading={saving}
                disabled={!canWriteTask}
                onClick={() => void handleSave(true)}
              >
                保存并提交调度
              </Button>
            </Space>
          </div>
        </div>
      </Drawer>

      {/* Version History Drawer (50vw Half-Screen, matching DDP clean drawer style) */}
      <Drawer
        title={null}
        closable={false}
        open={verOpen}
        onClose={() => setVerOpen(false)}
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
        <div className="ddp-ops-drawer-root">
          <div className="ddp-ops-header">
            <div className="ddp-ops-header-top">
              <div className="ddp-ops-title-group">
                <h3 className="ddp-ops-title">版本历史 · {verTask?.name || ""}</h3>
                <span className="ddp-ops-badge ddp-ops-badge--neutral">{versions.length} 个版本</span>
              </div>
              <button
                type="button"
                className="ddp-ops-close-btn"
                onClick={() => setVerOpen(false)}
                aria-label="关闭"
              >
                <CloseOutlined />
              </button>
            </div>
            {verTask && (
              <div className="ddp-ops-subtitle">
                ID: {verTask.id} · 当前版本 v{verTask.current_version}
              </div>
            )}
          </div>
          <div className="ddp-ops-body">
            <div className="ddp-ops-panel">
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
                            {verTask && v.version !== verTask.current_version && (
                              <button
                                type="button"
                                className="ddp-ops-link ddp-ops-link--blue"
                                onClick={() => void openDiff(v.version, verTask.current_version)}
                              >
                                Diff
                              </button>
                            )}
                            <Popconfirm
                              title={`确认基于 v${v.version} 回滚生成新版本？`}
                              disabled={!canWriteTask}
                              onConfirm={async () => {
                                if (!currentProjectId || !verTask) return;
                                try {
                                  const rb = await api.post(
                                    `/api/v1/projects/${currentProjectId}/tasks/${verTask.id}/versions/${v.version}/rollback`,
                                    {},
                                  );
                                  const nextTask = {
                                    ...verTask,
                                    current_version:
                                      rb?.new_version ?? Number(verTask.current_version || 0) + 1,
                                  };
                                  setVerTask(nextTask);
                                  message.success("已回滚生成新版本");
                                  void openVersionsDrawer(nextTask);
                                  loadAll();
                                } catch (e: any) {
                                  message.error(e.message || "回滚失败");
                                }
                              }}
                            >
                              <button
                                type="button"
                                className="ddp-ops-link ddp-ops-link--blue"
                                disabled={!canWriteTask}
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
          </div>
        </div>
      </Drawer>

      {/* Version Diff Modal */}
      <Modal
        title={`版本差异对比 (${diffLabel})`}
        open={diffOpen}
        width={780}
        onCancel={() => setDiffOpen(false)}
        footer={<Button size="small" onClick={() => setDiffOpen(false)}>关闭</Button>}
      >
        <Table
          className="rt-list-table"
          rowKey={(r: any, idx?: number) => `${r.path}-${idx ?? 0}`}
          size="small"
          pagination={false}
          dataSource={diffData?.diffs || []}
          locale={{ emptyText: "两个版本配置无差异" }}
          columns={[
            { title: "变更字段", dataIndex: "path", render: (p: string) => <code>{p}</code> },
            {
              title: "类型",
              dataIndex: "kind",
              width: 90,
              render: (k: string) => (
                <Tag color={k === "added" ? "green" : k === "removed" ? "red" : "blue"}>{k}</Tag>
              ),
            },
            { title: "变更前", dataIndex: "before", render: (v: any) => <code>{JSON.stringify(v)}</code> },
            { title: "变更后", dataIndex: "after", render: (v: any) => <code>{JSON.stringify(v)}</code> },
          ]}
        />
      </Modal>

      {/* Batch Create History Drawer (50vw Half-Screen) */}
      <Drawer
        title={null}
        closable={false}
        open={batchJobsOpen}
        onClose={() => setBatchJobsOpen(false)}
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
        <div className="ddp-ops-drawer-root">
          <div className="ddp-ops-header">
            <div className="ddp-ops-header-top">
              <div className="ddp-ops-title-group">
                <h3 className="ddp-ops-title">批量整库创建历史批次</h3>
                <span className="ddp-ops-badge ddp-ops-badge--neutral">{batchJobs.length} 批次</span>
              </div>
              <button
                type="button"
                className="ddp-ops-close-btn"
                onClick={() => setBatchJobsOpen(false)}
                aria-label="关闭"
              >
                <CloseOutlined />
              </button>
            </div>
          </div>
          <div className="ddp-ops-body" style={{ overflowY: "auto" }}>
            <Table
              className="rt-list-table"
              rowKey="id"
              size="small"
              loading={batchJobsLoading}
              dataSource={batchJobs}
              pagination={{ pageSize: 12, size: "small" }}
              expandable={{
                expandedRowRender: (job: any) => (
                  <Table
                    className="rt-list-table"
                    rowKey={(d: any, idx?: number) => `${d.name}-${idx ?? 0}`}
                    size="small"
                    pagination={false}
                    dataSource={Array.isArray(job.details) ? job.details : []}
                    columns={[
                      { title: "生成任务名", dataIndex: "name" },
                      { title: "源表", dataIndex: "source_table" },
                      { title: "目标表", dataIndex: "target_table" },
                      {
                        title: "状态",
                        dataIndex: "status",
                        width: 80,
                        render: (s: string) => (
                          <span
                            className={`ddp-ops-badge ddp-ops-badge--${s === "success" ? "emerald" : "red"}`}
                          >
                            {s}
                          </span>
                        ),
                      },
                      { title: "错误信息", dataIndex: "error" },
                    ]}
                  />
                ),
              }}
              columns={[
                { title: "批次名称", dataIndex: "name" },
                { title: "总数", dataIndex: "total_count", width: 64, align: "center" },
                {
                  title: "成功",
                  dataIndex: "success_count",
                  width: 64,
                  align: "center",
                  render: (n: number) => (
                    <span className="ddp-ops-badge ddp-ops-badge--emerald">{n}</span>
                  ),
                },
                {
                  title: "失败",
                  dataIndex: "failed_count",
                  width: 64,
                  align: "center",
                  render: (n: number) => (
                    <span
                      className={`ddp-ops-badge ddp-ops-badge--${n > 0 ? "red" : "neutral"}`}
                    >
                      {n}
                    </span>
                  ),
                },
                { title: "操作人", dataIndex: "created_by_name", width: 96 },
                {
                  title: "创建时间",
                  dataIndex: "created_at",
                  width: 148,
                  render: (ts: string) => (
                    <span className="rt-sub-meta">{formatTimeShort(ts)}</span>
                  ),
                },
              ]}
            />
          </div>
        </div>
      </Drawer>

      {/* Backfill Modal */}
      <Modal
        title={`历史区间补数 · ${backfillTask?.name || ""}`}
        open={backfillOpen}
        width={460}
        onCancel={() => setBackfillOpen(false)}
        okText="确认发起补数"
        cancelText="取消"
        onOk={async () => {
          if (!backfillRange || !backfillTask || !currentProjectId) {
            message.error("请选择补数日期区间");
            return;
          }
          try {
            const res = await api.post(
              `/api/v1/projects/${currentProjectId}/tasks/${backfillTask.id}/backfill`,
              {
                start_date: backfillRange[0].format("YYYY-MM-DD"),
                end_date: backfillRange[1].format("YYYY-MM-DD"),
              },
            );
            message.success(`成功生成 ${res.count} 个历史补数运行实例`);
            setBackfillOpen(false);
            loadAll();
          } catch (e: any) {
            message.error(e.message || "补数发起失败");
          }
        }}
      >
        <Space direction="vertical" size={10} style={{ width: "100%" }}>
          <div className="ddp-ops-reset-desc">
            系统将按该任务的调度周期自动展开日期范围内的业务批次，并精准渲染每个批次的时间宏变量。
          </div>
          <DatePicker.RangePicker
            style={{ width: "100%" }}
            value={backfillRange as any}
            onChange={(vals) => setBackfillRange(vals as any)}
          />
        </Space>
      </Modal>

      {/* Batch Create Offline Tasks Modal (Dual-Pane SourceTablePicker matching DDP) */}
      <Modal
        title={
          <div className="ddp-picker-modal-head">
            <div className="ddp-picker-modal-head-text">
              <div className="ddp-picker-modal-title">批量整库生成离线同步任务</div>
              <div className="ddp-picker-modal-desc">
                选择源与目标数据源后，可在下方双栏树中跨库多选待生成离线任务的源表（或底部手工批量输入）。
              </div>
            </div>
          </div>
        }
        open={batchOpen}
        width={860}
        closable={!batchSubmitting}
        maskClosable={!batchSubmitting}
        onCancel={() => {
          if (!batchSubmitting) setBatchOpen(false);
        }}
        footer={
          <div className="ddp-picker-modal-footer">
            <span className="ddp-ops-item-meta">
              {batchSelectedTables.length > 0
                ? `已选择 ${batchSelectedTables.length} 张源表，将各生成 1 条离线任务`
                : "请在下方左侧勾选源表或在底部手工添加"}
            </span>
            <Space size={8}>
              <Button size="small" disabled={batchSubmitting} onClick={() => setBatchOpen(false)}>
                取消
              </Button>
              <Button
                size="small"
                type="primary"
                loading={batchSubmitting}
                disabled={batchSubmitting || batchSelectedTables.length === 0}
                onClick={async () => {
                  let v: any;
                  try {
                    v = await batchForm.validateFields();
                  } catch {
                    return;
                  }
                  if (batchSelectedTables.length === 0) {
                    message.error("请至少选择一张源表");
                    return;
                  }
                  const tables = batchSelectedTables.map((item) => ({
                    source_db: item.database,
                    source_table: item.table,
                    target_db: v.target_db?.trim() || item.database,
                    target_table: `${v.table_prefix?.trim() || ""}${item.table}`,
                  }));
                  setBatchSubmitting(true);
                  try {
                    const res = await api.post(
                      `/api/v1/projects/${currentProjectId}/tasks/batch-create-offline`,
                      {
                        batch_name: v.batch_name,
                        source_ds_id: v.source_ds_id,
                        target_ds_id: v.target_ds_id,
                        resource_group_id: resourceGroups[0]?.id,
                        name_prefix: v.name_prefix?.trim() || "offline",
                        write_mode: "upsert",
                        auto_create_table: true,
                        tables,
                      },
                    );
                    message.success(`批量创建完成：成功 ${res.success_count}，失败 ${res.failed_count}`);
                    setBatchOpen(false);
                    loadAll();
                  } catch (e: any) {
                    message.error(e.message || "批量创建失败");
                  } finally {
                    setBatchSubmitting(false);
                  }
                }}
              >
                {batchSelectedTables.length > 0
                  ? `确认批量生成 (${batchSelectedTables.length})`
                  : "确认批量生成"}
              </Button>
            </Space>
          </div>
        }
      >
        <Form form={batchForm} layout="vertical" size="small">
          <Row gutter={10}>
            <Col span={8}>
              <Form.Item name="batch_name" label="批次名称" rules={[{ required: true }]} initialValue="批量离线导入">
                <Input />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="source_ds_id" label="源数据源" rules={[{ required: true }]}>
                <Select
                  showSearch
                  optionFilterProp="label"
                  placeholder="选择源数据源"
                  onChange={() => setBatchSelectedTables([])}
                  options={dataSources
                    .filter((d) => d.allowed_role !== "target_only")
                    .map((d) => ({
                      value: d.id,
                      label: `${d.name} (${formatEngineLabel(d.engine_type)})`,
                    }))}
                />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="target_ds_id" label="目标数据源" rules={[{ required: true }]}>
                <Select
                  showSearch
                  optionFilterProp="label"
                  placeholder="选择目标数据源"
                  options={dataSources
                    .filter((d) => d.allowed_role !== "source_only")
                    .map((d) => ({
                      value: d.id,
                      label: `${d.name} (${formatEngineLabel(d.engine_type)})`,
                    }))}
                />
              </Form.Item>
            </Col>
          </Row>
          <Row gutter={10}>
            <Col span={8}>
              <Form.Item name="name_prefix" label="任务名前缀" initialValue="offline">
                <Input placeholder="offline" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="target_db" label="目标库名（留空同源库）">
                <Input placeholder="可选覆盖目标库" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="table_prefix" label="目标表前缀（可选）">
                <Input placeholder="例如：ods_" />
              </Form.Item>
            </Col>
          </Row>
        </Form>
        {batchOpen && (
          <SourceTablePicker
            projectId={currentProjectId}
            sourceDsId={watchBatchSrcDsId || 0}
            sourceEngine={batchSrcDsObj?.engine_type || "mysql"}
            sourceDsDatabase={batchSrcDsObj?.database_name || ""}
            selectedTables={batchSelectedTables}
            setSelectedTables={setBatchSelectedTables}
            rightPaneTitle="待批量生成任务的源表"
          />
        )}
      </Modal>

      <TaskPrecheckModal
        projectId={currentProjectId}
        taskId={precheckTarget?.id ?? null}
        taskName={precheckTarget?.name}
        open={Boolean(precheckTarget)}
        onClose={() => setPrecheckTarget(null)}
        proceedLabel="确认并立即执行"
        onProceedStart={
          canOperateTask && precheckTarget
            ? async () => {
                try {
                  await api.post(
                    `/api/v1/projects/${currentProjectId}/tasks/${precheckTarget.id}/run-now`,
                    {},
                  );
                  message.success(t("offline.runNowSuccess"));
                  loadAll();
                } catch (e: any) {
                  message.error(e.message || "触发执行失败");
                }
              }
            : undefined
        }
      />

      <MigrationAssistantModal
        open={migrationOpen}
        projectId={currentProjectId}
        defaultSyncMode="offline"
        onClose={() => setMigrationOpen(false)}
        onImported={() => {
          loadAll();
        }}
      />
    </div>
  );
};
