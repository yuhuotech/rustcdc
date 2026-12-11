import React, { useCallback, useEffect, useRef, useState } from "react";
import { App as AntdApp, Button, Drawer, Form, Modal, Space, Spin } from "antd";
import { api } from "../api/client";
import { normalizeTimestampToSecondMs } from "../components/DateTimeSecondPicker";
import { type FieldMappingRow } from "../components/FieldMapperEditor";
import { RealtimeOpsDrawer } from "../components/RealtimeOpsDrawer";
import {
  RealtimeTaskWizard,
  type WizardAdvParamRow,
  type WizardTableOverrideRow,
} from "../components/RealtimeTaskWizard";
import { useAuth } from "../context/AuthContext";
import { useTabActive, useTabKey, useTabs } from "../context/TabsContext";

interface RealtimeEditorTabPageProps {
  taskId?: number;
}

export const RealtimeEditorTabPage: React.FC<RealtimeEditorTabPageProps> = ({ taskId }) => {
  const { currentProjectId } = useAuth();
  const { message } = AntdApp.useApp();
  const { closeTab, updateTabTitle, notifyDataChanged, dataRevision } = useTabs();
  const isTabActive = useTabActive();
  const tabKey = useTabKey();

  const [form] = Form.useForm();
  const watchSourceDsId = Form.useWatch("source_ds_id", form);
  const watchName = Form.useWatch("name", form);

  const [loadingInit, setLoadingInit] = useState(true);
  const [editingTask, setEditingTask] = useState<any | null>(null);
  const [initialValues, setInitialValues] = useState<Record<string, any>>({});
  const [step, setStep] = useState(0);
  const [saving, setSaving] = useState(false);
  const [opsOpen, setOpsOpen] = useState(false);

  const [dataSources, setDataSources] = useState<any[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [alertRules, setAlertRules] = useState<any[]>([]);
  const [paramCatalog, setParamCatalog] = useState<any[]>([]);

  const [srcNamespaces, setSrcNamespaces] = useState<string[]>([]);
  const [pickerNs, setPickerNs] = useState<string>("");
  const [srcTables, setSrcTables] = useState<string[]>([]);
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [selectedTables, setSelectedTables] = useState<
    { data_source_id?: number | null; database: string; table: string }[]
  >([]);

  const [tableOverrides, setTableOverrides] = useState<WizardTableOverrideRow[]>([]);
  const [globalFieldMappings, setGlobalFieldMappings] = useState<FieldMappingRow[]>([]);
  const [overrideMapperIdx, setOverrideMapperIdx] = useState<number | null>(null);
  const [previewItems, setPreviewItems] = useState<any[]>([]);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [batchCreating, setBatchCreating] = useState(false);
  const [advParams, setAdvParams] = useState<WizardAdvParamRow[]>([]);
  const [ddlModalText, setDdlModalText] = useState<string | null>(null);

  const prevActiveRef = useRef(isTabActive);
  const initializedRef = useRef(false);

  const refreshReferenceLists = useCallback(async () => {
    if (!currentProjectId) return;
    try {
      const [dsRes, rgRes, arRes, pcRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/data-sources`),
        api.get("/api/v1/resource-groups"),
        api.get(`/api/v1/projects/${currentProjectId}/alert-rules`).catch(() => ({ items: [] })),
        api.get("/api/v1/advanced-param-catalog").catch(() => ({ items: [] })),
      ]);
      setDataSources(dsRes.items || []);
      setResourceGroups(rgRes.items || []);
      setAlertRules(arRes.items || []);
      setParamCatalog(pcRes.items || []);
      return rgRes.items || [];
    } catch {
      return [];
    }
  }, [currentProjectId]);

  // Initial load for Create or Edit mode
  useEffect(() => {
    if (!currentProjectId) return;
    let alive = true;
    (async () => {
      setLoadingInit(true);
      try {
        const rgs = (await refreshReferenceLists()) || [];
        if (!alive) return;

        if (taskId) {
          let found: any;
          try {
            found = await api.get(`/api/v1/projects/${currentProjectId}/tasks/${taskId}`);
          } catch (err: any) {
            if (!alive) return;
            message.error(err?.message || `未找到实时任务 #${taskId}`);
            closeTab(tabKey, "/realtime");
            return;
          }
          if (!alive) return;
          if (!found) {
            message.error(`未找到实时任务 #${taskId}`);
            closeTab(tabKey, "/realtime");
            return;
          }
          setEditingTask(found);
          updateTabTitle(tabKey, `编辑 · ${found.name}`);

          const c = found.config || {};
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
          const parsedAdv: WizardAdvParamRow[] = [];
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

          setInitialValues({
            name: found.name,
            description: found.description,
            task_type: found.task_type || c.task_type || "whole_db",
            source_ds_id: found.source_ds_id,
            extra_data_source_ids: c.source?.extra_data_source_ids || [],
            target_ds_id: found.target_ds_id,
            resource_group_id: found.resource_group_id,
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
            alert_rule_ids: Array.isArray(found.alert_rule_ids) ? found.alert_rule_ids : [],
            write_error_policy: c.runtime?.write_error_policy || "restart",
            column_not_match_policy: c.runtime?.column_not_match_policy || "stop",
            max_dirty_rows: c.runtime?.max_dirty_rows ?? 0,
            checkpoint_interval_secs: c.runtime?.checkpoint_interval_secs ?? 10,
            max_restart_attempts: c.runtime?.max_restart_attempts ?? -1,
            lag_alert_threshold_secs: c.runtime?.lag_alert_threshold_secs ?? 600,
            snapshot_parallelism: c.runtime?.snapshot_resource?.parallelism ?? 2,
            incremental_parallelism: c.runtime?.incremental_resource?.parallelism ?? 2,
          });
        } else {
          setEditingTask(null);
          setInitialValues({
            task_type: "whole_db",
            resource_group_id: rgs[0]?.id,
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
          });
        }
        initializedRef.current = true;
      } catch (e: any) {
        if (alive) message.error(e.message || "加载实时任务配置失败");
      } finally {
        if (alive) setLoadingInit(false);
      }
    })();
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [currentProjectId, taskId]);

  // Silently refresh DataSources / ResourceGroups / AlertRules when switching back to this Tab
  useEffect(() => {
    if (isTabActive && !prevActiveRef.current && initializedRef.current) {
      refreshReferenceLists();
    }
    prevActiveRef.current = isTabActive;
  }, [isTabActive, refreshReferenceLists]);

  useEffect(() => {
    if (initializedRef.current && dataRevision.datasources > 0) {
      refreshReferenceLists();
    }
  }, [dataRevision.datasources, refreshReferenceLists]);

  // Live dynamic Tab title for new task creation
  useEffect(() => {
    if (!taskId && initializedRef.current) {
      const trimmed = String(watchName || "").trim();
      updateTabTitle(tabKey, trimmed ? `新建 · ${trimmed}` : "新建实时任务");
    }
  }, [tabKey, taskId, updateTabTitle, watchName]);

  const loadSourceNamespaces = async () => {
    if (!currentProjectId || !watchSourceDsId) {
      message.warning("请先选择源数据源");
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
      message.warning("请先在「数据来源设置」中勾选至少一张源表，再执行映射预览");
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

  const insertParamFromCatalog = (doc: any) => {
    const scope = (doc.scope === "source" || doc.scope === "target" ? doc.scope : "runtime") as
      | "source"
      | "target"
      | "runtime";
    setAdvParams((prev) => {
      if (prev.some((p) => p.scope === scope && p.key === doc.key)) return prev;
      return [...prev, { scope, key: doc.key, value: doc.default_value || "" }];
    });
    message.info(`已插入参数 ${doc.key} (${scope})`);
  };

  const handleSave = async (andSubmit: boolean) => {
    if (!currentProjectId) return;
    let validatedVals: any;
    try {
      validatedVals = await form.validateFields();
    } catch (err: any) {
      const firstErr = err?.errorFields?.[0]?.errors?.[0];
      message.warning(firstErr || "请先补全必填项（任务名称、源数据源、目标数据源）");
      return;
    }

    const vals = { ...initialValues, ...form.getFieldsValue(true), ...validatedVals };
    const srcDs = dataSources.find((d) => d.id === vals.source_ds_id);
    const existingSource = editingTask?.config?.source || {};
    const existingRuntime = editingTask?.config?.runtime || {};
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
      sync_mode: "realtime",
      task_type: vals.task_type || "whole_db",
      config_mode: "form",
      source_ds_id: vals.source_ds_id,
      target_ds_id: vals.target_ds_id,
      resource_group_id: vals.resource_group_id || null,
      description: String(vals.description ?? "").trim() || null,
      config,
      alert_rule_ids: vals.alert_rule_ids || [],
      commit_message: editingTask ? "更新实时同步配置" : "创建实时同步任务",
    };

    setSaving(true);
    try {
      let savedId = editingTask?.id;
      if (editingTask) {
        await api.put(`/api/v1/projects/${currentProjectId}/tasks/${editingTask.id}`, payload);
      } else {
        const res = await api.post(`/api/v1/projects/${currentProjectId}/tasks`, payload);
        savedId = res.id;
        setEditingTask(res);
      }
      if (andSubmit && savedId) {
        await api.post(`/api/v1/projects/${currentProjectId}/tasks/${savedId}/submit`, {
          commit_message: "Web 控制台发布",
        });
      }
      message.success(andSubmit ? "实时任务已保存并提交发布" : "实时任务草稿已保存");
      notifyDataChanged("realtime_tasks");
      closeTab(tabKey, "/realtime");
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
    }
  };

  if (loadingInit) {
    return (
      <div style={{ padding: 64, textAlign: "center" }}>
        <Spin tip="正在加载实时同步配置..." />
      </div>
    );
  }

  return (
    <>
      <RealtimeTaskWizard
        form={form}
        initialValues={initialValues}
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
        onSave={handleSave}
        onBack={() => closeTab(tabKey, "/realtime")}
        onOpenOps={editingTask ? () => setOpsOpen(true) : undefined}
      />

      {editingTask && (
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
            taskId={editingTask.id}
            open={opsOpen}
            onClose={() => setOpsOpen(false)}
            onChanged={() => notifyDataChanged("realtime_tasks")}
            hideEditAction
          />
        </Drawer>
      )}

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
        <div className="code-block">{ddlModalText}</div>
      </Modal>
    </>
  );
};
