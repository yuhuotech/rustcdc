import React, { useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowLeftOutlined,
  CheckOutlined,
  CloseOutlined,
  CopyOutlined,
  DatabaseOutlined,
  DeleteOutlined,
  EyeOutlined,
  PlusOutlined,
  QuestionCircleOutlined,
  ReloadOutlined,
  SearchOutlined,
  SendOutlined,
  SwapOutlined,
  ThunderboltOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import {
  Alert,
  App as AntdApp,
  AutoComplete,
  Button,
  Checkbox,
  Drawer,
  Form,
  Input,
  InputNumber,
  Popover,
  Radio,
  Select,
  Space,
  Table,
  Tabs,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import type { FormInstance } from "antd";
import { useNavigate } from "react-router-dom";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useI18n, type MessageKey } from "../i18n";
import { AdvancedParamEditor } from "./AdvancedParamEditor";
import { FieldMapperEditor, type FieldMappingRow } from "./FieldMapperEditor";
import {
  isKafkaDecodeAliasKey,
  KafkaDecodeConfigCard,
  readKafkaDecodeParams,
  type KafkaDecodeKey,
} from "./KafkaDecodeConfigCard";
import { DateTimeSecondPicker } from "./DateTimeSecondPicker";
import { SourceTablePicker } from "./SourceTablePicker";
import {
  FALLBACK_ENGINE_CAPABILITIES,
  REALTIME_SOURCE_ENGINES,
  REALTIME_TARGET_ENGINES,
} from "../utils/engineCapabilities";

export interface DatabaseRuleRow {
  data_source_id?: number | null;
  database: string;
  table_regex: string;
  exclude_table_regex?: string;
}

interface SourceRulePreviewItem {
  database: string;
  table: string;
  estimated_rows: number;
  has_primary_key: boolean;
  matched_rules: number[];
  excluded_by_rules: number[];
}

interface SourceRulePreviewData {
  source_data_source_name: string;
  source_host: string;
  source_port: number;
  scope_mode: string;
  matched_databases: string[];
  included_count: number;
  excluded_by_rule_count: number;
  unmatched_count: number;
  total_estimated_rows: number;
  non_empty_table_count: number;
  included_tables: SourceRulePreviewItem[];
  excluded_by_rule_tables: SourceRulePreviewItem[];
  unmatched_tables: SourceRulePreviewItem[];
  included_truncated: boolean;
  excluded_truncated: boolean;
  unmatched_truncated: boolean;
  warnings: string[];
}

const REGEX_INCLUDE_EXAMPLES = [
  { label: "单个库的所有表", expr: ".*" },
  { label: "单个库的指定多张表", expr: "(table1|table2|table3)" },
  { label: "多个前缀开头的表", expr: "(c.*|g.*|r.*)" },
  { label: "按日期/年份通配的表", expr: "ord_202[4-6].*" },
];

const REGEX_EXCLUDE_EXAMPLES = [
  { label: "排除 _bak 结尾的备份表", expr: ".*_bak$" },
  { label: "排除备份表与临时表", expr: "(.*_bak|.*_tmp|tmp_.*)" },
  { label: "排除指定的几张表", expr: "(exclude1|exclude2|exclude3)" },
];

export interface WizardTableOverrideRow {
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

export interface WizardAdvParamRow {
  scope: "source" | "target" | "runtime";
  key: string;
  value: string;
}

const WIZARD_STEPS: { id: number; titleKey: MessageKey }[] = [
  { id: 0, titleKey: "realtime.wizardStep0" },
  { id: 1, titleKey: "realtime.wizardStep1" },
  { id: 2, titleKey: "realtime.wizardStep2" },
  { id: 3, titleKey: "realtime.wizardStep3" },
  { id: 4, titleKey: "realtime.wizardStep4" },
  { id: 5, titleKey: "realtime.wizardStep5" },
];

const QUICK_LINKS = [
  { src: "mysql", dst: "doris", label: "MySQL → Doris / StarRocks", tag: "常用入仓" },
  { src: "mysql", dst: "rustsql", label: "MySQL → RustSQL", tag: "实时入湖" },
  { src: "rustsql", dst: "doris", label: "RustSQL → Doris", tag: "原生 CDC" },
  { src: "rustsql", dst: "mysql", label: "RustSQL → MySQL", tag: "双向回流" },
  { src: "mysql", dst: "clickhouse", label: "MySQL → ClickHouse", tag: "实时数仓" },
  { src: "postgres", dst: "doris", label: "PostgreSQL → Doris", tag: "PG 入仓" },
  { src: "kingbase", dst: "doris", label: "人大金仓 → Doris", tag: "信创同步" },
  { src: "oceanbase", dst: "doris", label: "OceanBase → Doris", tag: "OB 实时" },
  { src: "sqlserver", dst: "doris", label: "SQL Server → Doris", tag: "纯Rust TDS" },
  { src: "mysql", dst: "mysql", label: "MySQL → MySQL", tag: "同构实时" },
  { src: "mysql", dst: "elasticsearch", label: "MySQL → Elasticsearch", tag: "搜索索引" },
  { src: "mongodb", dst: "doris", label: "MongoDB → Doris", tag: "文档入仓" },
  { src: "kafka", dst: "doris", label: "Kafka → Doris", tag: "消息入仓" },
  { src: "mysql", dst: "kafka", label: "MySQL → Kafka", tag: "CDC 广播" },
];

const ENGINE_LABELS: Record<string, string> = Object.fromEntries(
  Object.values(FALLBACK_ENGINE_CAPABILITIES).map((c) => [c.engine, c.label]),
);

const SOURCE_ENGINE_LIST = REALTIME_SOURCE_ENGINES;
const TARGET_ENGINE_LIST = REALTIME_TARGET_ENGINES;

const DDL_ITEMS = [
  { key: "create_table", label: "新增表" },
  { key: "drop_table", label: "删除表" },
  { key: "rename_table", label: "重命名表" },
  { key: "truncate_table", label: "清空表" },
  { key: "add_column", label: "新增列（含启动自动补齐缺失列）" },
  { key: "drop_column", label: "删除列" },
  { key: "rename_column", label: "重命名列" },
  { key: "modify_column_type", label: "修改列类型" },
  { key: "sync_default_value", label: "默认值" },
];

const DDL_ACTION_OPTIONS = [
  { value: "auto_apply", label: "自动应用" },
  { value: "ignore", label: "忽略变更" },
  { value: "error_stop", label: "报错停止" },
];

export interface RealtimeTaskWizardProps {
  form: FormInstance;
  initialValues: Record<string, any>;
  step: number;
  setStep: (next: number) => void;
  editingTask: any | null;
  saving: boolean;
  currentProjectId: number | null;
  dataSources: any[];
  resourceGroups: any[];
  alertRules: any[];
  paramCatalog: any[];
  srcNamespaces: string[];
  pickerNs: string;
  srcTables: string[];
  catalogLoading: boolean;
  selectedTables: { data_source_id?: number | null; database: string; table: string }[];
  setSelectedTables: React.Dispatch<
    React.SetStateAction<{ data_source_id?: number | null; database: string; table: string }[]>
  >;
  tableOverrides: WizardTableOverrideRow[];
  setTableOverrides: React.Dispatch<React.SetStateAction<WizardTableOverrideRow[]>>;
  globalFieldMappings: FieldMappingRow[];
  setGlobalFieldMappings: React.Dispatch<React.SetStateAction<FieldMappingRow[]>>;
  overrideMapperIdx: number | null;
  setOverrideMapperIdx: (idx: number | null) => void;
  previewItems: any[];
  setPreviewItems: React.Dispatch<React.SetStateAction<any[]>>;
  previewLoading: boolean;
  batchCreating: boolean;
  advParams: WizardAdvParamRow[];
  setAdvParams: React.Dispatch<React.SetStateAction<WizardAdvParamRow[]>>;
  onLoadSourceNamespaces: () => void;
  onLoadSourceTables: (ns: string) => void;
  onPreviewMapping: () => void;
  onBatchCreateTables: () => void;
  onShowDdl: (ddl: string) => void;
  onInsertParamFromCatalog?: (doc: any) => void;
  onSave: (andSubmit: boolean) => void;
  onBack: () => void;
  onOpenOps?: () => void;
  drawerMode?: boolean;
}

export const RealtimeTaskWizard: React.FC<RealtimeTaskWizardProps> = ({
  form,
  initialValues,
  step,
  setStep,
  editingTask,
  saving,
  currentProjectId,
  dataSources,
  resourceGroups,
  alertRules,
  paramCatalog,
  srcNamespaces,
  pickerNs,
  srcTables,
  catalogLoading,
  selectedTables,
  setSelectedTables,
  tableOverrides,
  setTableOverrides,
  globalFieldMappings,
  setGlobalFieldMappings,
  overrideMapperIdx,
  setOverrideMapperIdx,
  previewItems,
  setPreviewItems,
  previewLoading,
  batchCreating,
  advParams,
  setAdvParams,
  onLoadSourceNamespaces,
  onLoadSourceTables,
  onPreviewMapping,
  onBatchCreateTables,
  onShowDdl,
  onSave,
  onBack,
  onOpenOps,
  drawerMode = false,
}) => {
  const navigate = useNavigate();
  const { t } = useI18n();
  const { hasProjectPerm } = useAuth();
  const canWriteTask = hasProjectPerm("task:write", currentProjectId);
  const { message } = AntdApp.useApp();
  const [mappingAllBizDbs, setMappingAllBizDbs] = useState(false);

  // Watched form values merged with initialValues so Step 6 preview renders accurately on first frame
  const watchedVals = Form.useWatch([], form);
  const allVals = useMemo(
    () => ({ ...initialValues, ...(watchedVals || {}) }),
    [initialValues, watchedVals],
  );
  const watchName = allVals.name || "";
  const watchTaskType = allVals.task_type || "whole_db";
  const watchSourceDsId = allVals.source_ds_id;
  const watchExtraDsIds: number[] = allVals.extra_data_source_ids || [];
  const watchTargetDsId = allVals.target_ds_id;
  const watchScopeMode = allVals.scope_mode || "selected_databases";
  const watchReadMode = allVals.read_mode || "full_and_incremental";
  const watchStartupMode = allVals.startup_mode || "initial";
  const watchConsistency = allVals.consistency || "at_least_once";
  const watchFilteredOps: string[] = allVals.filtered_ops || [];
  const watchSyncGhost = Boolean(allVals.sync_ghost_temp_tables);
  const watchWriteMode = allVals.write_mode || "upsert";
  const watchDbMatch = allVals.db_match_strategy || "same_as_source";
  const watchCustomDbName = allVals.custom_db_name || "";
  const watchTableMatch = allVals.table_match_strategy || "same_as_source";
  const watchCaseStrategy = allVals.case_strategy || "keep_source";
  const watchSysMetaEnabled = Boolean(allVals.sys_meta_enabled);
  const watchReconcileEnabled = Boolean(allVals.reconcile_enabled);
  const watchDdlErrorPolicy = allVals.ddl_error_policy || "ignore_if_compatible";
  const watchWriteErrorPolicy = allVals.write_error_policy || "restart";
  const watchColumnNotMatchPolicy = allVals.column_not_match_policy || "stop";
  const watchAlertRuleIds: number[] = allVals.alert_rule_ids || [];
  const watchDbRules: DatabaseRuleRow[] = useMemo(() => {
    if (Array.isArray(allVals.database_rules) && allVals.database_rules.length > 0) {
      return allVals.database_rules;
    }
    return [
      {
        database: allVals.source_db || "",
        table_regex: allVals.table_regex || ".*",
        exclude_table_regex: allVals.exclude_table_regex || "",
      },
    ];
  }, [allVals.database_rules, allVals.source_db, allVals.table_regex, allVals.exclude_table_regex]);

  // Preferred engine pair in Step 1 (helps filter DataSources in Steps 2 & 3 cleanly)
  const initialSrcEngine =
    dataSources.find((d) => d.id === watchSourceDsId)?.engine_type ||
    editingTask?.source_engine ||
    "mysql";
  const initialDstEngine =
    dataSources.find((d) => d.id === watchTargetDsId)?.engine_type ||
    editingTask?.target_engine ||
    "doris";

  const [srcEngine, setSrcEngine] = useState<string>(initialSrcEngine);
  const [dstEngine, setDstEngine] = useState<string>(initialDstEngine);
  const [alertSearch, setAlertSearch] = useState("");
  const [previewSearch, setPreviewSearch] = useState("");
  const [submitImmediately, setSubmitImmediately] = useState(true);
  const [nameErr, setNameErr] = useState(false);

  // Step 2: Source rules mapping preview state
  const [rulePreview, setRulePreview] = useState<SourceRulePreviewData | null>(null);
  const [rulePreviewLoading, setRulePreviewLoading] = useState(false);
  const [rulePreviewTab, setRulePreviewTab] = useState<"included" | "excluded" | "unmatched">("included");
  const [rulePreviewDbFilter, setRulePreviewDbFilter] = useState<string>("ALL");
  const [rulePreviewRuleFilter, setRulePreviewRuleFilter] = useState<number | "ALL">("ALL");
  const [rulePreviewSearch, setRulePreviewSearch] = useState("");
  const [rulePreviewSentRules, setRulePreviewSentRules] = useState<DatabaseRuleRow[]>([]);
  const [rulePreviewOpen, setRulePreviewOpen] = useState(false);

  useEffect(() => {
    form.resetFields();
    form.setFieldsValue(initialValues);
    if (!editingTask?.source_engine && !initialValues?.source_ds_id) {
      setSrcEngine("mysql");
    }
    if (!editingTask?.target_engine && !initialValues?.target_ds_id) {
      setDstEngine("doris");
    }
    setNameErr(false);
    setRulePreview(null);
    setRulePreviewOpen(false);
    setRulePreviewDbFilter("ALL");
    setRulePreviewRuleFilter("ALL");
    setRulePreviewSearch("");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [form, initialValues]);

  useEffect(() => {
    const curSrcId = form.getFieldValue("source_ds_id") ?? initialValues?.source_ds_id;
    const nextSrc =
      dataSources.find((d) => d.id === curSrcId)?.engine_type || editingTask?.source_engine;
    if (nextSrc) setSrcEngine(nextSrc);

    const curDstId = form.getFieldValue("target_ds_id") ?? initialValues?.target_ds_id;
    const nextDst =
      dataSources.find((d) => d.id === curDstId)?.engine_type || editingTask?.target_engine;
    if (nextDst) setDstEngine(nextDst);
  }, [
    form,
    dataSources,
    initialValues?.source_ds_id,
    initialValues?.target_ds_id,
    editingTask?.source_engine,
    editingTask?.target_engine,
  ]);

  const srcDsObj = dataSources.find((d) => d.id === watchSourceDsId);
  const tgtDsObj = dataSources.find((d) => d.id === watchTargetDsId);

  const effectiveSrcEngine = srcDsObj?.engine_type || srcEngine;
  const effectiveDstEngine = tgtDsObj?.engine_type || dstEngine;

  const sourceAllowedDs = useMemo(
    () => dataSources.filter((d) => d.allowed_role !== "target_only"),
    [dataSources],
  );
  const targetAllowedDs = useMemo(
    () => dataSources.filter((d) => d.allowed_role !== "source_only"),
    [dataSources],
  );

  const filteredSrcDs = useMemo(() => {
    const matched = sourceAllowedDs.filter((d) => d.engine_type === srcEngine);
    return matched.length > 0 ? matched : sourceAllowedDs;
  }, [sourceAllowedDs, srcEngine]);

  const filteredTgtDs = useMemo(() => {
    const matched = targetAllowedDs.filter((d) => d.engine_type === dstEngine);
    return matched.length > 0 ? matched : targetAllowedDs;
  }, [targetAllowedDs, dstEngine]);

  const sameEngineExtraCandidates = useMemo(
    () =>
      sourceAllowedDs.filter(
        (d) =>
          d.id !== watchSourceDsId &&
          d.id !== watchTargetDsId &&
          (!srcDsObj || d.engine_type === srcDsObj.engine_type),
      ),
    [sourceAllowedDs, srcDsObj, watchSourceDsId, watchTargetDsId],
  );

  const bizDbSeqRef = useRef(0);
  const rulePreviewSeqRef = useRef(0);

  useEffect(() => {
    bizDbSeqRef.current += 1;
    rulePreviewSeqRef.current += 1;
    setRulePreviewOpen(false);
    setRulePreview(null);
    setMappingAllBizDbs(false);
    setRulePreviewLoading(false);
  }, [currentProjectId, watchSourceDsId]);

  const handleMapAllBusinessDbs = async () => {
    if (!currentProjectId || !watchSourceDsId) {
      message.warning("请先选择源数据源");
      return;
    }
    const seq = ++bizDbSeqRef.current;
    setMappingAllBizDbs(true);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${watchSourceDsId}/namespaces?exclude_system=true`,
      );
      if (seq !== bizDbSeqRef.current) return;
      const bizDbs: string[] = res?.items || [];
      if (bizDbs.length === 0) {
        message.warning("未发现可映射的非系统业务库");
        return;
      }
      form.setFieldsValue({
        scope_mode: "selected_databases",
        database_rules: bizDbs.map((db) => ({
          database: db,
          table_regex: ".*",
          exclude_table_regex: "",
        })),
      });
      message.success(`已自动排除系统库并映射 ${bizDbs.length} 个业务库`);
    } catch (e: any) {
      if (seq !== bizDbSeqRef.current) return;
      message.error(e?.message || "探测业务库列表失败");
    } finally {
      if (seq === bizDbSeqRef.current) {
        setMappingAllBizDbs(false);
      }
    }
  };

  const updateDbRules = (next: DatabaseRuleRow[]) => {
    form.setFieldValue(
      "database_rules",
      next.length > 0 ? next : [{ database: "", table_regex: ".*", exclude_table_regex: "" }],
    );
  };

  const handlePreviewSourceRules = async (focusUiRowIdx?: number) => {
    if (!currentProjectId || !watchSourceDsId) {
      message.warning("请先选择源数据源");
      return;
    }
    const rawRules = watchDbRules;
    let focusSentIdx: number | null = null;
    const normalizedRules: DatabaseRuleRow[] = [];
    if (watchScopeMode === "selected_databases") {
      if (focusUiRowIdx != null) {
        const targetRow = rawRules[focusUiRowIdx];
        if (!targetRow || !String(targetRow.database || "").trim()) {
          message.warning("请先填写该行的源库名称后再预览");
          return;
        }
      }
      rawRules.forEach((r, idx) => {
        const dbs = String(r.database || "")
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean);
        for (const db of dbs) {
          normalizedRules.push({
            database: db,
            table_regex: String(r.table_regex || "").trim() || ".*",
            exclude_table_regex: String(r.exclude_table_regex || "").trim() || undefined,
          });
          if (focusUiRowIdx === idx && focusSentIdx === null) {
            focusSentIdx = normalizedRules.length;
          }
        }
      });
    }
    const seq = ++rulePreviewSeqRef.current;
    setRulePreviewLoading(true);
    setRulePreviewOpen(true);
    try {
      const res: SourceRulePreviewData = await api.post(
        `/api/v1/projects/${currentProjectId}/preview-source-rules`,
        {
          source_data_source_id: watchSourceDsId,
          scope_mode: watchScopeMode,
          database_rules: normalizedRules.map((r) => ({
            database: r.database,
            table_regex: r.table_regex,
            exclude_table_regex: r.exclude_table_regex || null,
          })),
          selected_tables:
            watchScopeMode === "selected_tables"
              ? selectedTables.map((t) => ({ database: t.database, table: t.table }))
              : [],
          sync_ghost_temp_tables: watchSyncGhost,
        },
      );
      if (seq !== rulePreviewSeqRef.current) return;
      setRulePreview(res);
      setRulePreviewSentRules(normalizedRules);
      setRulePreviewTab("included");
      setRulePreviewSearch("");
      if (focusSentIdx !== null) {
        setRulePreviewRuleFilter(focusSentIdx);
        setRulePreviewDbFilter("ALL");
      } else {
        setRulePreviewRuleFilter("ALL");
        setRulePreviewDbFilter("ALL");
      }
    } catch (e: any) {
      if (seq !== rulePreviewSeqRef.current) return;
      message.error(e?.message || "规则映射预览失败");
    } finally {
      if (seq === rulePreviewSeqRef.current) {
        setRulePreviewLoading(false);
      }
    }
  };

  const renderRegexHelpPopover = (
    kind: "include" | "exclude",
    onApply?: (expr: string) => void,
  ) => {
    const examples = kind === "include" ? REGEX_INCLUDE_EXAMPLES : REGEX_EXCLUDE_EXAMPLES;
    return (
      <div style={{ width: 340, fontSize: 12 }}>
        <div style={{ fontWeight: 600, marginBottom: 8, color: "var(--rcdc-text)" }}>
          {kind === "include" ? "表名包含正则语法示例" : "表名排除正则语法示例"}
        </div>
        <div style={{ display: "flex", flexDirection: "column", gap: 6, marginBottom: 10 }}>
          {examples.map((ex) => (
            <div
              key={ex.expr}
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: 8,
                padding: "5px 8px",
                borderRadius: 6,
                background: "var(--rcdc-surface-subtle)",
                border: "1px solid var(--rcdc-divider)",
              }}
            >
              <div style={{ minWidth: 0 }}>
                <div style={{ fontSize: 11.5, color: "var(--rcdc-text-secondary)" }}>
                  {ex.label}
                </div>
                <code style={{ fontSize: 11.5, color: "#1677ff" }}>{ex.expr}</code>
              </div>
              <Space size={2}>
                {onApply && (
                  <Button
                    size="small"
                    type="link"
                    style={{ padding: "0 4px", fontSize: 11.5 }}
                    onClick={() => onApply(ex.expr)}
                  >
                    填入
                  </Button>
                )}
                <Tooltip title="复制表达式">
                  <Button
                    size="small"
                    type="text"
                    icon={<CopyOutlined style={{ fontSize: 12 }} />}
                    onClick={() => {
                      navigator.clipboard?.writeText(ex.expr);
                      message.success(`已复制 ${ex.expr}`);
                    }}
                  />
                </Tooltip>
              </Space>
            </div>
          ))}
        </div>
        <div
          style={{
            padding: "7px 9px",
            borderRadius: 6,
            background: "rgba(250, 173, 20, 0.08)",
            border: "1px solid rgba(250, 173, 20, 0.25)",
            fontSize: 11.5,
            lineHeight: 1.55,
            color: "var(--rcdc-text-secondary)",
          }}
        >
          <div style={{ fontWeight: 600, color: "#d48806", marginBottom: 3 }}>注意事项</div>
          <div>• 引擎默认按整表名全匹配（自动包裹 <code>^(?:...)$</code>），使用 <code>|</code> 表示“或”时建议加括号如 <code>(a.*|b.*)</code>。</div>
          <div>• 排除表请直接填写在「排除规则」列，请勿使用 <code>(?!)</code> 负向前瞻。</div>
          <div>• 请勿使用逗号 <code>,</code> 分隔表名，多表请用 <code>|</code> 连接。</div>
        </div>
      </div>
    );
  };

  // Per-rule hit counts from latest rulePreview (1-based index -> matched count)
  const ruleHitCountMap = useMemo(() => {
    const m = new Map<number, number>();
    if (!rulePreview) return m;
    for (const item of rulePreview.included_tables || []) {
      for (const rIdx of item.matched_rules || []) {
        m.set(rIdx, (m.get(rIdx) || 0) + 1);
      }
    }
    return m;
  }, [rulePreview]);

  const rulePreviewHasFilter =
    rulePreviewDbFilter !== "ALL" ||
    rulePreviewRuleFilter !== "ALL" ||
    Boolean(rulePreviewSearch.trim());

  const filterPreviewBucket = (
    list: SourceRulePreviewItem[],
    bucket: "included" | "excluded" | "unmatched",
  ) => {
    const kw = rulePreviewSearch.trim().toLowerCase();
    return list.filter((it) => {
      if (rulePreviewDbFilter !== "ALL" && it.database !== rulePreviewDbFilter) return false;
      if (rulePreviewRuleFilter !== "ALL") {
        if (bucket === "included" && !(it.matched_rules || []).includes(rulePreviewRuleFilter)) {
          return false;
        }
        if (bucket === "excluded" && !(it.excluded_by_rules || []).includes(rulePreviewRuleFilter)) {
          return false;
        }
        if (bucket === "unmatched") {
          const sent = rulePreviewSentRules[rulePreviewRuleFilter - 1];
          if (sent && sent.database && sent.database !== "*" && it.database !== sent.database) {
            return false;
          }
        }
      }
      if (kw && !`${it.database}.${it.table}`.toLowerCase().includes(kw)) return false;
      return true;
    });
  };

  const filteredRuleIncluded = useMemo(
    () => (rulePreview ? filterPreviewBucket(rulePreview.included_tables || [], "included") : []),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [rulePreview, rulePreviewDbFilter, rulePreviewRuleFilter, rulePreviewSearch, rulePreviewSentRules],
  );
  const filteredRuleExcluded = useMemo(
    () =>
      rulePreview
        ? filterPreviewBucket(rulePreview.excluded_by_rule_tables || [], "excluded")
        : [],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [rulePreview, rulePreviewDbFilter, rulePreviewRuleFilter, rulePreviewSearch, rulePreviewSentRules],
  );
  const filteredRuleUnmatched = useMemo(
    () =>
      rulePreview ? filterPreviewBucket(rulePreview.unmatched_tables || [], "unmatched") : [],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [rulePreview, rulePreviewDbFilter, rulePreviewRuleFilter, rulePreviewSearch, rulePreviewSentRules],
  );

  const handleSwitchEngines = (nextSrc: string, nextDst: string) => {
    setSrcEngine(nextSrc);
    setDstEngine(nextDst);
    if (srcDsObj && srcDsObj.engine_type !== nextSrc) {
      const firstMatch = sourceAllowedDs.find((d) => d.engine_type === nextSrc);
      form.setFieldValue("source_ds_id", firstMatch?.id);
    }
    if (tgtDsObj && tgtDsObj.engine_type !== nextDst) {
      const firstMatch = targetAllowedDs.find((d) => d.engine_type === nextDst);
      form.setFieldValue("target_ds_id", firstMatch?.id);
    }
  };

  const handleNextStep = () => {
    if (step === 0 && !String(form.getFieldValue("name") || "").trim()) {
      setNameErr(true);
      return;
    }
    setStep(Math.min(WIZARD_STEPS.length - 1, step + 1));
  };

  const linkLabel = `${effectiveSrcEngine.toUpperCase()} → ${effectiveDstEngine.toUpperCase()}`;

  const filteredPreviewItems = useMemo(() => {
    const kw = previewSearch.trim().toLowerCase();
    if (!kw) return previewItems;
    return previewItems.filter(
      (it) =>
        `${it.source_db}.${it.source_table}`.toLowerCase().includes(kw) ||
        `${it.target_db}.${it.target_table}`.toLowerCase().includes(kw),
    );
  }, [previewItems, previewSearch]);

  const previewSections = [
    {
      title: "基本信息",
      editStep: 0,
      rows: [
        ["任务名称", watchName.trim() || "（未填写）"],
        ["同步链路", linkLabel],
        [
          "同步拓扑",
          watchTaskType === "whole_db"
            ? "整库同步"
            : watchTaskType === "single_table"
            ? "单表同步"
            : "多库分库分表合流",
        ],
        ["任务描述", allVals.description?.trim() || "-"],
      ],
    },
    {
      title: "数据来源设置",
      editStep: 1,
      rows: [
        ["数据来源", srcDsObj ? `${srcDsObj.name} (${srcDsObj.engine_type.toUpperCase()})` : "（未选择）"],
        [
          "来源表范围",
          watchScopeMode === "all_databases"
            ? "所有库表"
            : watchScopeMode === "selected_tables"
            ? `显式指定 ${selectedTables.length} 张表`
            : watchDbRules
                .filter((r) => r.database?.trim())
                .map((r) => `${r.database}/${r.table_regex || ".*"}`)
                .join(" ; ") || "（未配置）",
        ],
        ["读取模式", watchReadMode === "full_and_incremental" ? "全量 + 增量" : "仅增量"],
        ["一致性语义", watchConsistency === "exactly_once" ? "Exactly-Once (2PC)" : "At-Least-Once"],
        ["过滤操作", watchFilteredOps.length ? watchFilteredOps.join(", ") : "无（全同步）"],
        ["时区 / gh-ost", `${allVals.timezone || "Asia/Shanghai"} · gh-ost ${watchSyncGhost ? "同步" : "忽略"}`],
      ],
    },
    {
      title: "数据目标设置",
      editStep: 2,
      rows: [
        ["数据去向", tgtDsObj ? `${tgtDsObj.name} (${tgtDsObj.engine_type.toUpperCase()})` : "（未选择）"],
        ["写入模式", watchWriteMode],
        ["库名匹配", watchDbMatch === "custom" ? `自定义 (${watchCustomDbName || "-"})` : "与来源库同名"],
        [
          "表名匹配",
          watchTableMatch === "custom" ? `模板 (${allVals.custom_table_template || "-"})` : "与来源表同名",
        ],
        ["大小写策略", watchCaseStrategy],
        [
          "元数据 / 映射",
          `${watchSysMetaEnabled ? "写入系统列" : "不写入系统列"} · 单表覆写 ${tableOverrides.length} 张 · 全局映射 ${globalFieldMappings.length} 列`,
        ],
      ],
    },
    {
      title: "数据对账设置",
      editStep: 3,
      rows: [
        [
          "定时对账",
          watchReconcileEnabled
            ? `开启 (${allVals.reconcile_mode || "row_count"} · ${
                allVals.reconcile_schedule_interval_mins
                  ? `每 ${allVals.reconcile_schedule_interval_mins} 分钟`
                  : allVals.reconcile_schedule_cron
                    ? `Cron: ${allVals.reconcile_schedule_cron}`
                    : "仅手动"
              })`
            : "关闭",
        ],
        [
          "并发 / 延迟容忍",
          `${allVals.reconcile_max_concurrency ?? 2} 表并发 · 容忍 ${allVals.reconcile_lag_tolerance_secs ?? 120}s${
            allVals.reconcile_source_filter || allVals.reconcile_target_filter ? " · 已配置 WHERE 过滤" : ""
          }`,
        ],
      ],
    },
    {
      title: "运行设置",
      editStep: 4,
      rows: [
        [
          "执行资源组",
          resourceGroups.find((g) => g.id === allVals.resource_group_id)?.name || "默认资源组",
        ],
        [
          "读写并发度",
          `快照 ${allVals.snapshot_parallelism ?? 2} 线程 / 增量 ${allVals.incremental_parallelism ?? 2} 线程`,
        ],
        [
          "DDL 策略",
          `加表:${allVals.ddl_create_table} · 删表:${allVals.ddl_drop_table} · 加列:${allVals.ddl_add_column} · 异常:${watchDdlErrorPolicy}`,
        ],
        [
          "容错 / 告警",
          `写入:${watchWriteErrorPolicy} · 列不匹配:${
            watchColumnNotMatchPolicy === "ignore" ? "跳过多余列" : "报错停止"
          } · 脏数据上限:${allVals.max_dirty_rows ?? 0} · Checkpoint ${allVals.checkpoint_interval_secs ?? 10}s · 规则 ${watchAlertRuleIds.length} 条`,
        ],
      ],
    },
  ];

  return (
    <div className={drawerMode ? "ddp-wizard-drawer" : "rustcdc-page"}>
      {drawerMode ? (
        <div className="ddp-ops-header">
          <div className="ddp-ops-header-top">
            <div className="ddp-ops-title-group">
              <h3 className="ddp-ops-title" title={editingTask?.name || watchName || ""}>
                {editingTask
                  ? `${step === 5 ? "任务详情" : "编辑任务"} · ${editingTask.name}`
                  : watchName.trim() || t("realtime.wizardNewTitle")}
              </h3>
              <span className="ddp-ops-badge ddp-ops-badge--blue">{linkLabel}</span>
            </div>
            <div className="ddp-ops-header-right">
              {editingTask && onOpenOps && (
                <Button size="small" onClick={onOpenOps}>
                  {t("realtime.opsBtn")}
                </Button>
              )}
              <Button size="small" loading={saving} disabled={!canWriteTask} onClick={() => onSave(false)}>
                {t("realtime.wizardSaveDraft")}
              </Button>
              <Button
                size="small"
                type="primary"
                icon={<SendOutlined />}
                loading={saving}
                disabled={!canWriteTask}
                onClick={() => onSave(true)}
              >
                {t("realtime.wizardPublish")}
              </Button>
              <button
                type="button"
                className="ddp-ops-close-btn"
                onClick={onBack}
                aria-label="关闭"
              >
                <CloseOutlined />
              </button>
            </div>
          </div>
          {editingTask && (
            <div className="ddp-ops-subtitle">
              ID: {editingTask.id} · 当前 v{editingTask.current_version}
              {editingTask.published_version ? ` · 线上 v${editingTask.published_version}` : " · 未发布"}
            </div>
          )}
        </div>
      ) : (
        /* Compact Single-Row Action Bar inside Dynamic Tab */
        <div className="rustcdc-page-header" style={{ marginBottom: -4 }}>
          <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
            <button
              type="button"
              className="ddp-back-btn"
              onClick={onBack}
              title={t("realtime.wizardBackTitle")}
            >
              <ArrowLeftOutlined style={{ fontSize: 13 }} />
            </button>
            <Space size={8} align="center">
              <Typography.Text strong style={{ fontSize: 14.5, color: "var(--rcdc-text)" }}>
                {editingTask
                  ? t("realtime.wizardEditTitle", { name: editingTask.name })
                  : watchName.trim() || t("realtime.wizardNewTitle")}
              </Typography.Text>
              <Tag color="geekblue" style={{ margin: 0 }}>
                {linkLabel}
              </Tag>
            </Space>
          </div>

          <Space size={8}>
            {editingTask && onOpenOps && (
              <Button onClick={onOpenOps}>{t("realtime.wizardOpsBtn")}</Button>
            )}
            <Button loading={saving} disabled={!canWriteTask} onClick={() => onSave(false)}>
              {t("realtime.wizardSaveDraft")}
            </Button>
            <Button
              type="primary"
              icon={<SendOutlined />}
              loading={saving}
              disabled={!canWriteTask}
              onClick={() => onSave(true)}
            >
              {t("realtime.wizardPublish")}
            </Button>
          </Space>
        </div>
      )}

      {/* Unified DDP Card Container: Top Stepper + Spacious Body + Bottom Footer */}
      <div className={drawerMode ? "ddp-wizard-drawer-inner" : "ddp-wizard-card"}>
        {/* Slash-separated 6-Step Progress Bar */}
        <div className="ddp-wizard-stepper">
          {WIZARD_STEPS.map((s, idx) => {
            const done = step > s.id;
            const active = step === s.id;
            return (
              <React.Fragment key={s.id}>
                <button
                  type="button"
                  onClick={() => setStep(s.id)}
                  className={`ddp-step-btn ${active ? "ddp-step-btn--active" : ""}`}
                >
                  <span
                    className={`ddp-step-badge ${
                      active
                        ? "ddp-step-badge--active"
                        : done
                        ? "ddp-step-badge--done"
                        : ""
                    }`}
                  >
                    {done ? <CheckOutlined style={{ fontSize: 11 }} /> : s.id + 1}
                  </span>
                  <span>{t(s.titleKey)}</span>
                </button>
                {idx < WIZARD_STEPS.length - 1 && <span className="ddp-step-sep">/</span>}
              </React.Fragment>
            );
          })}
        </div>

        {/* Main Form Body */}
        <div className={drawerMode ? "ddp-wizard-drawer-scroll" : undefined}>
          <Form form={form} initialValues={initialValues} component="div">
            <div className="ddp-wizard-body">
            {/* ==================== STEP 1: 基本信息与链路 ==================== */}
            <div style={{ display: step === 0 ? "flex" : "none", flexDirection: "column", gap: 20 }}>
              <div className="ddp-row">
                <label className="ddp-label">
                  任务名称 <span style={{ color: "#dc2626" }}>*</span>
                </label>
                <div style={{ maxWidth: 520 }}>
                  <Form.Item
                    name="name"
                    rules={[{ required: true, message: "请输入任务名称" }]}
                    style={{ marginBottom: 0 }}
                  >
                    <Input
                      placeholder="请输入有辨识度的任务名称（如：orders-mysql-to-doris-cdc）"
                      status={nameErr ? "error" : undefined}
                      onChange={(e) => {
                        if (nameErr && e.target.value.trim()) setNameErr(false);
                      }}
                    />
                  </Form.Item>
                  {nameErr && (
                    <div style={{ fontSize: 11.5, color: "#dc2626", marginTop: 4 }}>
                      请填写任务名称后再继续
                    </div>
                  )}
                </div>
              </div>

              <div className="ddp-row">
                <label className="ddp-label">同步链路</label>
                <div style={{ display: "flex", flexDirection: "column", gap: 12, maxWidth: 780 }}>
                  <div className="ddp-quick-link-grid">
                    {QUICK_LINKS.map((lk) => {
                      const selected = effectiveSrcEngine === lk.src && effectiveDstEngine === lk.dst;
                      return (
                        <button
                          key={lk.label}
                          type="button"
                          onClick={() => handleSwitchEngines(lk.src, lk.dst)}
                          className={`ddp-quick-link-card ${selected ? "ddp-quick-link-card--active" : ""}`}
                        >
                          <span style={{ display: "inline-flex", alignItems: "center", gap: 8, fontSize: 12.5, fontWeight: 500, color: "var(--rcdc-text)" }}>
                            <DatabaseOutlined style={{ color: selected ? "#2563eb" : "#94a3b8" }} />
                            {lk.label}
                          </span>
                          <Tag color={selected ? "blue" : "default"} style={{ margin: 0, fontSize: 11 }}>
                            {lk.tag}
                          </Tag>
                        </button>
                      );
                    })}
                  </div>

                  <div className="ddp-tinted-box" style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: 10 }}>
                    <span style={{ fontSize: 12, fontWeight: 500, color: "#64748b" }}>自定义引擎组合：</span>
                    <Select
                      style={{ width: 220 }}
                      value={effectiveSrcEngine}
                      onChange={(v) => handleSwitchEngines(v, effectiveDstEngine)}
                      options={SOURCE_ENGINE_LIST.map((e) => ({
                        value: e,
                        label: `来源：${ENGINE_LABELS[e] || e.toUpperCase()}`,
                      }))}
                    />
                    <span style={{ color: "#94a3b8" }}>→</span>
                    <Select
                      style={{ width: 220 }}
                      value={effectiveDstEngine}
                      onChange={(v) => handleSwitchEngines(effectiveSrcEngine, v)}
                      options={TARGET_ENGINE_LIST.map((e) => ({
                        value: e,
                        label: `目标：${ENGINE_LABELS[e] || e.toUpperCase()}`,
                      }))}
                    />
                  </div>
                </div>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">同步拓扑</label>
                <Form.Item name="task_type" style={{ marginBottom: 0 }}>
                  <Radio.Group>
                    <Radio value="whole_db">整库同步</Radio>
                    <Radio value="single_table">单表同步</Radio>
                    <Radio value="sharding">多库分库分表合流</Radio>
                  </Radio.Group>
                </Form.Item>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">任务描述</label>
                <div style={{ maxWidth: 580, width: "100%" }}>
                  <Form.Item name="description" style={{ marginBottom: 0 }}>
                    <Input placeholder="选填，描述该同步任务的业务域与负责人说明" />
                  </Form.Item>
                </div>
              </div>
            </div>

            {/* ==================== STEP 2: 数据来源设置 ==================== */}
            <div style={{ display: step === 1 ? "flex" : "none", flexDirection: "column", gap: 18 }}>
              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">
                  数据来源 <span style={{ color: "#dc2626" }}>*</span>
                </label>
                <Space wrap size={8}>
                  <Form.Item
                    name="source_ds_id"
                    rules={[{ required: true, message: "请选择源数据源" }]}
                    style={{ marginBottom: 0 }}
                  >
                    <Select
                      showSearch
                      optionFilterProp="label"
                      style={{ width: 340 }}
                      placeholder={`请选择 ${srcEngine.toUpperCase()} 源数据源`}
                      onChange={(id) => {
                        const chosen = dataSources.find((d) => d.id === id);
                        if (chosen) setSrcEngine(chosen.engine_type);
                      }}
                      options={filteredSrcDs.map((d) => ({
                        value: d.id,
                        label: `${d.name} (${d.host}:${d.port}) [${d.engine_type.toUpperCase()}]`,
                      }))}
                    />
                  </Form.Item>
                  <Button
                    icon={<ReloadOutlined />}
                    loading={catalogLoading}
                    onClick={onLoadSourceNamespaces}
                  >
                    探测库表
                  </Button>
                  <Button type="link" size="small" onClick={() => navigate("/datasources")}>
                    管理数据源
                  </Button>
                </Space>
              </div>

              {watchSourceDsId && sameEngineExtraCandidates.length > 0 && (
                <div className="ddp-row">
                  <label className="ddp-label">附加分片源</label>
                  <div>
                    <Form.Item name="extra_data_source_ids" noStyle>
                      <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
                        {sameEngineExtraCandidates.map((d) => {
                          const active = watchExtraDsIds.includes(d.id);
                          return (
                            <button
                              key={d.id}
                              type="button"
                              onClick={() => {
                                const next = active
                                  ? watchExtraDsIds.filter((x) => x !== d.id)
                                  : [...watchExtraDsIds, d.id];
                                form.setFieldValue("extra_data_source_ids", next);
                                if (next.length > 0 && watchTaskType !== "sharding") {
                                  form.setFieldValue("task_type", "sharding");
                                }
                              }}
                              className={`ddp-chip-toggle ${active ? "ddp-chip-toggle--active" : ""}`}
                            >
                              {active ? "✓ " : "+ "}
                              {d.name}
                            </button>
                          );
                        })}
                      </div>
                    </Form.Item>
                    <div className="ddp-hint">
                      多源分库分表合流：勾选同构分片源后并发读取合流至目标表；若主键可能重叠，建议在下一步开启系统元数据列。
                    </div>
                  </div>
                </div>
              )}

              <div className="ddp-row">
                <label className="ddp-label">来源表</label>
                <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                  <Form.Item name="scope_mode" style={{ marginBottom: 0 }}>
                    <Radio.Group>
                      <Radio value="all_databases">所有库表</Radio>
                      <Radio value="selected_tables">指定表</Radio>
                      <Radio value="selected_databases">指定库（支持正则匹配）</Radio>
                    </Radio.Group>
                  </Form.Item>

                  {watchScopeMode === "selected_databases" && (
                    <Form.Item name="database_rules" noStyle>
                      <div
                        style={{
                          border: "1px solid var(--rcdc-border-soft)",
                          borderRadius: 8,
                          overflow: "hidden",
                        }}
                      >
                        <div
                          style={{
                            display: "grid",
                            gridTemplateColumns: "48px 1.1fr 1.15fr 1fr 122px",
                            gap: 8,
                            padding: "7px 10px",
                            background: "var(--rcdc-surface-muted)",
                            borderBottom: "1px solid var(--rcdc-divider)",
                            fontSize: 12,
                            fontWeight: 600,
                            color: "var(--rcdc-text-secondary)",
                            alignItems: "center",
                          }}
                        >
                          <span>#</span>
                          <span style={{ display: "inline-flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                            <span>库名 / Schema</span>
                            <button
                              type="button"
                              className="ddp-picker-refresh-btn"
                              disabled={catalogLoading}
                              onClick={onLoadSourceNamespaces}
                              title="拉取源端库列表用于下方自动补全"
                            >
                              <ReloadOutlined spin={catalogLoading} />
                              <span>探测</span>
                            </button>
                            <button
                              type="button"
                              className="ddp-picker-refresh-btn"
                              disabled={mappingAllBizDbs || !watchSourceDsId}
                              onClick={() => void handleMapAllBusinessDbs()}
                              title="自动排除系统库并将全部业务库一键填入同步范围"
                            >
                              <ThunderboltOutlined />
                              <span>{mappingAllBizDbs ? "探测中..." : "全部业务库"}</span>
                            </button>
                          </span>
                          <span style={{ display: "inline-flex", alignItems: "center", gap: 5 }}>
                            <span>表名匹配规则 (Regex)</span>
                            <Popover
                              trigger="click"
                              placement="bottomLeft"
                              content={renderRegexHelpPopover("include")}
                            >
                              <Button
                                type="link"
                                size="small"
                                style={{ padding: 0, height: "auto", fontSize: 11.5 }}
                                icon={<QuestionCircleOutlined />}
                              >
                                语法示例
                              </Button>
                            </Popover>
                          </span>
                          <span style={{ display: "inline-flex", alignItems: "center", gap: 5 }}>
                            <span>排除规则（选填）</span>
                            <Popover
                              trigger="click"
                              placement="bottomLeft"
                              content={renderRegexHelpPopover("exclude")}
                            >
                              <Button
                                type="link"
                                size="small"
                                style={{ padding: 0, height: "auto", fontSize: 11.5 }}
                                icon={<QuestionCircleOutlined />}
                              >
                                示例
                              </Button>
                            </Popover>
                          </span>
                          <span style={{ textAlign: "right" }}>操作</span>
                        </div>

                        {watchDbRules.map((rule, idx) => {
                          const hitCnt = rulePreview ? ruleHitCountMap.get(idx + 1) : undefined;
                          const isFocusedRule =
                            rulePreviewOpen && rulePreviewRuleFilter === idx + 1;
                          return (
                            <div
                              key={idx}
                              style={{
                                display: "grid",
                                gridTemplateColumns: "48px 1.1fr 1.15fr 1fr 122px",
                                gap: 8,
                                padding: "8px 10px",
                                borderBottom:
                                  idx < watchDbRules.length - 1
                                    ? "1px solid var(--rcdc-divider)"
                                    : "none",
                                background: isFocusedRule
                                  ? "rgba(22, 119, 255, 0.06)"
                                  : undefined,
                                alignItems: "center",
                              }}
                            >
                              <div style={{ display: "flex", flexDirection: "column", alignItems: "flex-start", gap: 2 }}>
                                <span style={{ fontSize: 11.5, color: "var(--rcdc-text-muted)", fontWeight: 500 }}>
                                  #{idx + 1}
                                </span>
                                {hitCnt !== undefined && (
                                  <Tag
                                    color={isFocusedRule ? "blue" : hitCnt > 0 ? "green" : "orange"}
                                    style={{ margin: 0, fontSize: 10.5, lineHeight: "16px", padding: "0 4px", cursor: "pointer" }}
                                    onClick={() => {
                                      setRulePreviewRuleFilter(isFocusedRule ? "ALL" : idx + 1);
                                      setRulePreviewDbFilter("ALL");
                                    }}
                                  >
                                    {hitCnt}张
                                  </Tag>
                                )}
                              </div>
                              <AutoComplete
                                value={rule.database}
                                options={srcNamespaces.map((n) => ({ value: n }))}
                                filterOption={(input, opt) =>
                                  String(opt?.value || "")
                                    .toLowerCase()
                                    .includes(input.toLowerCase())
                                }
                                onChange={(val) => {
                                  const next = [...watchDbRules];
                                  next[idx] = { ...next[idx], database: val };
                                  updateDbRules(next);
                                }}
                                onSelect={(ns) => onLoadSourceTables(ns)}
                                placeholder="选择或输入库名，如 orders"
                                allowClear
                              />
                              <Input
                                value={rule.table_regex}
                                onChange={(e) => {
                                  const next = [...watchDbRules];
                                  next[idx] = { ...next[idx], table_regex: e.target.value };
                                  updateDbRules(next);
                                }}
                                placeholder=".*"
                                style={{ fontFamily: "monospace", fontSize: 12.5 }}
                                suffix={
                                  <Popover
                                    trigger="click"
                                    placement="bottomRight"
                                    content={renderRegexHelpPopover("include", (expr) => {
                                      const next = [...watchDbRules];
                                      next[idx] = { ...next[idx], table_regex: expr };
                                      updateDbRules(next);
                                    })}
                                  >
                                    <QuestionCircleOutlined
                                      style={{ color: "var(--rcdc-text-muted)", cursor: "pointer" }}
                                    />
                                  </Popover>
                                }
                              />
                              <Input
                                value={rule.exclude_table_regex || ""}
                                onChange={(e) => {
                                  const next = [...watchDbRules];
                                  next[idx] = { ...next[idx], exclude_table_regex: e.target.value };
                                  updateDbRules(next);
                                }}
                                placeholder="如 (.*_bak|tmp_.*)"
                                style={{ fontFamily: "monospace", fontSize: 12.5 }}
                                suffix={
                                  <Popover
                                    trigger="click"
                                    placement="bottomRight"
                                    content={renderRegexHelpPopover("exclude", (expr) => {
                                      const next = [...watchDbRules];
                                      next[idx] = { ...next[idx], exclude_table_regex: expr };
                                      updateDbRules(next);
                                    })}
                                  >
                                    <QuestionCircleOutlined
                                      style={{ color: "var(--rcdc-text-muted)", cursor: "pointer" }}
                                    />
                                  </Popover>
                                }
                              />
                              <Space size={2} style={{ justifyContent: "flex-end", width: "100%" }}>
                                <Tooltip title="按此规则扫描并定位到匹配表">
                                  <Button
                                    size="small"
                                    type="link"
                                    style={{ padding: "0 4px", fontSize: 12 }}
                                    loading={rulePreviewLoading}
                                    onClick={() => void handlePreviewSourceRules(idx)}
                                  >
                                    预览
                                  </Button>
                                </Tooltip>
                                <Button
                                  size="small"
                                  type="link"
                                  style={{ padding: "0 4px", fontSize: 12 }}
                                  onClick={() => {
                                    const next = [...watchDbRules];
                                    next.splice(idx + 1, 0, {
                                      database: "",
                                      table_regex: ".*",
                                      exclude_table_regex: "",
                                    });
                                    updateDbRules(next);
                                  }}
                                >
                                  新增
                                </Button>
                                <Button
                                  size="small"
                                  type="link"
                                  danger
                                  disabled={watchDbRules.length <= 1}
                                  style={{ padding: "0 4px", fontSize: 12 }}
                                  onClick={() => {
                                    const next = watchDbRules.filter((_, i) => i !== idx);
                                    updateDbRules(next);
                                  }}
                                >
                                  删除
                                </Button>
                              </Space>
                            </div>
                          );
                        })}
                      </div>
                    </Form.Item>
                  )}

                  {watchScopeMode === "selected_tables" && (
                    <SourceTablePicker
                      projectId={currentProjectId}
                      sourceDsId={watchSourceDsId || 0}
                      sourceEngine={effectiveSrcEngine}
                      sourceDsDatabase={srcDsObj?.database_name || ""}
                      selectedTables={selectedTables}
                      setSelectedTables={setSelectedTables}
                      rightPaneTitle="已选同步对象"
                    />
                  )}

                  {/* Source Rules Mapping Preview Bar & Panel */}
                  <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                    <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                      <Space size={8}>
                        <Button
                          size="small"
                          icon={<EyeOutlined />}
                          loading={rulePreviewLoading}
                          disabled={!watchSourceDsId}
                          onClick={() => void handlePreviewSourceRules()}
                        >
                          {rulePreview ? "刷新映射预览" : "映射预览"}
                        </Button>
                        {rulePreviewOpen && (
                          <Button
                            size="small"
                            type="text"
                            icon={<CloseOutlined />}
                            onClick={() => setRulePreviewOpen(false)}
                          >
                            收起预览
                          </Button>
                        )}
                      </Space>
                      <span style={{ fontSize: 11.5, color: "var(--rcdc-text-muted)" }}>
                        按与引擎完全一致的正则语义扫描源库，核对包含表、排除表与估算行数
                      </span>
                    </div>

                    {rulePreviewOpen && rulePreview && (
                      <div
                        style={{
                          border: "1px solid var(--rcdc-border-soft)",
                          borderRadius: 8,
                          padding: 10,
                          background: "var(--rcdc-surface-subtle)",
                          display: "flex",
                          flexDirection: "column",
                          gap: 10,
                        }}
                      >
                        <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8, fontSize: 12 }}>
                          <span style={{ color: "var(--rcdc-text-secondary)" }}>
                            源实例：<strong>{rulePreview.source_data_source_name}</strong> ({rulePreview.source_host}:{rulePreview.source_port}) · 命中库 {rulePreview.matched_databases.length} 个
                          </span>
                          <Space size={10} wrap>
                            <span style={{ color: "#16a34a", fontWeight: 500 }}>
                              包含 {rulePreview.included_count} 张
                            </span>
                            <span style={{ color: "#d97706" }}>
                              排除 {rulePreview.excluded_by_rule_count} 张
                            </span>
                            <span style={{ color: "var(--rcdc-text-muted)" }}>
                              同库未匹配 {rulePreview.unmatched_count} 张
                            </span>
                            <span style={{ color: "var(--rcdc-text-secondary)" }}>
                              估算总行数 <strong>{rulePreview.total_estimated_rows.toLocaleString()}</strong>（非空表 {rulePreview.non_empty_table_count} 张）
                            </span>
                          </Space>
                        </div>

                        {rulePreview.warnings.length > 0 && (
                          <Alert
                            type="warning"
                            showIcon
                            icon={<WarningOutlined />}
                            message={
                              <div style={{ display: "flex", flexDirection: "column", gap: 2, fontSize: 12 }}>
                                {rulePreview.warnings.map((w, i) => (
                                  <div key={i}>{w}</div>
                                ))}
                              </div>
                            }
                          />
                        )}

                        <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                          <Space size={6} wrap>
                            {(
                              [
                                {
                                  key: "included" as const,
                                  label: "包含的表",
                                  filtered: filteredRuleIncluded.length,
                                  total: rulePreview.included_count,
                                },
                                {
                                  key: "excluded" as const,
                                  label: "排除规则剔除",
                                  filtered: filteredRuleExcluded.length,
                                  total: rulePreview.excluded_by_rule_count,
                                },
                                {
                                  key: "unmatched" as const,
                                  label: "同库未匹配",
                                  filtered: filteredRuleUnmatched.length,
                                  total: rulePreview.unmatched_count,
                                },
                              ]
                            ).map((tab) => {
                              const active = rulePreviewTab === tab.key;
                              const countLabel = rulePreviewHasFilter
                                ? `${tab.filtered} / ${tab.total}`
                                : `${tab.total}`;
                              return (
                                <Button
                                  key={tab.key}
                                  size="small"
                                  type={active ? "primary" : "default"}
                                  ghost={active}
                                  onClick={() => setRulePreviewTab(tab.key)}
                                >
                                  {tab.label} ({countLabel})
                                </Button>
                              );
                            })}
                          </Space>

                          <Space size={6} wrap>
                            {rulePreviewSentRules.length > 0 && (
                              <Select
                                size="small"
                                style={{ width: 175 }}
                                value={rulePreviewRuleFilter}
                                onChange={(v) => setRulePreviewRuleFilter(v)}
                                options={[
                                  { value: "ALL", label: "全部规则" },
                                  ...rulePreviewSentRules.map((r, i) => ({
                                    value: i + 1,
                                    label: `#${i + 1} ${r.database} · ${r.table_regex}`,
                                  })),
                                ]}
                              />
                            )}
                            <Select
                              size="small"
                              style={{ width: 135 }}
                              value={rulePreviewDbFilter}
                              onChange={(v) => setRulePreviewDbFilter(v)}
                              options={[
                                { value: "ALL", label: "全部命中库" },
                                ...rulePreview.matched_databases.map((db) => ({
                                  value: db,
                                  label: db,
                                })),
                              ]}
                            />
                            <Input
                              size="small"
                              allowClear
                              prefix={<SearchOutlined />}
                              placeholder="搜索库名或表名..."
                              style={{ width: 165 }}
                              value={rulePreviewSearch}
                              onChange={(e) => setRulePreviewSearch(e.target.value)}
                            />
                            {rulePreviewHasFilter && (
                              <Button
                                size="small"
                                type="link"
                                style={{ padding: "0 4px" }}
                                onClick={() => {
                                  setRulePreviewDbFilter("ALL");
                                  setRulePreviewRuleFilter("ALL");
                                  setRulePreviewSearch("");
                                }}
                              >
                                清除筛选
                              </Button>
                            )}
                          </Space>
                        </div>

                        <Table
                          size="small"
                          rowKey={(r) => `${r.database}.${r.table}`}
                          pagination={{ pageSize: 10, size: "small", showSizeChanger: false }}
                          dataSource={
                            rulePreviewTab === "included"
                              ? filteredRuleIncluded
                              : rulePreviewTab === "excluded"
                                ? filteredRuleExcluded
                                : filteredRuleUnmatched
                          }
                          locale={{ emptyText: "当前筛选条件下无表" }}
                          columns={[
                            {
                              title: "库名",
                              dataIndex: "database",
                              width: 150,
                              render: (v: string) => <code style={{ fontSize: 12 }}>{v}</code>,
                            },
                            {
                              title: "表名",
                              dataIndex: "table",
                              render: (v: string) => <code style={{ fontSize: 12 }}>{v}</code>,
                            },
                            {
                              title: "估算行数",
                              dataIndex: "estimated_rows",
                              width: 115,
                              align: "right" as const,
                              render: (v: number) => (
                                <span style={{ fontVariantNumeric: "tabular-nums" }}>
                                  {Number(v || 0).toLocaleString()}
                                </span>
                              ),
                            },
                            {
                              title: "命中规则",
                              width: 130,
                              render: (_: any, r: SourceRulePreviewItem) => {
                                const rules =
                                  rulePreviewTab === "excluded"
                                    ? r.excluded_by_rules
                                    : r.matched_rules;
                                if (!rules || rules.length === 0) return "-";
                                return (
                                  <Space size={4} wrap>
                                    {rules.map((id) => (
                                      <Tag
                                        key={id}
                                        color={
                                          rulePreviewTab === "excluded"
                                            ? "orange"
                                            : rulePreviewRuleFilter === id
                                              ? "blue"
                                              : "green"
                                        }
                                        style={{ margin: 0, fontSize: 11, cursor: "pointer" }}
                                        onClick={() =>
                                          setRulePreviewRuleFilter(
                                            rulePreviewRuleFilter === id ? "ALL" : id,
                                          )
                                        }
                                      >
                                        #{id}
                                      </Tag>
                                    ))}
                                  </Space>
                                );
                              },
                            },
                          ]}
                        />
                      </div>
                    )}
                  </div>
                </div>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">读取模式</label>
                <Form.Item name="read_mode" style={{ marginBottom: 0 }}>
                  <Radio.Group>
                    <Radio value="full_and_incremental">全量 + 增量（无锁快照无缝转实时）</Radio>
                    <Radio value="incremental_only">仅增量</Radio>
                  </Radio.Group>
                </Form.Item>
              </div>

              {watchReadMode === "incremental_only" && (
                <div className="ddp-row">
                  <label className="ddp-label">起始位点</label>
                  <div style={{ display: "flex", flexDirection: "column", gap: 10, maxWidth: 520 }}>
                    <div
                      style={{
                        display: "flex",
                        alignItems: "center",
                        gap: 8,
                        flexWrap: "nowrap",
                      }}
                    >
                      <Form.Item name="startup_mode" style={{ marginBottom: 0, flexShrink: 0 }}>
                        <Select
                          style={{ width: watchStartupMode === "timestamp" ? 140 : 240 }}
                          options={[
                            { value: "initial", label: "初始位点" },
                            { value: "latest_offset", label: "从最新位点开始" },
                            { value: "timestamp", label: "指定时间" },
                            { value: "specific_offset", label: "指定 Binlog File + Pos" },
                            { value: "gtid", label: "指定 GTID 集合" },
                          ]}
                        />
                      </Form.Item>
                      {watchStartupMode === "timestamp" && (
                        <Form.Item
                          name="startup_timestamp_ms"
                          style={{ marginBottom: 0, flexShrink: 0 }}
                          rules={[{ required: true, message: "请选择起始日期时间" }]}
                        >
                          <DateTimeSecondPicker
                            style={{ width: 220 }}
                            placeholder="选择起始日期时间"
                          />
                        </Form.Item>
                      )}
                    </div>
                    {watchStartupMode === "specific_offset" && (
                      <Space size={8}>
                        <Form.Item name="startup_binlog_file" style={{ marginBottom: 0 }}>
                          <Input style={{ width: 210 }} placeholder="mysql-bin.000012" />
                        </Form.Item>
                        <Form.Item name="startup_binlog_pos" style={{ marginBottom: 0 }}>
                          <InputNumber style={{ width: 150 }} min={4} placeholder="Position (>=4)" />
                        </Form.Item>
                      </Space>
                    )}
                    {watchStartupMode === "gtid" && (
                      <Form.Item name="startup_gtid_set" style={{ marginBottom: 0 }}>
                        <Input style={{ width: 380, fontFamily: "monospace" }} placeholder="uuid:1-100" />
                      </Form.Item>
                    )}
                  </div>
                </div>
              )}

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">一致性语义</label>
                <Form.Item name="consistency" style={{ marginBottom: 0 }}>
                  <Radio.Group>
                    <Radio value="at_least_once">At-least-once（高性能默认）</Radio>
                    <Radio value="exactly_once">Exactly-once（Doris 2PC 两阶段提交）</Radio>
                  </Radio.Group>
                </Form.Item>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">过滤操作</label>
                <Space wrap size={12}>
                  <Form.Item name="filtered_ops" style={{ marginBottom: 0 }}>
                    <Checkbox.Group
                      options={[
                        { label: "过滤插入 (INSERT)", value: "insert" },
                        { label: "过滤更新 (UPDATE)", value: "update" },
                        { label: "过滤删除 (DELETE)", value: "delete" },
                      ]}
                    />
                  </Form.Item>
                  <span style={{ fontSize: 12, color: "#94a3b8" }}>（勾选表示丢弃，默认全同步）</span>
                </Space>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">源库时区</label>
                <Form.Item name="timezone" style={{ marginBottom: 0 }}>
                  <Select
                    style={{ width: 220 }}
                    options={[
                      { value: "Asia/Shanghai", label: "Asia/Shanghai" },
                      { value: "UTC", label: "UTC" },
                      { value: "Asia/Tokyo", label: "Asia/Tokyo" },
                    ]}
                  />
                </Form.Item>
              </div>

              {srcDsObj?.engine_type === "kafka" && (
                <div className="ddp-row">
                  <label className="ddp-label">Kafka 解析</label>
                  <div style={{ minWidth: 0, width: "100%" }}>
                    <KafkaDecodeConfigCard
                      mode="realtime"
                      dsDefaultFormat={srcDsObj?.extra_config?.format || srcDsObj?.extra_config?.codec || "json"}
                      params={readKafkaDecodeParams(
                        Object.fromEntries(
                          advParams
                            .filter((r) => r.scope === "source" && r.key.trim())
                            .map((r) => [r.key.trim(), r.value]),
                        ),
                      )}
                      onChangeKey={(key: KafkaDecodeKey, val: string) => {
                        setAdvParams((prev) => {
                          const rest = prev.filter(
                            (r) => !(r.scope === "source" && isKafkaDecodeAliasKey(key, r.key)),
                          );
                          return val !== "" ? [...rest, { scope: "source", key, value: val }] : rest;
                        });
                      }}
                    />
                  </div>
                </div>
              )}

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">gh-ost 表</label>
                <Form.Item name="sync_ghost_temp_tables" valuePropName="checked" style={{ marginBottom: 0 }}>
                  <Checkbox>
                    {watchSyncGhost
                      ? "同步 gh-ost 影子表"
                      : "关闭（推荐：自动忽略 _gho/_ghc/_del 并识别在线切表）"}
                  </Checkbox>
                </Form.Item>
              </div>
            </div>

            {/* ==================== STEP 3: 数据目标设置 ==================== */}
            <div style={{ display: step === 2 ? "flex" : "none", flexDirection: "column", gap: 18 }}>
              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">
                  数据去向 <span style={{ color: "#dc2626" }}>*</span>
                </label>
                <Space wrap size={8}>
                  <Form.Item
                    name="target_ds_id"
                    rules={[{ required: true, message: "请选择目标数据源" }]}
                    style={{ marginBottom: 0 }}
                  >
                    <Select
                      showSearch
                      optionFilterProp="label"
                      style={{ width: 340 }}
                      placeholder={`请选择 ${dstEngine.toUpperCase()} 目标数据源`}
                      onChange={(id) => {
                        const chosen = dataSources.find((d) => d.id === id);
                        if (chosen) setDstEngine(chosen.engine_type);
                      }}
                      options={filteredTgtDs.map((d) => ({
                        value: d.id,
                        label: `${d.name} (${d.host}:${d.port}) [${d.engine_type.toUpperCase()}]`,
                      }))}
                    />
                  </Form.Item>
                  <Button type="link" size="small" onClick={() => navigate("/datasources")}>
                    管理数据源
                  </Button>
                </Space>
              </div>

              <div className="ddp-row">
                <label className="ddp-label">写入模式</label>
                <div>
                  <Form.Item name="write_mode" style={{ marginBottom: 0 }}>
                    <Radio.Group>
                      <Radio value="upsert">upsert（更新写入）</Radio>
                      <Radio value="append">append（仅追加）</Radio>
                      <Radio value="replace">replace（覆盖写入）</Radio>
                    </Radio.Group>
                  </Form.Item>
                  <div className="ddp-hint">
                    upsert 写入模式在 Doris 下适配 Unique 模型（Duplicate 表自动降级为 append），ClickHouse 适配 ReplacingMergeTree。
                  </div>
                </div>
              </div>

              <div className="ddp-row">
                <label className="ddp-label">库名映射</label>
                <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                  <Form.Item name="db_match_strategy" style={{ marginBottom: 0 }}>
                    <Radio.Group>
                      <Radio value="same_as_source">与来源库同名</Radio>
                      <Radio value="custom">自定义目标库名</Radio>
                    </Radio.Group>
                  </Form.Item>
                  {watchDbMatch === "custom" && (
                    <Form.Item name="custom_db_name" style={{ marginBottom: 0 }}>
                      <Input style={{ width: 320 }} placeholder="例如：ods_orders 或模板 ods_${source_db}" />
                    </Form.Item>
                  )}
                </div>
              </div>

              <div className="ddp-row">
                <label className="ddp-label">表名映射</label>
                <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                  <Space wrap size={12}>
                    <Form.Item name="table_match_strategy" style={{ marginBottom: 0 }}>
                      <Radio.Group>
                        <Radio value="same_as_source">与来源表同名</Radio>
                        <Radio value="custom">自定义命名模板</Radio>
                      </Radio.Group>
                    </Form.Item>
                    <Button
                      type="link"
                      size="small"
                      icon={<ThunderboltOutlined />}
                      loading={batchCreating}
                      disabled={!canWriteTask}
                      onClick={onBatchCreateTables}
                    >
                      一键批量建表
                    </Button>
                  </Space>
                  {watchTableMatch === "custom" && (
                    <Form.Item name="custom_table_template" style={{ marginBottom: 0 }}>
                      <Input
                        style={{ width: 340, fontFamily: "monospace" }}
                        placeholder="如 ods_${source_db}_${source_table}"
                      />
                    </Form.Item>
                  )}
                </div>
              </div>

              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">大小写策略</label>
                <Form.Item name="case_strategy" style={{ marginBottom: 0 }}>
                  <Radio.Group>
                    <Radio value="keep_source">与来源库保持一致</Radio>
                    <Radio value="lower">全部小写</Radio>
                    <Radio value="upper">全部大写</Radio>
                  </Radio.Group>
                </Form.Item>
              </div>

              <div className="ddp-row">
                <label className="ddp-label">元数据写入</label>
                <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                  <Form.Item name="sys_meta_enabled" style={{ marginBottom: 0 }}>
                    <Radio.Group>
                      <Radio value={false}>不写入系统元数据</Radio>
                      <Radio value={true}>写入系统元数据（自动追踪入库时间与来源）</Radio>
                    </Radio.Group>
                  </Form.Item>
                  {watchSysMetaEnabled && (
                    <div className="ddp-tinted-box" style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: 12 }}>
                      <Form.Item name="sys_meta_processing_time" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox>入库时间</Checkbox>
                      </Form.Item>
                      <Form.Item name="sys_meta_processing_time_col" style={{ marginBottom: 0 }}>
                        <Input size="small" style={{ width: 190, fontFamily: "monospace" }} placeholder="_rustcdc_ingest_time" />
                      </Form.Item>
                      <Form.Item name="sys_meta_op_type" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox><code>_rustcdc_op</code></Checkbox>
                      </Form.Item>
                      <Form.Item name="sys_meta_event_time" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox>事件时间</Checkbox>
                      </Form.Item>
                      <Form.Item name="sys_meta_source_db" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox><code>_source_db</code></Checkbox>
                      </Form.Item>
                      <Form.Item name="sys_meta_source_table" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox><code>_source_table</code></Checkbox>
                      </Form.Item>
                      <Form.Item name="sys_meta_source_ds_id" valuePropName="checked" style={{ marginBottom: 0 }}>
                        <Checkbox><code>_source_ds_id</code></Checkbox>
                      </Form.Item>
                    </div>
                  )}
                </div>
              </div>

              {/* Clean Tabbed Lower Section: Mapping Preview / Per-Table Overrides / Global Field Mapping */}
              <div className="ddp-section-block">
                <Tabs
                  size="small"
                  items={[
                    {
                      key: "preview",
                      label: `源表与目标表映射预览 (${previewItems.length})`,
                      children: (
                        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                            <Space size={8}>
                              <Button
                                size="small"
                                icon={<EyeOutlined />}
                                loading={previewLoading}
                                onClick={onPreviewMapping}
                              >
                                刷新源表和目标表映射
                              </Button>
                              <Button
                                size="small"
                                type="primary"
                                icon={<ThunderboltOutlined />}
                                loading={batchCreating}
                                disabled={!canWriteTask}
                                onClick={onBatchCreateTables}
                              >
                                一键批量建表
                              </Button>
                              {previewItems.length > 0 && (
                                <Button size="small" type="text" onClick={() => setPreviewItems([])}>
                                  清空
                                </Button>
                              )}
                            </Space>
                            <Input
                              size="small"
                              allowClear
                              style={{ width: 220 }}
                              placeholder="按源/目标库表名搜索"
                              value={previewSearch}
                              onChange={(e) => setPreviewSearch(e.target.value)}
                            />
                          </div>
                          <Table
                            rowKey={(r) => `${r.source_db}.${r.source_table}`}
                            size="small"
                            pagination={{ pageSize: 8 }}
                            dataSource={filteredPreviewItems}
                            locale={{ emptyText: "点击「刷新源表和目标表映射」可预览所有匹配表及自动转换的建表 DDL" }}
                            columns={[
                              { title: "源库", dataIndex: "source_db" },
                              { title: "源表", dataIndex: "source_table", render: (v: string) => <code>{v}</code> },
                              { title: "目标库", dataIndex: "target_db" },
                              { title: "目标表", dataIndex: "target_table", render: (v: string) => <code>{v}</code> },
                              { title: "目标模型", dataIndex: "target_model" },
                              { title: "列数", dataIndex: "column_count", width: 65 },
                              {
                                title: "目标表状态",
                                dataIndex: "target_exists",
                                width: 95,
                                render: (ex: boolean) => (
                                  <Tag color={ex ? "green" : "orange"}>{ex ? "已存在" : "未建表"}</Tag>
                                ),
                              },
                              {
                                title: "DDL",
                                width: 85,
                                render: (_: any, r: any) => (
                                  <Button type="link" size="small" onClick={() => onShowDdl(r.ddl)}>
                                    查看 DDL
                                  </Button>
                                ),
                              },
                            ]}
                          />
                        </div>
                      ),
                    },
                    {
                      key: "overrides",
                      label: `单表定制覆写与按表映射 (${tableOverrides.length})`,
                      children: (
                        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                          <Space size={8}>
                            {selectedTables.length > 0 && (
                              <Button
                                size="small"
                                onClick={() => {
                                  setTableOverrides((prev) => {
                                    const existing = new Set(
                                      prev.map((o) => `${o.source_db}.${o.source_table}`.toLowerCase()),
                                    );
                                    const additions: WizardTableOverrideRow[] = selectedTables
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
                                导入已选源表 ({selectedTables.length})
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
                                    custom_sql: "",
                                    custom_sql_pk_column: "",
                                    field_mappings: [],
                                  },
                                ])
                              }
                            >
                              添加单表覆写
                            </Button>
                          </Space>
                          <Table
                            rowKey={(_, i) => String(i)}
                            size="small"
                            pagination={false}
                            scroll={{ x: 820 }}
                            dataSource={tableOverrides}
                            locale={{ emptyText: "可针对特定表自定义主键、Doris分桶、排除列、行过滤 WHERE 或字段映射" }}
                            columns={[
                              {
                                title: "源库",
                                width: 115,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                width: 125,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                title: "自定义主键",
                                width: 130,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                title: "排除列",
                                width: 120,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                width: 145,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                title: "自定义 SQL (DQL 补全)",
                                width: 210,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
                                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                                    <Input
                                      size="small"
                                      placeholder="SELECT ... FROM ... JOIN ..."
                                      value={r.custom_sql || ""}
                                      onChange={(e) => {
                                        const n = [...tableOverrides];
                                        n[i] = { ...n[i], custom_sql: e.target.value };
                                        setTableOverrides(n);
                                      }}
                                    />
                                    {Boolean(r.custom_sql?.trim()) && (
                                      <Input
                                        size="small"
                                        placeholder="反查主键列（默认取主表PK）"
                                        value={r.custom_sql_pk_column || ""}
                                        onChange={(e) => {
                                          const n = [...tableOverrides];
                                          n[i] = { ...n[i], custom_sql_pk_column: e.target.value };
                                          setTableOverrides(n);
                                        }}
                                      />
                                    )}
                                  </Space>
                                ),
                              },
                              {
                                title: "字段映射",
                                width: 112,
                                render: (_: any, r: WizardTableOverrideRow, i: number) => (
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
                                width: 42,
                                render: (_: any, __: any, i: number) => (
                                  <Button
                                    size="small"
                                    type="text"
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
                        </div>
                      ),
                    },
                    {
                      key: "global_mapping",
                      label: `全局字段映射与嵌套路径清洗 (${globalFieldMappings.length} 列)`,
                      children: (
                        <FieldMapperEditor
                          compact
                          projectId={currentProjectId || undefined}
                          sourceDsId={watchSourceDsId}
                          sourceDb={selectedTables[0]?.database || pickerNs || watchDbRules.find((r) => r.database?.trim())?.database?.trim() || "_default"}
                          sourceTable={selectedTables[0]?.table || srcTables[0] || ""}
                          sourceEngine={effectiveSrcEngine}
                          targetDsId={watchTargetDsId}
                          targetDb={watchCustomDbName || selectedTables[0]?.database || pickerNs || "_default"}
                          targetTable={selectedTables[0]?.table || srcTables[0] || ""}
                          targetEngine={effectiveDstEngine}
                          value={globalFieldMappings}
                          onChange={setGlobalFieldMappings}
                        />
                      ),
                    },
                  ]}
                />
              </div>
            </div>

            {/* ==================== STEP 4: 数据对账设置 ==================== */}
            <div style={{ display: step === 3 ? "flex" : "none", flexDirection: "column", gap: 18 }}>
              <div className="ddp-row ddp-row--center">
                <label className="ddp-label">数据对账</label>
                <Space wrap size={12}>
                  <Form.Item name="reconcile_enabled" valuePropName="checked" style={{ marginBottom: 0 }}>
                    <Checkbox>{watchReconcileEnabled ? "已开启" : "关闭"}</Checkbox>
                  </Form.Item>
                  <span style={{ fontSize: 12, color: "#64748b" }}>
                    用于定时或手动核验源表与目标表的数据一致性，发现差异主键后可在对账中心一键定向重放修复。
                  </span>
                </Space>
              </div>

              {watchReconcileEnabled && (
                <div className="ddp-tinted-box" style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                  <div style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: 16 }}>
                    <Space size={8}>
                      <span style={{ fontSize: 12, color: "#64748b" }}>对账模式：</span>
                      <Form.Item name="reconcile_mode" style={{ marginBottom: 0 }}>
                        <Select
                          style={{ width: 175 }}
                          options={[
                            { value: "row_count", label: "行数比对 (RowCount)" },
                            { value: "checksum", label: "聚合校验和 (Checksum)" },
                            { value: "sample_row_diff", label: "抽样主键差异 (Diff)" },
                          ]}
                        />
                      </Form.Item>
                    </Space>
                    <Space size={8}>
                      <span style={{ fontSize: 12, color: "#64748b" }}>周期巡检间隔(分钟)：</span>
                      <Form.Item name="reconcile_schedule_interval_mins" style={{ marginBottom: 0 }}>
                        <InputNumber
                          min={5}
                          max={10080}
                          placeholder="留空按 Cron/手动"
                          style={{ width: 150 }}
                        />
                      </Form.Item>
                    </Space>
                    <Space size={8}>
                      <span style={{ fontSize: 12, color: "#64748b" }}>定时 Cron：</span>
                      <Form.Item name="reconcile_schedule_cron" style={{ marginBottom: 0 }}>
                        <Input style={{ width: 175, fontFamily: "monospace" }} placeholder="如 0 3 * * *（留空手动）" />
                      </Form.Item>
                    </Space>
                    <Space size={8}>
                      <span style={{ fontSize: 12, color: "#64748b" }}>延迟容忍(秒)：</span>
                      <Form.Item name="reconcile_lag_tolerance_secs" style={{ marginBottom: 0 }}>
                        <InputNumber min={0} max={3600} style={{ width: 85 }} />
                      </Form.Item>
                    </Space>
                    <Space size={8}>
                      <span style={{ fontSize: 12, color: "#64748b" }}>并发表数：</span>
                      <Form.Item name="reconcile_max_concurrency" style={{ marginBottom: 0 }}>
                        <InputNumber min={1} max={16} style={{ width: 75 }} />
                      </Form.Item>
                    </Space>
                  </div>
                  <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
                    <div>
                      <div style={{ fontSize: 11.5, color: "#64748b", marginBottom: 4 }}>
                        源端对账过滤条件（WHERE，选填，如 <code>updated_at &gt;= CURDATE() - INTERVAL 7 DAY</code>）
                      </div>
                      <Form.Item name="reconcile_source_filter" style={{ marginBottom: 0 }}>
                        <Input
                          placeholder="留空核对全表（禁止分号/DDL/DML 关键字）"
                          style={{ fontFamily: "monospace", fontSize: 12 }}
                        />
                      </Form.Item>
                    </div>
                    <div>
                      <div style={{ fontSize: 11.5, color: "#64748b", marginBottom: 4 }}>
                        目标端对账过滤条件（WHERE，选填，不填则复用源端条件或全表核对）
                      </div>
                      <Form.Item name="reconcile_target_filter" style={{ marginBottom: 0 }}>
                        <Input
                          placeholder="留空核对全表"
                          style={{ fontFamily: "monospace", fontSize: 12 }}
                        />
                      </Form.Item>
                    </div>
                  </div>
                </div>
              )}

              <div className="ddp-section-block">
                <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                  <span className="ddp-section-heading">待对账映射表预览 ({previewItems.length})</span>
                  <Button
                    size="small"
                    icon={<ReloadOutlined />}
                    loading={previewLoading}
                    onClick={onPreviewMapping}
                  >
                    刷新源表和目标表映射
                  </Button>
                </div>
                <Table
                  rowKey={(r) => `${r.source_db}.${r.source_table}`}
                  size="small"
                  pagination={{ pageSize: 8 }}
                  dataSource={previewItems}
                  locale={{ emptyText: "暂无映射预览数据，点击右上角「刷新源表和目标表映射」即可查看" }}
                  columns={[
                    { title: "源库", dataIndex: "source_db" },
                    { title: "源表", dataIndex: "source_table", render: (v: string) => <code>{v}</code> },
                    { title: "目标库", dataIndex: "target_db" },
                    { title: "目标表", dataIndex: "target_table", render: (v: string) => <code>{v}</code> },
                    {
                      title: "目标表状态",
                      dataIndex: "target_exists",
                      width: 100,
                      render: (ex: boolean) => (
                        <Tag color={ex ? "green" : "orange"}>{ex ? "已存在" : "未建表"}</Tag>
                      ),
                    },
                  ]}
                />
              </div>
            </div>

            {/* ==================== STEP 5: 运行设置（资源 + DDL + 容错 + 告警 + 高级参数） ==================== */}
            <div style={{ display: step === 4 ? "flex" : "none", flexDirection: "column", gap: 20 }}>
              {/* 1. 集成资源配置 */}
              <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
                <h3 className="ddp-section-heading">集成资源配置</h3>
                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">集成资源组</label>
                  <Space wrap size={8}>
                    <Form.Item name="resource_group_id" style={{ marginBottom: 0 }}>
                      <Select
                        style={{ width: 340 }}
                        options={resourceGroups.map((rg) => ({
                          value: rg.id,
                          label: `${rg.name} (${rg.online_node_count}/${rg.node_count} 节点在线)`,
                        }))}
                      />
                    </Form.Item>
                    <Button type="link" size="small" onClick={() => navigate("/cluster")}>
                      管理执行节点与资源组
                    </Button>
                  </Space>
                </div>
                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">并发度设置</label>
                  <Space wrap size={12}>
                    <span style={{ fontSize: 12.5, color: "var(--rcdc-text-strong)" }}>全量快照并发</span>
                    <Form.Item name="snapshot_parallelism" style={{ marginBottom: 0 }}>
                      <InputNumber min={1} max={32} style={{ width: 80 }} />
                    </Form.Item>
                    <span style={{ fontSize: 12.5, color: "var(--rcdc-text-strong)" }}>增量写入并发</span>
                    <Form.Item name="incremental_parallelism" style={{ marginBottom: 0 }}>
                      <InputNumber min={1} max={32} style={{ width: 80 }} />
                    </Form.Item>
                    <span style={{ fontSize: 11.5, color: "#64748b" }}>
                      （原生 Rust 子进程按槽位隔离执行，控制分片读取与多表并发写入线程数）
                    </span>
                  </Space>
                </div>
              </div>

              {/* 2. DDL 消息处理策略 */}
              <div className="ddp-section-block">
                <h3 className="ddp-section-heading">DDL 消息处理策略</h3>
                <div className="ddp-tinted-box" style={{ fontSize: 12, color: "#64748b", lineHeight: 1.6 }}>
                  • 增量阶段自动翻译并同步 DDL，针对 Doris 自动适配轻量 Schema Change；支持 gh-ost 在线改表识别与安全跳过。
                </div>
                <div className="ddp-ddl-grid">
                  {DDL_ITEMS.map((item) => (
                    <div key={item.key} className="ddp-ddl-item">
                      <label style={{ fontSize: 12.5, color: "#64748b" }}>{item.label}</label>
                      <Form.Item name={`ddl_${item.key}`} style={{ marginBottom: 0 }}>
                        <Select options={DDL_ACTION_OPTIONS} />
                      </Form.Item>
                    </div>
                  ))}
                </div>
                <div className="ddp-row ddp-row--center" style={{ marginTop: 4 }}>
                  <label className="ddp-label">DDL 容错</label>
                  <Form.Item name="ddl_error_policy" noStyle>
                    <div className="ddp-seg-group">
                      {[
                        { v: "all_error", l: "全部报错" },
                        { v: "ignore_if_consistent", l: "一致则忽略" },
                        { v: "ignore_if_compatible", l: "兼容则忽略（推荐）" },
                        { v: "ignore_all", l: "全部忽略" },
                      ].map((opt) => (
                        <button
                          key={opt.v}
                          type="button"
                          onClick={() => form.setFieldValue("ddl_error_policy", opt.v)}
                          className={`ddp-seg-btn ${watchDdlErrorPolicy === opt.v ? "ddp-seg-btn--active" : ""}`}
                        >
                          {opt.l}
                        </button>
                      ))}
                    </div>
                  </Form.Item>
                </div>
              </div>

              {/* 3. 任务运行策略 */}
              <div className="ddp-section-block">
                <h3 className="ddp-section-heading">任务运行策略与关联告警</h3>
                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">位点间隔</label>
                  <Space size={8}>
                    <Form.Item name="checkpoint_interval_secs" style={{ marginBottom: 0 }}>
                      <InputNumber min={5} max={600} style={{ width: 96 }} />
                    </Form.Item>
                    <span style={{ fontSize: 12, color: "#64748b" }}>秒（定时将同步位点原子落盘，故障切换零丢失）</span>
                  </Space>
                </div>

                <div className="ddp-row">
                  <label className="ddp-label">写入容错</label>
                  <div>
                    <Form.Item name="write_error_policy" noStyle>
                      <div className="ddp-seg-group">
                        {[
                          { v: "restart", l: "异常重启" },
                          { v: "partial_stop", l: "单表隔离暂停" },
                          { v: "ignore", l: "忽略并记脏数据" },
                        ].map((opt) => (
                          <button
                            key={opt.v}
                            type="button"
                            onClick={() => form.setFieldValue("write_error_policy", opt.v)}
                            className={`ddp-seg-btn ${watchWriteErrorPolicy === opt.v ? "ddp-seg-btn--active" : ""}`}
                          >
                            {opt.l}
                          </button>
                        ))}
                      </div>
                    </Form.Item>
                    <div className="ddp-hint">
                      {watchWriteErrorPolicy === "restart" && "写入异常时触发指数退避自动重启直至恢复正常。"}
                      {watchWriteErrorPolicy === "partial_stop" && "仅隔离异常单表暂停，其余健康表继续实时同步，修复后可单表恢复。"}
                      {watchWriteErrorPolicy === "ignore" && "记录异常样本至脏数据审计表并跳过继续写入。"}
                    </div>
                  </div>
                </div>

                <div className="ddp-row">
                  <label className="ddp-label">列不匹配</label>
                  <div>
                    <Form.Item name="column_not_match_policy" noStyle>
                      <div className="ddp-seg-group">
                        {[
                          { v: "stop", l: "报错停止（默认）" },
                          { v: "ignore", l: "忽略目标缺失列继续写入" },
                        ].map((opt) => (
                          <button
                            key={opt.v}
                            type="button"
                            onClick={() => form.setFieldValue("column_not_match_policy", opt.v)}
                            className={`ddp-seg-btn ${watchColumnNotMatchPolicy === opt.v ? "ddp-seg-btn--active" : ""}`}
                          >
                            {opt.l}
                          </button>
                        ))}
                      </div>
                    </Form.Item>
                    <div className="ddp-hint">
                      当源表字段未在目标表存在（且未启用自动加列）时的处理策略；对应 WeData 的 ColumnNotMatch。
                    </div>
                  </div>
                </div>

                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">脏数据上限</label>
                  <Space size={8}>
                    <Form.Item name="max_dirty_rows" style={{ marginBottom: 0 }}>
                      <InputNumber min={0} max={10000000} style={{ width: 110 }} />
                    </Form.Item>
                    <span style={{ fontSize: 12, color: "#64748b" }}>
                      条（单次运行可容忍的脏数据上限；0 表示不允许任何脏数据或按写入容错策略处理）
                    </span>
                  </Space>
                </div>

                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">最大重启</label>
                  <Space size={8}>
                    <Form.Item name="max_restart_attempts" style={{ marginBottom: 0 }}>
                      <InputNumber min={-1} max={1000} style={{ width: 96 }} />
                    </Form.Item>
                    <span style={{ fontSize: 12, color: "#64748b" }}>次（-1 表示无限自动重启并指数退避）</span>
                  </Space>
                </div>

                <div className="ddp-row ddp-row--center">
                  <label className="ddp-label">延迟阈值</label>
                  <Space size={8}>
                    <Form.Item name="lag_alert_threshold_secs" style={{ marginBottom: 0 }}>
                      <InputNumber min={0} max={86400} style={{ width: 96 }} />
                    </Form.Item>
                    <span style={{ fontSize: 12, color: "#64748b" }}>秒（默认 600 秒，填 0 关闭）</span>
                  </Space>
                </div>

                {/* 关联告警规则清单 */}
                <div className="ddp-row">
                  <label className="ddp-label">告警规则</label>
                  <div style={{ display: "flex", flexDirection: "column", gap: 8, maxWidth: 780 }}>
                    <Space wrap size={10}>
                      <Input
                        allowClear
                        style={{ width: 260 }}
                        placeholder="按规则名称过滤"
                        value={alertSearch}
                        onChange={(e) => setAlertSearch(e.target.value)}
                      />
                      <Button type="link" size="small" onClick={() => navigate("/alerts")}>
                        前往告警中心配置规则与渠道
                      </Button>
                    </Space>
                    <Form.Item name="alert_rule_ids" noStyle>
                      <div
                        style={{
                          border: "1px solid var(--rcdc-border-soft)",
                          borderRadius: 8,
                          maxHeight: 168,
                          overflowY: "auto",
                        }}
                      >
                        {alertRules.filter((r) => !alertSearch || r.name.includes(alertSearch)).length === 0 ? (
                          <div style={{ padding: "14px 16px", fontSize: 12, color: "#94a3b8" }}>
                            暂无匹配告警规则（留空默认适用当前工作空间启用的实时规则）
                          </div>
                        ) : (
                          alertRules
                            .filter((r) => !alertSearch || r.name.includes(alertSearch))
                            .map((r) => {
                              const checked = watchAlertRuleIds.includes(r.id);
                              return (
                                <label
                                  key={r.id}
                                  style={{
                                    display: "flex",
                                    alignItems: "center",
                                    justifyContent: "space-between",
                                    gap: 10,
                                    padding: "9px 14px",
                                    borderBottom: "1px solid var(--rcdc-divider)",
                                    cursor: "pointer",
                                  }}
                                >
                                  <Space size={8}>
                                    <Checkbox
                                      checked={checked}
                                      onChange={() => {
                                        const next = checked
                                          ? watchAlertRuleIds.filter((id) => id !== r.id)
                                          : [...watchAlertRuleIds, r.id];
                                        form.setFieldValue("alert_rule_ids", next);
                                      }}
                                    />
                                    <span style={{ fontWeight: 500, color: "var(--rcdc-text)" }}>{r.name}</span>
                                    <Tag style={{ margin: 0 }}>{r.scope}</Tag>
                                  </Space>
                                  <Tag color={r.enabled ? "green" : "default"} style={{ margin: 0 }}>
                                    {r.enabled ? "已开启" : "已关闭"}
                                  </Tag>
                                </label>
                              );
                            })
                        )}
                      </div>
                    </Form.Item>
                  </div>
                </div>
              </div>

              {/* 4. 高级设置参数 */}
              <div className="ddp-section-block">
                <div className="ddp-row">
                  <label className="ddp-label">高级参数</label>
                  <div style={{ minWidth: 0, width: "100%" }}>
                    <AdvancedParamEditor
                      rows={advParams}
                      onChange={setAdvParams}
                      catalog={paramCatalog}
                      allowedScopes={["source", "target", "runtime"]}
                    />
                  </div>
                </div>
              </div>
            </div>

            {/* ==================== STEP 6: 配置预览 ==================== */}
            <div style={{ display: step === 5 ? "flex" : "none", flexDirection: "column", gap: 18 }}>
              {previewSections.map((sec) => (
                <div
                  key={sec.title}
                  style={{
                    paddingBottom: 16,
                    borderBottom: "1px solid var(--rcdc-divider)",
                  }}
                >
                  <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 12 }}>
                    <h3 className="ddp-section-heading">{sec.title}</h3>
                    <Button type="link" size="small" onClick={() => setStep(sec.editStep)}>
                      编辑
                    </Button>
                  </div>
                  <div className="ddp-preview-grid">
                    {sec.rows.map(([k, v]) => (
                      <div key={k} className="ddp-preview-item">
                        <span style={{ color: "var(--rcdc-text-muted)" }}>{k}</span>
                        <span style={{ color: "var(--rcdc-text)", fontWeight: 500, wordBreak: "break-all" }}>{v}</span>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          </div>
        </Form>
        </div>

        {/* Bottom Docked Navigation Bar matching DDP */}
        <div className="ddp-wizard-footer">
          <Space size={10}>
            {step > 0 && (
              <Button onClick={() => setStep(step - 1)}>{t("common.prev")}</Button>
            )}
            {step < WIZARD_STEPS.length - 1 ? (
              <Button type="primary" onClick={handleNextStep}>
                {t("common.next")}
              </Button>
            ) : (
              <>
                <Button
                  type="primary"
                  loading={saving}
                  disabled={!canWriteTask}
                  onClick={() => onSave(submitImmediately)}
                >
                  {submitImmediately ? t("realtime.wizardSaveAndPublish") : t("realtime.wizardSaveDraft")}
                </Button>
                <Checkbox
                  checked={submitImmediately}
                  onChange={(e) => setSubmitImmediately(e.target.checked)}
                >
                  <span style={{ fontSize: 12, color: "#64748b" }}>
                    {t("realtime.wizardSubmitImmediately")}
                  </span>
                </Checkbox>
              </>
            )}
          </Space>

          <span style={{ fontSize: 12, color: "#64748b" }}>
            {t("realtime.wizardStepIndicator", {
              cur: step + 1,
              total: WIZARD_STEPS.length,
              title: WIZARD_STEPS[step] ? t(WIZARD_STEPS[step].titleKey) : "",
            })}
          </span>
        </div>
      </div>

      {/* Per-Table Field Mapping Drawer */}
      <Drawer
        title={
          overrideMapperIdx !== null && tableOverrides[overrideMapperIdx]
            ? `${t("realtime.wizardFieldMapperTitle")} · ${tableOverrides[overrideMapperIdx].source_db || "_default"}.${tableOverrides[overrideMapperIdx].source_table || "(table)"}`
            : t("realtime.wizardFieldMapperTitle")
        }
        open={overrideMapperIdx !== null}
        width="50vw"
        onClose={() => setOverrideMapperIdx(null)}
        extra={
          <Button type="primary" onClick={() => setOverrideMapperIdx(null)}>
            {t("realtime.wizardFieldMapperDone")}
          </Button>
        }
      >
        {overrideMapperIdx !== null && tableOverrides[overrideMapperIdx] && (
          <FieldMapperEditor
            projectId={currentProjectId || undefined}
            sourceDsId={watchSourceDsId}
            sourceDb={tableOverrides[overrideMapperIdx].source_db || "_default"}
            sourceTable={tableOverrides[overrideMapperIdx].source_table}
            sourceEngine={effectiveSrcEngine}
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
            targetEngine={effectiveDstEngine}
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
    </div>
  );
};
