import React, { useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  App as AntdApp,
  AutoComplete,
  Badge,
  Button,
  Checkbox,
  Col,
  Divider,
  Empty,
  Input,
  InputNumber,
  Modal,
  Row,
  Segmented,
  Space,
  Table,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import {
  ApartmentOutlined,
  ArrowDownOutlined,
  ArrowRightOutlined,
  ArrowUpOutlined,
  CodeOutlined,
  DeleteOutlined,
  ExperimentOutlined,
  FieldTimeOutlined,
  PlusOutlined,
  SearchOutlined,
  SwapOutlined,
  SyncOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";

export interface FieldMappingRow {
  source_column?: string | null;
  source_type?: string | null;
  constant_expr?: string | null;
  target_column: string;
  target_type?: string | null;
  transform?: string | null;
}

export interface SchemaColumnMeta {
  name: string;
  data_type?: string;
  column_type?: string;
  raw_column_type?: string;
  nullable?: boolean;
  is_primary_key?: boolean;
}

interface ExtractedJsonField {
  path: string;
  suggested_target_column?: string;
  inferred_type: string;
  recommended_target_type?: string;
  sample_preview: string;
  is_container: boolean;
  description?: string;
}

export interface FieldMapperEditorProps {
  projectId?: number;
  sourceDsId?: number;
  sourceDb?: string;
  sourceTable?: string;
  sourceEngine?: string;
  targetDsId?: number;
  targetDb?: string;
  targetTable?: string;
  targetEngine?: string;
  value: FieldMappingRow[];
  onChange: (next: FieldMappingRow[]) => void;
  defaultWhereFilter?: string;
  compact?: boolean;
}

const NON_RELATIONAL_ENGINES = new Set([
  "elasticsearch",
  "mongodb",
  "kafka",
  "cos",
  "hdfs",
  "redis",
  "stream",
  "file",
]);

const TRANSFORM_OPTIONS = [
  { value: "trim", label: "trim — 去除首尾空白" },
  { value: "upper", label: "upper — 转为大写" },
  { value: "lower", label: "lower — 转为小写" },
  { value: "prepend:prefix_", label: "prepend:str — 拼接固定前缀" },
  { value: "append:_suffix", label: "append:str — 拼接固定后缀" },
  { value: "clear", label: "clear — 置空 (NULL)" },
  { value: "uuid", label: "uuid — 生成随机 UUID v4" },
  { value: "mask_phone", label: "mask_phone — 手机号脱敏 (138****5678)" },
  { value: "mask_idcard", label: "mask_idcard — 身份证脱敏" },
  { value: "md5", label: "md5 — MD5 摘要哈希" },
  { value: "sha256", label: "sha256 — SHA-256 哈希" },
  { value: "substring:0:10", label: "substring:start:len — 截取子串" },
  { value: "pad_left:8:0", label: "pad_left:len:char — 左侧定长补齐/截断 (DataX dx_pad)" },
  { value: "pad_right:8: ", label: "pad_right:len:char — 右侧定长补齐/截断" },
  { value: "replace_range:3:4:****", label: "replace_range:start:len:rep — 区间按位替换脱敏 (DataX dx_replace)" },
  { value: "regex_replace:old=>new", label: "regex_replace:pat=>rep — 正则替换" },
  { value: "json_extract:$.key", label: "json_extract:$.path — JSON 路径取值" },
  { value: "bytes_to_string:utf8", label: "bytes_to_string:utf8 — 二进制转 UTF-8 文本" },
  { value: "bytes_to_string:hex", label: "bytes_to_string:hex — 二进制转十六进制" },
  { value: "bytes_to_string:base64", label: "bytes_to_string:base64 — 二进制转 Base64" },
  { value: "date_format:%Y-%m-%d", label: "date_format:fmt — 日期时间格式化" },
  { value: "timestamp_to_epoch:ms", label: "timestamp_to_epoch:ms — 时间转毫秒时间戳" },
  { value: "epoch_to_timestamp:ms", label: "epoch_to_timestamp:ms — 毫秒时间戳转时间" },
  { value: "template:${col1}_${col2}", label: "template:${col1}_${col2} — 多字段模板拼接" },
  { value: "default:0", label: "default:val — 空值回填默认值" },
  { value: "cast_int", label: "cast_int — 转为整数" },
  { value: "cast_float", label: "cast_float — 转为浮点" },
  { value: "cast_string", label: "cast_string — 转为字符串" },
  { value: "trim|mask_phone", label: "trim|mask_phone — 管道串联示例" },
];

const CONSTANT_PRESETS = [
  { value: "${yyyyMMdd}", label: "${yyyyMMdd} — 业务日期 (20261208)" },
  { value: "${yyyy-MM-dd}", label: "${yyyy-MM-dd} — 业务日期 (2026-12-08)" },
  { value: "${yyyy-MM-dd-1d}", label: "${yyyy-MM-dd-1d} — 昨日日期" },
  { value: "NOW()", label: "NOW() — 当前同步时间" },
  { value: "UUID()", label: "UUID() — 每行生成随机 UUID v4" },
  { value: "template:${first_name} ${last_name}", label: "template:${a}_${b} — 多列派生模板" },
  { value: "NULL", label: "NULL — 空值" },
];

const DEFAULT_ARRAY_ENVELOPE_DOC = `{
  "meta": { "op": "INSERT", "ts": "2026-12-12T08:00:00Z" },
  "data": [
    {
      "order": { "id": 1001, "amount": 199.5, "buyer": { "name": "Alice" } },
      "tags": ["vip", "online"]
    },
    {
      "order": { "id": 1002, "amount": 88.0, "buyer": { "name": "Bob" } },
      "tags": ["new"]
    }
  ]
}`;

const DEFAULT_JSON_SCHEMA_DOC = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "event_id": { "type": "string", "description": "事件唯一ID" },
    "event_time": { "type": "string", "format": "date-time", "description": "业务发生时间" },
    "order": {
      "type": "object",
      "properties": {
        "id": { "type": "integer", "description": "订单ID" },
        "amount": { "type": "number", "description": "订单金额" },
        "paid": { "type": "boolean", "description": "是否已支付" }
      }
    }
  }
}`;

const DEFAULT_SAMPLE_DOC = `{
  "_id": "65f0a1b2c3d4e5f60718293a",
  "order_no": "ORD20261208001",
  "status": 1,
  "amount": 199.5,
  "user": {
    "name": "  alice ",
    "phone": "13812345678",
    "address": {
      "city": "Shanghai",
      "zip": "200000"
    }
  },
  "items": [
    { "sku": "sku-001", "qty": 2 }
  ]
}`;

function colTypeText(col?: SchemaColumnMeta | null): string {
  if (!col) return "";
  return col.column_type || col.raw_column_type || col.data_type || "";
}

function normalizeColForFuzzyMatch(name: string): string {
  return name
    .replace(/^\$\.?/, "")
    .replace(/[.\[\]]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .toLowerCase();
}

function flattenTargetName(srcPath: string): string {
  const cleaned = srcPath
    .replace(/^\$\.?/, "")
    .replace(/\[(\d+)\]/g, "_$1")
    .replace(/\./g, "_")
    .replace(/[^a-zA-Z0-9_]/g, "_")
    .replace(/_+/g, "_");
  if (cleaned === "_id") return "doc_id";
  return cleaned.replace(/^_+/, "") || "col";
}

function extractFieldsFromJsonSample(
  obj: unknown,
  prefix = "",
  depth = 0,
  out: ExtractedJsonField[] = [],
): ExtractedJsonField[] {
  if (depth > 6 || obj === null || obj === undefined) return out;
  if (Array.isArray(obj)) {
    if (prefix) {
      out.push({
        path: prefix,
        inferred_type: "array",
        sample_preview: JSON.stringify(obj).slice(0, 80),
        is_container: true,
      });
    }
    if (obj.length > 0 && typeof obj[0] === "object" && obj[0] !== null) {
      extractFieldsFromJsonSample(obj[0], prefix ? `${prefix}[0]` : "[0]", depth + 1, out);
    }
    return out;
  }
  if (typeof obj === "object") {
    if (prefix) {
      out.push({
        path: prefix,
        inferred_type: "object",
        sample_preview: JSON.stringify(obj).slice(0, 80),
        is_container: true,
      });
    }
    for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
      const nextPath = prefix ? `${prefix}.${k}` : k;
      if (v === null || v === undefined) {
        out.push({
          path: nextPath,
          inferred_type: "string",
          sample_preview: "null",
          is_container: false,
        });
      } else if (typeof v === "object") {
        extractFieldsFromJsonSample(v, nextPath, depth + 1, out);
      } else {
        const t =
          typeof v === "boolean"
            ? "boolean"
            : typeof v === "number"
              ? Number.isInteger(v)
                ? "bigint"
                : "double"
              : "string";
        out.push({
          path: nextPath,
          inferred_type: t,
          sample_preview: String(v).slice(0, 80),
          is_container: false,
        });
      }
    }
  }
  return out;
}

const FORBIDDEN_PATH_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const MAX_SAMPLE_ARRAY_INDEX = 16;

function parseSamplePathSegments(path: string): Array<string | number> {
  let s = path.trim();
  if (s === "$") return [];
  if (s.startsWith("$")) s = s.slice(1);
  const segs: Array<string | number> = [];
  let i = 0;
  while (i < s.length) {
    const ch = s[i];
    if (ch === ".") {
      i += 1;
      continue;
    }
    if (ch === "[") {
      i += 1;
      if (i < s.length && (s[i] === "'" || s[i] === '"')) {
        const quote = s[i];
        i += 1;
        let key = "";
        while (i < s.length) {
          if (s[i] === "\\" && i + 1 < s.length) {
            key += s[i + 1];
            i += 2;
            continue;
          }
          if (s[i] === quote) {
            i += 1;
            break;
          }
          key += s[i];
          i += 1;
        }
        while (i < s.length && s[i] !== "]") i += 1;
        if (i < s.length && s[i] === "]") i += 1;
        if (key) segs.push(key);
      } else {
        const close = s.indexOf("]", i);
        const inner = (close >= 0 ? s.slice(i, close) : s.slice(i)).trim();
        i = close >= 0 ? close + 1 : s.length;
        if (inner === "*") {
          segs.push(0);
        } else if (/^\d+$/.test(inner)) {
          segs.push(Math.min(Number(inner), MAX_SAMPLE_ARRAY_INDEX));
        } else if (inner) {
          segs.push(inner);
        }
      }
      continue;
    }
    const start = i;
    while (i < s.length && s[i] !== "." && s[i] !== "[") i += 1;
    const key = s.slice(start, i);
    if (key) segs.push(key);
  }
  return segs;
}

function formatUnflattenedTargetPath(path: string): string {
  const segs = parseSamplePathSegments(path);
  if (segs.length === 0) return path.replace(/^\$\.?/, "") || "col";
  return segs
    .map((seg, idx) => (typeof seg === "number" ? `[${seg}]` : idx === 0 ? seg : `.${seg}`))
    .join("");
}

function extractEnvelopeRecordSample(parsed: unknown, recordsPath: string): Record<string, any> | null {
  if (!parsed || typeof parsed !== "object") return null;
  const segs = parseSamplePathSegments(recordsPath);
  let cur: any = parsed;
  for (const seg of segs) {
    if (cur == null || typeof cur !== "object") return null;
    if (typeof seg === "string" && FORBIDDEN_PATH_KEYS.has(seg)) return null;
    if (typeof seg === "number") {
      if (!Array.isArray(cur)) return null;
      cur = cur[seg];
    } else {
      if (!Object.prototype.hasOwnProperty.call(cur, seg)) return null;
      cur = cur[seg];
    }
  }
  if (Array.isArray(cur)) {
    const firstObj = cur.find((item) => item && typeof item === "object" && !Array.isArray(item));
    return firstObj ? (firstObj as Record<string, any>) : null;
  }
  if (cur && typeof cur === "object") {
    return cur as Record<string, any>;
  }
  return null;
}

function setNestedSample(target: Record<string, any>, path: string, val: any) {
  const segs = parseSamplePathSegments(path);
  if (segs.length === 0) return;
  for (const seg of segs) {
    if (typeof seg === "string" && FORBIDDEN_PATH_KEYS.has(seg)) {
      return;
    }
  }
  let cur: any = target;
  for (let i = 0; i < segs.length; i++) {
    const seg = segs[i];
    const isLast = i === segs.length - 1;
    if (typeof seg === "number") {
      if (!Array.isArray(cur)) return;
      const idx = Math.max(0, Math.min(seg, MAX_SAMPLE_ARRAY_INDEX));
      if (isLast) {
        cur[idx] = val;
      } else {
        const nextIsNum = typeof segs[i + 1] === "number";
        if (nextIsNum) {
          if (!Array.isArray(cur[idx])) cur[idx] = [];
        } else if (!cur[idx] || typeof cur[idx] !== "object" || Array.isArray(cur[idx])) {
          cur[idx] = {};
        }
        cur = cur[idx];
      }
    } else if (isLast) {
      Object.defineProperty(cur, seg, {
        value: val,
        writable: true,
        enumerable: true,
        configurable: true,
      });
    } else {
      const nextIsNum = typeof segs[i + 1] === "number";
      const existing = Object.prototype.hasOwnProperty.call(cur, seg) ? cur[seg] : undefined;
      if (nextIsNum) {
        if (!Array.isArray(existing)) {
          Object.defineProperty(cur, seg, {
            value: [],
            writable: true,
            enumerable: true,
            configurable: true,
          });
        }
      } else if (!existing || typeof existing !== "object" || Array.isArray(existing)) {
        Object.defineProperty(cur, seg, {
          value: {},
          writable: true,
          enumerable: true,
          configurable: true,
        });
      }
      cur = cur[seg];
    }
  }
}

function synthesizeSampleFromMappings(
  rows: FieldMappingRow[],
  srcCols: SchemaColumnMeta[],
): Record<string, any> {
  const sample: Record<string, any> = {};
  const typeByCol = new Map<string, string>();
  for (const c of srcCols) {
    typeByCol.set(c.name.toLowerCase(), colTypeText(c).toLowerCase());
  }
  const paths = rows
    .map((r) => r.source_column?.trim())
    .filter((s): s is string => Boolean(s));
  if (paths.length === 0) {
    for (const c of srcCols.slice(0, 8)) paths.push(c.name);
  }
  for (const p of paths) {
    const t = typeByCol.get(p.toLowerCase()) || "";
    let val: any = `sample_${p.replace(/[^a-zA-Z0-9]/g, "_")}`;
    if (p.toLowerCase().includes("phone") || p.toLowerCase().includes("mobile")) {
      val = "13812345678";
    } else if (p.toLowerCase().includes("idcard")) {
      val = "310101199001011234";
    } else if (t.includes("int") || t.includes("long") || p === "id" || p.endsWith("_id")) {
      val = 1001;
    } else if (t.includes("float") || t.includes("double") || t.includes("decimal")) {
      val = 99.5;
    } else if (t.includes("bool")) {
      val = true;
    } else if (t.includes("date") || t.includes("time")) {
      val = "2026-12-08 10:00:00";
    }
    setNestedSample(sample, p, val);
  }
  return Object.keys(sample).length > 0 ? sample : JSON.parse(DEFAULT_SAMPLE_DOC);
}

export const FieldMapperEditor: React.FC<FieldMapperEditorProps> = ({
  projectId,
  sourceDsId,
  sourceDb,
  sourceTable,
  sourceEngine,
  targetDsId,
  targetDb,
  targetTable,
  targetEngine,
  value,
  onChange,
  defaultWhereFilter = "",
  compact = false,
}) => {
  const { message } = AntdApp.useApp();
  const [srcCols, setSrcCols] = useState<SchemaColumnMeta[]>([]);
  const [tgtCols, setTgtCols] = useState<SchemaColumnMeta[]>([]);
  const [loadingSchema, setLoadingSchema] = useState(false);
  const schemaReqSeqRef = useRef(0);

  useEffect(() => {
    schemaReqSeqRef.current += 1;
    setSrcCols([]);
    setTgtCols([]);
    setLoadingSchema(false);
  }, [projectId, sourceDsId, targetDsId]);

  useEffect(() => {
    setSrcCols([]);
    setTgtCols([]);
  }, [projectId, sourceDsId, sourceDb, sourceTable, targetDsId, targetDb, targetTable]);
  const [searchKw, setSearchKw] = useState("");

  // Paste JSON sample / JSON Schema modal
  const [jsonModalOpen, setJsonModalOpen] = useState(false);
  const [jsonInputText, setJsonInputText] = useState(DEFAULT_SAMPLE_DOC);
  const [jsonParseMode, setJsonParseMode] = useState<"auto" | "sample" | "json_schema">("auto");
  const [jsonRecordsPath, setJsonRecordsPath] = useState("");
  const [jsonMaxDepth, setJsonMaxDepth] = useState(8);
  const [jsonDetectedMode, setJsonDetectedMode] = useState<string>("");
  const [jsonParsing, setJsonParsing] = useState(false);
  const [extractedFields, setExtractedFields] = useState<ExtractedJsonField[]>([]);
  const [selectedExtracted, setSelectedExtracted] = useState<string[]>([]);
  const [flattenDotOnImport, setFlattenDotOnImport] = useState(true);
  const [lastSampleJson, setLastSampleJson] = useState<string>("");

  // Dry-run preview modal
  const [previewOpen, setPreviewOpen] = useState(false);
  const [previewSampleText, setPreviewSampleText] = useState(DEFAULT_SAMPLE_DOC);
  const [previewWhere, setPreviewWhere] = useState(defaultWhereFilter);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewResult, setPreviewResult] = useState<any>(null);

  const isNonRelational =
    (sourceEngine && NON_RELATIONAL_ENGINES.has(sourceEngine.toLowerCase())) ||
    (targetEngine && NON_RELATIONAL_ENGINES.has(targetEngine.toLowerCase()));

  const srcColMap = useMemo(() => {
    const m = new Map<string, SchemaColumnMeta>();
    for (const c of srcCols) m.set(c.name.toLowerCase(), c);
    return m;
  }, [srcCols]);

  const tgtColMap = useMemo(() => {
    const m = new Map<string, SchemaColumnMeta>();
    for (const c of tgtCols) m.set(c.name.toLowerCase(), c);
    return m;
  }, [tgtCols]);

  const mappedSourceSet = useMemo(
    () => new Set(value.map((r) => (r.source_column || "").toLowerCase()).filter(Boolean)),
    [value],
  );
  const mappedTargetSet = useMemo(
    () => new Set(value.map((r) => (r.target_column || "").toLowerCase()).filter(Boolean)),
    [value],
  );

  const unmappedSrcCols = useMemo(
    () => srcCols.filter((c) => !mappedSourceSet.has(c.name.toLowerCase())),
    [srcCols, mappedSourceSet],
  );
  const unmappedRequiredTgtCols = useMemo(
    () =>
      tgtCols.filter(
        (c) => (c.is_primary_key || c.nullable === false) && !mappedTargetSet.has(c.name.toLowerCase()),
      ),
    [tgtCols, mappedTargetSet],
  );

  const fetchSchemas = async (): Promise<{ sCols: SchemaColumnMeta[]; tCols: SchemaColumnMeta[] } | null> => {
    if (!projectId) {
      message.warning("请先选择项目");
      return null;
    }
    if (!sourceDsId || !sourceTable) {
      message.warning("请先选择源数据源与源表/索引/集合名称");
      return null;
    }
    const seq = ++schemaReqSeqRef.current;
    setLoadingSchema(true);
    try {
      const ns = sourceDb?.trim() || "_default";
      const srcRes = await api.get(
        `/api/v1/projects/${projectId}/data-sources/${sourceDsId}/schema?namespace=${encodeURIComponent(ns)}&resource=${encodeURIComponent(sourceTable.trim())}`,
      );
      if (seq !== schemaReqSeqRef.current) return null;
      const sCols: SchemaColumnMeta[] = srcRes.columns || [];
      setSrcCols(sCols);

      let tCols: SchemaColumnMeta[] = [];
      if (targetDsId && targetTable?.trim()) {
        try {
          const tNs = targetDb?.trim() || "_default";
          const tgtRes = await api.get(
            `/api/v1/projects/${projectId}/data-sources/${targetDsId}/schema?namespace=${encodeURIComponent(tNs)}&resource=${encodeURIComponent(targetTable.trim())}`,
          );
          if (seq !== schemaReqSeqRef.current) return null;
          tCols = tgtRes.columns || [];
          setTgtCols(tCols);
        } catch {
          if (seq !== schemaReqSeqRef.current) return null;
          setTgtCols([]);
        }
      }
      return { sCols, tCols };
    } catch (e: any) {
      if (seq !== schemaReqSeqRef.current) return null;
      message.error(e.message || "拉取表结构失败，非关系型数据源可使用「从 JSON 样本提取字段」");
      return null;
    } finally {
      if (seq === schemaReqSeqRef.current) {
        setLoadingSchema(false);
      }
    }
  };

  const applyStrategy = async (strategy: "smart_name" | "flatten" | "same_row") => {
    let sCols = srcCols;
    let tCols = tgtCols;
    if (sCols.length === 0) {
      const loaded = await fetchSchemas();
      if (!loaded) return;
      sCols = loaded.sCols;
      tCols = loaded.tCols;
    }
    if (sCols.length === 0 && tCols.length === 0) {
      message.warning("未能探测到列信息，建议点击「从 JSON 样本提取字段」或手动添加行");
      return;
    }
    if (strategy === "same_row") {
      const len = Math.max(sCols.length, tCols.length);
      const rows: FieldMappingRow[] = [];
      for (let i = 0; i < len; i++) {
        const sc = sCols[i];
        const tc = tCols[i];
        rows.push({
          source_column: sc?.name || "",
          source_type: colTypeText(sc) || null,
          constant_expr: "",
          target_column: tc?.name || sc?.name || "",
          target_type: colTypeText(tc) || null,
          transform: "",
        });
      }
      onChange(rows);
      message.success(`已按顺序生成 ${rows.length} 条同行映射`);
      return;
    }

    const tgtExact = new Map<string, SchemaColumnMeta>();
    const tgtFuzzy = new Map<string, SchemaColumnMeta>();
    for (const tc of tCols) {
      tgtExact.set(tc.name.toLowerCase(), tc);
      tgtFuzzy.set(normalizeColForFuzzyMatch(tc.name), tc);
    }

    // For flatten mode, skip parent "object" containers when child leaf paths already exist
    const hasChild = (name: string) =>
      sCols.some((c) => c.name.startsWith(`${name}.`) || c.name.startsWith(`${name}[`));
    const candidateSrc =
      strategy === "flatten"
        ? sCols.filter((c) => !(colTypeText(c).toLowerCase() === "object" && hasChild(c.name)))
        : sCols;

    const rows: FieldMappingRow[] = candidateSrc.map((sc) => {
      const exactMatch = tgtExact.get(sc.name.toLowerCase());
      const fuzzyMatch =
        exactMatch ||
        tgtFuzzy.get(normalizeColForFuzzyMatch(sc.name)) ||
        (sc.name === "_id" ? tgtExact.get("id") || tgtExact.get("doc_id") : undefined);
      const defaultTgt =
        strategy === "flatten" ? flattenTargetName(sc.name) : sc.name;
      return {
        source_column: sc.name,
        source_type: colTypeText(sc) || null,
        constant_expr: "",
        target_column: fuzzyMatch ? fuzzyMatch.name : defaultTgt,
        target_type: fuzzyMatch ? colTypeText(fuzzyMatch) || null : null,
        transform: "",
      };
    });
    onChange(rows);
    message.success(
      `已生成 ${rows.length} 条${strategy === "flatten" ? "智能扁平化" : "同名/智能"}映射` +
        (tCols.length > 0 ? `（已自动对齐目标表 ${tCols.length} 列）` : ""),
    );
  };

  const handleParseSampleJson = async (overrideText?: string, overrideRecordsPath?: string, overrideMode?: "auto" | "sample" | "json_schema") => {
    const text = overrideText ?? jsonInputText;
    const rp = overrideRecordsPath ?? jsonRecordsPath;
    const mode = overrideMode ?? jsonParseMode;
    if (!text.trim()) {
      message.warning("请先粘贴样例 JSON 或 JSON Schema");
      return;
    }
    if (projectId) {
      setJsonParsing(true);
      try {
        const res = await api.post(`/api/v1/projects/${projectId}/parse-json-schema`, {
          input_text: text,
          mode,
          records_path: rp.trim() || null,
          max_depth: jsonMaxDepth,
          case_strategy: "keep_source",
          target_engine: (targetEngine || "doris").toLowerCase(),
        });
        const fields: ExtractedJsonField[] = (res?.fields || []).map((f: any) => ({
          path: f.path,
          suggested_target_column: f.suggested_target_column,
          inferred_type: f.inferred_source_type || "string",
          recommended_target_type: f.recommended_target_type,
          sample_preview: f.sample_value ?? "",
          is_container: !f.is_leaf,
          description: f.description || "",
        }));
        setJsonDetectedMode(res?.detected_mode || mode);
        setExtractedFields(fields);
        setSelectedExtracted(fields.filter((f) => !f.is_container).map((f) => f.path));
        return;
      } catch (e: any) {
        message.error(e?.message || "JSON / JSON Schema 解析失败");
        return;
      } finally {
        setJsonParsing(false);
      }
    }
    try {
      const parsed = JSON.parse(text);
      const fields = extractFieldsFromJsonSample(parsed).map((f) => ({
        ...f,
        path: f.path.startsWith("$") ? f.path : `$.${f.path}`,
      }));
      setJsonDetectedMode("sample");
      setExtractedFields(fields);
      setSelectedExtracted(fields.filter((f) => !f.is_container).map((f) => f.path));
    } catch (e: any) {
      message.error(`JSON 解析失败: ${e.message || "请检查语法"}`);
    }
  };

  const handleConfirmImportJsonFields = () => {
    if (selectedExtracted.length === 0) {
      message.warning("请至少勾选一个要映射的字段");
      return;
    }
    const tgtExact = new Map<string, SchemaColumnMeta>();
    const tgtFuzzy = new Map<string, SchemaColumnMeta>();
    for (const tc of tgtCols) {
      tgtExact.set(tc.name.toLowerCase(), tc);
      tgtFuzzy.set(normalizeColForFuzzyMatch(tc.name), tc);
    }

    const addedSrcCols: SchemaColumnMeta[] = [];
    const newRows: FieldMappingRow[] = [...value];
    for (const path of selectedExtracted) {
      const meta = extractedFields.find((f) => f.path === path);
      const unflattenedPath = formatUnflattenedTargetPath(path);
      const plainLower = unflattenedPath.toLowerCase();
      if (!srcColMap.has(path.toLowerCase())) {
        addedSrcCols.push({
          name: path,
          data_type: meta?.inferred_type || "string",
          column_type: meta?.inferred_type || "string",
          is_primary_key: plainLower === "_id" || plainLower === "id",
        });
      }
      if (newRows.some((r) => (r.source_column || "").toLowerCase() === path.toLowerCase())) {
        continue;
      }
      const match =
        tgtExact.get(path.toLowerCase()) ||
        tgtExact.get(plainLower) ||
        tgtFuzzy.get(normalizeColForFuzzyMatch(path)) ||
        (plainLower === "_id" ? tgtExact.get("id") || tgtExact.get("doc_id") : undefined);
      const targetCol = match
        ? match.name
        : flattenDotOnImport
          ? meta?.suggested_target_column || flattenTargetName(path)
          : unflattenedPath;
      newRows.push({
        source_column: path,
        source_type: meta?.inferred_type || null,
        constant_expr: "",
        target_column: targetCol,
        target_type: match
          ? colTypeText(match) || null
          : meta?.recommended_target_type || null,
        transform: "",
      });
    }
    if (addedSrcCols.length > 0) {
      setSrcCols((prev) => [...prev, ...addedSrcCols]);
    }
    // Only persist valid data-record samples for dry-run preview; JSON Schema definitions
    // and array envelopes are normalized or left empty so openDryRun synthesizes a real record.
    let syncedSample = "";
    if (jsonDetectedMode !== "json_schema") {
      try {
        const parsed = JSON.parse(jsonInputText);
        if (jsonRecordsPath.trim()) {
          const rec = extractEnvelopeRecordSample(parsed, jsonRecordsPath.trim());
          if (rec) syncedSample = JSON.stringify(rec, null, 2);
        } else if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          syncedSample = jsonInputText;
        }
      } catch {
        syncedSample = "";
      }
    }
    setLastSampleJson(syncedSample);
    onChange(newRows);
    setJsonModalOpen(false);
    message.success(
      syncedSample
        ? `已导入 ${selectedExtracted.length} 个字段，并自动同步至在线试跑样本`
        : `已导入 ${selectedExtracted.length} 个字段（在线试跑将按映射自动合成样本数据）`,
    );
  };

  const updateRow = (idx: number, patch: Partial<FieldMappingRow>) => {
    const next = [...value];
    next[idx] = { ...next[idx], ...patch };
    onChange(next);
  };

  const moveRow = (idx: number, delta: -1 | 1) => {
    const targetIdx = idx + delta;
    if (targetIdx < 0 || targetIdx >= value.length) return;
    const next = [...value];
    [next[idx], next[targetIdx]] = [next[targetIdx], next[idx]];
    onChange(next);
  };

  const openDryRun = () => {
    setPreviewResult(null);
    setPreviewWhere(defaultWhereFilter || "");
    if (lastSampleJson.trim()) {
      setPreviewSampleText(lastSampleJson);
    } else {
      const synth = synthesizeSampleFromMappings(value, srcCols);
      setPreviewSampleText(JSON.stringify(synth, null, 2));
    }
    setPreviewOpen(true);
  };

  const runDryRun = async () => {
    if (!projectId) return;
    let sampleRow: any;
    try {
      sampleRow = JSON.parse(previewSampleText || "{}");
      if (!sampleRow || typeof sampleRow !== "object" || Array.isArray(sampleRow)) {
        throw new Error("必须是 JSON 对象");
      }
    } catch (e: any) {
      message.error(`样本 JSON 无效: ${e.message}`);
      return;
    }
    setPreviewLoading(true);
    try {
      const res = await api.post(`/api/v1/projects/${projectId}/transform/preview`, {
        sample_row: sampleRow,
        field_mappings: value.filter((m) => m.target_column?.trim()),
        where_filter: previewWhere.trim() || null,
      });
      setPreviewResult(res);
    } catch (e: any) {
      message.error(e.message || "试跑失败");
    } finally {
      setPreviewLoading(false);
    }
  };

  const srcAutoOptions = useMemo(
    () =>
      srcCols.map((c) => ({
        value: c.name,
        label: (
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
            <span>
              <code>{c.name}</code>
              {c.is_primary_key && (
                <Tag color="gold" style={{ marginLeft: 4, fontSize: 10 }}>
                  PK
                </Tag>
              )}
            </span>
            <Typography.Text type="secondary" style={{ fontSize: 11 }}>
              {colTypeText(c)}
            </Typography.Text>
          </div>
        ),
      })),
    [srcCols],
  );

  const tgtAutoOptions = useMemo(
    () =>
      tgtCols.map((c) => ({
        value: c.name,
        label: (
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
            <span>
              <code>{c.name}</code>
              {c.is_primary_key && (
                <Tag color="gold" style={{ marginLeft: 4, fontSize: 10 }}>
                  PK
                </Tag>
              )}
              {c.nullable === false && !c.is_primary_key && (
                <Tag color="red" style={{ marginLeft: 4, fontSize: 10 }}>
                  必填
                </Tag>
              )}
            </span>
            <Typography.Text type="secondary" style={{ fontSize: 11 }}>
              {colTypeText(c)}
            </Typography.Text>
          </div>
        ),
      })),
    [tgtCols],
  );

  const indexedRows = useMemo(() => {
    const kw = searchKw.trim().toLowerCase();
    return value
      .map((row, idx) => ({ row, idx }))
      .filter(({ row }) => {
        if (!kw) return true;
        return (
          (row.source_column || "").toLowerCase().includes(kw) ||
          (row.target_column || "").toLowerCase().includes(kw) ||
          (row.constant_expr || "").toLowerCase().includes(kw) ||
          (row.transform || "").toLowerCase().includes(kw)
        );
      });
  }, [value, searchKw]);

  return (
    <Space direction="vertical" size={10} style={{ width: "100%" }}>
      {isNonRelational && (
        <Alert
          type="info"
          showIcon
          message="非关系型 / 嵌套文档字段映射提示"
          description={
            <span style={{ fontSize: 12 }}>
              源字段支持直接写嵌套路径提取（如 <code>user.address.city</code>、<code>$.user.phone</code>、<code>items[0].sku</code>）；
              写入 ES / MongoDB 时目标字段写成 <code>user.city</code> 会自动还原为嵌套 JSON 对象。
              无固定 Schema 时可直接点击「从 JSON 样本提取字段」一键展开勾选。
            </span>
          }
        />
      )}

      {/* Action Toolbar */}
      <div
        style={{
          display: "flex",
          justifyContent: "space-between",
          alignItems: "center",
          flexWrap: "wrap",
          gap: 8,
        }}
      >
        <Space wrap size={6}>
          <Tooltip title="从源端和目标端实时拉取列清单、字段类型和主键信息">
            <Button
              size="small"
              icon={<SyncOutlined />}
              loading={loadingSchema}
              onClick={() =>
                fetchSchemas().then((res) => {
                  if (res) {
                    message.success(
                      `已加载源列 ${res.sCols.length} 个` +
                        (res.tCols.length > 0 ? `，目标列 ${res.tCols.length} 个` : "（目标表尚不存在）"),
                    );
                  }
                })
              }
            >
              拉取源/目标结构
            </Button>
          </Tooltip>
          <Button
            size="small"
            type="primary"
            ghost
            icon={<SwapOutlined />}
            loading={loadingSchema}
            onClick={() => applyStrategy("smart_name")}
          >
            同名/智能映射
          </Button>
          <Tooltip title="适合 ES / MongoDB / Kafka 同步到关系型库：将 user.city 自动映射为 user_city，_id 映射为 doc_id">
            <Button
              size="small"
              icon={<ApartmentOutlined />}
              loading={loadingSchema}
              onClick={() => applyStrategy("flatten")}
            >
              嵌套扁平化映射
            </Button>
          </Tooltip>
          <Button
            size="small"
            loading={loadingSchema}
            onClick={() => applyStrategy("same_row")}
          >
            同行顺序映射
          </Button>
          <Button
            size="small"
            icon={<CodeOutlined />}
            onClick={() => {
              setFlattenDotOnImport(
                !(targetEngine && ["elasticsearch", "mongodb"].includes(targetEngine.toLowerCase())),
              );
              setJsonModalOpen(true);
              void handleParseSampleJson();
            }}
          >
            导入 JSON / JSON Schema
          </Button>
          <Button
            size="small"
            icon={<PlusOutlined />}
            onClick={() =>
              onChange([
                ...value,
                { source_column: "", target_column: "", constant_expr: "", transform: "" },
              ])
            }
          >
            新增映射
          </Button>
          <Button
            size="small"
            icon={<FieldTimeOutlined />}
            onClick={() =>
              onChange([
                ...value,
                { source_column: "", target_column: "dt", constant_expr: "${yyyyMMdd}", transform: "" },
              ])
            }
          >
            新增常量列
          </Button>
          <Button size="small" icon={<ExperimentOutlined />} onClick={openDryRun}>
            在线试跑预览
          </Button>
        </Space>

        <Space size={6}>
          {value.length > 4 && (
            <Input
              size="small"
              allowClear
              prefix={<SearchOutlined />}
              placeholder="过滤字段名"
              style={{ width: 150 }}
              value={searchKw}
              onChange={(e) => setSearchKw(e.target.value)}
            />
          )}
          {value.length > 0 && (
            <Button size="small" danger onClick={() => onChange([])}>
              清空 ({value.length})
            </Button>
          )}
        </Space>
      </div>

      {/* Live Schema Coverage Bar */}
      {(srcCols.length > 0 || tgtCols.length > 0 || value.length > 0) && (
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            flexWrap: "wrap",
            gap: 8,
            padding: "6px 10px",
            background: "var(--rcdc-surface-muted)",
            border: "1px solid var(--rcdc-border)",
            borderRadius: 6,
            fontSize: 12,
          }}
        >
          <Space wrap size={8}>
            <Badge status={value.length > 0 ? "processing" : "default"} text={`已配置 ${value.length} 条映射`} />
            {srcCols.length > 0 && <Tag color="blue">源端 {srcCols.length} 列</Tag>}
            {tgtCols.length > 0 && <Tag color="green">目标端 {tgtCols.length} 列</Tag>}
            {unmappedRequiredTgtCols.length > 0 && (
              <Tag icon={<WarningOutlined />} color="warning">
                目标表有 {unmappedRequiredTgtCols.length} 个必填/主键列未映射:{" "}
                {unmappedRequiredTgtCols.slice(0, 4).map((c) => c.name).join(", ")}
                {unmappedRequiredTgtCols.length > 4 ? " ..." : ""}
              </Tag>
            )}
          </Space>
          {unmappedRequiredTgtCols.length > 0 && (
            <Button
              size="small"
              type="link"
              style={{ padding: 0 }}
              onClick={() => {
                const extras: FieldMappingRow[] = unmappedRequiredTgtCols.map((tc) => ({
                  source_column: srcColMap.has(tc.name.toLowerCase()) ? tc.name : "",
                  source_type: colTypeText(srcColMap.get(tc.name.toLowerCase())) || null,
                  constant_expr: "",
                  target_column: tc.name,
                  target_type: colTypeText(tc) || null,
                  transform: "",
                }));
                onChange([...value, ...extras]);
              }}
            >
              一键补齐未映射必填列
            </Button>
          )}
        </div>
      )}

      {/* Quick-add chips for unmapped source fields */}
      {unmappedSrcCols.length > 0 && value.length > 0 && !compact && (
        <div style={{ fontSize: 12, color: "#666" }}>
          <span>未映射源列（点击快速添加）：</span>
          <Space wrap size={[4, 4]} style={{ marginTop: 4 }}>
            {unmappedSrcCols.slice(0, 18).map((c) => (
              <Tag
                key={c.name}
                style={{ cursor: "pointer" }}
                onClick={() =>
                  onChange([
                    ...value,
                    {
                      source_column: c.name,
                      source_type: colTypeText(c) || null,
                      constant_expr: "",
                      target_column:
                        tgtColMap.get(c.name.toLowerCase())?.name ||
                        (c.name.includes(".") ? flattenTargetName(c.name) : c.name),
                      target_type: colTypeText(tgtColMap.get(c.name.toLowerCase())) || null,
                      transform: "",
                    },
                  ])
                }
              >
                + {c.name}
              </Tag>
            ))}
            {unmappedSrcCols.length > 18 && (
              <Typography.Text type="secondary">等共 {unmappedSrcCols.length} 列</Typography.Text>
            )}
          </Space>
        </div>
      )}

      {/* Visual Mapping Table */}
      {value.length === 0 ? (
        <Empty
          image={Empty.PRESENTED_IMAGE_SIMPLE}
          description="未配置显式映射时默认按同名全列同步；非关系型源/目标建议点击上方「同名/智能映射」或「从 JSON 样本提取字段」"
          style={{ margin: "12px 0" }}
        />
      ) : (
        <Table
          rowKey={(item) => String(item.idx)}
          size="small"
          pagination={value.length > 30 ? { pageSize: 30, size: "small" } : false}
          scroll={{ x: 820, y: compact ? 300 : 420 }}
          dataSource={indexedRows}
          columns={[
            {
              title: "#",
              width: 68,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => (
                <Space size={2}>
                  <Typography.Text type="secondary" style={{ fontSize: 11, minWidth: 18 }}>
                    {item.idx + 1}
                  </Typography.Text>
                  <Button
                    size="small"
                    type="text"
                    icon={<ArrowUpOutlined />}
                    disabled={item.idx === 0}
                    onClick={() => moveRow(item.idx, -1)}
                    style={{ width: 20, padding: 0 }}
                  />
                  <Button
                    size="small"
                    type="text"
                    icon={<ArrowDownOutlined />}
                    disabled={item.idx === value.length - 1}
                    onClick={() => moveRow(item.idx, 1)}
                    style={{ width: 20, padding: 0 }}
                  />
                </Space>
              ),
            },
            {
              title: "来源类型",
              width: 108,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => {
                const isConst =
                  !item.row.source_column?.trim() && Boolean(item.row.constant_expr?.trim());
                return (
                  <Segmented
                    size="small"
                    value={isConst ? "const" : "col"}
                    options={[
                      { label: "字段", value: "col" },
                      { label: "常量", value: "const" },
                    ]}
                    onChange={(mode) => {
                      if (mode === "const") {
                        updateRow(item.idx, {
                          source_column: "",
                          source_type: null,
                          constant_expr: item.row.constant_expr || "${yyyyMMdd}",
                        });
                      } else {
                        updateRow(item.idx, {
                          constant_expr: "",
                          source_column: item.row.source_column || item.row.target_column || "",
                        });
                      }
                    }}
                  />
                );
              },
            },
            {
              title: "源字段路径 / 常量表达式",
              width: 240,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => {
                const isConst =
                  !item.row.source_column?.trim() && Boolean(item.row.constant_expr?.trim());
                if (isConst) {
                  return (
                    <AutoComplete
                      size="small"
                      style={{ width: "100%" }}
                      value={item.row.constant_expr || ""}
                      options={CONSTANT_PRESETS}
                      placeholder="例如 ${yyyyMMdd} 或 NOW()"
                      onChange={(val) => updateRow(item.idx, { constant_expr: val })}
                    />
                  );
                }
                const meta = item.row.source_column
                  ? srcColMap.get(item.row.source_column.toLowerCase())
                  : undefined;
                const displayType = item.row.source_type || colTypeText(meta);
                return (
                  <Space direction="vertical" size={2} style={{ width: "100%" }}>
                    <AutoComplete
                      size="small"
                      style={{ width: "100%" }}
                      value={item.row.source_column || ""}
                      options={srcAutoOptions}
                      filterOption={(input, opt) =>
                        String(opt?.value || "").toLowerCase().includes(input.toLowerCase())
                      }
                      placeholder="选列或输入路径 如 user.city"
                      onChange={(val) => {
                        const found = srcColMap.get(val.toLowerCase());
                        updateRow(item.idx, {
                          source_column: val,
                          source_type: colTypeText(found) || item.row.source_type || null,
                        });
                      }}
                    />
                    {displayType && (
                      <Typography.Text type="secondary" style={{ fontSize: 11 }}>
                        源类型: {displayType}
                        {meta?.is_primary_key ? " · PK" : ""}
                      </Typography.Text>
                    )}
                  </Space>
                );
              },
            },
            {
              title: "",
              width: 28,
              align: "center" as const,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => (
                <ArrowRightOutlined
                  style={{
                    color: item.row.transform?.trim()
                      ? "#722ed1"
                      : item.row.constant_expr?.trim()
                        ? "#fa8c16"
                        : "#1677ff",
                  }}
                />
              ),
            },
            {
              title: "目标列（写 ES/Mongo 支持 a.b 嵌套）",
              width: 220,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => {
                const meta = item.row.target_column
                  ? tgtColMap.get(item.row.target_column.toLowerCase())
                  : undefined;
                const displayType = item.row.target_type || colTypeText(meta);
                return (
                  <Space direction="vertical" size={2} style={{ width: "100%" }}>
                    <AutoComplete
                      size="small"
                      style={{ width: "100%" }}
                      value={item.row.target_column || ""}
                      options={tgtAutoOptions}
                      filterOption={(input, opt) =>
                        String(opt?.value || "").toLowerCase().includes(input.toLowerCase())
                      }
                      placeholder="选目标列或手输新列名"
                      onChange={(val) => {
                        const found = tgtColMap.get(val.toLowerCase());
                        updateRow(item.idx, {
                          target_column: val,
                          target_type: colTypeText(found) || null,
                        });
                      }}
                    />
                    {displayType && (
                      <Typography.Text type="secondary" style={{ fontSize: 11 }}>
                        目标类型: {displayType}
                        {meta?.is_primary_key ? " · PK" : ""}
                      </Typography.Text>
                    )}
                  </Space>
                );
              },
            },
            {
              title: "清洗 / 脱敏管道（| 串联）",
              width: 210,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => (
                <AutoComplete
                  size="small"
                  style={{ width: "100%" }}
                  value={item.row.transform || ""}
                  options={TRANSFORM_OPTIONS}
                  filterOption={(input, opt) =>
                    String(opt?.value || "").toLowerCase().includes(input.toLowerCase()) ||
                    String(opt?.label || "").toLowerCase().includes(input.toLowerCase())
                  }
                  placeholder="可选，如 trim|mask_phone"
                  onChange={(val) => updateRow(item.idx, { transform: val || null })}
                />
              ),
            },
            {
              title: "",
              width: 42,
              render: (_: any, item: { row: FieldMappingRow; idx: number }) => (
                <Button
                  size="small"
                  danger
                  type="text"
                  icon={<DeleteOutlined />}
                  onClick={() => onChange(value.filter((_, i) => i !== item.idx))}
                />
              ),
            },
          ]}
        />
      )}

      {/* Paste Sample JSON / JSON Schema -> Auto Extract Fields Modal */}
      <Modal
        title="导入样例 JSON / JSON Schema 自动展平提取 JSONPath（适合 Kafka / ES / MongoDB）"
        open={jsonModalOpen}
        width={960}
        onCancel={() => setJsonModalOpen(false)}
        onOk={handleConfirmImportJsonFields}
        okText={`导入已选字段 (${selectedExtracted.length})`}
      >
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
            <Segmented
              size="small"
              value={jsonParseMode}
              onChange={(v) => setJsonParseMode(v as "auto" | "sample" | "json_schema")}
              options={[
                { label: "自动识别", value: "auto" },
                { label: "样例 JSON", value: "sample" },
                { label: "JSON Schema", value: "json_schema" },
              ]}
            />
            <Input
              size="small"
              style={{ width: 260, fontFamily: "monospace", fontSize: 12 }}
              addonBefore="records_path"
              placeholder="可选，如 $.data[*] 或 $[*]"
              value={jsonRecordsPath}
              onChange={(e) => setJsonRecordsPath(e.target.value)}
              allowClear
            />
            <InputNumber
              size="small"
              min={1}
              max={16}
              value={jsonMaxDepth}
              onChange={(v) => setJsonMaxDepth(Number(v || 8))}
              addonBefore="展开深度"
              style={{ width: 130 }}
            />
            {jsonDetectedMode && (
              <Tag color="cyan" style={{ margin: 0 }}>
                模式: {jsonDetectedMode === "json_schema" ? "JSON Schema" : "样例 JSON"}
              </Tag>
            )}
          </div>
          <Row gutter={12}>
            <Col span={10}>
              <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6, flexWrap: "wrap", gap: 4 }}>
                <Typography.Text strong>粘贴样例 JSON 或 JSON Schema</Typography.Text>
                <Space size={4}>
                  <Button
                    size="small"
                    type="link"
                    style={{ padding: 0 }}
                    onClick={() => {
                      setJsonInputText(DEFAULT_SAMPLE_DOC);
                      setJsonRecordsPath("");
                      setJsonParseMode("auto");
                      void handleParseSampleJson(DEFAULT_SAMPLE_DOC, "", "auto");
                    }}
                  >
                    单对象样例
                  </Button>
                  <Button
                    size="small"
                    type="link"
                    style={{ padding: 0 }}
                    onClick={() => {
                      setJsonInputText(DEFAULT_ARRAY_ENVELOPE_DOC);
                      setJsonRecordsPath("$.data[*]");
                      setJsonParseMode("sample");
                      void handleParseSampleJson(DEFAULT_ARRAY_ENVELOPE_DOC, "$.data[*]", "sample");
                    }}
                  >
                    数组包样例
                  </Button>
                  <Button
                    size="small"
                    type="link"
                    style={{ padding: 0 }}
                    onClick={() => {
                      setJsonInputText(DEFAULT_JSON_SCHEMA_DOC);
                      setJsonRecordsPath("");
                      setJsonParseMode("json_schema");
                      void handleParseSampleJson(DEFAULT_JSON_SCHEMA_DOC, "", "json_schema");
                    }}
                  >
                    JSON Schema
                  </Button>
                  <Button
                    size="small"
                    type="primary"
                    loading={jsonParsing}
                    onClick={() => void handleParseSampleJson()}
                  >
                    解析展平
                  </Button>
                </Space>
              </div>
              <Input.TextArea
                rows={14}
                style={{ fontFamily: "monospace", fontSize: 12 }}
                value={jsonInputText}
                onChange={(e) => setJsonInputText(e.target.value)}
              />
            </Col>
            <Col span={14}>
              <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
                <Typography.Text strong>
                  识别出的 JSONPath 路径（共 {extractedFields.length} 个）
                </Typography.Text>
                <Checkbox
                  checked={flattenDotOnImport}
                  onChange={(e) => setFlattenDotOnImport(e.target.checked)}
                >
                  目标列自动扁平化（$.a.b → a_b）
                </Checkbox>
              </div>
              <Table
                rowKey="path"
                size="small"
                pagination={false}
                scroll={{ y: 290 }}
                dataSource={extractedFields}
                rowSelection={{
                  selectedRowKeys: selectedExtracted,
                  onChange: (keys) => setSelectedExtracted(keys.map(String)),
                }}
                columns={[
                  {
                    title: "源 JSONPath",
                    dataIndex: "path",
                    render: (p: string, r: ExtractedJsonField) => (
                      <span>
                        <code>{p}</code>
                        {r.is_container && (
                          <Tag style={{ marginLeft: 4, fontSize: 10 }}>整对象</Tag>
                        )}
                      </span>
                    ),
                  },
                  {
                    title: "目标推荐类型",
                    dataIndex: "recommended_target_type",
                    width: 115,
                    render: (t: string, r: ExtractedJsonField) => (
                      <Tag color="blue">{t || r.inferred_type}</Tag>
                    ),
                  },
                  {
                    title: "样例 / 说明",
                    dataIndex: "sample_preview",
                    ellipsis: true,
                    render: (v: string, r: ExtractedJsonField) => r.description || v || "-",
                  },
                ]}
              />
            </Col>
          </Row>
        </Space>
      </Modal>

      {/* Live Dry-Run Preview Modal */}
      <Modal
        title="字段映射与清洗管道在线试跑（由后端 Rust 引擎实时执行）"
        open={previewOpen}
        width={780}
        onCancel={() => setPreviewOpen(false)}
        footer={[
          <Button key="close" onClick={() => setPreviewOpen(false)}>
            关闭
          </Button>,
          <Button
            key="run"
            type="primary"
            icon={<ExperimentOutlined />}
            loading={previewLoading}
            onClick={runDryRun}
          >
            执行引擎试跑
          </Button>,
        ]}
      >
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <Typography.Text type="secondary">
            支持直接输入含嵌套对象/数组的真实 ES、MongoDB 或 Kafka JSON，实时验证路径提取、清洗管道串联与行过滤结果。
          </Typography.Text>
          <Row gutter={12}>
            <Col span={12}>
              <Typography.Text strong>输入样本数据 (JSON)</Typography.Text>
              <Input.TextArea
                rows={10}
                style={{ fontFamily: "monospace", fontSize: 12, marginTop: 6 }}
                value={previewSampleText}
                onChange={(e) => setPreviewSampleText(e.target.value)}
              />
            </Col>
            <Col span={12}>
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                <Typography.Text strong>引擎实际输出</Typography.Text>
                {previewResult && (
                  <Tag color={previewResult.matched_filter ? "green" : "red"}>
                    {previewResult.matched_filter ? "WHERE 命中 · 写入目标" : "WHERE 未命中 · 已过滤"}
                  </Tag>
                )}
              </div>
              <pre
                style={{
                  background: "#141414",
                  color: "#d9f7be",
                  padding: 10,
                  borderRadius: 6,
                  minHeight: 222,
                  maxHeight: 260,
                  overflow: "auto",
                  fontSize: 12,
                  marginTop: 6,
                }}
              >
                {previewResult
                  ? JSON.stringify(previewResult.output_row, null, 2)
                  : "点击右下角「执行引擎试跑」查看真实转换输出"}
              </pre>
            </Col>
          </Row>
          <Divider style={{ margin: "4px 0" }} />
          <Input
            addonBefore="可选行过滤 WHERE"
            placeholder="例如：status = 1 AND amount >= 100"
            value={previewWhere}
            onChange={(e) => setPreviewWhere(e.target.value)}
          />
        </Space>
      </Modal>
    </Space>
  );
};
