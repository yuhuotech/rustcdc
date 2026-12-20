import { useMemo, useState } from "react";
import {
  Button,
  Checkbox,
  Input,
  Modal,
  Segmented,
  Select,
  Space,
  Tag,
  Tooltip,
} from "antd";
import {
  CheckOutlined,
  CodeOutlined,
  DeleteOutlined,
  PlusOutlined,
  QuestionCircleOutlined,
  SearchOutlined,
  UnorderedListOutlined,
} from "@ant-design/icons";

export interface ParamOptionDoc {
  value: string;
  label: string;
}

export interface ParamExtraPairDoc {
  key: string;
  value: string;
}

export interface AdvancedParamDocItem {
  key: string;
  scope: string;
  default_value: string;
  description: string;
  label?: string;
  category?: string;
  value_type?: string;
  options?: ParamOptionDoc[];
  purpose?: string;
  when_to_use?: string;
  impact?: string;
  recommended?: string;
  wedata_aliases?: string[];
  extra_pairs?: ParamExtraPairDoc[];
}

export interface AdvParamRow {
  scope: "source" | "target" | "runtime";
  key: string;
  value: string;
}

const CATEGORY_COLOR: Record<string, string> = {
  内存与稳定: "green",
  性能与吞吐: "blue",
  连接与重试: "purple",
  数据格式兼容: "gold",
  写入与原子切换: "cyan",
  专属引擎: "default",
};

function normalizeScope(raw: string): "source" | "target" | "runtime" {
  if (raw === "source") return "source";
  if (raw === "runtime") return "runtime";
  return "target";
}

function inferScopeByKey(
  key: string,
  lookup: Map<string, { item: AdvancedParamDocItem; isAlias: boolean }>,
  defaultScope: "source" | "target" | "runtime",
): "source" | "target" | "runtime" {
  const lower = key.trim().toLowerCase();
  const norm = lower.replace(/-/g, "_");
  const hit = lookup.get(lower) || lookup.get(norm) || lookup.get(lower.replace(/_/g, "-"));
  if (hit) return normalizeScope(hit.item.scope);
  if (
    norm.startsWith("scan.") ||
    norm.startsWith("debezium.") ||
    norm.startsWith("split_key.") ||
    norm.startsWith("connect.") ||
    norm.startsWith("binlog.") ||
    norm.startsWith("kafka.") ||
    norm.startsWith("json.") ||
    norm.startsWith("rustsql.cdc") ||
    norm.startsWith("rustsql.poll") ||
    norm.startsWith("rustsql.read") ||
    norm.startsWith("rustsql.scan") ||
    norm.startsWith("rustsql.fetch") ||
    norm.startsWith("rustsql.snapshot") ||
    norm.startsWith("rustsql.watermark") ||
    norm.startsWith("rustsql.tie_breaker") ||
    norm.startsWith("rustsql.consistency") ||
    norm === "heartbeat.interval.ms" ||
    norm === "server_id" ||
    norm === "use.default.chunk_strategy"
  ) {
    return "source";
  }
  if (norm.startsWith("table.exec.") || norm.startsWith("rate_limit.") || norm.startsWith("execution.")) {
    return "runtime";
  }
  return defaultScope;
}

export function AdvancedParamEditor({
  rows,
  onChange,
  catalog,
  allowedScopes,
  defaultScope = "target",
}: {
  rows: AdvParamRow[];
  onChange: (next: AdvParamRow[]) => void;
  catalog: AdvancedParamDocItem[];
  /** Optional filter on catalog scopes (e.g. ["source", "target", "runtime"]) */
  allowedScopes?: string[];
  defaultScope?: "source" | "target" | "runtime";
}) {
  const [mode, setMode] = useState<"form" | "text">("form");
  const [pickerOpen, setPickerOpen] = useState(false);
  const [search, setSearch] = useState("");
  const [selectedCategory, setSelectedCategory] = useState<string>("全部");
  const [focusedKey, setFocusedKey] = useState<string | null>(null);
  const [includeExtrasMap, setIncludeExtrasMap] = useState<Record<string, boolean>>({});
  const [openHelpIdx, setOpenHelpIdx] = useState<number | null>(null);
  const [addingCustom, setAddingCustom] = useState(false);
  const [customScope, setCustomScope] = useState<"source" | "target" | "runtime">(defaultScope);
  const [customKey, setCustomKey] = useState("");
  const [customVal, setCustomVal] = useState("");
  const [textDraft, setTextDraft] = useState("");

  const scopedCatalog = useMemo(() => {
    if (!allowedScopes || allowedScopes.length === 0) return catalog;
    const set = new Set(allowedScopes);
    return catalog.filter((c) => set.has(c.scope));
  }, [catalog, allowedScopes]);

  const docByKeyOrAlias = useMemo(() => {
    const map = new Map<string, { item: AdvancedParamDocItem; isAlias: boolean }>();
    for (const item of catalog) {
      map.set(item.key.toLowerCase(), { item, isAlias: false });
      for (const alias of item.wedata_aliases || []) {
        if (!map.has(alias.toLowerCase())) {
          map.set(alias.toLowerCase(), { item, isAlias: true });
        }
      }
    }
    return map;
  }, [catalog]);

  const configuredKeySet = useMemo(() => {
    const set = new Set<string>();
    for (const r of rows) {
      const k = r.key.trim().toLowerCase();
      if (!k) continue;
      set.add(k);
      const hit = docByKeyOrAlias.get(k);
      if (hit) set.add(hit.item.key.toLowerCase());
    }
    return set;
  }, [rows, docByKeyOrAlias]);

  const categories = useMemo(() => {
    const seen = new Set<string>();
    for (const c of scopedCatalog) {
      if (c.category) seen.add(c.category);
    }
    return ["全部", ...Array.from(seen)];
  }, [scopedCatalog]);

  const filteredCatalog = useMemo(() => {
    const kw = search.trim().toLowerCase();
    return scopedCatalog.filter((p) => {
      if (selectedCategory !== "全部" && p.category !== selectedCategory) return false;
      if (!kw) return true;
      const hay = [
        p.key,
        p.label || "",
        p.description || "",
        p.purpose || "",
        p.when_to_use || "",
        p.impact || "",
        ...(p.wedata_aliases || []),
      ]
        .join(" ")
        .toLowerCase();
      return hay.includes(kw);
    });
  }, [scopedCatalog, selectedCategory, search]);

  const focusedItem = useMemo(() => {
    if (filteredCatalog.length === 0) return null;
    if (focusedKey) {
      const hit = filteredCatalog.find((c) => c.key === focusedKey);
      if (hit) return hit;
    }
    return filteredCatalog[0];
  }, [filteredCatalog, focusedKey]);

  const syncTextDraftIfNeeded = (nextRows: AdvParamRow[]) => {
    if (mode === "text") {
      setTextDraft(
        nextRows
          .filter((r) => r.key.trim())
          .map((r) => `${r.key.trim()}=${r.value}`)
          .join("\n"),
      );
    }
  };

  const upsertRows = (
    pairs: Array<{ scope: "source" | "target" | "runtime"; key: string; value: string; onlyIfMissing?: boolean }>,
  ) => {
    const next = [...rows];
    for (const p of pairs) {
      const low = p.key.toLowerCase();
      const idx = next.findIndex((r) => r.key.trim().toLowerCase() === low);
      if (idx >= 0) {
        if (!p.onlyIfMissing) next[idx] = { ...next[idx], value: p.value };
      } else {
        next.push({ scope: p.scope, key: p.key, value: p.value });
      }
    }
    onChange(next);
    syncTextDraftIfNeeded(next);
  };

  const handleAddDoc = (doc: AdvancedParamDocItem) => {
    const baseScope = normalizeScope(doc.scope);
    const pairs: Array<{
      scope: "source" | "target" | "runtime";
      key: string;
      value: string;
      onlyIfMissing?: boolean;
    }> = [{ scope: baseScope, key: doc.key, value: doc.default_value || "" }];
    if (includeExtrasMap[doc.key] !== false && doc.extra_pairs?.length) {
      for (const ex of doc.extra_pairs) {
        pairs.push({
          scope: inferScopeByKey(ex.key, docByKeyOrAlias, baseScope),
          key: ex.key,
          value: ex.value,
          onlyIfMissing: true,
        });
      }
    }
    upsertRows(pairs);
  };

  const handleRemoveDoc = (doc: AdvancedParamDocItem) => {
    const rm = new Set([doc.key.toLowerCase(), ...(doc.wedata_aliases || []).map((a) => a.toLowerCase())]);
    const next = rows.filter((r) => !rm.has(r.key.trim().toLowerCase()));
    onChange(next);
    syncTextDraftIfNeeded(next);
  };

  const switchMode = (nextMode: "form" | "text") => {
    if (nextMode === "text") {
      setTextDraft(rows.filter((r) => r.key.trim()).map((r) => `${r.key.trim()}=${r.value}`).join("\n"));
      setMode("text");
    } else {
      const parsed: AdvParamRow[] = [];
      for (const line of textDraft.split(/\r?\n/)) {
        const t = line.trim();
        if (!t || t.startsWith("#")) continue;
        const eq = t.indexOf("=");
        if (eq <= 0) continue;
        const k = t.slice(0, eq).trim();
        const v = t.slice(eq + 1).trim();
        if (!k) continue;
        const existing = rows.find((r) => r.key.trim().toLowerCase() === k.toLowerCase());
        parsed.push({
          scope: existing ? existing.scope : inferScopeByKey(k, docByKeyOrAlias, defaultScope),
          key: k,
          value: v,
        });
      }
      onChange(parsed);
      setMode("form");
    }
  };

  const handleTextChange = (txt: string) => {
    setTextDraft(txt);
    const parsed: AdvParamRow[] = [];
    for (const line of txt.split(/\r?\n/)) {
      const t = line.trim();
      if (!t || t.startsWith("#")) continue;
      const eq = t.indexOf("=");
      if (eq <= 0) continue;
      const k = t.slice(0, eq).trim();
      const v = t.slice(eq + 1).trim();
      if (!k) continue;
      const existing = rows.find((r) => r.key.trim().toLowerCase() === k.toLowerCase());
      parsed.push({
        scope: existing ? existing.scope : inferScopeByKey(k, docByKeyOrAlias, defaultScope),
        key: k,
        value: v,
      });
    }
    onChange(parsed);
  };

  const handleConfirmCustom = () => {
    const k = customKey.trim();
    if (!k) return;
    upsertRows([{ scope: customScope, key: k, value: customVal.trim() }]);
    setCustomKey("");
    setCustomVal("");
    setAddingCustom(false);
  };

  const validCount = rows.filter((r) => r.key.trim()).length;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
      {/* 顶部单行极简操作栏 */}
      <div
        style={{
          display: "flex",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
          gap: 8,
        }}
      >
        <Space wrap size={6}>
          {scopedCatalog.length > 0 && (
            <Button
              size="small"
              icon={<PlusOutlined />}
              onClick={() => {
                setSearch("");
                setSelectedCategory("全部");
                setFocusedKey(scopedCatalog[0]?.key || null);
                setPickerOpen(true);
              }}
            >
              添加高级参数
            </Button>
          )}
          {mode === "form" && !addingCustom && (
            <Button
              size="small"
              type="text"
              style={{ color: "var(--rcdc-text-muted)" }}
              onClick={() => {
                setCustomScope(defaultScope);
                setAddingCustom(true);
              }}
            >
              + 自定义项
            </Button>
          )}
          <span style={{ fontSize: 12, color: "var(--rcdc-text-muted)", marginLeft: 4 }}>
            {validCount === 0 ? "未配置，全部使用引擎默认值" : `已配 ${validCount} 项`}
          </span>
        </Space>

        <Segmented
          size="small"
          value={mode}
          onChange={(v) => switchMode(v as "form" | "text")}
          options={[
            { value: "form", label: "表单", icon: <UnorderedListOutlined /> },
            { value: "text", label: "文本", icon: <CodeOutlined /> },
          ]}
        />
      </div>

      {/* 表单模式：有参数或添加自定义行时才渲染 */}
      {mode === "form" && (rows.length > 0 || addingCustom) && (
        <div
          style={{
            border: "1px solid var(--rcdc-border-soft)",
            borderRadius: 8,
            background: "var(--rcdc-surface)",
            overflow: "hidden",
          }}
        >
          {rows.map((row, idx) => {
            const hit = docByKeyOrAlias.get(row.key.trim().toLowerCase());
            const options = hit?.item.options && hit.item.options.length > 0 ? hit.item.options : null;
            const matchedOpt = options?.find(
              (o) => o.value.toLowerCase() === row.value.trim().toLowerCase(),
            );
            const helpOpen = openHelpIdx === idx;
            const isStreamProp = row.key.trim().toLowerCase().startsWith("sink.properties.");

            return (
              <div
                key={`${row.key}-${idx}`}
                style={{
                  padding: "8px 12px",
                  borderBottom:
                    idx < rows.length - 1 || addingCustom ? "1px solid var(--rcdc-divider)" : "none",
                  display: "flex",
                  flexDirection: "column",
                  gap: 6,
                }}
              >
                <div
                  style={{
                    display: "grid",
                    gridTemplateColumns: "minmax(0, 1.3fr) minmax(0, 1fr) auto",
                    alignItems: "center",
                    gap: 10,
                  }}
                >
                  <div style={{ minWidth: 0 }}>
                    <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                      {hit ? (
                        <>
                          <span style={{ fontSize: 12, fontWeight: 500 }}>
                            {hit.item.label || hit.item.key}
                          </span>
                          <Tag style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}>{row.scope}</Tag>
                          {hit.isAlias && (
                            <Tag color="blue" style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}>
                              WeData别名
                            </Tag>
                          )}
                          <Tooltip title="查看作用、适用场景与影响">
                            <QuestionCircleOutlined
                              style={{
                                fontSize: 13,
                                cursor: "pointer",
                                color: helpOpen ? "#1677ff" : "var(--rcdc-text-muted)",
                              }}
                              onClick={() => setOpenHelpIdx(helpOpen ? null : idx)}
                            />
                          </Tooltip>
                        </>
                      ) : (
                        <>
                          <code style={{ fontSize: 12, fontWeight: 500 }}>{row.key}</code>
                          <Tag style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}>{row.scope}</Tag>
                          {isStreamProp ? (
                            <Tag color="blue" style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}>
                              StreamLoad
                            </Tag>
                          ) : (
                            <Tag color="orange" style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}>
                              自定义
                            </Tag>
                          )}
                        </>
                      )}
                    </div>
                    {hit && (
                      <div
                        style={{
                          fontSize: 11,
                          fontFamily: "monospace",
                          color: "var(--rcdc-text-muted)",
                          marginTop: 1,
                        }}
                      >
                        {row.key}
                      </div>
                    )}
                  </div>

                  <div>
                    {options ? (
                      <Select
                        size="small"
                        style={{ width: "100%" }}
                        value={matchedOpt ? matchedOpt.value : row.value}
                        onChange={(val) => {
                          const next = [...rows];
                          next[idx] = { ...next[idx], value: val };
                          onChange(next);
                        }}
                        options={[
                          ...(!matchedOpt
                            ? [{ value: row.value, label: `${row.value}（当前自定义值）` }]
                            : []),
                          ...options,
                        ]}
                      />
                    ) : (
                      <Input
                        size="small"
                        style={{ fontFamily: "monospace" }}
                        value={row.value}
                        placeholder={
                          hit?.item.recommended
                            ? `建议：${hit.item.recommended}`
                            : hit?.item.default_value || "请输入参数值"
                        }
                        onChange={(e) => {
                          const next = [...rows];
                          next[idx] = { ...next[idx], value: e.target.value };
                          onChange(next);
                        }}
                      />
                    )}
                  </div>

                  <Button
                    size="small"
                    type="text"
                    danger
                    icon={<DeleteOutlined />}
                    onClick={() => {
                      if (openHelpIdx === idx) setOpenHelpIdx(null);
                      onChange(rows.filter((_, i) => i !== idx));
                    }}
                  />
                </div>

                {hit && helpOpen && (
                  <div
                    style={{
                      background: "var(--rcdc-surface-subtle)",
                      border: "1px solid var(--rcdc-border-soft)",
                      borderRadius: 6,
                      padding: "8px 10px",
                      fontSize: 11,
                      lineHeight: 1.6,
                    }}
                  >
                    <div>
                      <strong>作用：</strong>
                      <span style={{ color: "var(--rcdc-text-secondary)" }}>
                        {hit.item.purpose || hit.item.description}
                      </span>
                    </div>
                    {hit.item.when_to_use && (
                      <div>
                        <strong>适用场景：</strong>
                        <span style={{ color: "var(--rcdc-text-secondary)" }}>
                          {hit.item.when_to_use}
                        </span>
                      </div>
                    )}
                    {hit.item.impact && (
                      <div style={{ color: "#d97706" }}>
                        <strong>影响与注意：</strong>
                        <span>{hit.item.impact}</span>
                      </div>
                    )}
                    {hit.item.recommended && (
                      <div style={{ color: "var(--rcdc-text-muted)", marginTop: 2 }}>
                        推荐取值：<code>{hit.item.recommended}</code>
                      </div>
                    )}
                  </div>
                )}
              </div>
            );
          })}

          {addingCustom && (
            <div style={{ padding: "8px 12px", background: "var(--rcdc-surface-subtle)" }}>
              <Space wrap size={6} style={{ width: "100%" }}>
                <Select
                  size="small"
                  style={{ width: 90 }}
                  value={customScope}
                  onChange={setCustomScope}
                  options={[
                    { value: "source", label: "source" },
                    { value: "target", label: "target" },
                    { value: "runtime", label: "runtime" },
                  ]}
                />
                <Input
                  size="small"
                  autoFocus
                  style={{ width: 230, fontFamily: "monospace" }}
                  placeholder="参数名，如 sink.properties.timeout"
                  value={customKey}
                  onChange={(e) => setCustomKey(e.target.value)}
                  onPressEnter={handleConfirmCustom}
                />
                <span>=</span>
                <Input
                  size="small"
                  style={{ width: 140, fontFamily: "monospace" }}
                  placeholder="参数值"
                  value={customVal}
                  onChange={(e) => setCustomVal(e.target.value)}
                  onPressEnter={handleConfirmCustom}
                />
                <Button size="small" type="primary" disabled={!customKey.trim()} onClick={handleConfirmCustom}>
                  确定
                </Button>
                <Button
                  size="small"
                  type="text"
                  onClick={() => {
                    setAddingCustom(false);
                    setCustomKey("");
                    setCustomVal("");
                  }}
                >
                  取消
                </Button>
              </Space>
            </div>
          )}
        </div>
      )}

      {/* 文本模式 */}
      {mode === "text" && (
        <div>
          <Input.TextArea
            rows={5}
            style={{ fontFamily: "monospace", fontSize: 12 }}
            value={textDraft}
            onChange={(e) => handleTextChange(e.target.value)}
            placeholder="每行一个 parameter=value（支持直接从 WeData 复制粘贴）"
          />
          <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 4 }}>
            每行一个 key=value，切回「表单」可自动识别中文含义与下拉控件
          </div>
        </div>
      )}

      {/* 按需打开的参数挑选弹窗（左列表 + 右详解） */}
      <Modal
        title="添加高级参数"
        open={pickerOpen}
        onCancel={() => setPickerOpen(false)}
        width={780}
        footer={
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
            <span style={{ fontSize: 12, color: "var(--rcdc-text-muted)" }}>
              当前已配置 <strong>{validCount}</strong> 项高级参数
            </span>
            <Button type="primary" size="small" onClick={() => setPickerOpen(false)}>
              完成
            </Button>
          </div>
        }
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <Input
            allowClear
            prefix={<SearchOutlined />}
            placeholder="搜中文含义、参数 key、适用场景或 WeData 旧参数..."
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />

          {categories.length > 2 && (
            <Space wrap size={4}>
              {categories.map((cat) => (
                <Tag.CheckableTag
                  key={cat}
                  checked={selectedCategory === cat}
                  onChange={() => setSelectedCategory(cat)}
                  style={{ border: "1px solid var(--rcdc-border-soft)", borderRadius: 12, padding: "0 10px" }}
                >
                  {cat}
                </Tag.CheckableTag>
              ))}
            </Space>
          )}

          <div
            style={{
              display: "grid",
              gridTemplateColumns: "1.08fr 1fr",
              height: 360,
              border: "1px solid var(--rcdc-border-soft)",
              borderRadius: 8,
              overflow: "hidden",
            }}
          >
            {/* 左侧紧凑列表 */}
            <div style={{ overflowY: "auto", borderRight: "1px solid var(--rcdc-divider)" }}>
              {filteredCatalog.length === 0 ? (
                <div style={{ padding: 24, textAlign: "center", fontSize: 12, color: "var(--rcdc-text-muted)" }}>
                  未匹配到参数，可关闭弹窗后点击「+ 自定义项」手填
                </div>
              ) : (
                filteredCatalog.map((item) => {
                  const isFocused = focusedItem?.key === item.key;
                  const isAdded = configuredKeySet.has(item.key.toLowerCase());
                  return (
                    <div
                      key={item.key}
                      onClick={() => setFocusedKey(item.key)}
                      style={{
                        padding: "8px 12px",
                        borderBottom: "1px solid var(--rcdc-divider)",
                        cursor: "pointer",
                        display: "flex",
                        justifyContent: "space-between",
                        alignItems: "center",
                        gap: 8,
                        background: isFocused ? "rgba(22, 119, 255, 0.08)" : "transparent",
                      }}
                    >
                      <div style={{ minWidth: 0 }}>
                        <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                          <span style={{ fontSize: 12, fontWeight: 500, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                            {item.label || item.key}
                          </span>
                          {item.category && (
                            <Tag
                              color={CATEGORY_COLOR[item.category] || "default"}
                              style={{ margin: 0, fontSize: 10, lineHeight: "16px" }}
                            >
                              {item.category}
                            </Tag>
                          )}
                        </div>
                        <div
                          style={{
                            fontSize: 11,
                            fontFamily: "monospace",
                            color: "var(--rcdc-text-muted)",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                        >
                          {item.key}
                        </div>
                      </div>

                      <Button
                        size="small"
                        type={isAdded ? "default" : "link"}
                        icon={isAdded ? <CheckOutlined style={{ color: "#16a34a" }} /> : <PlusOutlined />}
                        onClick={(e) => {
                          e.stopPropagation();
                          setFocusedKey(item.key);
                          if (isAdded) handleRemoveDoc(item);
                          else handleAddDoc(item);
                        }}
                      >
                        {isAdded ? "已加" : "添加"}
                      </Button>
                    </div>
                  );
                })
              )}
            </div>

            {/* 右侧完整详解 */}
            <div
              style={{
                overflowY: "auto",
                padding: 14,
                background: "var(--rcdc-surface-subtle)",
                display: "flex",
                flexDirection: "column",
                justifyContent: "space-between",
                gap: 12,
              }}
            >
              {focusedItem ? (
                <>
                  <div style={{ display: "flex", flexDirection: "column", gap: 10, fontSize: 12 }}>
                    <div>
                      <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                        <strong style={{ fontSize: 14 }}>{focusedItem.label || focusedItem.key}</strong>
                        {focusedItem.category && (
                          <Tag color={CATEGORY_COLOR[focusedItem.category] || "default"} style={{ margin: 0 }}>
                            {focusedItem.category}
                          </Tag>
                        )}
                      </div>
                      <div style={{ fontFamily: "monospace", fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 4 }}>
                        {focusedItem.key} · 默认填入：{focusedItem.default_value || "空"}
                      </div>
                      {focusedItem.wedata_aliases && focusedItem.wedata_aliases.length > 0 && (
                        <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 2 }}>
                          兼容 WeData 别名：<code>{focusedItem.wedata_aliases.join(" / ")}</code>
                        </div>
                      )}
                    </div>

                    <div>
                      <div style={{ fontWeight: 600, marginBottom: 2 }}>作用</div>
                      <div style={{ color: "var(--rcdc-text-secondary)", lineHeight: 1.55 }}>
                        {focusedItem.purpose || focusedItem.description}
                      </div>
                    </div>

                    {focusedItem.when_to_use && (
                      <div>
                        <div style={{ fontWeight: 600, marginBottom: 2 }}>什么时候用</div>
                        <div style={{ color: "var(--rcdc-text-secondary)", lineHeight: 1.55 }}>
                          {focusedItem.when_to_use}
                        </div>
                      </div>
                    )}

                    {focusedItem.impact && (
                      <div
                        style={{
                          border: "1px solid rgba(245, 158, 11, 0.35)",
                          background: "rgba(245, 158, 11, 0.08)",
                          borderRadius: 6,
                          padding: "8px 10px",
                          color: "#b45309",
                          lineHeight: 1.55,
                        }}
                      >
                        <div style={{ fontWeight: 600, marginBottom: 2 }}>影响与风险注意</div>
                        <div>{focusedItem.impact}</div>
                      </div>
                    )}

                    {focusedItem.recommended && (
                      <div>
                        <strong>推荐取值：</strong>
                        <span style={{ color: "var(--rcdc-text-secondary)" }}>{focusedItem.recommended}</span>
                      </div>
                    )}

                    {focusedItem.extra_pairs && focusedItem.extra_pairs.length > 0 && (
                      <Checkbox
                        checked={includeExtrasMap[focusedItem.key] !== false}
                        onChange={(e) =>
                          setIncludeExtrasMap((prev) => ({
                            ...prev,
                            [focusedItem.key]: e.target.checked,
                          }))
                        }
                        style={{ fontSize: 12 }}
                      >
                        同时添加配套参数：
                        <code>
                          {focusedItem.extra_pairs.map((p) => `${p.key}=${p.value}`).join(", ")}
                        </code>
                      </Checkbox>
                    )}
                  </div>

                  <div>
                    {configuredKeySet.has(focusedItem.key.toLowerCase()) ? (
                      <Button
                        block
                        danger
                        size="small"
                        onClick={() => handleRemoveDoc(focusedItem)}
                      >
                        已添加，点击移出
                      </Button>
                    ) : (
                      <Button
                        block
                        type="primary"
                        size="small"
                        icon={<PlusOutlined />}
                        onClick={() => handleAddDoc(focusedItem)}
                      >
                        添加到当前任务
                      </Button>
                    )}
                  </div>
                </>
              ) : (
                <div style={{ textAlign: "center", color: "var(--rcdc-text-muted)", marginTop: 80 }}>
                  请选择左侧参数查看详细说明
                </div>
              )}
            </div>
          </div>
        </div>
      </Modal>
    </div>
  );
}
