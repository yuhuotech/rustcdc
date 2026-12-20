import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { App as AntdApp, Button, Input, Select } from "antd";
import {
  CloseOutlined,
  DatabaseOutlined,
  DeleteOutlined,
  DownOutlined,
  LoadingOutlined,
  PlusOutlined,
  ReloadOutlined,
  RightOutlined,
  SearchOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";

export interface TableRefItem {
  data_source_id?: number | null;
  database: string;
  table: string;
}

export interface EngineCapabilityLite {
  engine: string;
  label: string;
  supports_catalog_discovery?: boolean;
  supports_dynamic_tables?: boolean;
  supports_reconcile?: boolean;
  namespace_label?: string;
  resource_label?: string;
}

const DEFAULT_ENGINE_LABELS: Record<
  string,
  { label: string; ns: string; res: string; catalog: boolean }
> = {
  mysql: { label: "MySQL", ns: "数据库", res: "数据表", catalog: true },
  doris: { label: "Doris / StarRocks", ns: "数据库", res: "数据表", catalog: true },
  postgres: { label: "PostgreSQL", ns: "Schema", res: "数据表", catalog: true },
  clickhouse: { label: "ClickHouse", ns: "数据库", res: "数据表", catalog: true },
  elasticsearch: { label: "Elasticsearch", ns: "命名空间", res: "索引 (Index)", catalog: true },
  kafka: { label: "Kafka", ns: "命名空间", res: "Topic", catalog: false },
  mongodb: { label: "MongoDB", ns: "数据库", res: "集合 (Collection)", catalog: true },
  oracle: { label: "Oracle", ns: "Schema", res: "数据表", catalog: true },
  sqlserver: { label: "SQL Server", ns: "Schema", res: "数据表", catalog: true },
  rustsql: { label: "RustSQL", ns: "数据库", res: "数据表", catalog: true },
  redis: { label: "Redis", ns: "DB 槽位", res: "Key 前缀", catalog: false },
  stream: { label: "Stream 压测/黑洞", ns: "命名空间", res: "虚拟流", catalog: true },
  file: { label: "File / FTP / SFTP", ns: "子目录", res: "文件路径", catalog: true },
};

const TriStateCheckbox: React.FC<{
  checked: boolean;
  indeterminate: boolean;
  disabled?: boolean;
  ariaLabel: string;
  title?: string;
  onChange: () => void;
}> = ({ checked, indeterminate, disabled, ariaLabel, title, onChange }) => {
  const ref = useRef<HTMLInputElement | null>(null);
  useEffect(() => {
    if (ref.current) {
      ref.current.indeterminate = indeterminate;
    }
  }, [indeterminate]);
  return (
    <input
      ref={ref}
      type="checkbox"
      checked={checked}
      disabled={disabled}
      aria-label={ariaLabel}
      title={title}
      onChange={onChange}
      className="ddp-picker-checkbox"
    />
  );
};

export interface SourceTablePickerProps {
  projectId: number | null;
  sourceDsId: number;
  sourceEngine: string;
  sourceDsDatabase?: string;
  engineMeta?: EngineCapabilityLite | null;
  selectedTables: TableRefItem[];
  setSelectedTables: React.Dispatch<React.SetStateAction<TableRefItem[]>>;
  disabledTables?: TableRefItem[];
  disabledBadgeLabel?: string;
  rightPaneTitle?: string;
  showRefreshButton?: boolean;
  reloadSignal?: number;
  onLoadingChange?: (loading: boolean) => void;
}

export const SourceTablePicker: React.FC<SourceTablePickerProps> = ({
  projectId,
  sourceDsId,
  sourceEngine,
  sourceDsDatabase = "",
  engineMeta,
  selectedTables,
  setSelectedTables,
  disabledTables,
  disabledBadgeLabel = "已在同步",
  rightPaneTitle = "已选同步对象",
  showRefreshButton = true,
  reloadSignal = 0,
  onLoadingChange,
}) => {
  const { message } = AntdApp.useApp();

  const fallbackMeta = DEFAULT_ENGINE_LABELS[sourceEngine?.toLowerCase()] || {
    label: sourceEngine || "数据源",
    ns: "数据库",
    res: "数据表",
    catalog: true,
  };
  const supportsCatalogDiscovery =
    engineMeta?.supports_catalog_discovery ?? fallbackMeta.catalog;
  const namespaceLabel = engineMeta?.namespace_label || fallbackMeta.ns;
  const resourceLabel = engineMeta?.resource_label || fallbackMeta.res;
  const engineLabel = engineMeta?.label || fallbackMeta.label;

  const [srcDbs, setSrcDbs] = useState<string[]>([]);
  const [loadingDbs, setLoadingDbs] = useState(false);
  const [catalogError, setCatalogError] = useState<string | null>(null);
  const [srcTablesByDb, setSrcTablesByDb] = useState<Record<string, string[]>>({});
  const [loadingTablesByDb, setLoadingTablesByDb] = useState<Record<string, boolean>>({});
  const [pickerDb, setPickerDb] = useState<string>("");
  const [pickerTableSearch, setPickerTableSearch] = useState("");
  const [expandedPickerDbs, setExpandedPickerDbs] = useState<Record<string, boolean>>({});
  const [selectedTableSearch, setSelectedTableSearch] = useState("");
  const [collapsedSelectedDbs, setCollapsedSelectedDbs] = useState<Record<string, boolean>>({});
  const [manualTableDb, setManualTableDb] = useState("");
  const [manualTableName, setManualTableName] = useState("");

  const tablesCacheRef = useRef<Record<string, string[]>>({});
  tablesCacheRef.current = srcTablesByDb;
  const loadSeqRef = useRef(0);
  const preferredTablesRef = useRef<TableRefItem[]>([]);
  preferredTablesRef.current =
    selectedTables.length > 0 ? selectedTables : disabledTables || [];

  useEffect(() => {
    onLoadingChange?.(loadingDbs);
  }, [loadingDbs, onLoadingChange]);

  const disabledTableKeySet = useMemo(
    () =>
      new Set(
        (disabledTables || []).map(
          (s) => `${s.database.toLowerCase()}\u0000${s.table.toLowerCase()}`,
        ),
      ),
    [disabledTables],
  );

  const isTableDisabled = useCallback(
    (database: string, table: string) =>
      disabledTableKeySet.has(`${database.toLowerCase()}\u0000${table.toLowerCase()}`),
    [disabledTableKeySet],
  );

  const selectedTableKeySet = useMemo(
    () => new Set(selectedTables.map((s) => `${s.database}\u0000${s.table}`)),
    [selectedTables],
  );

  const selectedTablesByDb = useMemo(() => {
    const map = new Map<string, string[]>();
    for (const s of selectedTables) {
      const list = map.get(s.database);
      if (list) list.push(s.table);
      else map.set(s.database, [s.table]);
    }
    return Array.from(map.entries())
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([database, tables]) => ({
        database,
        tables: [...tables].sort((a, b) => a.localeCompare(b)),
      }));
  }, [selectedTables]);

  const selectedCountByDb = useMemo(() => {
    const counts = new Map<string, number>();
    for (const group of selectedTablesByDb) {
      counts.set(group.database, group.tables.length);
    }
    return counts;
  }, [selectedTablesByDb]);

  const filteredSelectedGroups = useMemo(() => {
    const kw = selectedTableSearch.trim().toLowerCase();
    if (!kw) return selectedTablesByDb;
    return selectedTablesByDb
      .map((group) => {
        if (group.database.toLowerCase().includes(kw)) return group;
        const matched = group.tables.filter((t) => t.toLowerCase().includes(kw));
        return matched.length > 0 ? { database: group.database, tables: matched } : null;
      })
      .filter((g): g is { database: string; tables: string[] } => g !== null);
  }, [selectedTablesByDb, selectedTableSearch]);

  const loadTablesForDb = useCallback(
    async (db: string, force = false): Promise<string[] | null> => {
      if (!projectId || !sourceDsId || !db) return null;
      if (!force && tablesCacheRef.current[db] !== undefined) {
        return tablesCacheRef.current[db];
      }
      const seq = loadSeqRef.current;
      setLoadingTablesByDb((prev) => ({ ...prev, [db]: true }));
      try {
        const res = await api.get(
          `/api/v1/projects/${projectId}/data-sources/${sourceDsId}/resources?namespace=${encodeURIComponent(db)}`,
        );
        if (seq !== loadSeqRef.current) return null;
        const list: string[] = (res.items || res.tables || [])
          .map((item: any) =>
            typeof item === "string" ? item : String(item?.table || item?.name || ""),
          )
          .filter(Boolean);
        setSrcTablesByDb((prev) => ({ ...prev, [db]: list }));
        return list;
      } catch (e: any) {
        if (seq === loadSeqRef.current) {
          message.error(e?.message || `拉取库 ${db} 的表列表失败`);
        }
        return null;
      } finally {
        if (seq === loadSeqRef.current) {
          setLoadingTablesByDb((prev) => {
            const next = { ...prev };
            delete next[db];
            return next;
          });
        }
      }
    },
    [projectId, sourceDsId, message],
  );

  const loadDatabases = useCallback(async () => {
    if (!projectId || !sourceDsId || !supportsCatalogDiscovery) {
      setSrcDbs([]);
      setCatalogError(null);
      return;
    }
    const seq = ++loadSeqRef.current;
    setLoadingDbs(true);
    setCatalogError(null);
    setSrcTablesByDb({});
    setLoadingTablesByDb({});
    setExpandedPickerDbs({});
    try {
      const res = await api.get(
        `/api/v1/projects/${projectId}/data-sources/${sourceDsId}/namespaces`,
      );
      if (seq !== loadSeqRef.current) return;
      const dbs: string[] = res.items || res.databases || [];
      setSrcDbs(dbs);
      const firstPrefDb = preferredTablesRef.current.find((t) =>
        dbs.includes(t.database),
      )?.database;
      const defaultExpandDb =
        firstPrefDb ||
        (sourceDsDatabase && dbs.includes(sourceDsDatabase) ? sourceDsDatabase : "") ||
        (dbs.length === 1 ? dbs[0] : "");
      if (defaultExpandDb) {
        setExpandedPickerDbs({ [defaultExpandDb]: true });
        void loadTablesForDb(defaultExpandDb, true);
      }
    } catch (e: any) {
      if (seq === loadSeqRef.current) {
        setCatalogError(e?.message || "拉取源库列表失败");
        setSrcDbs([]);
      }
    } finally {
      if (seq === loadSeqRef.current) {
        setLoadingDbs(false);
      }
    }
  }, [projectId, sourceDsId, sourceDsDatabase, supportsCatalogDiscovery, loadTablesForDb]);

  useEffect(() => {
    setPickerDb("");
    setPickerTableSearch("");
    setSelectedTableSearch("");
    setCollapsedSelectedDbs({});
    const fallbackDb = preferredTablesRef.current[0]?.database || sourceDsDatabase || "";
    setManualTableDb(fallbackDb);
    setManualTableName("");
    void loadDatabases();
  }, [sourceDsId, sourceDsDatabase, reloadSignal, loadDatabases]);

  const toggleSingleSelectedTable = (database: string, table: string) => {
    if (isTableDisabled(database, table)) return;
    const key = `${database}\u0000${table}`;
    if (selectedTableKeySet.has(key)) {
      setSelectedTables((prev) =>
        prev.filter((s) => !(s.database === database && s.table === table)),
      );
    } else {
      setSelectedTables((prev) => [...prev, { database, table }]);
    }
  };

  const toggleExpandPickerDb = (db: string) => {
    const nextExpanded = !expandedPickerDbs[db];
    setExpandedPickerDbs((prev) => ({ ...prev, [db]: nextExpanded }));
    if (nextExpanded && srcTablesByDb[db] === undefined && !loadingTablesByDb[db]) {
      void loadTablesForDb(db);
    }
  };

  const toggleDatabaseTables = async (db: string) => {
    const kw = pickerTableSearch.trim().toLowerCase();
    let tables = srcTablesByDb[db];
    if (tables === undefined) {
      setExpandedPickerDbs((prev) => ({ ...prev, [db]: true }));
      const loaded = await loadTablesForDb(db);
      if (!loaded) return;
      tables = loaded;
    }
    const targetTables = (
      kw ? tables.filter((tb) => tb.toLowerCase().includes(kw)) : tables
    ).filter((tb) => !isTableDisabled(db, tb));
    if (targetTables.length === 0) return;

    const allSelected = targetTables.every((tb) =>
      selectedTableKeySet.has(`${db}\u0000${tb}`),
    );
    const targetNameSet = new Set(targetTables);
    if (allSelected) {
      setSelectedTables((prev) =>
        prev.filter((s) => !(s.database === db && targetNameSet.has(s.table))),
      );
    } else {
      setSelectedTables((prev) => {
        const next = [...prev];
        const existing = new Set(prev.filter((s) => s.database === db).map((s) => s.table));
        for (const tb of targetTables) {
          if (!existing.has(tb)) {
            next.push({ database: db, table: tb });
            existing.add(tb);
          }
        }
        return next;
      });
    }
  };

  const handleAddManualTables = () => {
    const fallbackDb =
      sourceEngine === "kafka" || sourceEngine === "elasticsearch"
        ? "_default"
        : sourceEngine === "postgres"
        ? "public"
        : sourceDsDatabase;
    const dbVal = manualTableDb.trim() || pickerDb.trim() || fallbackDb;
    const rawNames = manualTableName
      .split(/[\n,，]/)
      .map((s) => s.trim())
      .filter(Boolean);
    if (!dbVal) {
      message.error(`请填写${namespaceLabel}`);
      return;
    }
    if (rawNames.length === 0) {
      message.error(`请填写至少一个${resourceLabel}`);
      return;
    }
    let added = 0;
    let skippedDisabled = 0;
    const next = [...selectedTables];
    for (const tbl of rawNames) {
      if (isTableDisabled(dbVal, tbl)) {
        skippedDisabled += 1;
        continue;
      }
      if (!next.some((s) => s.database === dbVal && s.table === tbl)) {
        next.push({ database: dbVal, table: tbl });
        added += 1;
      }
    }
    if (added > 0) {
      setSelectedTables(next);
    }
    setManualTableName("");
    if (added > 0) {
      message.success(
        skippedDisabled > 0
          ? `已添加 ${added} 个对象（跳过 ${skippedDisabled} 个${disabledBadgeLabel}对象）`
          : `已添加 ${added} 个同步对象`,
      );
    } else if (skippedDisabled > 0) {
      message.info(`所填对象${disabledBadgeLabel}，无需重复添加`);
    } else {
      message.info("所填对象已在已选列表中");
    }
  };

  const kw = pickerTableSearch.trim().toLowerCase();
  const candidateDbs = pickerDb ? [pickerDb] : srcDbs;
  const visibleDbs = candidateDbs.filter((db) => {
    if (!kw || pickerDb) return true;
    const loaded = srcTablesByDb[db];
    if (loaded === undefined) return true;
    return loaded.some((tb) => tb.toLowerCase().includes(kw));
  });

  return (
    <div className="ddp-picker-shell">
      <div className="ddp-picker-grid">
        {/* Left Pane: DB / Table Tree Picker */}
        <div className="ddp-picker-pane">
          <div className="ddp-picker-pane-head">
            <div className="ddp-picker-pane-title-row">
              <span className="ddp-picker-pane-title">
                可选源{namespaceLabel} / {resourceLabel}
              </span>
              <span className="ddp-picker-head-actions">
                {supportsCatalogDiscovery && sourceDsId > 0 && (
                  <span className="ddp-ops-item-meta">
                    共 {srcDbs.length} 个{namespaceLabel}
                  </span>
                )}
                {showRefreshButton && supportsCatalogDiscovery && sourceDsId > 0 && (
                  <button
                    type="button"
                    className="ddp-picker-refresh-btn"
                    disabled={loadingDbs}
                    onClick={() => void loadDatabases()}
                    title="刷新源库列表"
                  >
                    <ReloadOutlined spin={loadingDbs} />
                    <span>刷新</span>
                  </button>
                )}
              </span>
            </div>
            {supportsCatalogDiscovery && (
              <div className="ddp-picker-filter-row">
                <Select
                  size="small"
                  showSearch
                  allowClear
                  className="ddp-picker-db-select"
                  placeholder={`全部源${namespaceLabel}`}
                  value={pickerDb || undefined}
                  onChange={(val) => {
                    const next = val || "";
                    setPickerDb(next);
                    if (next) {
                      if (!manualTableDb) setManualTableDb(next);
                      setExpandedPickerDbs((prev) => ({ ...prev, [next]: true }));
                      void loadTablesForDb(next);
                    }
                  }}
                  options={srcDbs.map((d) => ({ value: d, label: d }))}
                />
                <Input
                  size="small"
                  allowClear
                  prefix={<SearchOutlined style={{ color: "var(--rcdc-text-muted)" }} />}
                  value={pickerTableSearch}
                  onChange={(e) => setPickerTableSearch(e.target.value)}
                  placeholder={`按${resourceLabel}名搜索...`}
                  style={{ flex: 1, minWidth: 0 }}
                />
              </div>
            )}
          </div>

          {supportsCatalogDiscovery ? (
            <div className="ddp-picker-scroll">
              {!sourceDsId ? (
                <div className="ddp-picker-empty">请先选择上方数据来源</div>
              ) : loadingDbs ? (
                <div className="ddp-picker-empty">
                  <LoadingOutlined style={{ marginRight: 6 }} />
                  正在拉取源{namespaceLabel}列表...
                </div>
              ) : catalogError ? (
                <div className="ddp-picker-empty">
                  <div className="ddp-picker-warn-box">
                    在线发现源库表失败（{catalogError}）。可点击刷新重试，或直接在下方手工输入库表名添加。
                  </div>
                </div>
              ) : srcDbs.length === 0 ? (
                <div className="ddp-picker-empty">
                  暂无可选{namespaceLabel}，可点击刷新重试或在下方手工输入
                </div>
              ) : visibleDbs.length === 0 ? (
                <div className="ddp-picker-empty">
                  已加载的{namespaceLabel}中无匹配「{pickerTableSearch.trim()}」的{resourceLabel}
                </div>
              ) : (
                <>
                  {kw &&
                    !pickerDb &&
                    visibleDbs.every((db) => srcTablesByDb[db] === undefined) && (
                      <div className="ddp-picker-hint-bar">
                        点击展开对应{namespaceLabel}加载后将自动按「{pickerTableSearch.trim()}」过滤
                        {resourceLabel}
                      </div>
                    )}
                  {visibleDbs.map((db) => {
                    const loadedTables = srcTablesByDb[db];
                    const isLoaded = loadedTables !== undefined;
                    const isLoading = Boolean(loadingTablesByDb[db]);
                    const isExpanded = Boolean(expandedPickerDbs[db]);
                    const filteredTables = isLoaded
                      ? kw
                        ? loadedTables.filter((tb) => tb.toLowerCase().includes(kw))
                        : loadedTables
                      : [];
                    const selectableTables = isLoaded
                      ? filteredTables.filter((tb) => !isTableDisabled(db, tb))
                      : [];
                    const selectedInDb = selectedCountByDb.get(db) || 0;
                    const selectedInVisible = isLoaded
                      ? selectableTables.filter((tb) =>
                          selectedTableKeySet.has(`${db}\u0000${tb}`),
                        ).length
                      : 0;
                    const dbChecked =
                      isLoaded &&
                      selectableTables.length > 0 &&
                      selectedInVisible === selectableTables.length;
                    const dbIndeterminate = isLoaded
                      ? selectedInVisible > 0 && selectedInVisible < selectableTables.length
                      : selectedInDb > 0;

                    return (
                      <div key={db} className="ddp-picker-db-group">
                        <div className="ddp-picker-db-row">
                          <button
                            type="button"
                            className="ddp-picker-icon-btn"
                            onClick={() => toggleExpandPickerDb(db)}
                            aria-label={isExpanded ? `折叠 ${db}` : `展开 ${db}`}
                          >
                            {isLoading ? (
                              <LoadingOutlined />
                            ) : isExpanded ? (
                              <DownOutlined />
                            ) : (
                              <RightOutlined />
                            )}
                          </button>
                          <TriStateCheckbox
                            checked={dbChecked}
                            indeterminate={dbIndeterminate}
                            disabled={isLoading || (isLoaded && selectableTables.length === 0)}
                            ariaLabel={`全选 ${db}`}
                            title={
                              dbChecked
                                ? `取消全选 ${db} 下当前可见${resourceLabel}`
                                : `全选 ${db} 下当前可见${resourceLabel}`
                            }
                            onChange={() => void toggleDatabaseTables(db)}
                          />
                          <button
                            type="button"
                            className="ddp-picker-db-name-btn"
                            onClick={() => toggleExpandPickerDb(db)}
                          >
                            <DatabaseOutlined className="ddp-picker-db-icon" />
                            <span className="ddp-picker-db-name">{db}</span>
                          </button>
                          <span className="ddp-picker-db-stat">
                            {isLoaded ? (
                              kw ? (
                                <>
                                  匹配 {filteredTables.length}/{loadedTables.length}
                                  {selectedInDb > 0 ? ` · 已选 ${selectedInDb}` : ""}
                                </>
                              ) : selectedInDb > 0 ? (
                                `已选 ${selectedInDb}/${loadedTables.length}`
                              ) : (
                                `${loadedTables.length} 张`
                              )
                            ) : selectedInDb > 0 ? (
                              <span style={{ color: "var(--rcdc-accent)", fontWeight: 500 }}>
                                已选 {selectedInDb}
                              </span>
                            ) : (
                              "点击展开"
                            )}
                          </span>
                        </div>

                        {isExpanded && (
                          <div className="ddp-picker-children">
                            {isLoading ? (
                              <div className="ddp-picker-child-empty">
                                <LoadingOutlined style={{ marginRight: 5 }} />
                                正在加载{resourceLabel}列表...
                              </div>
                            ) : !isLoaded || loadedTables.length === 0 ? (
                              <div className="ddp-picker-child-empty">
                                该{namespaceLabel}下暂无{resourceLabel}
                              </div>
                            ) : filteredTables.length === 0 ? (
                              <div className="ddp-picker-child-empty">
                                无匹配「{pickerTableSearch.trim()}」的{resourceLabel}
                              </div>
                            ) : (
                              <div className="ddp-picker-child-list">
                                {filteredTables.map((tb) => {
                                  const disabled = isTableDisabled(db, tb);
                                  const checked =
                                    disabled || selectedTableKeySet.has(`${db}\u0000${tb}`);
                                  return (
                                    <label
                                      key={tb}
                                      className={`ddp-picker-table-item ${
                                        disabled
                                          ? "is-disabled"
                                          : checked
                                          ? "is-checked"
                                          : ""
                                      }`}
                                    >
                                      <span className="ddp-picker-table-left">
                                        <input
                                          type="checkbox"
                                          checked={checked}
                                          disabled={disabled}
                                          onChange={() => toggleSingleSelectedTable(db, tb)}
                                          className="ddp-picker-checkbox"
                                        />
                                        <span className="ddp-picker-table-name">{tb}</span>
                                      </span>
                                      {disabled && (
                                        <span className="ddp-picker-synced-tag">
                                          {disabledBadgeLabel}
                                        </span>
                                      )}
                                    </label>
                                  );
                                })}
                              </div>
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                </>
              )}
            </div>
          ) : (
            <div className="ddp-picker-empty">
              <div className="ddp-picker-warn-box">
                当前源引擎（{engineLabel}）暂不支持在线自动表发现，请在下方手工添加
                {namespaceLabel}与{resourceLabel}（支持逗号分隔批量添加）。
              </div>
            </div>
          )}
        </div>

        {/* Right Pane: Selected Objects Grouped by DB */}
        <div className="ddp-picker-pane">
          <div className="ddp-picker-pane-head">
            <div className="ddp-picker-pane-title-row">
              <span className="ddp-picker-pane-title">
                {rightPaneTitle}
                <span className="ddp-ops-item-meta" style={{ marginLeft: 6, fontWeight: 400 }}>
                  ({selectedTables.length} 张 · {selectedTablesByDb.length} 库)
                </span>
              </span>
              {selectedTables.length > 0 && (
                <button
                  type="button"
                  className="ddp-ops-link ddp-ops-text-red"
                  onClick={() => setSelectedTables([])}
                >
                  清空已选
                </button>
              )}
            </div>
            <Input
              size="small"
              allowClear
              prefix={<SearchOutlined style={{ color: "var(--rcdc-text-muted)" }} />}
              value={selectedTableSearch}
              onChange={(e) => setSelectedTableSearch(e.target.value)}
              placeholder={`在已选中搜索${namespaceLabel}或${resourceLabel}...`}
            />
          </div>

          <div className="ddp-picker-scroll">
            {selectedTables.length === 0 ? (
              <div className="ddp-picker-empty">
                尚未选择同步对象，请在左侧勾选或通过下方手工添加
              </div>
            ) : filteredSelectedGroups.length === 0 ? (
              <div className="ddp-picker-empty">
                已选对象中无匹配「{selectedTableSearch.trim()}」的结果
              </div>
            ) : (
              filteredSelectedGroups.map((group) => {
                const isCollapsed = Boolean(collapsedSelectedDbs[group.database]);
                const totalInDb = selectedCountByDb.get(group.database) || group.tables.length;
                return (
                  <div key={group.database} className="ddp-picker-db-group">
                    <div className="ddp-picker-selected-head">
                      <button
                        type="button"
                        className="ddp-picker-db-name-btn"
                        onClick={() =>
                          setCollapsedSelectedDbs((prev) => ({
                            ...prev,
                            [group.database]: !prev[group.database],
                          }))
                        }
                      >
                        {isCollapsed ? (
                          <RightOutlined style={{ fontSize: 10, color: "var(--rcdc-text-muted)" }} />
                        ) : (
                          <DownOutlined style={{ fontSize: 10, color: "var(--rcdc-text-muted)" }} />
                        )}
                        <DatabaseOutlined style={{ color: "var(--rcdc-accent)", fontSize: 12 }} />
                        <span className="ddp-picker-db-name">{group.database}</span>
                        <span className="ddp-picker-count-pill">
                          {group.tables.length === totalInDb
                            ? `${totalInDb} 张`
                            : `${group.tables.length}/${totalInDb} 张`}
                        </span>
                      </button>
                      <button
                        type="button"
                        className="ddp-picker-remove-db"
                        onClick={() =>
                          setSelectedTables((prev) =>
                            prev.filter((x) => x.database !== group.database),
                          )
                        }
                        title={`移除 ${group.database} 库下的全部已选对象`}
                      >
                        <DeleteOutlined style={{ fontSize: 11 }} />
                        移除整库
                      </button>
                    </div>
                    {!isCollapsed && (
                      <div className="ddp-picker-children">
                        <div className="ddp-picker-child-list">
                          {group.tables.map((tbl) => (
                            <div
                              key={`${group.database}\u0000${tbl}`}
                              className="ddp-picker-selected-item"
                            >
                              <span className="ddp-picker-table-name">{tbl}</span>
                              <button
                                type="button"
                                className="ddp-picker-remove-one"
                                onClick={() =>
                                  setSelectedTables((prev) =>
                                    prev.filter(
                                      (x) => !(x.database === group.database && x.table === tbl),
                                    ),
                                  )
                                }
                                title={`移除 ${group.database}.${tbl}`}
                              >
                                <CloseOutlined style={{ fontSize: 11 }} />
                              </button>
                            </div>
                          ))}
                        </div>
                      </div>
                    )}
                  </div>
                );
              })
            )}
          </div>
        </div>
      </div>

      {/* Bottom Manual Input Row */}
      <div className="ddp-picker-manual-row">
        <Input
          size="small"
          className="ddp-picker-manual-db"
          value={manualTableDb}
          onChange={(e) => setManualTableDb(e.target.value)}
          placeholder={
            sourceEngine === "kafka" || sourceEngine === "elasticsearch"
              ? `${namespaceLabel}（默认 _default）`
              : sourceEngine === "postgres"
              ? `${namespaceLabel}（默认 public）`
              : `手工输入${namespaceLabel}`
          }
        />
        <Input
          size="small"
          style={{ flex: 1, minWidth: 160, fontFamily: "var(--rcdc-mono)" }}
          value={manualTableName}
          onChange={(e) => setManualTableName(e.target.value)}
          onPressEnter={(e) => {
            e.preventDefault();
            handleAddManualTables();
          }}
          placeholder={`手工输入${resourceLabel}（多个用逗号分隔）`}
        />
        <Button size="small" icon={<PlusOutlined />} onClick={handleAddManualTables}>
          添加对象
        </Button>
      </div>
    </div>
  );
};
