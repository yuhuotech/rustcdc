import { useEffect, useMemo, useState } from "react";
import {
  App,
  Button,
  Input,
  Segmented,
  Select,
  Space,
  Spin,
  Table,
  Tag,
  Tooltip,
} from "antd";
import {
  CheckOutlined,
  CodeOutlined,
  CopyOutlined,
  DownloadOutlined,
  SearchOutlined,
  TableOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { formatLocalDateTime } from "../utils/time";

interface CheckpointTableRow {
  rowKey: string;
  shardId: string | null;
  tableKey: string;
  sourceDb: string;
  sourceTable: string;
  targetDb: string;
  targetTable: string;
  stage: string;
  completedChunks: number;
  totalChunks: number;
  schemaVersion: number;
  columnsCount: number;
  positionLabel: string;
  lastEventTsMs: number | null;
  lastError: string | null;
  raw: Record<string, any>;
}

const PHASE_LABEL: Record<string, string> = {
  snapshot: "全量快照",
  incremental: "实时增量",
  reset: "已重置",
};

const STAGE_META: Record<string, { label: string; color: string }> = {
  pending: { label: "待同步", color: "default" },
  snapshotting: { label: "全量中", color: "geekblue" },
  catching_up: { label: "追平中", color: "orange" },
  streaming: { label: "增量中", color: "green" },
  failed: { label: "异常", color: "red" },
};

const JSON_PREVIEW_MAX_TABLES = 20;

function formatBinlogPos(pos: any): string {
  if (!pos || typeof pos !== "object") return "-";
  if (pos.file) return `${String(pos.file)}:${String(pos.pos ?? 0)}`;
  return "-";
}

function formatTsMs(ts: number | null): string {
  if (!ts || ts <= 0) return "-";
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return "-";
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function extractTableRows(cp: any): { rows: CheckpointTableRow[]; shards: string[] } {
  const root = cp?.checkpoint;
  if (!root || typeof root !== "object") return { rows: [], shards: [] };
  const rows: CheckpointTableRow[] = [];
  const shards: string[] = [];

  const collect = (node: any, shardId: string | null) => {
    const tables = node?.tables;
    if (!tables || typeof tables !== "object") return;
    for (const [tableKey, val] of Object.entries(tables)) {
      if (!val || typeof val !== "object") continue;
      const t = val as Record<string, any>;
      const completedChunks =
        typeof t.completed_chunks_count === "number"
          ? t.completed_chunks_count
          : Array.isArray(t.completed_chunks)
          ? t.completed_chunks.length
          : 0;
      const columnsCount =
        typeof t.source_columns_count === "number"
          ? t.source_columns_count
          : Array.isArray(t.source_columns)
          ? t.source_columns.length
          : 0;
      const committed = formatBinlogPos(t.committed_pos);
      const positionLabel =
        committed !== "-"
          ? committed
          : t.doris_watermark_value
          ? `水位 ${String(t.doris_watermark_value)}`
          : t.source_offset
          ? JSON.stringify(t.source_offset).slice(0, 48)
          : "-";

      rows.push({
        rowKey: shardId ? `${shardId}:${tableKey}` : tableKey,
        shardId,
        tableKey,
        sourceDb: String(t.source_db || ""),
        sourceTable: String(t.source_table || tableKey),
        targetDb: String(t.target_db || ""),
        targetTable: String(t.target_table || ""),
        stage: String(t.stage || "unknown"),
        completedChunks,
        totalChunks: Number(t.total_chunks || 0),
        schemaVersion: Number(t.schema_version || 0),
        columnsCount,
        positionLabel,
        lastEventTsMs: typeof t.last_event_ts_ms === "number" ? t.last_event_ts_ms : null,
        lastError: typeof t.last_error === "string" && t.last_error ? t.last_error : null,
        raw: t,
      });
    }
  };

  collect(root, null);
  if (root.shards && typeof root.shards === "object") {
    for (const [sid, snode] of Object.entries(root.shards)) {
      shards.push(sid);
      collect(snode, sid);
    }
  }
  rows.sort((a, b) => a.tableKey.localeCompare(b.tableKey));
  return { rows, shards };
}

export function CheckpointViewer({
  projectId,
  taskId,
  checkpoint,
  loading,
}: {
  projectId: number;
  taskId: number;
  checkpoint: any;
  loading?: boolean;
}) {
  const { message } = App.useApp();
  const [viewMode, setViewMode] = useState<"tables" | "json">("tables");
  const [search, setSearch] = useState("");
  const [stageFilter, setStageFilter] = useState<string>("");
  const [shardFilter, setShardFilter] = useState<string>("");
  const [gtidExpanded, setGtidExpanded] = useState(false);
  const [copiedField, setCopiedField] = useState<string | null>(null);
  const [fullTableCache, setFullTableCache] = useState<Record<string, any>>({});
  const [loadingTableKey, setLoadingTableKey] = useState<string | null>(null);
  const [downloadingFull, setDownloadingFull] = useState(false);

  useEffect(() => {
    setFullTableCache({});
  }, [taskId, checkpoint?.updated_at]);

  const { rows: allRows, shards } = useMemo(() => extractTableRows(checkpoint), [checkpoint]);

  const filteredRows = useMemo(() => {
    const kw = search.trim().toLowerCase();
    return allRows.filter((r) => {
      if (stageFilter && r.stage !== stageFilter) return false;
      if (shardFilter && r.shardId !== shardFilter) return false;
      if (kw) {
        const hay = `${r.tableKey} ${r.targetDb}.${r.targetTable} ${r.positionLabel} ${r.lastError || ""}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [allRows, search, stageFilter, shardFilter]);

  const summaryJsonText = useMemo(() => {
    if (viewMode !== "json" || !checkpoint) return "";
    const cpObj = checkpoint.checkpoint && typeof checkpoint.checkpoint === "object"
      ? checkpoint.checkpoint
      : null;
    if (!cpObj) return JSON.stringify(checkpoint, null, 2);

    const trimTables = (tablesObj: any) => {
      if (!tablesObj || typeof tablesObj !== "object") return tablesObj;
      const entries = Object.entries(tablesObj);
      if (entries.length <= JSON_PREVIEW_MAX_TABLES) return tablesObj;
      const sliced = Object.fromEntries(entries.slice(0, JSON_PREVIEW_MAX_TABLES));
      return {
        ...sliced,
        __truncated__: `仅预览前 ${JSON_PREVIEW_MAX_TABLES} / ${entries.length} 张表；其余请在「位点明细」分页查看，或点击右上角导出完整 JSON`,
      };
    };

    const previewCp: Record<string, any> = { ...cpObj };
    if (previewCp.tables) previewCp.tables = trimTables(previewCp.tables);
    if (previewCp.shards && typeof previewCp.shards === "object") {
      const nextShards: Record<string, any> = {};
      for (const [sid, sn] of Object.entries(previewCp.shards)) {
        if (sn && typeof sn === "object") {
          const sObj: Record<string, any> = { ...(sn as Record<string, any>) };
          if (sObj.tables) sObj.tables = trimTables(sObj.tables);
          nextShards[sid] = sObj;
        } else {
          nextShards[sid] = sn;
        }
      }
      previewCp.shards = nextShards;
    }

    return JSON.stringify(
      {
        exists: checkpoint.exists,
        task_id: checkpoint.task_id ?? taskId,
        fencing_token: checkpoint.fencing_token,
        phase: checkpoint.phase,
        binlog_file: checkpoint.binlog_file,
        binlog_pos: checkpoint.binlog_pos,
        gtid_set: checkpoint.gtid_set,
        updated_at: checkpoint.updated_at,
        summary: checkpoint.summary,
        checkpoint: previewCp,
      },
      null,
      2,
    );
  }, [viewMode, checkpoint, taskId]);

  const copyText = (field: string, text: string) => {
    void navigator.clipboard?.writeText(text);
    setCopiedField(field);
    message.success("已复制到剪贴板");
    setTimeout(() => setCopiedField((cur) => (cur === field ? null : cur)), 1500);
  };

  const handleDownloadFull = async () => {
    if (downloadingFull) return;
    setDownloadingFull(true);
    try {
      const data = await api.get(
        `/api/v1/projects/${projectId}/tasks/${taskId}/checkpoint?detail=full`,
      );
      const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `rustcdc-task-${taskId}-checkpoint.json`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      message.success("已导出完整 Checkpoint JSON");
    } catch (e: any) {
      message.error(e?.message || "导出完整 Checkpoint 失败");
    } finally {
      setDownloadingFull(false);
    }
  };

  const handleLoadFullTable = async (row: CheckpointTableRow) => {
    if (loadingTableKey) return;
    setLoadingTableKey(row.rowKey);
    try {
      const qs = new URLSearchParams({ table_key: row.tableKey });
      if (row.shardId) qs.set("shard_id", row.shardId);
      const res = await api.get(
        `/api/v1/projects/${projectId}/tasks/${taskId}/checkpoint?${qs.toString()}`,
      );
      setFullTableCache((prev) => ({ ...prev, [row.rowKey]: res.table_checkpoint }));
    } catch (e: any) {
      message.error(e?.message || "加载单表完整断点失败");
    } finally {
      setLoadingTableKey(null);
    }
  };

  if (loading && !checkpoint) {
    return (
      <div
        style={{
          flex: 1,
          minHeight: 160,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          gap: 8,
          border: "1px solid var(--rcdc-border-soft)",
          borderRadius: 8,
          color: "var(--rcdc-text-muted)",
          fontSize: 12,
        }}
      >
        <Spin size="small" />
        <span>正在加载 Checkpoint 位点摘要...</span>
      </div>
    );
  }

  if (!checkpoint || checkpoint.exists === false) {
    return (
      <div
        style={{
          flex: 1,
          minHeight: 160,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          border: "1px solid var(--rcdc-border-soft)",
          borderRadius: 8,
          color: "var(--rcdc-text-muted)",
          fontSize: 12,
        }}
      >
        暂无 Checkpoint 记录（任务尚未启动或尚未上报首个位点）
      </div>
    );
  }

  const binlogDisplay = checkpoint.binlog_file
    ? `${checkpoint.binlog_file}:${checkpoint.binlog_pos ?? 0}`
    : "-";
  const gtid = checkpoint.gtid_set || "";
  const stageCounts: Record<string, number> = checkpoint.summary?.stage_counts || {};
  const totalTables: number = checkpoint.summary?.total_tables ?? allRows.length;
  const pending2pc: number = checkpoint.summary?.pending_2pc_count ?? 0;

  return (
    <div style={{ flex: 1, minHeight: 0, display: "flex", flexDirection: "column", gap: 10 }}>
      {/* 核心位点概览卡 */}
      <div
        style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))",
          gap: 8,
          flexShrink: 0,
        }}
      >
        <div
          style={{
            border: "1px solid var(--rcdc-border-soft)",
            background: "var(--rcdc-surface-subtle)",
            borderRadius: 8,
            padding: "8px 10px",
          }}
        >
          <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>当前阶段 / Token</div>
          <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>
            {PHASE_LABEL[checkpoint.phase || ""] || checkpoint.phase || "-"}
            <span style={{ marginLeft: 6, fontSize: 11, fontFamily: "monospace", color: "var(--rcdc-text-muted)" }}>
              #{checkpoint.fencing_token ?? "-"}
            </span>
          </div>
          <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 2 }}>
            更新：{formatLocalDateTime(checkpoint.updated_at)}
          </div>
        </div>

        <div
          style={{
            border: "1px solid var(--rcdc-border-soft)",
            background: "var(--rcdc-surface-subtle)",
            borderRadius: 8,
            padding: "8px 10px",
            minWidth: 0,
          }}
        >
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, color: "var(--rcdc-text-muted)" }}>
            <span>全局 Binlog 位点</span>
            {binlogDisplay !== "-" && (
              <Button
                type="text"
                size="small"
                style={{ height: 18, padding: "0 4px" }}
                icon={copiedField === "binlog" ? <CheckOutlined style={{ color: "#16a34a" }} /> : <CopyOutlined />}
                onClick={() => copyText("binlog", binlogDisplay)}
              />
            )}
          </div>
          <Tooltip title={binlogDisplay}>
            <div
              style={{
                fontSize: 12,
                fontFamily: "monospace",
                fontWeight: 600,
                marginTop: 2,
                overflow: "hidden",
                textOverflow: "ellipsis",
                whiteSpace: "nowrap",
              }}
            >
              {binlogDisplay}
            </div>
          </Tooltip>
          <div style={{ fontSize: 11, color: pending2pc > 0 ? "#d97706" : "var(--rcdc-text-muted)", marginTop: 2 }}>
            {pending2pc > 0 ? `2PC 待提交事务：${pending2pc}` : "无悬挂 2PC 事务"}
          </div>
        </div>

        <div
          style={{
            border: "1px solid var(--rcdc-border-soft)",
            background: "var(--rcdc-surface-subtle)",
            borderRadius: 8,
            padding: "8px 10px",
            minWidth: 0,
          }}
        >
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, color: "var(--rcdc-text-muted)" }}>
            <span>GTID 集合</span>
            {gtid && (
              <Space size={4}>
                <a style={{ fontSize: 11 }} onClick={() => setGtidExpanded((v) => !v)}>
                  {gtidExpanded ? "收起" : "展开"}
                </a>
                <Button
                  type="text"
                  size="small"
                  style={{ height: 18, padding: "0 4px" }}
                  icon={copiedField === "gtid" ? <CheckOutlined style={{ color: "#16a34a" }} /> : <CopyOutlined />}
                  onClick={() => copyText("gtid", gtid)}
                />
              </Space>
            )}
          </div>
          <div
            style={{
              fontSize: 11,
              fontFamily: "monospace",
              marginTop: 2,
              ...(gtidExpanded
                ? { maxHeight: 72, overflowY: "auto", wordBreak: "break-all" }
                : { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }),
            }}
            title={gtid || "-"}
          >
            {gtid || "-"}
          </div>
        </div>

        <div
          style={{
            border: "1px solid var(--rcdc-border-soft)",
            background: "var(--rcdc-surface-subtle)",
            borderRadius: 8,
            padding: "8px 10px",
          }}
        >
          <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>表位点统计</div>
          <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>
            共 {totalTables} 张表
            {shards.length > 0 && (
              <span style={{ marginLeft: 4, fontSize: 11, color: "var(--rcdc-text-muted)" }}>
                （{shards.length} 分片）
              </span>
            )}
          </div>
          <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 2, display: "flex", flexWrap: "wrap", gap: 6 }}>
            {Object.entries(stageCounts).map(([st, cnt]) => (
              <span key={st}>
                {STAGE_META[st]?.label || st} {cnt}
              </span>
            ))}
          </div>
        </div>
      </div>

      {/* 工具栏 */}
      <div
        style={{
          display: "flex",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
          gap: 8,
          flexShrink: 0,
        }}
      >
        <Space wrap size={8}>
          <Segmented
            size="small"
            value={viewMode}
            onChange={(v) => setViewMode(v as "tables" | "json")}
            options={[
              { value: "tables", label: `位点明细 (${allRows.length})`, icon: <TableOutlined /> },
              { value: "json", label: "摘要 JSON", icon: <CodeOutlined /> },
            ]}
          />
          {viewMode === "tables" && allRows.length > 0 && (
            <>
              <Input
                size="small"
                allowClear
                prefix={<SearchOutlined style={{ color: "var(--rcdc-text-muted)" }} />}
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                placeholder="搜索库表名或位点..."
                style={{ width: 180 }}
              />
              <Select
                size="small"
                style={{ width: 110 }}
                value={stageFilter}
                onChange={setStageFilter}
                options={[
                  { value: "", label: "全部阶段" },
                  ...Object.entries(STAGE_META).map(([k, m]) => ({ value: k, label: m.label })),
                ]}
              />
              {shards.length > 1 && (
                <Select
                  size="small"
                  style={{ width: 120 }}
                  value={shardFilter}
                  onChange={setShardFilter}
                  options={[
                    { value: "", label: `全部分片 (${shards.length})` },
                    ...shards.map((sid) => ({ value: sid, label: `分片 #${sid}` })),
                  ]}
                />
              )}
            </>
          )}
        </Space>

        <Space size={6}>
          {viewMode === "json" && summaryJsonText && (
            <Button
              size="small"
              icon={copiedField === "summaryJson" ? <CheckOutlined /> : <CopyOutlined />}
              onClick={() => copyText("summaryJson", summaryJsonText)}
            >
              复制摘要
            </Button>
          )}
          <Button
            size="small"
            icon={<DownloadOutlined />}
            loading={downloadingFull}
            onClick={() => void handleDownloadFull()}
          >
            导出完整 JSON
          </Button>
        </Space>
      </div>

      {/* 主视图 */}
      {viewMode === "tables" ? (
        <div style={{ flex: 1, minHeight: 0, overflow: "auto" }}>
          <Table<CheckpointTableRow>
            rowKey="rowKey"
            size="small"
            dataSource={filteredRows}
            pagination={{ pageSize: 30, size: "small", showSizeChanger: false, showTotal: (tot) => `共 ${tot} 张` }}
            locale={{ emptyText: allRows.length === 0 ? "尚无单表位点记录" : "当前筛选无匹配表" }}
            expandable={{
              expandedRowRender: (row) => {
                const fullDetail = fullTableCache[row.rowKey];
                return (
                  <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                    <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", fontSize: 12 }}>
                      <span style={{ color: "var(--rcdc-text-muted)" }}>
                        {fullDetail
                          ? `已加载「${row.tableKey}」完整断点（含全部 ${row.columnsCount} 列 Schema 与分片列表）`
                          : `当前为「${row.tableKey}」精简断点（已省略 ${row.columnsCount} 列 Schema 明细）`}
                      </span>
                      <Space size={6}>
                        {!fullDetail && (
                          <Button
                            size="small"
                            loading={loadingTableKey === row.rowKey}
                            onClick={() => void handleLoadFullTable(row)}
                          >
                            加载该表完整 Schema/分片
                          </Button>
                        )}
                        <Button
                          size="small"
                          type="link"
                          onClick={() =>
                            copyText(`tbl:${row.rowKey}`, JSON.stringify(fullDetail || row.raw, null, 2))
                          }
                        >
                          复制 JSON
                        </Button>
                      </Space>
                    </div>
                    <pre
                      className="ddp-ops-checkpoint-pre"
                      style={{ maxHeight: 240, margin: 0, flex: "none" }}
                    >
                      {JSON.stringify(fullDetail || row.raw, null, 2)}
                    </pre>
                  </div>
                );
              },
            }}
            columns={[
              {
                title: "源库表",
                dataIndex: "tableKey",
                render: (_: any, row) => (
                  <div>
                    <code style={{ fontSize: 12 }}>{row.tableKey}</code>
                    {row.shardId && (
                      <Tag style={{ marginLeft: 6, fontSize: 10 }}>分片#{row.shardId}</Tag>
                    )}
                    {row.targetTable && (
                      <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>
                        → {row.targetDb}.{row.targetTable}
                      </div>
                    )}
                    {row.lastError && (
                      <div style={{ fontSize: 11, color: "#ef4444" }}>{row.lastError}</div>
                    )}
                  </div>
                ),
              },
              {
                title: "阶段",
                dataIndex: "stage",
                width: 86,
                render: (s: string) => {
                  const m = STAGE_META[s] || { label: s, color: "default" };
                  return (
                    <Tag color={m.color} style={{ margin: 0, whiteSpace: "nowrap" }}>
                      {m.label}
                    </Tag>
                  );
                },
              },
              {
                title: "分片",
                width: 90,
                align: "right",
                render: (_: any, r) => (
                  <span style={{ fontFamily: "monospace", whiteSpace: "nowrap" }}>
                    {r.totalChunks > 0 ? `${r.completedChunks}/${r.totalChunks}` : "-"}
                  </span>
                ),
              },
              {
                title: "已提交位点",
                dataIndex: "positionLabel",
                render: (v: string) => (
                  <span style={{ fontFamily: "monospace", fontSize: 11, whiteSpace: "nowrap" }}>
                    {v}
                  </span>
                ),
              },
              {
                title: "Schema / 列数",
                width: 115,
                align: "right",
                render: (_: any, r) => (
                  <span style={{ fontFamily: "monospace", whiteSpace: "nowrap" }}>
                    v{r.schemaVersion} · {r.columnsCount} 列
                  </span>
                ),
              },
              {
                title: "最后事件",
                width: 155,
                align: "right",
                render: (_: any, r) => (
                  <span style={{ fontSize: 11, whiteSpace: "nowrap", color: "var(--rcdc-text-muted)" }}>
                    {formatTsMs(r.lastEventTsMs)}
                  </span>
                ),
              },
            ]}
          />
        </div>
      ) : (
        <pre className="ddp-ops-checkpoint-pre" style={{ flex: 1, minHeight: 0, margin: 0 }}>
          {summaryJsonText}
        </pre>
      )}
    </div>
  );
}
