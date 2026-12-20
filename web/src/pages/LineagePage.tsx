import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowRightOutlined,
  PartitionOutlined,
  ReloadOutlined,
  SearchOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Drawer,
  Empty,
  Input,
  Segmented,
  Select,
  Space,
  Spin,
  Table,
  Tag,
  Typography,
} from "antd";
import * as echarts from "echarts";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useTabActive } from "../context/TabsContext";
import { useTheme } from "../context/ThemeContext";

function escapeHtml(s: unknown): string {
  return String(s ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

interface LineageNode {
  id: string;
  label: string;
  node_type: "database" | "table";
  data_source_id: number;
  data_source_name: string;
  engine_type: string;
  database: string;
  table?: string | null;
}

interface LineageFieldEdge {
  source_column: string;
  target_column: string;
  transform?: string | null;
  constant_expr?: string | null;
}

interface LineageEdge {
  id: string;
  source_id: string;
  target_id: string;
  task_id: number;
  task_name: string;
  sync_mode: string;
  task_status: string;
  granularity: string;
  field_mappings: LineageFieldEdge[];
}

const ENGINE_COLORS: Record<string, string> = {
  mysql: "#2563eb",
  oceanbase: "#0284c7",
  postgres: "#3b82f6",
  kingbase: "#1d4ed8",
  sqlserver: "#7c3aed",
  rustsql: "#b45309",
  doris: "#059669",
  clickhouse: "#d97706",
  elasticsearch: "#ca8a04",
  kafka: "#4f46e5",
  mongodb: "#16a34a",
  redis: "#dc2626",
  hdfs: "#0d9488",
  cos: "#0891b2",
  snowflake: "#0ea5e9",
  stream: "#64748b",
  file: "#ea580c",
};

function computeLayeredPositions(nodes: LineageNode[], edges: LineageEdge[]) {
  const inDeg = new Map<string, number>();
  const adj = new Map<string, string[]>();
  for (const n of nodes) {
    inDeg.set(n.id, 0);
    adj.set(n.id, []);
  }
  for (const e of edges) {
    if (e.source_id === e.target_id) continue;
    adj.get(e.source_id)?.push(e.target_id);
    inDeg.set(e.target_id, (inDeg.get(e.target_id) || 0) + 1);
  }

  const layer = new Map<string, number>();
  const queue: string[] = [];
  for (const [id, deg] of inDeg.entries()) {
    if (deg === 0) {
      layer.set(id, 0);
      queue.push(id);
    }
  }
  while (queue.length > 0) {
    const u = queue.shift()!;
    const lu = layer.get(u) || 0;
    for (const v of adj.get(u) || []) {
      const nextL = Math.max(layer.get(v) || 0, lu + 1);
      if (nextL <= 8) {
        layer.set(v, nextL);
      }
      const nextDeg = (inDeg.get(v) || 1) - 1;
      inDeg.set(v, nextDeg);
      if (nextDeg === 0) {
        queue.push(v);
      }
    }
  }
  for (const n of nodes) {
    if (!layer.has(n.id)) layer.set(n.id, 1);
  }

  const columns = new Map<number, LineageNode[]>();
  for (const n of nodes) {
    const l = layer.get(n.id) || 0;
    const list = columns.get(l) || [];
    list.push(n);
    columns.set(l, list);
  }

  const positions = new Map<string, { x: number; y: number }>();
  const sortedLayers = Array.from(columns.keys()).sort((a, b) => a - b);
  const colGap = 320;
  const rowGap = 86;
  for (const l of sortedLayers) {
    const colNodes = columns.get(l)!;
    colNodes.sort((a, b) =>
      `${a.data_source_name}.${a.label}`.localeCompare(`${b.data_source_name}.${b.label}`),
    );
    const totalHeight = (colNodes.length - 1) * rowGap;
    colNodes.forEach((n, idx) => {
      positions.set(n.id, {
        x: l * colGap,
        y: idx * rowGap - totalHeight / 2,
      });
    });
  }
  return positions;
}

export const LineagePage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const isTabActive = useTabActive();
  const { resolvedTheme } = useTheme();
  const { message } = AntdApp.useApp();

  const [granularity, setGranularity] = useState<"table" | "database">("table");
  const [engineFilter, setEngineFilter] = useState<string | undefined>(undefined);
  const [dsFilter, setDsFilter] = useState<number | undefined>(undefined);
  const [keyword, setKeyword] = useState("");
  const [debouncedKeyword, setDebouncedKeyword] = useState("");
  const [loading, setLoading] = useState(false);

  const [dataSources, setDataSources] = useState<any[]>([]);
  const [nodes, setNodes] = useState<LineageNode[]>([]);
  const [edges, setEdges] = useState<LineageEdge[]>([]);
  const [selectedEdge, setSelectedEdge] = useState<LineageEdge | null>(null);

  const chartElRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const loadSeqRef = useRef(0);

  useEffect(() => {
    setDsFilter(undefined);
    setSelectedEdge(null);
  }, [currentProjectId]);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const loadDataSources = useCallback(async () => {
    if (!currentProjectId) return;
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/data-sources`);
      setDataSources(res.items || []);
    } catch {
      // non-fatal
    }
  }, [currentProjectId]);

  const loadLineage = useCallback(async () => {
    if (!currentProjectId) return;
    const seq = ++loadSeqRef.current;
    setLoading(true);
    try {
      const qs = new URLSearchParams();
      qs.set("granularity", granularity);
      if (engineFilter) qs.set("engine_type", engineFilter);
      if (dsFilter) qs.set("data_source_id", String(dsFilter));
      if (debouncedKeyword.trim()) qs.set("keyword", debouncedKeyword.trim());
      const res = await api.get<{ nodes: LineageNode[]; edges: LineageEdge[] }>(
        `/api/v1/projects/${currentProjectId}/lineage?${qs.toString()}`,
      );
      if (seq !== loadSeqRef.current) return;
      setNodes(res.nodes || []);
      setEdges(res.edges || []);
    } catch (e: any) {
      if (seq !== loadSeqRef.current) return;
      message.error(e?.message || "加载数据血缘图谱失败");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [currentProjectId, granularity, engineFilter, dsFilter, debouncedKeyword, message]);

  useEffect(() => {
    void loadDataSources();
  }, [loadDataSources]);

  useEffect(() => {
    void loadLineage();
  }, [loadLineage]);

  const nodeMap = useMemo(() => {
    const m = new Map<string, LineageNode>();
    for (const n of nodes) m.set(n.id, n);
    return m;
  }, [nodes]);

  const engineOptions = useMemo(() => {
    const set = new Set<string>();
    for (const ds of dataSources) {
      if (ds.engine_type) set.add(ds.engine_type);
    }
    return Array.from(set)
      .sort()
      .map((e) => ({ value: e, label: e.toUpperCase() }));
  }, [dataSources]);

  useEffect(() => {
    const el = chartElRef.current;
    if (!el || nodes.length === 0) {
      if (chartRef.current) {
        chartRef.current.dispose();
        chartRef.current = null;
      }
      return;
    }

    const isDark = resolvedTheme === "dark";
    const chart = echarts.init(el);
    chartRef.current = chart;

    const positions = computeLayeredPositions(nodes, edges);
    const eNodes = nodes.map((n) => {
      const pos = positions.get(n.id) || { x: 0, y: 0 };
      const color = ENGINE_COLORS[n.engine_type?.toLowerCase()] || "#64748b";
      return {
        id: n.id,
        name: n.label,
        x: pos.x,
        y: pos.y,
        symbol: "roundRect",
        symbolSize: [Math.min(230, Math.max(150, n.label.length * 8 + 40)), 44],
        itemStyle: {
          color: isDark ? "#1e293b" : "#ffffff",
          borderColor: color,
          borderWidth: 2,
          shadowBlur: 6,
          shadowColor: isDark ? "rgba(0,0,0,0.35)" : "rgba(15,23,42,0.08)",
        },
        label: {
          show: true,
          color: isDark ? "#f1f5f9" : "#0f172a",
          fontSize: 11.5,
          formatter: `{eng|[${n.engine_type.toUpperCase()}]} {ds|${n.data_source_name}}\n{lbl|${n.label}}`,
          rich: {
            eng: { color, fontWeight: 700, fontSize: 10 },
            ds: { color: isDark ? "#94a3b8" : "#64748b", fontSize: 10 },
            lbl: { color: isDark ? "#f8fafc" : "#0f172a", fontWeight: 600, fontSize: 11.5, padding: [3, 0, 0, 0] },
          },
        },
        rawNode: n,
      };
    });

    const eLinks = edges.map((e) => {
      const isRt = e.sync_mode === "realtime";
      const fmCount = e.field_mappings?.length || 0;
      return {
        source: e.source_id,
        target: e.target_id,
        lineStyle: {
          color: isRt ? "#2563eb" : "#10b981",
          width: fmCount > 0 ? 2.4 : 1.8,
          curveness: 0.14,
          type: isRt ? ("solid" as const) : ("dashed" as const),
        },
        label: {
          show: true,
          fontSize: 10.5,
          color: isDark ? "#cbd5e1" : "#334155",
          backgroundColor: isDark ? "rgba(15,23,42,0.85)" : "rgba(255,255,255,0.88)",
          padding: [2, 6],
          borderRadius: 4,
          formatter: `${e.task_name}${fmCount > 0 ? ` (${fmCount}列)` : ""}`,
        },
        rawEdge: e,
      };
    });

    chart.setOption({
      backgroundColor: "transparent",
      tooltip: {
        trigger: "item",
        confine: true,
        formatter: (params: any) => {
          if (params.dataType === "node") {
            const n: LineageNode = params.data.rawNode;
            return `<div style="font-size:12px">
              <b>${escapeHtml(n.label)}</b><br/>
              数据源：${escapeHtml(n.data_source_name)} (${escapeHtml(String(n.engine_type || "").toUpperCase())})<br/>
              粒度：${n.node_type === "table" ? "表级" : "库级"}
            </div>`;
          }
          if (params.dataType === "edge") {
            const e: LineageEdge = params.data.rawEdge;
            return `<div style="font-size:12px">
              <b>任务：${escapeHtml(e.task_name)}</b> (#${escapeHtml(e.task_id)})<br/>
              模式：${e.sync_mode === "realtime" ? "实时 CDC" : "离线批量"} · 状态：${escapeHtml(e.task_status)}<br/>
              显式字段映射：${escapeHtml(e.field_mappings?.length || 0)} 条<br/>
              <span style="color:#3b82f6">点击连线查看字段级血缘详情</span>
            </div>`;
          }
          return "";
        },
      },
      series: [
        {
          type: "graph",
          layout: "none",
          roam: true,
          draggable: true,
          edgeSymbol: ["circle", "arrow"],
          edgeSymbolSize: [4, 10],
          emphasis: {
            focus: "adjacency",
            lineStyle: { width: 3.5 },
          },
          data: eNodes,
          links: eLinks,
        },
      ],
    });

    chart.on("click", (params: any) => {
      if (params.dataType === "edge" && params.data?.rawEdge) {
        setSelectedEdge(params.data.rawEdge as LineageEdge);
      }
    });

    const onResize = () => chart.resize();
    window.addEventListener("resize", onResize);
    let ro: ResizeObserver | null = null;
    if (typeof ResizeObserver !== "undefined") {
      ro = new ResizeObserver(() => chart.resize());
      ro.observe(el);
    }
    return () => {
      window.removeEventListener("resize", onResize);
      ro?.disconnect();
      chart.dispose();
      chartRef.current = null;
    };
  }, [nodes, edges, resolvedTheme]);

  useEffect(() => {
    if (isTabActive) {
      window.requestAnimationFrame(() => chartRef.current?.resize());
    }
  }, [isTabActive]);

  return (
    <div className="rustcdc-page">
      <Card styles={{ body: { padding: "12px 18px" } }}>
        <div
          className="rustcdc-toolbar"
          style={{ paddingBottom: 0, marginBottom: 0, borderBottom: "none" }}
        >
          <Space wrap size={8}>
            <Segmented
              value={granularity}
              onChange={(v) => setGranularity(v as "table" | "database")}
              options={[
                { value: "table", label: "表级血缘" },
                { value: "database", label: "库级血缘" },
              ]}
            />
            <Select
              allowClear
              style={{ width: 150 }}
              placeholder="引擎过滤"
              value={engineFilter}
              onChange={setEngineFilter}
              options={engineOptions}
            />
            <Select
              allowClear
              style={{ width: 200 }}
              placeholder="按数据源筛选"
              value={dsFilter}
              onChange={setDsFilter}
              options={dataSources.map((d) => ({
                value: d.id,
                label: `${d.name} (${String(d.engine_type || "").toUpperCase()})`,
              }))}
            />
            <Input
              allowClear
              prefix={<SearchOutlined />}
              style={{ width: 220 }}
              placeholder="搜索任务 / 库名 / 表名"
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              onPressEnter={() => setDebouncedKeyword(keyword)}
            />
          </Space>
          <Space size={8}>
            <Tag color="blue">节点：{nodes.length}</Tag>
            <Tag color="geekblue">血缘链路：{edges.length}</Tag>
            <Tag color="processing">实线 = 实时 CDC</Tag>
            <Tag color="green">虚线 = 离线任务</Tag>
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void loadLineage()}>
              刷新
            </Button>
          </Space>
        </div>
      </Card>

      <Card
        title={
          <Space size={8}>
            <PartitionOutlined />
            <span>全局跨任务数据血缘 DAG（支持滚轮缩放、拖拽画布、悬浮高亮上下游、点击连线看字段级映射）</span>
          </Space>
        }
        styles={{ body: { padding: 0, position: "relative" } }}
      >
        <Spin spinning={loading}>
          {nodes.length === 0 ? (
            <div style={{ padding: "80px 0" }}>
              <Empty description="当前项目暂无符合筛选条件的同步血缘链路，请先创建实时或离线任务" />
            </div>
          ) : (
            <div ref={chartElRef} style={{ width: "100%", height: "calc(100vh - 280px)", minHeight: 480 }} />
          )}
        </Spin>
      </Card>

      <Drawer
        open={Boolean(selectedEdge)}
        onClose={() => setSelectedEdge(null)}
        width={620}
        title={
          selectedEdge ? (
            <Space size={8}>
              <span>链路详情 · {selectedEdge.task_name}</span>
              <Tag color={selectedEdge.sync_mode === "realtime" ? "blue" : "green"}>
                {selectedEdge.sync_mode === "realtime" ? "实时 CDC" : "离线同步"}
              </Tag>
              <Tag>{selectedEdge.task_status}</Tag>
            </Space>
          ) : (
            "链路详情"
          )
        }
      >
        {selectedEdge && (
          <Space direction="vertical" size={16} style={{ width: "100%" }}>
            <Card size="small">
              <Space align="center" wrap>
                <Tag color="blue">
                  {nodeMap.get(selectedEdge.source_id)?.data_source_name || "源"} ·{" "}
                  {nodeMap.get(selectedEdge.source_id)?.label || selectedEdge.source_id}
                </Tag>
                <ArrowRightOutlined />
                <Tag color="green">
                  {nodeMap.get(selectedEdge.target_id)?.data_source_name || "目标"} ·{" "}
                  {nodeMap.get(selectedEdge.target_id)?.label || selectedEdge.target_id}
                </Tag>
              </Space>
            </Card>

            <div>
              <Typography.Text strong style={{ display: "block", marginBottom: 8 }}>
                字段级血缘与转换规则（{selectedEdge.field_mappings.length} 条）
              </Typography.Text>
              {selectedEdge.field_mappings.length === 0 ? (
                <Typography.Text type="secondary">
                  该链路采用同名自动直通映射（未配置显式字段改名、常量派生或脱敏转换规则）。
                </Typography.Text>
              ) : (
                <Table
                  size="small"
                  pagination={{ pageSize: 15, hideOnSinglePage: true }}
                  rowKey={(r, i) => `${r.source_column}-${r.target_column}-${i}`}
                  dataSource={selectedEdge.field_mappings}
                  columns={[
                    {
                      title: "源端列 / 常量",
                      dataIndex: "source_column",
                      render: (v: string) => <Typography.Text code>{v}</Typography.Text>,
                    },
                    {
                      title: "目标列",
                      dataIndex: "target_column",
                      render: (v: string) => (
                        <Typography.Text code strong>
                          {v}
                        </Typography.Text>
                      ),
                    },
                    {
                      title: "转换管线",
                      dataIndex: "transform",
                      render: (tf?: string | null) =>
                        tf ? <Tag color="purple">{tf}</Tag> : <Typography.Text type="secondary">直通</Typography.Text>,
                    },
                  ]}
                />
              )}
            </div>
          </Space>
        )}
      </Drawer>
    </div>
  );
};
