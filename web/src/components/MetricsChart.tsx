import React, { useEffect, useRef } from "react";
import { Empty } from "antd";
import * as echarts from "echarts/core";
import { LineChart } from "echarts/charts";
import {
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import type { EChartsCoreOption } from "echarts/core";
import { useTheme } from "../context/ThemeContext";
import { useI18n } from "../i18n";

echarts.use([LineChart, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer]);

export interface MetricSeriesDef {
  name: string;
  data: number[];
  color?: string;
  unit?: string;
  yAxisIndex?: 0 | 1;
  area?: boolean;
}

export interface MetricsChartProps {
  timestamps: string[];
  series: MetricSeriesDef[];
  height?: number;
  leftAxisName?: string;
  rightAxisName?: string;
  emptyText?: string;
}

function formatShortTime(ts: string): string {
  if (!ts) return "";
  // Expect RFC3339 like 2026-12-07T15:04:05.123Z -> 15:04:05
  const tIdx = ts.indexOf("T");
  if (tIdx > 0 && ts.length >= tIdx + 9) {
    return ts.slice(tIdx + 1, tIdx + 9);
  }
  return ts.slice(-8);
}

export const MetricsChart: React.FC<MetricsChartProps> = ({
  timestamps,
  series,
  height = 240,
  leftAxisName,
  rightAxisName,
  emptyText,
}) => {
  const { resolvedTheme } = useTheme();
  const { t } = useI18n();
  const isDark = resolvedTheme === "dark";
  const resolvedEmptyText = emptyText ?? t("chart.empty");
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);

  const hasData = timestamps.length > 0 && series.some((s) => s.data.length > 0);
  const hasRightAxis = Boolean(rightAxisName) || series.some((s) => s.yAxisIndex === 1);

  useEffect(() => {
    if (!hasData || !containerRef.current) {
      if (chartRef.current) {
        chartRef.current.dispose();
        chartRef.current = null;
      }
      return;
    }

    if (!chartRef.current) {
      chartRef.current = echarts.init(containerRef.current);
    }
    const chart = chartRef.current;

    const legendColor = isDark ? "#cbd5e1" : "#475569";
    const axisLineColor = isDark ? "#26354d" : "#e2e8f0";
    const axisLabelColor = isDark ? "#94a3b8" : "#64748b";
    const splitLineColor = isDark ? "#1c2940" : "#f1f5f9";

    const option: EChartsCoreOption = {
      animation: false,
      grid: {
        left: 52,
        right: hasRightAxis ? 56 : 20,
        top: 38,
        bottom: 28,
      },
      tooltip: {
        trigger: "axis",
        backgroundColor: isDark ? "rgba(15, 23, 42, 0.96)" : "rgba(15, 23, 42, 0.92)",
        borderColor: isDark ? "#334155" : "transparent",
        borderWidth: isDark ? 1 : 0,
        textStyle: { color: "#f8fafc", fontSize: 12 },
      },
      legend: {
        top: 4,
        right: 8,
        icon: "circle",
        itemWidth: 8,
        itemHeight: 8,
        textStyle: { fontSize: 12, color: legendColor },
      },
      xAxis: {
        type: "category",
        boundaryGap: false,
        data: timestamps.map(formatShortTime),
        axisLine: { lineStyle: { color: axisLineColor } },
        axisLabel: { color: axisLabelColor, fontSize: 11 },
      },
      yAxis: hasRightAxis
        ? [
            {
              type: "value",
              name: leftAxisName || "",
              nameTextStyle: { color: axisLabelColor, fontSize: 11 },
              splitLine: { lineStyle: { color: splitLineColor, type: "dashed" } },
              axisLabel: { color: axisLabelColor, fontSize: 11 },
            },
            {
              type: "value",
              name: rightAxisName || "",
              nameTextStyle: { color: axisLabelColor, fontSize: 11 },
              splitLine: { show: false },
              axisLabel: { color: axisLabelColor, fontSize: 11 },
            },
          ]
        : [
            {
              type: "value",
              name: leftAxisName || "",
              nameTextStyle: { color: axisLabelColor, fontSize: 11 },
              splitLine: { lineStyle: { color: splitLineColor, type: "dashed" } },
              axisLabel: { color: axisLabelColor, fontSize: 11 },
            },
          ],
      series: series.map((s) => ({
        name: s.unit ? `${s.name} (${s.unit})` : s.name,
        type: "line",
        smooth: true,
        showSymbol: timestamps.length <= 20,
        symbolSize: 5,
        yAxisIndex: s.yAxisIndex ?? 0,
        data: s.data,
        lineStyle: { width: 2, color: s.color },
        itemStyle: { color: s.color },
        areaStyle: s.area
          ? {
              opacity: 0.14,
              color: s.color,
            }
          : undefined,
      })),
    };

    chart.setOption(option, true);

    const observer = new ResizeObserver(() => {
      chart.resize();
    });
    observer.observe(containerRef.current);

    return () => {
      observer.disconnect();
    };
  }, [hasData, hasRightAxis, isDark, leftAxisName, rightAxisName, series, timestamps]);

  useEffect(() => {
    return () => {
      if (chartRef.current) {
        chartRef.current.dispose();
        chartRef.current = null;
      }
    };
  }, []);

  if (!hasData) {
    return (
      <div
        style={{
          height,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          background: "var(--rcdc-surface-muted)",
          borderRadius: 6,
          border: "1px dashed var(--rcdc-border)",
        }}
      >
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={resolvedEmptyText} />
      </div>
    );
  }

  return <div ref={containerRef} style={{ width: "100%", height }} />;
};
