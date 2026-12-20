import React from "react";
import { Button, Input, Select, Space, Tag, Typography } from "antd";

export const KAFKA_DECODE_KEYS = [
  "kafka.format",
  "kafka.records_path",
  "kafka.op_path",
  "kafka.delete_values",
  "kafka.event_time_path",
  "kafka.auto_offset_reset",
] as const;

export type KafkaDecodeKey = (typeof KAFKA_DECODE_KEYS)[number];

export interface KafkaDecodeConfigCardProps {
  /** Current source-level advanced_params map */
  params: Record<string, string>;
  /** Callback to update a single key (empty string deletes the override) */
  onChangeKey: (key: KafkaDecodeKey, value: string) => void;
  /** Optional datasource default format hint (e.g. "json" | "canal" | "debezium") */
  dsDefaultFormat?: string;
  /** Whether to show realtime-only fields (`kafka.op_path`, `kafka.delete_values`, `kafka.event_time_path`, `kafka.auto_offset_reset`) */
  mode: "realtime" | "offline";
}

export const KafkaDecodeConfigCard: React.FC<KafkaDecodeConfigCardProps> = ({
  params,
  onChangeKey,
  dsDefaultFormat,
  mode,
}) => {
  const fmt = (params["kafka.format"] || "").trim().toLowerCase();
  const effectiveFmt = fmt || (dsDefaultFormat || "json").trim().toLowerCase();
  const isJsonMode = effectiveFmt === "json" || effectiveFmt === "";

  const applyPreset = (preset: "single_json" | "nested_array" | "top_array" | "canal" | "debezium") => {
    if (preset === "single_json") {
      onChangeKey("kafka.format", "json");
      onChangeKey("kafka.records_path", "");
      onChangeKey("kafka.op_path", "");
      onChangeKey("kafka.delete_values", "");
    } else if (preset === "nested_array") {
      onChangeKey("kafka.format", "json");
      onChangeKey("kafka.records_path", "$.data[*]");
    } else if (preset === "top_array") {
      onChangeKey("kafka.format", "json");
      onChangeKey("kafka.records_path", "$[*]");
    } else if (preset === "canal") {
      onChangeKey("kafka.format", "canal");
      onChangeKey("kafka.records_path", "");
      onChangeKey("kafka.op_path", "");
      onChangeKey("kafka.delete_values", "");
      onChangeKey("kafka.event_time_path", "");
    } else if (preset === "debezium") {
      onChangeKey("kafka.format", "debezium");
      onChangeKey("kafka.records_path", "");
      onChangeKey("kafka.op_path", "");
      onChangeKey("kafka.delete_values", "");
      onChangeKey("kafka.event_time_path", "");
    }
  };

  return (
    <div
      style={{
        border: "1px solid var(--rcdc-border, #e5e7eb)",
        borderRadius: 8,
        padding: "12px 14px",
        background: "var(--rcdc-surface-subtle, rgba(248, 250, 252, 0.7))",
        display: "flex",
        flexDirection: "column",
        gap: 10,
      }}
    >
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <Space size={6}>
          <Typography.Text strong style={{ fontSize: 13 }}>
            Kafka 消息解析配置（任务级覆盖）
          </Typography.Text>
          <Tag color={isJsonMode ? "blue" : "purple"} style={{ margin: 0 }}>
            当前生效: {effectiveFmt || "json"}
          </Tag>
        </Space>
        <Space size={4} wrap>
          <Button size="small" onClick={() => applyPreset("single_json")}>
            普通/嵌套 JSON
          </Button>
          <Button size="small" onClick={() => applyPreset("nested_array")}>
            数组拆行 $.data[*]
          </Button>
          <Button size="small" onClick={() => applyPreset("top_array")}>
            顶层数组 $[*]
          </Button>
          <Button size="small" onClick={() => applyPreset("canal")}>
            Canal CDC
          </Button>
          <Button size="small" onClick={() => applyPreset("debezium")}>
            Debezium CDC
          </Button>
        </Space>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))", gap: 10 }}>
        <div>
          <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
            消息格式 (kafka.format)
          </div>
          <Select
            size="small"
            style={{ width: "100%" }}
            value={fmt}
            onChange={(val) => onChangeKey("kafka.format", val)}
            options={[
              {
                value: "",
                label: `继承数据源默认 (${dsDefaultFormat || "json"})`,
              },
              { value: "json", label: "json（任意嵌套 JSON / JSONPath 映射）" },
              { value: "canal", label: "canal（Canal CDC 信封）" },
              { value: "debezium", label: "debezium（Debezium CDC 信封）" },
            ]}
          />
        </div>

        {mode === "realtime" && (
          <div>
            <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
              初始位点策略 (kafka.auto_offset_reset)
            </div>
            <Select
              size="small"
              style={{ width: "100%" }}
              value={(params["kafka.auto_offset_reset"] || "").trim().toLowerCase()}
              onChange={(val) => onChangeKey("kafka.auto_offset_reset", val)}
              options={[
                { value: "", label: "继承数据源默认" },
                { value: "earliest", label: "earliest（从最早位点消费）" },
                { value: "latest", label: "latest（仅消费最新消息）" },
                { value: "none", label: "none（无位点或越界直接报错）" },
              ]}
            />
          </div>
        )}

        {isJsonMode && (
          <div>
            <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
              数组拆行路径 1→N (kafka.records_path)
            </div>
            <Input
              size="small"
              style={{ fontFamily: "var(--rcdc-mono, monospace)", fontSize: 12 }}
              value={params["kafka.records_path"] || ""}
              onChange={(e) => onChangeKey("kafka.records_path", e.target.value)}
              placeholder="留空单对象；数组包填 $.data[*] 或 $[*]"
              allowClear
            />
          </div>
        )}

        {isJsonMode && mode === "realtime" && (
          <>
            <div>
              <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
                操作类型路径 (kafka.op_path)
              </div>
              <Input
                size="small"
                style={{ fontFamily: "var(--rcdc-mono, monospace)", fontSize: 12 }}
                value={params["kafka.op_path"] || ""}
                onChange={(e) => onChangeKey("kafka.op_path", e.target.value)}
                placeholder="可选，如 $.meta.op 或 $.is_deleted"
                allowClear
              />
            </div>
            <div>
              <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
                删除标识值 (kafka.delete_values)
              </div>
              <Input
                size="small"
                style={{ fontFamily: "var(--rcdc-mono, monospace)", fontSize: 12 }}
                value={params["kafka.delete_values"] || ""}
                onChange={(e) => onChangeKey("kafka.delete_values", e.target.value)}
                placeholder="默认 delete,d,true（逗号分隔）"
                allowClear
              />
            </div>
            <div>
              <div style={{ fontSize: 12, color: "var(--rcdc-text-muted, #64748b)", marginBottom: 4 }}>
                业务事件时间路径 (kafka.event_time_path)
              </div>
              <Input
                size="small"
                style={{ fontFamily: "var(--rcdc-mono, monospace)", fontSize: 12 }}
                value={params["kafka.event_time_path"] || ""}
                onChange={(e) => onChangeKey("kafka.event_time_path", e.target.value)}
                placeholder="可选，如 $.event_time（ms/s/RFC3339）"
                allowClear
              />
            </div>
          </>
        )}
      </div>

      <Typography.Text type="secondary" style={{ fontSize: 11.5 }}>
        {isJsonMode
          ? "提示：在字段映射中可使用标准 JSONPath 提取任意嵌套字段（如 $.order.buyer.name、$.items[0].sku、$['a.b'] 或 $ 保留整包），也可通过「导入 JSON / JSON Schema」一键展平。"
          : "当前使用标准 CDC 信封格式（Canal / Debezium），将自动解析库表名、增删改操作类型与行字段。"}
      </Typography.Text>
    </div>
  );
};
