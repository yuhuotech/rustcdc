import React, { useMemo } from "react";
import { DatePicker } from "antd";
import type { SizeType } from "antd/es/config-provider/SizeContext";
import dayjs, { type Dayjs } from "dayjs";

/**
 * Normalizes a millisecond timestamp (or numeric string) down to whole-second precision
 * (`timestamp_ms % 1000 === 0`) so backend Binlog/offset lookup always receives clean seconds.
 */
export function normalizeTimestampToSecondMs(
  raw: number | string | null | undefined,
): number | null {
  if (raw === null || raw === undefined || raw === "") return null;
  const num = typeof raw === "number" ? raw : Number(String(raw).trim());
  if (!Number.isFinite(num) || num <= 0) return null;
  return Math.floor(num / 1000) * 1000;
}

export interface DateTimeSecondPickerProps {
  value?: number | string | null;
  onChange?: (timestampMs: number | null) => void;
  size?: SizeType;
  placeholder?: string;
  disabled?: boolean;
  allowClear?: boolean;
  style?: React.CSSProperties;
  className?: string;
}

/**
 * Date + time (to-the-second) selector backed by whole-second millisecond timestamps.
 * Displays `YYYY-MM-DD HH:mm:ss` to users without exposing milliseconds or raw epoch numbers.
 */
export const DateTimeSecondPicker: React.FC<DateTimeSecondPickerProps> = ({
  value,
  onChange,
  size,
  placeholder = "选择日期时间",
  disabled,
  allowClear = true,
  style,
  className,
}) => {
  const dayjsValue = useMemo<Dayjs | null>(() => {
    const ms = normalizeTimestampToSecondMs(value);
    if (ms === null) return null;
    const d = dayjs(ms);
    return d.isValid() ? d : null;
  }, [value]);

  const presets = useMemo(
    () => [
      { label: "此刻", value: () => dayjs().millisecond(0) },
      { label: "1 小时前", value: () => dayjs().subtract(1, "hour").millisecond(0) },
      { label: "今日零点", value: () => dayjs().startOf("day") },
    ],
    [],
  );

  return (
    <DatePicker
      showTime={{ format: "HH:mm:ss" }}
      format="YYYY-MM-DD HH:mm:ss"
      value={dayjsValue}
      onChange={(next) => {
        if (!next || !next.isValid()) {
          onChange?.(null);
          return;
        }
        onChange?.(next.millisecond(0).valueOf());
      }}
      presets={presets}
      size={size}
      placeholder={placeholder}
      disabled={disabled}
      allowClear={allowClear}
      style={style}
      className={className}
    />
  );
};
