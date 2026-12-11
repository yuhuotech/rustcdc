function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

function parseDate(ts?: string | number | null): Date | null {
  if (ts === null || ts === undefined || ts === "") return null;
  const d = new Date(ts);
  return Number.isNaN(d.getTime()) ? null : d;
}

/**
 * Formats an RFC3339 UTC timestamp or epoch milliseconds into local time `YYYY-MM-DD HH:mm:ss`.
 */
export function formatLocalDateTime(ts?: string | number | null, fallback = "-"): string {
  if (ts === null || ts === undefined || ts === "") return fallback;
  const d = parseDate(ts);
  if (!d) return String(ts).slice(0, 19).replace("T", " ");
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
}

/**
 * Formats an RFC3339 UTC timestamp or epoch milliseconds into local time `MM-DD HH:mm`.
 */
export function formatLocalMonthDayTime(ts?: string | number | null, fallback = "-"): string {
  if (ts === null || ts === undefined || ts === "") return fallback;
  const d = parseDate(ts);
  if (!d) return String(ts).slice(5, 16).replace("T", " ");
  return `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
}

/**
 * Formats an RFC3339 UTC timestamp or epoch milliseconds into local clock time `HH:mm:ss`.
 */
export function formatLocalClock(ts?: string | number | null, fallback = ""): string {
  if (ts === null || ts === undefined || ts === "") return fallback;
  const d = parseDate(ts);
  if (!d) {
    const raw = String(ts);
    const tIdx = raw.indexOf("T");
    if (tIdx > 0 && raw.length >= tIdx + 9) return raw.slice(tIdx + 1, tIdx + 9);
    return raw.slice(-8);
  }
  return `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
}
