import { getAccessToken, tryRefreshAccessToken } from "../api/client";

export interface StreamLogItem {
  id: number;
  level: string;
  message: string;
  logged_at: string;
}

export interface LogStreamOptions {
  projectId: number;
  runId: number;
  afterId?: number;
  level?: string;
  keyword?: string;
  onBatch: (items: StreamLogItem[], lastId: number) => void;
  onError?: (err: Error) => void;
  onEnd?: () => void;
}

/**
 * Consumes `/api/v1/projects/{pid}/runs/{run_id}/logs/stream` using `fetch` + ReadableStream
 * so `Authorization: Bearer <token>` is sent cleanly (native EventSource cannot attach headers).
 * Returns an abort function to stop streaming immediately.
 */
export function subscribeRunLogsStream(opts: LogStreamOptions): () => void {
  const controller = new AbortController();
  const qs = new URLSearchParams();
  if (opts.afterId && opts.afterId > 0) qs.set("after_id", String(opts.afterId));
  if (opts.level) qs.set("level", opts.level);
  if (opts.keyword) qs.set("keyword", opts.keyword);

  const url = `/api/v1/projects/${opts.projectId}/runs/${opts.runId}/logs/stream${
    qs.toString() ? `?${qs.toString()}` : ""
  }`;

  (async () => {
    try {
      const headers: Record<string, string> = {
        Accept: "text/event-stream",
      };
      const token = getAccessToken();
      if (token) headers.Authorization = `Bearer ${token}`;

      let resp = await fetch(url, {
        method: "GET",
        headers,
        signal: controller.signal,
      });
      if (resp.status === 401) {
        const nextToken = await tryRefreshAccessToken();
        if (controller.signal.aborted) return;
        if (nextToken) {
          headers.Authorization = `Bearer ${nextToken}`;
          resp = await fetch(url, {
            method: "GET",
            headers,
            signal: controller.signal,
          });
        }
      }
      if (controller.signal.aborted) return;
      if (!resp.ok || !resp.body) {
        throw new Error(`日志流连接失败 (HTTP ${resp.status})`);
      }

      const reader = resp.body.getReader();
      const decoder = new TextDecoder("utf-8");
      let buffer = "";

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        // SSE events are separated by blank lines (\n\n or \r\n\r\n)
        const parts = buffer.split(/\r?\n\r?\n/);
        buffer = parts.pop() || "";

        for (const block of parts) {
          const lines = block.split(/\r?\n/);
          const dataLines: string[] = [];
          for (const line of lines) {
            if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).trimStart());
            }
          }
          if (dataLines.length === 0) continue;
          try {
            const payload = JSON.parse(dataLines.join("\n"));
            const items: StreamLogItem[] = Array.isArray(payload?.items) ? payload.items : [];
            const lastId: number = typeof payload?.last_id === "number" ? payload.last_id : 0;
            if (items.length > 0 && !controller.signal.aborted) {
              opts.onBatch(items, lastId);
            }
          } catch {
            // ignore keepalive / non-JSON comment chunks
          }
        }
      }
      if (!controller.signal.aborted) {
        opts.onEnd?.();
      }
    } catch (e: any) {
      if (e?.name === "AbortError" || controller.signal.aborted) return;
      opts.onError?.(e instanceof Error ? e : new Error(String(e)));
    }
  })();

  return () => {
    controller.abort();
  };
}
