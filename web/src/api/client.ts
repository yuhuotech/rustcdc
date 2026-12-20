import { getActiveLocale } from "../i18n/registry";

const ACCESS_KEY = "rustcdc_access_token";
const REFRESH_KEY = "rustcdc_refresh_token";
const PROJECT_KEY = "rustcdc_current_project_id";

export function getAccessToken(): string | null {
  return localStorage.getItem(ACCESS_KEY);
}

export function getRefreshToken(): string | null {
  return localStorage.getItem(REFRESH_KEY);
}

let sessionEpoch = 0;

export function saveTokens(access: string, refresh?: string) {
  sessionEpoch += 1;
  localStorage.setItem(ACCESS_KEY, access);
  if (refresh) localStorage.setItem(REFRESH_KEY, refresh);
}

export function clearTokens() {
  sessionEpoch += 1;
  refreshPromise = null;
  localStorage.removeItem(ACCESS_KEY);
  localStorage.removeItem(REFRESH_KEY);
}

export function getSavedProjectId(): number | null {
  const raw = localStorage.getItem(PROJECT_KEY);
  if (!raw) return null;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : null;
}

export function saveProjectId(pid: number) {
  localStorage.setItem(PROJECT_KEY, String(pid));
}

export function clearProjectId() {
  localStorage.removeItem(PROJECT_KEY);
}

export class ApiError extends Error {
  status: number;
  code?: string;
  constructor(status: number, message: string, code?: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

let onUnauthorizedCallback: (() => void) | null = null;

export function setOnUnauthorized(cb: (() => void) | null) {
  onUnauthorizedCallback = cb;
}

let refreshPromise: Promise<string | null> | null = null;

export async function tryRefreshAccessToken(): Promise<string | null> {
  const rt = getRefreshToken();
  if (!rt) {
    clearTokens();
    onUnauthorizedCallback?.();
    return null;
  }
  if (!refreshPromise) {
    const startEpoch = sessionEpoch;
    let inFlight: Promise<string | null> | null = null;
    inFlight = (async () => {
      try {
        const resp = await fetch("/api/v1/auth/refresh", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ refresh_token: rt }),
        });
        // Abort if logout() or a new login occurred while refresh was in flight.
        if (sessionEpoch !== startEpoch) {
          return null;
        }
        if (resp.status === 401 || resp.status === 403) {
          clearTokens();
          onUnauthorizedCallback?.();
          return null;
        }
        if (!resp.ok) {
          return null;
        }
        const data = await resp.json();
        if (sessionEpoch !== startEpoch) {
          return null;
        }
        saveTokens(data.access_token, data.refresh_token);
        return data.access_token as string;
      } finally {
        if (refreshPromise === inFlight) {
          refreshPromise = null;
        }
      }
    })();
    refreshPromise = inFlight;
  }
  return refreshPromise;
}

export async function apiFetch<T = any>(
  path: string,
  options: RequestInit = {},
  retryOn401 = true,
): Promise<T> {
  const headers = new Headers(options.headers || {});
  if (!headers.has("Accept-Language")) {
    headers.set("Accept-Language", getActiveLocale());
  }
  if (options.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const token = getAccessToken();
  if (token && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${token}`);
  }

  const resp = await fetch(path, { ...options, headers });
  if (
    resp.status === 401 &&
    retryOn401 &&
    !path.includes("/auth/login") &&
    !path.includes("/auth/logout") &&
    !path.includes("/auth/refresh")
  ) {
    const nextToken = await tryRefreshAccessToken();
    if (nextToken) {
      headers.set("Authorization", `Bearer ${nextToken}`);
      const retryResp = await fetch(path, { ...options, headers });
      return parseResponse<T>(retryResp);
    }
  }
  return parseResponse<T>(resp);
}

async function parseResponse<T>(resp: Response): Promise<T> {
  const text = await resp.text();
  let data: any = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!resp.ok) {
    const msg = data?.detail || data?.message || `HTTP ${resp.status}`;
    throw new ApiError(resp.status, msg, data?.code);
  }
  return data as T;
}

export const api = {
  get: <T = any>(path: string) => apiFetch<T>(path, { method: "GET" }),
  post: <T = any>(path: string, body?: any) =>
    apiFetch<T>(path, {
      method: "POST",
      body: body === undefined ? undefined : JSON.stringify(body),
    }),
  put: <T = any>(path: string, body?: any) =>
    apiFetch<T>(path, {
      method: "PUT",
      body: body === undefined ? undefined : JSON.stringify(body),
    }),
  delete: <T = any>(path: string) => apiFetch<T>(path, { method: "DELETE" }),
};
