import React, {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { translate, type MessageKey, type TranslationVars } from "../i18n";
import { useAuth } from "./AuthContext";

export type TabKind =
  | "overview"
  | "datasources"
  | "realtime"
  | "realtime_editor"
  | "offline"
  | "reconcile"
  | "lineage"
  | "runs"
  | "cluster"
  | "alerts"
  | "audit"
  | "iam"
  | "settings";

export type DataTopic = "realtime_tasks" | "datasources" | "cluster" | "alerts";

export interface WorkspaceTab {
  key: string;
  path: string;
  kind: TabKind;
  title: string;
  closable: boolean;
  refreshNonce: number;
  meta?: {
    taskId?: number;
    taskName?: string;
    customTitle?: string;
  };
}

export interface NavMeta {
  path: string;
  kind: TabKind;
  groupKey: MessageKey;
  titleKey: MessageKey;
  closable: boolean;
}

export const STATIC_NAV_META: NavMeta[] = [
  { path: "/", kind: "overview", groupKey: "nav.group.workspace", titleKey: "nav.overview", closable: false },
  { path: "/datasources", kind: "datasources", groupKey: "nav.group.integration", titleKey: "nav.datasources", closable: true },
  { path: "/realtime", kind: "realtime", groupKey: "nav.group.integration", titleKey: "nav.realtime", closable: true },
  { path: "/offline", kind: "offline", groupKey: "nav.group.integration", titleKey: "nav.offline", closable: true },
  { path: "/reconcile", kind: "reconcile", groupKey: "nav.group.integration", titleKey: "nav.reconcile", closable: true },
  { path: "/lineage", kind: "lineage", groupKey: "nav.group.integration", titleKey: "nav.lineage", closable: true },
  { path: "/runs", kind: "runs", groupKey: "nav.group.integration", titleKey: "nav.runs", closable: true },
  { path: "/cluster", kind: "cluster", groupKey: "nav.group.ops", titleKey: "nav.cluster", closable: true },
  { path: "/alerts", kind: "alerts", groupKey: "nav.group.ops", titleKey: "nav.alerts", closable: true },
  { path: "/audit", kind: "audit", groupKey: "nav.group.ops", titleKey: "nav.audit", closable: true },
  { path: "/iam", kind: "iam", groupKey: "nav.group.system", titleKey: "nav.iam", closable: true },
  { path: "/settings", kind: "settings", groupKey: "nav.group.system", titleKey: "nav.settings", closable: true },
];

export function getTabDisplayTitle(
  tab: WorkspaceTab,
  t: (key: MessageKey, vars?: TranslationVars) => string,
): string {
  const staticMatch = STATIC_NAV_META.find((m) => m.path === tab.path);
  if (staticMatch) {
    return t(staticMatch.titleKey);
  }
  if (tab.path === "/realtime/new") {
    return tab.meta?.customTitle || t("tabs.newRealtimeTask");
  }
  const editMatch = tab.path.match(/^\/realtime\/edit\/(\d+)$/);
  if (editMatch) {
    if (tab.meta?.customTitle) {
      return tab.meta.customTitle;
    }
    const taskId = tab.meta?.taskId ?? Number(editMatch[1]);
    return tab.meta?.taskName
      ? t("tabs.editTaskName", { name: tab.meta.taskName })
      : t("tabs.editTaskId", { id: taskId });
  }
  return tab.title;
}

const HOME_TAB: WorkspaceTab = {
  key: "/",
  path: "/",
  kind: "overview",
  title: translate("nav.overview"),
  closable: false,
  refreshNonce: 0,
};

const STORAGE_KEY = "rustcdc_workspace_tabs_v1";

export function resolveTabFromPath(
  rawPath: string,
  customTitle?: string,
  customMeta?: WorkspaceTab["meta"],
): WorkspaceTab | null {
  const path = rawPath === "" ? "/" : rawPath;
  const staticMatch = STATIC_NAV_META.find((m) => m.path === path);
  if (staticMatch) {
    return {
      key: staticMatch.path,
      path: staticMatch.path,
      kind: staticMatch.kind,
      title: customTitle || translate(staticMatch.titleKey),
      closable: staticMatch.closable,
      refreshNonce: 0,
    };
  }
  if (path === "/realtime/new") {
    return {
      key: "/realtime/new",
      path: "/realtime/new",
      kind: "realtime_editor",
      title: customTitle || translate("tabs.newRealtimeTask"),
      closable: true,
      refreshNonce: 0,
      meta: customMeta,
    };
  }
  const editMatch = path.match(/^\/realtime\/edit\/(\d+)$/);
  if (editMatch) {
    const taskId = Number(editMatch[1]);
    return {
      key: `/realtime/edit/${taskId}`,
      path: `/realtime/edit/${taskId}`,
      kind: "realtime_editor",
      title:
        customTitle ||
        (customMeta?.taskName
          ? translate("tabs.editTaskName", { name: customMeta.taskName })
          : translate("tabs.editTaskId", { id: taskId })),
      closable: true,
      refreshNonce: 0,
      meta: { taskId, taskName: customMeta?.taskName },
    };
  }
  return null;
}

function loadSavedTabs(): WorkspaceTab[] {
  try {
    const raw = sessionStorage.getItem(STORAGE_KEY);
    if (!raw) return [HOME_TAB];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [HOME_TAB];
    const valid: WorkspaceTab[] = [HOME_TAB];
    const seen = new Set<string>(["/"]);
    for (const item of parsed) {
      if (!item || typeof item.path !== "string" || seen.has(item.path)) continue;
      // Always refresh static nav titles from STATIC_NAV_META so menu renames take effect immediately
      const isStatic = STATIC_NAV_META.some((m) => m.path === item.path);
      const resolved = resolveTabFromPath(
        item.path,
        isStatic ? undefined : item.title,
        item.meta,
      );
      if (resolved) {
        seen.add(resolved.key);
        valid.push(resolved);
      }
    }
    return valid;
  } catch {
    return [HOME_TAB];
  }
}

interface TabsContextValue {
  tabs: WorkspaceTab[];
  activeKey: string;
  dataRevision: Record<DataTopic, number>;
  openTab: (path: string, customTitle?: string, meta?: WorkspaceTab["meta"]) => void;
  openRealtimeCreateTab: () => void;
  openRealtimeEditTab: (task: { id: number; name?: string }) => void;
  activateTab: (key: string) => void;
  closeTab: (key: string, fallbackPath?: string) => void;
  refreshTab: (key: string) => void;
  closeOtherTabs: (key: string) => void;
  closeLeftTabs: (key: string) => void;
  closeRightTabs: (key: string) => void;
  closeAllTabs: () => void;
  updateTabTitle: (key: string, title: string) => void;
  notifyDataChanged: (topic: DataTopic) => void;
}

const TabsContext = createContext<TabsContextValue>({
  tabs: [HOME_TAB],
  activeKey: "/",
  dataRevision: { realtime_tasks: 0, datasources: 0, cluster: 0, alerts: 0 },
  openTab: () => {},
  openRealtimeCreateTab: () => {},
  openRealtimeEditTab: () => {},
  activateTab: () => {},
  closeTab: () => {},
  refreshTab: () => {},
  closeOtherTabs: () => {},
  closeLeftTabs: () => {},
  closeRightTabs: () => {},
  closeAllTabs: () => {},
  updateTabTitle: () => {},
  notifyDataChanged: () => {},
});

interface TabActivityValue {
  tabKey: string;
  isActive: boolean;
}

export const TabActivityContext = createContext<TabActivityValue>({
  tabKey: "/",
  isActive: true,
});

export function useTabActive(): boolean {
  return useContext(TabActivityContext).isActive;
}

export function useTabKey(): string {
  return useContext(TabActivityContext).tabKey;
}

export function useTabs() {
  return useContext(TabsContext);
}

export const TabsProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const location = useLocation();
  const navigate = useNavigate();
  const { user, currentProjectId } = useAuth();

  const [tabs, setTabs] = useState<WorkspaceTab[]>(() => {
    const restored = loadSavedTabs();
    const cur = resolveTabFromPath(location.pathname);
    if (cur && !restored.some((t) => t.key === cur.key)) {
      return [...restored, cur];
    }
    return restored;
  });

  const [activeKey, setActiveKey] = useState<string>(() => {
    const cur = resolveTabFromPath(location.pathname);
    return cur ? cur.key : "/";
  });

  const [dataRevision, setDataRevision] = useState<Record<DataTopic, number>>({
    realtime_tasks: 0,
    datasources: 0,
    cluster: 0,
    alerts: 0,
  });

  const pendingMetaRef = useRef<{ path: string; title?: string; meta?: WorkspaceTab["meta"] } | null>(
    null,
  );
  const prevProjectIdRef = useRef<number | null>(currentProjectId);
  const tabsRef = useRef<WorkspaceTab[]>(tabs);
  tabsRef.current = tabs;

  // Sync URL route changes (including navigate() calls from inside any page) into Tabs
  useEffect(() => {
    const pending =
      pendingMetaRef.current && pendingMetaRef.current.path === location.pathname
        ? pendingMetaRef.current
        : null;
    if (pending) pendingMetaRef.current = null;

    const resolved = resolveTabFromPath(location.pathname, pending?.title, pending?.meta);
    if (!resolved) {
      if (location.pathname !== "/login" && location.pathname !== "/install") {
        navigate("/", { replace: true });
      }
      return;
    }

    setTabs((prev) => {
      const idx = prev.findIndex((t) => t.key === resolved.key);
      if (idx >= 0) {
        if (pending?.title && prev[idx].title !== pending.title) {
          const next = [...prev];
          next[idx] = { ...next[idx], title: pending.title, meta: pending.meta ?? next[idx].meta };
          return next;
        }
        return prev;
      }
      return [...prev, resolved];
    });
    setActiveKey(resolved.key);
  }, [location.pathname]);

  // Persist open tabs in sessionStorage only while authenticated; reset in-memory tabs idempotently on logout
  useEffect(() => {
    if (!user) {
      tabsRef.current = [HOME_TAB];
      setTabs((prev) => (prev.length === 1 && prev[0].key === "/" ? prev : [HOME_TAB]));
      setActiveKey((prev) => (prev === "/" ? prev : "/"));
      try {
        sessionStorage.removeItem(STORAGE_KEY);
      } catch {
        // ignore storage issues
      }
      return;
    }
    try {
      const serializable = tabs.map((t) => ({
        path: t.path,
        title: t.title,
        meta: t.meta,
      }));
      sessionStorage.setItem(STORAGE_KEY, JSON.stringify(serializable));
    } catch {
      // ignore storage quota issues
    }
  }, [tabs, user]);

  // Close dynamic task editor tabs when switching workspace project so cross-project edits never collide
  useEffect(() => {
    if (
      prevProjectIdRef.current !== null &&
      currentProjectId !== null &&
      prevProjectIdRef.current !== currentProjectId
    ) {
      setTabs((prev) => {
        const cleaned = prev.filter((t) => t.kind !== "realtime_editor");
        return cleaned.length > 0 ? cleaned : [HOME_TAB];
      });
      if (activeKey.startsWith("/realtime/")) {
        setActiveKey("/realtime");
        navigate("/realtime", { replace: true });
      }
    }
    prevProjectIdRef.current = currentProjectId;
  }, [activeKey, currentProjectId, navigate]);

  const openTab = useCallback(
    (path: string, customTitle?: string, meta?: WorkspaceTab["meta"]) => {
      pendingMetaRef.current = { path, title: customTitle, meta };
      if (location.pathname === path) {
        const resolved = resolveTabFromPath(path, customTitle, meta);
        if (resolved) {
          setTabs((prev) =>
            prev.some((t) => t.key === resolved.key) ? prev : [...prev, resolved],
          );
          setActiveKey(resolved.key);
        }
      } else {
        navigate(path);
      }
    },
    [location.pathname, navigate],
  );

  const openRealtimeCreateTab = useCallback(() => {
    openTab("/realtime/new", translate("tabs.newRealtimeTask"));
  }, [openTab]);

  const openRealtimeEditTab = useCallback(
    (task: { id: number; name?: string }) => {
      const title = task.name
        ? translate("tabs.editTaskName", { name: task.name })
        : translate("tabs.editTaskId", { id: task.id });
      openTab(`/realtime/edit/${task.id}`, title, { taskId: task.id, taskName: task.name });
    },
    [openTab],
  );

  const activateTab = useCallback(
    (key: string) => {
      const target = tabs.find((t) => t.key === key);
      if (!target) return;
      setActiveKey(target.key);
      if (location.pathname !== target.path) {
        navigate(target.path);
      }
    },
    [location.pathname, navigate, tabs],
  );

  const closeTab = useCallback(
    (key: string, fallbackPath?: string) => {
      const prev = tabsRef.current;
      const idx = prev.findIndex((t) => t.key === key);
      if (idx < 0 || !prev[idx].closable) return;
      const next = prev.filter((t) => t.key !== key);
      let nextTabs = next;
      let nextTarget: WorkspaceTab | null = null;
      if (activeKey === key) {
        if (fallbackPath) {
          const existingFallback = next.find((t) => t.key === fallbackPath);
          if (existingFallback) {
            nextTarget = existingFallback;
          } else {
            const resolvedFallback = resolveTabFromPath(fallbackPath);
            if (resolvedFallback) {
              nextTabs = [...next, resolvedFallback];
              nextTarget = resolvedFallback;
            }
          }
        }
        if (!nextTarget) {
          nextTarget = next[idx] || next[idx - 1] || HOME_TAB;
        }
      }
      tabsRef.current = nextTabs;
      setTabs(nextTabs);
      if (nextTarget) {
        setActiveKey(nextTarget.key);
        navigate(nextTarget.path);
      }
    },
    [activeKey, navigate],
  );

  const refreshTab = useCallback((key: string) => {
    setTabs((prev) =>
      prev.map((t) => (t.key === key ? { ...t, refreshNonce: t.refreshNonce + 1 } : t)),
    );
  }, []);

  const closeOtherTabs = useCallback(
    (key: string) => {
      const prev = tabsRef.current;
      const nextTabs = prev.filter((t) => !t.closable || t.key === key);
      const target = nextTabs.find((t) => t.key === key) || HOME_TAB;
      tabsRef.current = nextTabs;
      setTabs(nextTabs);
      setActiveKey(target.key);
      if (location.pathname !== target.path) {
        navigate(target.path);
      }
    },
    [location.pathname, navigate],
  );

  const closeLeftTabs = useCallback(
    (key: string) => {
      const prev = tabsRef.current;
      const idx = prev.findIndex((t) => t.key === key);
      if (idx <= 0) return;
      const kept = prev.filter((t, i) => !t.closable || i >= idx);
      tabsRef.current = kept;
      setTabs(kept);
      if (!kept.some((t) => t.key === activeKey)) {
        const target = kept.find((t) => t.key === key) || HOME_TAB;
        setActiveKey(target.key);
        navigate(target.path);
      }
    },
    [activeKey, navigate],
  );

  const closeRightTabs = useCallback(
    (key: string) => {
      const prev = tabsRef.current;
      const idx = prev.findIndex((t) => t.key === key);
      if (idx < 0) return;
      const kept = prev.filter((t, i) => !t.closable || i <= idx);
      tabsRef.current = kept;
      setTabs(kept);
      if (!kept.some((t) => t.key === activeKey)) {
        const target = kept.find((t) => t.key === key) || HOME_TAB;
        setActiveKey(target.key);
        navigate(target.path);
      }
    },
    [activeKey, navigate],
  );

  const closeAllTabs = useCallback(() => {
    setTabs([HOME_TAB]);
    setActiveKey("/");
    if (location.pathname !== "/") {
      navigate("/");
    }
  }, [location.pathname, navigate]);

  const updateTabTitle = useCallback((key: string, title: string) => {
    const nextCustom = title.trim() || undefined;
    setTabs((prev) =>
      prev.map((t) =>
        t.key === key && (t.title !== title || t.meta?.customTitle !== nextCustom)
          ? {
              ...t,
              title: title || t.title,
              meta: { ...t.meta, customTitle: nextCustom },
            }
          : t,
      ),
    );
  }, []);

  const notifyDataChanged = useCallback((topic: DataTopic) => {
    setDataRevision((prev) => ({ ...prev, [topic]: prev[topic] + 1 }));
  }, []);

  const value = useMemo(
    () => ({
      tabs,
      activeKey,
      dataRevision,
      openTab,
      openRealtimeCreateTab,
      openRealtimeEditTab,
      activateTab,
      closeTab,
      refreshTab,
      closeOtherTabs,
      closeLeftTabs,
      closeRightTabs,
      closeAllTabs,
      updateTabTitle,
      notifyDataChanged,
    }),
    [
      tabs,
      activeKey,
      dataRevision,
      openTab,
      openRealtimeCreateTab,
      openRealtimeEditTab,
      activateTab,
      closeTab,
      refreshTab,
      closeOtherTabs,
      closeLeftTabs,
      closeRightTabs,
      closeAllTabs,
      updateTabTitle,
      notifyDataChanged,
    ],
  );

  return <TabsContext.Provider value={value}>{children}</TabsContext.Provider>;
};
