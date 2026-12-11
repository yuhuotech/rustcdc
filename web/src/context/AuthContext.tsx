import React, { createContext, useContext, useEffect, useState, useCallback } from "react";
import {
  api,
  clearProjectId,
  clearTokens,
  getAccessToken,
  getRefreshToken,
  getSavedProjectId,
  saveProjectId,
  setOnUnauthorized,
} from "../api/client";

const WORKSPACE_TABS_STORAGE_KEY = "rustcdc_workspace_tabs_v1";

function clearClientSessionState() {
  clearProjectId();
  try {
    sessionStorage.removeItem(WORKSPACE_TABS_STORAGE_KEY);
  } catch {
    // ignore storage errors
  }
}

export interface ProjectSummary {
  id: number;
  code: string;
  name: string;
  description?: string | null;
  role_code: string;
  permissions: string[];
}

export interface CurrentUser {
  id: number;
  username: string;
  display_name: string;
  email?: string | null;
  is_super_admin: boolean;
  system_permissions: string[];
  projects: ProjectSummary[];
}

interface AuthContextValue {
  loading: boolean;
  setupRequired: boolean;
  initialized: boolean;
  dbDialect: string;
  schemaVersion: string | null;
  version: string;
  user: CurrentUser | null;
  currentProjectId: number | null;
  setCurrentProjectId: (pid: number) => void;
  refreshAuth: () => Promise<boolean>;
  logout: () => Promise<void>;
  hasSystemPerm: (code: string) => boolean;
  hasProjectPerm: (code: string, projectId?: number | null) => boolean;
}

const AuthContext = createContext<AuthContextValue>({
  loading: true,
  setupRequired: false,
  initialized: true,
  dbDialect: "sqlite",
  schemaVersion: null,
  version: "0.1.0",
  user: null,
  currentProjectId: null,
  setCurrentProjectId: () => {},
  refreshAuth: async () => false,
  logout: async () => {},
  hasSystemPerm: () => false,
  hasProjectPerm: () => false,
});

export const AuthProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [loading, setLoading] = useState(true);
  const [setupRequired, setSetupRequired] = useState(false);
  const [initialized, setInitialized] = useState(true);
  const [dbDialect, setDbDialect] = useState("sqlite");
  const [schemaVersion, setSchemaVersion] = useState<string | null>(null);
  const [version, setVersion] = useState("0.1.0");
  const [user, setUser] = useState<CurrentUser | null>(null);
  const [currentProjectId, setCurrentProjectIdState] = useState<number | null>(getSavedProjectId());

  const setCurrentProjectId = useCallback((pid: number) => {
    setCurrentProjectIdState(pid);
    saveProjectId(pid);
  }, []);

  const clearAuthState = useCallback(() => {
    setUser(null);
    setCurrentProjectIdState(null);
    clearClientSessionState();
  }, []);

  const refreshAuth = useCallback(async (): Promise<boolean> => {
    try {
      const status = await api.get<{
        setup_required?: boolean;
        initialized: boolean;
        version: string;
        db_dialect: string;
        schema_version?: string | null;
      }>("/api/v1/auth/status");
      const needSetup = Boolean(status.setup_required);
      setSetupRequired(needSetup);
      setInitialized(status.initialized);
      setDbDialect(status.db_dialect || "sqlite");
      setSchemaVersion(status.schema_version ?? null);
      setVersion(status.version || "0.1.0");

      if (needSetup || !status.initialized) {
        clearAuthState();
        return false;
      }

      if (!getAccessToken()) {
        clearAuthState();
        return false;
      }

      const me = await api.get<CurrentUser>("/api/v1/auth/me");
      setUser(me);
      if (me.projects && me.projects.length > 0) {
        const saved = getSavedProjectId();
        const valid = me.projects.find((p) => p.id === saved);
        const chosen = valid ? valid.id : me.projects[0].id;
        setCurrentProjectIdState(chosen);
        saveProjectId(chosen);
      } else {
        setCurrentProjectIdState(null);
        clearProjectId();
      }
      return true;
    } catch {
      clearAuthState();
      return false;
    } finally {
      setLoading(false);
    }
  }, [clearAuthState]);

  useEffect(() => {
    setOnUnauthorized(() => clearAuthState());
    return () => setOnUnauthorized(null);
  }, [clearAuthState]);

  useEffect(() => {
    refreshAuth();
  }, [refreshAuth]);

  const logout = useCallback(async () => {
    try {
      const rt = getRefreshToken();
      await api.post("/api/v1/auth/logout", rt ? { refresh_token: rt } : null);
    } catch {
      // ignore
    }
    clearTokens();
    clearAuthState();
  }, [clearAuthState]);

  const hasSystemPerm = useCallback(
    (code: string) => {
      if (!user) return false;
      if (user.is_super_admin) return true;
      const perms = user.system_permissions || [];
      return perms.includes("*") || perms.includes(code);
    },
    [user],
  );

  const hasProjectPerm = useCallback(
    (code: string, projectId?: number | null) => {
      if (!user) return false;
      if (hasSystemPerm(code)) return true;
      const pid = projectId ?? currentProjectId;
      if (!pid) return false;
      const proj = (user.projects || []).find((p) => p.id === pid);
      if (!proj) return false;
      const perms = proj.permissions || [];
      return perms.includes("*") || perms.includes(code);
    },
    [user, currentProjectId, hasSystemPerm],
  );

  return (
    <AuthContext.Provider
      value={{
        loading,
        setupRequired,
        initialized,
        dbDialect,
        schemaVersion,
        version,
        user,
        currentProjectId,
        setCurrentProjectId,
        refreshAuth,
        logout,
        hasSystemPerm,
        hasProjectPerm,
      }}
    >
      {children}
    </AuthContext.Provider>
  );
};

export function useAuth() {
  return useContext(AuthContext);
}
