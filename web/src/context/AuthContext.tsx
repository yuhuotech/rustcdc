import React, { createContext, useContext, useEffect, useState, useCallback } from "react";
import { api, clearTokens, getAccessToken, getSavedProjectId, saveProjectId } from "../api/client";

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
  refreshAuth: () => Promise<void>;
  logout: () => Promise<void>;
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
  refreshAuth: async () => {},
  logout: async () => {},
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

  const refreshAuth = useCallback(async () => {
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
        setUser(null);
        return;
      }

      if (!getAccessToken()) {
        setUser(null);
        return;
      }

      const me = await api.get<CurrentUser>("/api/v1/auth/me");
      setUser(me);
      if (me.projects && me.projects.length > 0) {
        const saved = getSavedProjectId();
        const valid = me.projects.find((p) => p.id === saved);
        const chosen = valid ? valid.id : me.projects[0].id;
        setCurrentProjectIdState(chosen);
        saveProjectId(chosen);
      }
    } catch {
      setUser(null);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    refreshAuth();
  }, [refreshAuth]);

  const logout = useCallback(async () => {
    try {
      await api.post("/api/v1/auth/logout", {});
    } catch {
      // ignore
    }
    clearTokens();
    setUser(null);
  }, []);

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
      }}
    >
      {children}
    </AuthContext.Provider>
  );
};

export function useAuth() {
  return useContext(AuthContext);
}
