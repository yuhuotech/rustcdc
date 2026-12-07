import React from "react";
import { Spin } from "antd";
import { Navigate, Route, Routes } from "react-router-dom";
import { AppLayout } from "./components/AppLayout";
import { useAuth } from "./context/AuthContext";
import { AlertsPage } from "./pages/AlertsPage";
import { AuditPage } from "./pages/AuditPage";
import { ClusterPage } from "./pages/ClusterPage";
import { DataSourcesPage } from "./pages/DataSourcesPage";
import { IamPage } from "./pages/IamPage";
import { LoginPage } from "./pages/LoginPage";
import { OfflinePage } from "./pages/OfflinePage";
import { OverviewPage } from "./pages/OverviewPage";
import { RealtimePage } from "./pages/RealtimePage";
import { ReconcileCenterPage } from "./pages/ReconcileCenterPage";
import { RunsPage } from "./pages/RunsPage";
import { SettingsOpenApiPage } from "./pages/SettingsOpenApiPage";

export const App: React.FC = () => {
  const { loading, user, initialized } = useAuth();

  if (loading) {
    return (
      <div style={{ height: "100vh", display: "flex", alignItems: "center", justifyContent: "center" }}>
        <Spin size="large" tip="正在加载 RustCDC 控制台..." />
      </div>
    );
  }

  return (
    <Routes>
      <Route path="/login" element={user ? <Navigate to="/" replace /> : <LoginPage />} />
      <Route
        path="/"
        element={
          !initialized || !user ? <Navigate to="/login" replace /> : <AppLayout />
        }
      >
        <Route index element={<OverviewPage />} />
        <Route path="datasources" element={<DataSourcesPage />} />
        <Route path="realtime" element={<RealtimePage />} />
        <Route path="offline" element={<OfflinePage />} />
        <Route path="reconcile" element={<ReconcileCenterPage />} />
        <Route path="runs" element={<RunsPage />} />
        <Route path="cluster" element={<ClusterPage />} />
        <Route path="alerts" element={<AlertsPage />} />
        <Route path="audit" element={<AuditPage />} />
        <Route path="iam" element={<IamPage />} />
        <Route path="settings" element={<SettingsOpenApiPage />} />
      </Route>
      <Route path="*" element={<Navigate to="/" replace />} />
    </Routes>
  );
};

export default App;
