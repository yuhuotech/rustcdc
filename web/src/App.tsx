import React from "react";
import { Spin } from "antd";
import { Navigate, Route, Routes } from "react-router-dom";
import { AppLayout } from "./components/AppLayout";
import { useAuth } from "./context/AuthContext";
import { TabsProvider } from "./context/TabsContext";
import { InstallWizardPage } from "./pages/InstallWizardPage";
import { LoginPage } from "./pages/LoginPage";

export const App: React.FC = () => {
  const { loading, setupRequired, user, initialized } = useAuth();

  if (loading) {
    return (
      <div style={{ height: "100vh", display: "flex", alignItems: "center", justifyContent: "center" }}>
        <Spin size="large" tip="正在加载 RustCDC 控制台..." />
      </div>
    );
  }

  return (
    <Routes>
      <Route
        path="/install"
        element={setupRequired ? <InstallWizardPage /> : <Navigate to="/" replace />}
      />
      <Route
        path="/login"
        element={
          setupRequired ? (
            <Navigate to="/install" replace />
          ) : user ? (
            <Navigate to="/" replace />
          ) : (
            <LoginPage />
          )
        }
      />
      <Route
        path="/*"
        element={
          setupRequired ? (
            <Navigate to="/install" replace />
          ) : !initialized || !user ? (
            <Navigate to="/login" replace />
          ) : (
            <TabsProvider>
              <AppLayout />
            </TabsProvider>
          )
        }
      />
    </Routes>
  );
};

export default App;
