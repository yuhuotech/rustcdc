import "@ant-design/v5-patch-for-react-19";
import React, { useMemo } from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { ConfigProvider, App as AntdApp, theme as antdTheme, type ThemeConfig } from "antd";
import App from "./App";
import { AuthProvider } from "./context/AuthContext";
import { ThemeProvider, useTheme } from "./context/ThemeContext";
import { I18nProvider, useI18n } from "./i18n";
import "./styles/app.css";

function buildThemeConfig(isDark: boolean): ThemeConfig {
  return {
    algorithm: isDark ? antdTheme.darkAlgorithm : antdTheme.defaultAlgorithm,
    token: {
      colorPrimary: isDark ? "#3b82f6" : "#2563eb",
      colorInfo: isDark ? "#3b82f6" : "#2563eb",
      colorSuccess: isDark ? "#22c55e" : "#16a34a",
      colorWarning: isDark ? "#f59e0b" : "#d97706",
      colorError: isDark ? "#ef4444" : "#dc2626",
      colorText: isDark ? "#e2e8f0" : "#0f172a",
      colorTextSecondary: isDark ? "#94a3b8" : "#475569",
      colorTextTertiary: "#64748b",
      colorBorder: isDark ? "#26354d" : "#dbe2ec",
      colorBorderSecondary: isDark ? "#1c2940" : "#edf1f7",
      colorBgLayout: isDark ? "#0b1120" : "#f4f6f9",
      colorBgContainer: isDark ? "#111a2e" : "#ffffff",
      ...(isDark
        ? {
            colorBgElevated: "#162238",
            colorFillTertiary: "#172338",
            colorFillSecondary: "#1d2c46",
          }
        : {}),
      borderRadius: 7,
      borderRadiusLG: 12,
      borderRadiusSM: 6,
      fontSize: 13,
      controlHeight: 30,
      controlHeightSM: 26,
      controlHeightLG: 38,
      fontFamily:
        "'Inter', -apple-system, BlinkMacSystemFont, 'SF Pro Text', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', sans-serif",
    },
    components: {
      Layout: {
        siderBg: isDark ? "#080e1c" : "#0b1426",
        headerBg: isDark ? "#0f172a" : "rgba(255, 255, 255, 0.92)",
        headerHeight: 54,
        bodyBg: isDark ? "#0b1120" : "#f4f6f9",
      },
      Menu: {
        darkItemBg: "transparent",
        darkSubMenuItemBg: "transparent",
        darkItemColor: "rgba(203, 213, 225, 0.84)",
        darkItemHoverBg: "rgba(148, 163, 184, 0.11)",
        darkItemHoverColor: "#f8fafc",
        darkItemSelectedBg: "rgba(37, 99, 235, 0.24)",
        darkItemSelectedColor: "#ffffff",
        darkGroupTitleColor: "rgba(148, 163, 184, 0.56)",
        itemBorderRadius: 7,
        itemMarginInline: 8,
        itemMarginBlock: 2,
        itemHeight: 34,
        fontSize: 13,
        iconSize: 14,
      },
      Card: {
        borderRadiusLG: 12,
        paddingLG: 18,
        headerFontSize: 14,
        headerFontSizeSM: 13,
        headerHeight: 46,
        headerHeightSM: 40,
      },
      Table: {
        headerBg: isDark ? "#152136" : "#f8fafc",
        headerColor: isDark ? "#94a3b8" : "#475569",
        headerBorderRadius: 8,
        headerSplitColor: "transparent",
        borderColor: isDark ? "#1d2b42" : "#eef2f6",
        rowHoverBg: isDark ? "#18263f" : "#f8fafc",
        cellPaddingBlock: 10,
        cellPaddingInline: 14,
        cellPaddingBlockMD: 10,
        cellPaddingInlineMD: 14,
        cellPaddingBlockSM: 8,
        cellPaddingInlineSM: 12,
        cellFontSize: 13,
        cellFontSizeMD: 13,
        cellFontSizeSM: 12.5,
      },
      Form: {
        itemMarginBottom: 14,
        verticalLabelPadding: "0 0 5px",
        labelColor: isDark ? "#cbd5e1" : "#334155",
        labelFontSize: 12.5,
      },
      Button: {
        fontWeight: 500,
        controlHeight: 30,
        controlHeightSM: 26,
        contentFontSize: 12.5,
        contentFontSizeSM: 12,
        borderRadius: 6,
        borderRadiusSM: 6,
        defaultBorderColor: isDark ? "#2b3c56" : "#d5dde8",
        defaultColor: isDark ? "#e2e8f0" : "#1e293b",
        ...(isDark ? { defaultBg: "#162238" } : {}),
        defaultShadow: isDark ? "none" : "0 1px 2px rgba(15, 23, 42, 0.03)",
        primaryShadow: isDark
          ? "0 1px 3px rgba(59, 130, 246, 0.35)"
          : "0 1px 2px rgba(37, 99, 235, 0.2)",
        paddingInline: 11,
        paddingInlineSM: 8,
      },
      Input: {
        activeShadow: isDark
          ? "0 0 0 3px rgba(59, 130, 246, 0.22)"
          : "0 0 0 3px rgba(37, 99, 235, 0.12)",
        hoverBorderColor: isDark ? "#475569" : "#94a3b8",
      },
      InputNumber: {
        activeShadow: isDark
          ? "0 0 0 3px rgba(59, 130, 246, 0.22)"
          : "0 0 0 3px rgba(37, 99, 235, 0.12)",
        hoverBorderColor: isDark ? "#475569" : "#94a3b8",
      },
      Select: {
        optionSelectedBg: isDark ? "rgba(59, 130, 246, 0.22)" : "#eff6ff",
        optionActiveBg: isDark ? "#1e2e4a" : "#f8fafc",
      },
      Tag: {
        borderRadiusSM: 6,
        defaultBg: isDark ? "#1e293b" : "#f1f5f9",
        defaultColor: isDark ? "#cbd5e1" : "#334155",
      },
      Modal: {
        borderRadiusLG: 14,
        titleFontSize: 15,
      },
      Drawer: {
        paddingLG: 22,
      },
      Tabs: {
        titleFontSize: 13.5,
        horizontalItemPadding: "10px 0",
        horizontalItemGutter: 24,
      },
      Descriptions: {
        labelBg: isDark ? "#152136" : "#f8fafc",
        fontSize: 13,
      },
      Statistic: {
        titleFontSize: 12.5,
        contentFontSize: 24,
      },
    },
  };
}

const ThemedRoot: React.FC = () => {
  const { resolvedTheme } = useTheme();
  const { localeMeta } = useI18n();
  const themeConfig = useMemo(() => buildThemeConfig(resolvedTheme === "dark"), [resolvedTheme]);

  return (
    <ConfigProvider locale={localeMeta.antdLocale} direction={localeMeta.dir} theme={themeConfig}>
      <AntdApp>
        <BrowserRouter>
          <AuthProvider>
            <App />
          </AuthProvider>
        </BrowserRouter>
      </AntdApp>
    </ConfigProvider>
  );
};

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <I18nProvider>
      <ThemeProvider>
        <ThemedRoot />
      </ThemeProvider>
    </I18nProvider>
  </React.StrictMode>,
);
