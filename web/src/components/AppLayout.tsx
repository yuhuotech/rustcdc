import React, { useEffect, useMemo, useRef, useState } from "react";
import {
  AlertOutlined,
  AppstoreOutlined,
  AuditOutlined,
  CheckOutlined,
  CloseOutlined,
  ClusterOutlined,
  DashboardOutlined,
  DatabaseOutlined,
  DesktopOutlined,
  DownOutlined,
  EditOutlined,
  FileTextOutlined,
  GlobalOutlined,
  KeyOutlined,
  LogoutOutlined,
  MenuFoldOutlined,
  MenuUnfoldOutlined,
  MoonOutlined,
  PartitionOutlined,
  ReconciliationOutlined,
  ReloadOutlined,
  ScheduleOutlined,
  SettingOutlined,
  SunOutlined,
  SyncOutlined,
  TeamOutlined,
  UserOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Divider,
  Dropdown,
  Form,
  Input,
  Layout,
  Menu,
  Modal,
  Select,
  Tooltip,
} from "antd";
import type { MenuProps } from "antd";
import { useNavigate } from "react-router-dom";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";
import { useTheme, type ThemeMode } from "../context/ThemeContext";
import {
  getTabDisplayTitle,
  STATIC_NAV_META,
  TabActivityContext,
  useTabs,
  type TabKind,
  type WorkspaceTab,
} from "../context/TabsContext";
import { useI18n, type MessageKey } from "../i18n";
import { AlertsPage } from "../pages/AlertsPage";
import { AuditPage } from "../pages/AuditPage";
import { ClusterPage } from "../pages/ClusterPage";
import { DataSourcesPage } from "../pages/DataSourcesPage";
import { IamPage } from "../pages/IamPage";
import { LineagePage } from "../pages/LineagePage";
import { OfflinePage } from "../pages/OfflinePage";
import { OverviewPage } from "../pages/OverviewPage";
import { RealtimeEditorTabPage } from "../pages/RealtimeEditorTabPage";
import { RealtimePage } from "../pages/RealtimePage";
import { ReconcileCenterPage } from "../pages/ReconcileCenterPage";
import { RunsPage } from "../pages/RunsPage";
import { SettingsOpenApiPage } from "../pages/SettingsOpenApiPage";
import { RustCdcLogo } from "./RustCdcLogo";

const { Header, Sider, Content } = Layout;

const NAV_GROUP_KEYS: MessageKey[] = [
  "nav.group.workspace",
  "nav.group.integration",
  "nav.group.ops",
  "nav.group.system",
];

const THEME_MODE_OPTIONS: {
  value: ThemeMode;
  labelKey: MessageKey;
  icon: React.ReactNode;
}[] = [
  { value: "system", labelKey: "theme.system", icon: <DesktopOutlined /> },
  { value: "light", labelKey: "theme.light", icon: <SunOutlined /> },
  { value: "dark", labelKey: "theme.dark", icon: <MoonOutlined /> },
];

function getTabIcon(kind: TabKind): React.ReactNode {
  switch (kind) {
    case "overview":
      return <DashboardOutlined />;
    case "datasources":
      return <DatabaseOutlined />;
    case "realtime":
      return <SyncOutlined />;
    case "realtime_editor":
      return <EditOutlined />;
    case "offline":
      return <ScheduleOutlined />;
    case "reconcile":
      return <ReconciliationOutlined />;
    case "lineage":
      return <PartitionOutlined />;
    case "runs":
      return <FileTextOutlined />;
    case "cluster":
      return <ClusterOutlined />;
    case "alerts":
      return <AlertOutlined />;
    case "audit":
      return <AuditOutlined />;
    case "iam":
      return <TeamOutlined />;
    case "settings":
      return <SettingOutlined />;
  }
}

function renderTabPage(tab: WorkspaceTab): React.ReactNode {
  switch (tab.kind) {
    case "overview":
      return <OverviewPage />;
    case "datasources":
      return <DataSourcesPage />;
    case "realtime":
      return <RealtimePage />;
    case "realtime_editor":
      return <RealtimeEditorTabPage taskId={tab.meta?.taskId} />;
    case "offline":
      return <OfflinePage />;
    case "reconcile":
      return <ReconcileCenterPage />;
    case "lineage":
      return <LineagePage />;
    case "runs":
      return <RunsPage />;
    case "cluster":
      return <ClusterPage />;
    case "alerts":
      return <AlertsPage />;
    case "audit":
      return <AuditPage />;
    case "iam":
      return <IamPage />;
    case "settings":
      return <SettingsOpenApiPage />;
  }
}

export const AppLayout: React.FC = () => {
  const { user, currentProjectId, setCurrentProjectId, logout, dbDialect, version } = useAuth();
  const { mode: themeMode, setMode: setThemeMode } = useTheme();
  const { locale, localeMeta, supportedLocales, setLocale, t } = useI18n();
  const [themeMenuOpen, setThemeMenuOpen] = useState(false);
  const [langMenuOpen, setLangMenuOpen] = useState(false);
  const [userMenuOpen, setUserMenuOpen] = useState(false);
  const displayName = user?.display_name || user?.username || "";
  const currentThemeOpt =
    THEME_MODE_OPTIONS.find((opt) => opt.value === themeMode) || THEME_MODE_OPTIONS[0];
  const {
    tabs,
    activeKey,
    openTab,
    activateTab,
    closeTab,
    refreshTab,
    closeOtherTabs,
    closeLeftTabs,
    closeRightTabs,
    closeAllTabs,
  } = useTabs();
  const navigate = useNavigate();
  const { message } = AntdApp.useApp();
  const [collapsed, setCollapsed] = useState(false);
  const [pwdOpen, setPwdOpen] = useState(false);
  const [pwdForm] = Form.useForm();
  const [savingPwd, setSavingPwd] = useState(false);
  const tabScrollRef = useRef<HTMLDivElement | null>(null);

  // Keep active tab scrolled into view smoothly
  useEffect(() => {
    const container = tabScrollRef.current;
    if (!container) return;
    const activeEl = container.querySelector<HTMLElement>('[data-tab-active="true"]');
    if (activeEl) {
      activeEl.scrollIntoView({ behavior: "smooth", block: "nearest", inline: "nearest" });
    }
  }, [activeKey, tabs.length]);

  // Highlight parent menu item when inside a dynamic realtime task editor tab
  const selectedMenuKey = activeKey.startsWith("/realtime/") ? "/realtime" : activeKey;

  const menuItems: MenuProps["items"] = useMemo(() => {
    if (collapsed) {
      return STATIC_NAV_META.map((item) => ({
        key: item.path,
        icon: getTabIcon(item.kind),
        label: t(item.titleKey),
      }));
    }
    return NAV_GROUP_KEYS.map((groupKey) => ({
      type: "group" as const,
      key: `grp:${groupKey}`,
      label: t(groupKey),
      children: STATIC_NAV_META.filter((item) => item.groupKey === groupKey).map((item) => ({
        key: item.path,
        icon: getTabIcon(item.kind),
        label: t(item.titleKey),
      })),
    }));
  }, [collapsed, t]);

  const buildTabContextMenu = (targetTab: WorkspaceTab): MenuProps["items"] => {
    const idx = tabs.findIndex((tItem) => tItem.key === targetTab.key);
    const hasClosableLeft = tabs.slice(0, idx).some((tItem) => tItem.closable);
    const hasClosableRight = tabs.slice(idx + 1).some((tItem) => tItem.closable);
    const hasOtherClosable = tabs.some((tItem) => tItem.closable && tItem.key !== targetTab.key);
    const hasAnyClosable = tabs.some((tItem) => tItem.closable);

    return [
      {
        key: "refresh",
        icon: <ReloadOutlined />,
        label: t("tabs.refreshCurrent"),
        onClick: () => refreshTab(targetTab.key),
      },
      { type: "divider" },
      {
        key: "close",
        icon: <CloseOutlined />,
        label: t("tabs.closeCurrent"),
        disabled: !targetTab.closable,
        onClick: () => closeTab(targetTab.key),
      },
      {
        key: "close-other",
        label: t("tabs.closeOther"),
        disabled: !hasOtherClosable,
        onClick: () => closeOtherTabs(targetTab.key),
      },
      {
        key: "close-left",
        label: t("tabs.closeLeft"),
        disabled: !hasClosableLeft,
        onClick: () => closeLeftTabs(targetTab.key),
      },
      {
        key: "close-right",
        label: t("tabs.closeRight"),
        disabled: !hasClosableRight,
        onClick: () => closeRightTabs(targetTab.key),
      },
      { type: "divider" },
      {
        key: "close-all",
        label: t("tabs.closeAll"),
        danger: true,
        disabled: !hasAnyClosable,
        onClick: () => closeAllTabs(),
      },
    ];
  };

  const activeTabObj = tabs.find((tItem) => tItem.key === activeKey) || tabs[0];

  const handleChangePwd = async () => {
    let vals: any;
    try {
      vals = await pwdForm.validateFields();
    } catch {
      return;
    }
    setSavingPwd(true);
    try {
      await api.put("/api/v1/auth/password", {
        old_password: vals.old_password,
        new_password: vals.new_password,
      });
      message.success(t("header.pwdSuccess"));
      setPwdOpen(false);
      pwdForm.resetFields();
      await logout();
      navigate("/login");
    } catch (e: any) {
      message.error(e.message || t("header.pwdFailed"));
    } finally {
      setSavingPwd(false);
    }
  };

  return (
    <Layout style={{ minHeight: "100vh" }}>
      <Sider
        collapsible
        collapsed={collapsed}
        onCollapse={setCollapsed}
        trigger={null}
        width={180}
        collapsedWidth={58}
        theme="dark"
        className="rustcdc-sider"
        style={{
          position: "sticky",
          top: 0,
          height: "100vh",
          overflow: "hidden",
        }}
      >
        <div className="rustcdc-sider-inner">
          <div
            className="rustcdc-logo"
            style={{
              justifyContent: collapsed ? "center" : "flex-start",
              padding: collapsed ? "0" : "0 14px",
              cursor: "pointer",
            }}
            onClick={() => openTab("/")}
          >
            <RustCdcLogo size={25} />
            {!collapsed && (
              <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.15 }}>
                <span style={{ fontSize: 14.5, fontWeight: 700, letterSpacing: "0.2px" }}>
                  Rust<span style={{ color: "#38BDF8" }}>CDC</span>
                </span>
                <span style={{ fontSize: 10, color: "rgba(148, 163, 184, 0.76)", fontWeight: 400 }}>
                  Data Integration
                </span>
              </div>
            )}
          </div>

          <div className="rustcdc-sider-menu-wrap">
            <Menu
              theme="dark"
              mode="inline"
              selectedKeys={[selectedMenuKey]}
              items={menuItems}
              onClick={({ key }) => openTab(key)}
            />
          </div>

          {!collapsed && (
            <div className="rustcdc-sider-footer">
              <span>v{version}</span>
              <span style={{ color: "rgba(148, 163, 184, 0.52)" }}>Apache-2.0</span>
            </div>
          )}
        </div>
      </Sider>

      <Layout style={{ minWidth: 0 }}>
        {/* Compact Top Bar (46px): Collapse + Workspace Switcher | DB Pill + User Menu */}
        <Header className="rustcdc-header">
          <div style={{ display: "flex", alignItems: "center", gap: 10, minWidth: 0 }}>
            <Tooltip title={collapsed ? t("header.expandSidebar") : t("header.collapseSidebar")}>
              <button
                type="button"
                className="rustcdc-header-collapse-btn"
                onClick={() => setCollapsed((v) => !v)}
              >
                {collapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />}
              </button>
            </Tooltip>

            <div style={{ width: 1, height: 15, background: "var(--rcdc-border)" }} />

            <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
              <AppstoreOutlined style={{ color: "#64748b", fontSize: 13 }} />
              <Select
                size="small"
                variant="filled"
                style={{ width: 136 }}
                popupMatchSelectWidth={220}
                value={currentProjectId ?? undefined}
                onChange={(v) => setCurrentProjectId(v)}
                optionLabelProp="title"
                options={(user?.projects || []).map((p) => ({
                  value: p.id,
                  title: p.name,
                  label: (
                    <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 8 }}>
                      <span style={{ overflow: "hidden", textOverflow: "ellipsis" }}>{p.name}</span>
                      <span style={{ fontSize: 11, color: "#94a3b8" }}>{p.code}</span>
                    </div>
                  ),
                }))}
                dropdownRender={(menu) => (
                  <>
                    {menu}
                    <Divider style={{ margin: "6px 0" }} />
                    <div style={{ padding: "2px 4px 4px" }}>
                      <Button
                        type="text"
                        size="small"
                        block
                        icon={<SettingOutlined />}
                        style={{ textAlign: "left", color: "#2563eb", fontSize: 12 }}
                        onClick={() => {
                          openTab("/iam");
                          window.setTimeout(() => {
                            window.dispatchEvent(new CustomEvent("rustcdc:iam-tab", { detail: "projects" }));
                          }, 20);
                        }}
                      >
                        {t("header.manageWorkspaces")}
                      </Button>
                    </div>
                  </>
                )}
                placeholder={t("header.workspacePlaceholder")}
              />
            </div>
          </div>

          <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <Tooltip title={t("header.dbEngineTooltip")}>
              <span className="rustcdc-header-db-pill" style={{ height: 24, marginRight: 2 }}>
                <span className="rustcdc-header-db-dot" />
                {dbDialect.toUpperCase()}
              </span>
            </Tooltip>

            <Dropdown
              open={themeMenuOpen}
              onOpenChange={setThemeMenuOpen}
              trigger={["click"]}
              placement="bottomRight"
              overlayStyle={{ minWidth: "auto" }}
              dropdownRender={() => (
                <div className="rustcdc-theme-popover" role="menu" aria-label={t("theme.ariaLabel")}>
                  {THEME_MODE_OPTIONS.map((opt) => {
                    const active = themeMode === opt.value;
                    return (
                      <button
                        key={opt.value}
                        type="button"
                        role="menuitemradio"
                        aria-checked={active}
                        className={`rustcdc-theme-option ${active ? "rustcdc-theme-option--active" : ""}`}
                        onClick={() => {
                          setThemeMode(opt.value);
                          setThemeMenuOpen(false);
                        }}
                      >
                        <span className="rustcdc-theme-option-icon">{opt.icon}</span>
                        <span className="rustcdc-theme-option-label">{t(opt.labelKey)}</span>
                        <span className="rustcdc-theme-option-check">
                          {active && <CheckOutlined />}
                        </span>
                      </button>
                    );
                  })}
                </div>
              )}
            >
              <Tooltip
                title={`${t("theme.ariaLabel")} · ${t(currentThemeOpt.labelKey)}`}
                open={themeMenuOpen ? false : undefined}
              >
                <button
                  type="button"
                  className={`rustcdc-header-icon-btn ${themeMenuOpen ? "rustcdc-header-icon-btn--open" : ""}`}
                  aria-label={t("theme.tooltip")}
                >
                  {currentThemeOpt.icon}
                </button>
              </Tooltip>
            </Dropdown>

            <Dropdown
              open={langMenuOpen}
              onOpenChange={setLangMenuOpen}
              trigger={["click"]}
              placement="bottomRight"
              overlayStyle={{ minWidth: "auto" }}
              dropdownRender={() => (
                <div className="rustcdc-theme-popover" role="menu" aria-label={t("lang.ariaLabel")}>
                  {supportedLocales.map((item) => {
                    const active = locale === item.code;
                    return (
                      <button
                        key={item.code}
                        type="button"
                        role="menuitemradio"
                        aria-checked={active}
                        className={`rustcdc-theme-option ${active ? "rustcdc-theme-option--active" : ""}`}
                        onClick={() => {
                          setLocale(item.code);
                          setLangMenuOpen(false);
                        }}
                      >
                        <span className="rustcdc-theme-option-label">{item.label}</span>
                        <span className="rustcdc-theme-option-check">
                          {active && <CheckOutlined />}
                        </span>
                      </button>
                    );
                  })}
                </div>
              )}
            >
              <Tooltip
                title={`${t("lang.ariaLabel")} · ${localeMeta.label}`}
                open={langMenuOpen ? false : undefined}
              >
                <button
                  type="button"
                  className={`rustcdc-header-icon-btn ${langMenuOpen ? "rustcdc-header-icon-btn--open" : ""}`}
                  aria-label={t("lang.tooltip")}
                >
                  <GlobalOutlined />
                </button>
              </Tooltip>
            </Dropdown>

            <div style={{ width: 1, height: 14, background: "var(--rcdc-border)", margin: "0 3px" }} />

            <Dropdown
              open={userMenuOpen}
              onOpenChange={setUserMenuOpen}
              trigger={["click"]}
              placement="bottomRight"
              menu={{
                items: [
                  {
                    key: "profile",
                    disabled: true,
                    label: (
                      <div style={{ padding: "2px 0", lineHeight: 1.4 }}>
                        <div style={{ fontWeight: 600, color: "var(--rcdc-text)" }}>
                          {displayName}
                        </div>
                        <div style={{ fontSize: 12, color: "#64748b" }}>
                          @{user?.username}
                          {user?.is_super_admin ? ` · ${t("header.superAdmin")}` : ""}
                        </div>
                      </div>
                    ),
                  },
                  { type: "divider" },
                  {
                    key: "pwd",
                    icon: <KeyOutlined />,
                    label: t("header.changePassword"),
                    onClick: () => {
                      setUserMenuOpen(false);
                      setPwdOpen(true);
                    },
                  },
                  { type: "divider" },
                  {
                    key: "logout",
                    icon: <LogoutOutlined />,
                    label: t("header.logout"),
                    danger: true,
                    onClick: async () => {
                      setUserMenuOpen(false);
                      await logout();
                      navigate("/login");
                    },
                  },
                ],
              }}
            >
              <Tooltip title={displayName} open={userMenuOpen ? false : undefined}>
                <button
                  type="button"
                  className={`rustcdc-user-avatar-btn ${userMenuOpen ? "rustcdc-user-avatar-btn--open" : ""}`}
                  aria-label={displayName}
                >
                  <UserOutlined />
                </button>
              </Tooltip>
            </Dropdown>
          </div>
        </Header>

        {/* Multi-Tab Workbench Bar (36px) */}
        <div className="rustcdc-tabbar">
          <div
            ref={tabScrollRef}
            className="rustcdc-tabbar-scroll"
            onWheel={(e) => {
              if (tabScrollRef.current && Math.abs(e.deltaY) > Math.abs(e.deltaX)) {
                tabScrollRef.current.scrollLeft += e.deltaY;
              }
            }}
          >
            {tabs.map((tab) => {
              const isActive = tab.key === activeKey;
              const tabTitle = getTabDisplayTitle(tab, t);
              return (
                <Dropdown
                  key={tab.key}
                  trigger={["contextMenu"]}
                  menu={{ items: buildTabContextMenu(tab) }}
                >
                  <div
                    role="tab"
                    aria-selected={isActive}
                    data-tab-active={isActive ? "true" : "false"}
                    title={tabTitle}
                    className={`rustcdc-tab-item ${isActive ? "rustcdc-tab-item--active" : ""}`}
                    onClick={() => activateTab(tab.key)}
                    onAuxClick={(e) => {
                      if (e.button === 1 && tab.closable) {
                        e.preventDefault();
                        closeTab(tab.key);
                      }
                    }}
                  >
                    {tab.kind === "realtime_editor" ? (
                      <span className="rustcdc-tab-dot" />
                    ) : (
                      <span className="rustcdc-tab-icon">{getTabIcon(tab.kind)}</span>
                    )}
                    <span className="rustcdc-tab-label">{tabTitle}</span>
                    {tab.closable && (
                      <button
                        type="button"
                        className="rustcdc-tab-close"
                        aria-label={t("tabs.closeAria", { title: tabTitle })}
                        onClick={(e) => {
                          e.stopPropagation();
                          closeTab(tab.key);
                        }}
                      >
                        <CloseOutlined />
                      </button>
                    )}
                  </div>
                </Dropdown>
              );
            })}
          </div>

          <div className="rustcdc-tabbar-actions">
            <Tooltip title={t("tabs.refreshTooltip")}>
              <button
                type="button"
                className="rustcdc-tabbar-tool-btn"
                onClick={() => activeTabObj && refreshTab(activeTabObj.key)}
              >
                <ReloadOutlined />
              </button>
            </Tooltip>
            <Dropdown
              placement="bottomRight"
              menu={{ items: activeTabObj ? buildTabContextMenu(activeTabObj) : [] }}
            >
              <button type="button" className="rustcdc-tabbar-tool-btn" title={t("tabs.moreActions")}>
                <DownOutlined style={{ fontSize: 11 }} />
              </button>
            </Dropdown>
          </div>
        </div>

        {/* Keep-Alive Multi-Tab Workspace Content */}
        <Content className="rustcdc-content">
          <div className="rustcdc-content-inner">
            {tabs.map((tab) => {
              const isActive = tab.key === activeKey;
              return (
                <TabActivityContext.Provider
                  key={`${tab.key}:${tab.refreshNonce}`}
                  value={{ tabKey: tab.key, isActive }}
                >
                  <div style={{ display: isActive ? "block" : "none" }}>
                    {renderTabPage(tab)}
                  </div>
                </TabActivityContext.Provider>
              );
            })}
          </div>
        </Content>
      </Layout>

      <Modal
        title={t("header.pwdModalTitle")}
        width={420}
        open={pwdOpen}
        onCancel={() => setPwdOpen(false)}
        onOk={handleChangePwd}
        confirmLoading={savingPwd}
      >
        <Form form={pwdForm} layout="vertical" requiredMark={false}>
          <Form.Item
            name="old_password"
            label={t("header.oldPassword")}
            rules={[{ required: true, message: t("header.oldPasswordRequired") }]}
          >
            <Input.Password placeholder={t("header.oldPasswordPlaceholder")} />
          </Form.Item>
          <Form.Item
            name="new_password"
            label={t("header.newPassword")}
            rules={[{ required: true, min: 6, message: t("header.newPasswordRequired") }]}
            style={{ marginBottom: 0 }}
          >
            <Input.Password placeholder={t("header.newPasswordPlaceholder")} />
          </Form.Item>
        </Form>
      </Modal>
    </Layout>
  );
};
