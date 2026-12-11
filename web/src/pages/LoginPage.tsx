import React, { useEffect, useState } from "react";
import {
  CheckOutlined,
  ClusterOutlined,
  DatabaseOutlined,
  GlobalOutlined,
  LockOutlined,
  MailOutlined,
  SafetyOutlined,
  ThunderboltOutlined,
  UserOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Col,
  Divider,
  Dropdown,
  Form,
  Input,
  Row,
  Space,
  Tooltip,
  Typography,
} from "antd";
import { useNavigate } from "react-router-dom";
import { api, saveTokens } from "../api/client";
import { RustCdcLogo } from "../components/RustCdcLogo";
import { useAuth } from "../context/AuthContext";
import { useI18n } from "../i18n";

export const LoginPage: React.FC = () => {
  const { initialized, dbDialect, version, refreshAuth } = useAuth();
  const { locale, localeMeta, supportedLocales, setLocale, t } = useI18n();
  const navigate = useNavigate();
  const { message } = AntdApp.useApp();
  const [submitting, setSubmitting] = useState(false);
  const [ssoProviders, setSsoProviders] = useState<any[]>([]);
  const [langMenuOpen, setLangMenuOpen] = useState(false);

  // Handle OIDC SSO callback tokens returned in URL fragment (#sso_access=...&sso_refresh=...)
  useEffect(() => {
    const hash = window.location.hash;
    if (hash && hash.includes("sso_access=")) {
      const params = new URLSearchParams(hash.slice(1));
      const acc = params.get("sso_access");
      const ref = params.get("sso_refresh") || undefined;
      if (acc) {
        saveTokens(acc, ref);
        window.history.replaceState(null, "", window.location.pathname);
        refreshAuth().then((ok) => {
          if (ok) {
            message.success(t("login.ssoSuccess"));
            navigate("/", { replace: true });
          } else {
            message.error(t("login.authFailed"));
          }
        });
      }
    }
  }, [message, navigate, refreshAuth, t]);

  useEffect(() => {
    if (!initialized) return;
    api
      .get("/api/v1/auth/sso/providers")
      .then((res) => setSsoProviders(res.items || []))
      .catch(() => setSsoProviders([]));
  }, [initialized]);

  const onFinish = async (vals: any) => {
    setSubmitting(true);
    try {
      if (!initialized) {
        const res = await api.post("/api/v1/auth/setup", {
          username: vals.username,
          password: vals.password,
          display_name: vals.display_name || t("login.displayNameDefault"),
          email: vals.email,
        });
        saveTokens(res.access_token, res.refresh_token);
        message.success(t("login.initSuccess"));
      } else {
        const res = await api.post("/api/v1/auth/login", {
          username: vals.username,
          password: vals.password,
        });
        saveTokens(res.access_token, res.refresh_token);
        message.success(t("login.signInSuccess"));
      }
      await refreshAuth();
      navigate("/");
    } catch (e: any) {
      message.error(e.message || t("login.authFailed"));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="rustcdc-entry-shell">
      <div className="rustcdc-split-card rustcdc-split-card--login">
        {/* Left Brand Showcase Panel */}
        <div className="rustcdc-split-aside rustcdc-split-aside--login">
          <div>
            <RustCdcLogo
              size={46}
              showWordmark
              subtitle={t("login.heroSubtitle")}
              theme="dark"
            />

            <div
              style={{
                marginTop: 32,
                display: "flex",
                flexDirection: "column",
                gap: 20,
              }}
            >
              <div className="rustcdc-aside-feature">
                <div className="rustcdc-aside-feature-icon" style={{ color: "#fb923c", background: "rgba(249,115,22,0.14)", borderColor: "rgba(249,115,22,0.28)" }}>
                  <ThunderboltOutlined />
                </div>
                <div>
                  <div style={{ fontWeight: 600, fontSize: 14, color: "#f8fafc" }}>
                    {t("login.feature1Title")}
                  </div>
                  <div style={{ fontSize: 12, color: "rgba(203, 213, 225, 0.72)", marginTop: 3, lineHeight: 1.55 }}>
                    {t("login.feature1Desc")}
                  </div>
                </div>
              </div>

              <div className="rustcdc-aside-feature">
                <div className="rustcdc-aside-feature-icon">
                  <DatabaseOutlined />
                </div>
                <div>
                  <div style={{ fontWeight: 600, fontSize: 14, color: "#f8fafc" }}>
                    {t("login.feature2Title")}
                  </div>
                  <div style={{ fontSize: 12, color: "rgba(203, 213, 225, 0.72)", marginTop: 3, lineHeight: 1.55 }}>
                    {t("login.feature2Desc")}
                  </div>
                </div>
              </div>

              <div className="rustcdc-aside-feature">
                <div className="rustcdc-aside-feature-icon" style={{ color: "#34d399", background: "rgba(52,211,153,0.12)", borderColor: "rgba(52,211,153,0.25)" }}>
                  <ClusterOutlined />
                </div>
                <div>
                  <div style={{ fontWeight: 600, fontSize: 14, color: "#f8fafc" }}>
                    {t("login.feature3Title")}
                  </div>
                  <div style={{ fontSize: 12, color: "rgba(203, 213, 225, 0.72)", marginTop: 3, lineHeight: 1.55 }}>
                    {t("login.feature3Desc")}
                  </div>
                </div>
              </div>
            </div>
          </div>

          <div
            style={{
              marginTop: 28,
              paddingTop: 18,
              borderTop: "1px solid rgba(148, 163, 184, 0.16)",
              display: "flex",
              flexWrap: "wrap",
              gap: 8,
            }}
          >
            <span className="rustcdc-aside-pill">v{version}</span>
            <span className="rustcdc-aside-pill">
              {t("login.metaDb", { dialect: dbDialect.toUpperCase() })}
            </span>
            <span className="rustcdc-aside-pill">Apache-2.0</span>
          </div>
        </div>

        {/* Right Form Panel */}
        <div className="rustcdc-split-main rustcdc-split-main--login" style={{ position: "relative" }}>
          <div style={{ position: "absolute", top: 18, right: 20 }}>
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
          </div>

          <div style={{ marginBottom: 24 }}>
            <Typography.Title level={3} style={{ margin: 0, color: "var(--rcdc-text)" }}>
              {initialized ? t("login.signInTitle") : t("login.initAdminTitle")}
            </Typography.Title>
            <Typography.Text type="secondary" style={{ fontSize: 13, display: "block", marginTop: 6 }}>
              {initialized ? t("login.signInDesc") : t("login.initAdminDesc")}
            </Typography.Text>
          </div>

          <Form layout="vertical" onFinish={onFinish} requiredMark={false}>
            {!initialized ? (
              <>
                <Row gutter={14}>
                  <Col xs={24} sm={12}>
                    <Form.Item
                      name="username"
                      label={t("login.adminUsername")}
                      rules={[{ required: true, min: 3, message: t("login.adminUsernameMin") }]}
                      initialValue="admin"
                    >
                      <Input size="large" prefix={<UserOutlined />} placeholder="admin" />
                    </Form.Item>
                  </Col>
                  <Col xs={24} sm={12}>
                    <Form.Item
                      name="display_name"
                      label={t("login.displayName")}
                      initialValue={t("login.displayNameDefault")}
                    >
                      <Input size="large" placeholder={t("login.displayNameDefault")} />
                    </Form.Item>
                  </Col>
                </Row>

                <Row gutter={14}>
                  <Col xs={24} sm={12}>
                    <Form.Item
                      name="password"
                      label={t("login.adminPassword")}
                      rules={[{ required: true, min: 6, message: t("login.adminPasswordMin") }]}
                    >
                      <Input.Password
                        size="large"
                        prefix={<LockOutlined />}
                        placeholder={t("login.adminPasswordPlaceholder")}
                      />
                    </Form.Item>
                  </Col>
                  <Col xs={24} sm={12}>
                    <Form.Item name="email" label={t("login.email")}>
                      <Input size="large" prefix={<MailOutlined />} placeholder="admin@example.com" />
                    </Form.Item>
                  </Col>
                </Row>
              </>
            ) : (
              <>
                <Form.Item
                  name="username"
                  label={t("login.username")}
                  rules={[{ required: true, min: 3, message: t("login.usernameRequired") }]}
                >
                  <Input size="large" prefix={<UserOutlined />} placeholder={t("login.usernamePlaceholder")} />
                </Form.Item>
                <Form.Item
                  name="password"
                  label={t("login.password")}
                  rules={[{ required: true, min: 6, message: t("login.passwordRequired") }]}
                >
                  <Input.Password
                    size="large"
                    prefix={<LockOutlined />}
                    placeholder={t("login.passwordPlaceholder")}
                  />
                </Form.Item>
              </>
            )}

            <Button
              type="primary"
              htmlType="submit"
              size="large"
              block
              loading={submitting}
              style={{ marginTop: 8, height: 44, fontWeight: 600 }}
            >
              {initialized ? t("login.signInBtn") : t("login.initAdminBtn")}
            </Button>
          </Form>

          {initialized && ssoProviders.length > 0 && (
            <>
              <Divider plain style={{ marginTop: 22, marginBottom: 14 }}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  {t("login.ssoDivider")}
                </Typography.Text>
              </Divider>
              <Space direction="vertical" style={{ width: "100%" }}>
                {ssoProviders.map((p) => (
                  <Button
                    key={p.id}
                    block
                    size="large"
                    icon={<SafetyOutlined />}
                    onClick={() => {
                      window.location.href = `/api/v1/auth/sso/${p.id}/authorize`;
                    }}
                  >
                    {t("login.ssoButton", {
                      name: p.name,
                      type: String(p.provider_type || "OIDC").toUpperCase(),
                    })}
                  </Button>
                ))}
              </Space>
            </>
          )}
        </div>
      </div>
    </div>
  );
};
