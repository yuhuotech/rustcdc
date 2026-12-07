import React, { useEffect, useState } from "react";
import {
  LockOutlined,
  MailOutlined,
  RocketOutlined,
  SafetyOutlined,
  UserOutlined,
} from "@ant-design/icons";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Divider,
  Form,
  Input,
  Space,
  Tag,
  Typography,
} from "antd";
import { useNavigate } from "react-router-dom";
import { api, saveTokens } from "../api/client";
import { useAuth } from "../context/AuthContext";

export const LoginPage: React.FC = () => {
  const { initialized, dbDialect, version, refreshAuth } = useAuth();
  const navigate = useNavigate();
  const { message } = AntdApp.useApp();
  const [submitting, setSubmitting] = useState(false);
  const [ssoProviders, setSsoProviders] = useState<any[]>([]);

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
        refreshAuth().then(() => {
          message.success("企业 SSO 单点登录成功");
          navigate("/", { replace: true });
        });
      }
    }
  }, [message, navigate, refreshAuth]);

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
          display_name: vals.display_name || "超级管理员",
          email: vals.email,
        });
        saveTokens(res.access_token, res.refresh_token);
        message.success("初始化完成，欢迎使用 RustCDC！");
      } else {
        const res = await api.post("/api/v1/auth/login", {
          username: vals.username,
          password: vals.password,
        });
        saveTokens(res.access_token, res.refresh_token);
        message.success("登录成功");
      }
      await refreshAuth();
      navigate("/");
    } catch (e: any) {
      message.error(e.message || "操作失败");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      style={{
        minHeight: "100vh",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        background: "linear-gradient(135deg, #001529 0%, #0b2c4d 55%, #0e4a7b 100%)",
        padding: 24,
      }}
    >
      <Card
        style={{ width: 430, borderRadius: 12, boxShadow: "0 18px 48px rgba(0, 0, 0, 0.32)" }}
        styles={{ body: { padding: 32 } }}
      >
        <Space direction="vertical" size={4} style={{ width: "100%", marginBottom: 24 }}>
          <Space align="center">
            <div className="rustcdc-logo-badge" style={{ width: 36, height: 36, fontSize: 18 }}>
              R
            </div>
            <div>
              <Typography.Title level={3} style={{ margin: 0 }}>
                RustCDC
              </Typography.Title>
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                新一代 Rust 原生高性能异构数据集成与 CDC 平台
              </Typography.Text>
            </div>
          </Space>
          <Space style={{ marginTop: 8 }}>
            <Tag color="blue">v{version}</Tag>
            <Tag color="cyan">元数据库: {dbDialect.toUpperCase()}</Tag>
            <Tag color="green">Apache-2.0</Tag>
          </Space>
        </Space>

        {!initialized && (
          <Alert
            type="info"
            showIcon
            icon={<RocketOutlined />}
            message="首次启动初始化向导"
            description="请创建平台首个超级管理员账号，系统将自动初始化默认工作空间、角色权限、默认资源组与预置告警规则。"
            style={{ marginBottom: 20 }}
          />
        )}

        <Form layout="vertical" onFinish={onFinish} size="large">
          <Form.Item
            name="username"
            label="用户名"
            rules={[{ required: true, min: 3, message: "请输入至少 3 位用户名" }]}
            initialValue={!initialized ? "admin" : undefined}
          >
            <Input prefix={<UserOutlined />} placeholder="请输入用户名" />
          </Form.Item>

          {!initialized && (
            <>
              <Form.Item name="display_name" label="显示名称" initialValue="超级管理员">
                <Input placeholder="显示名称" />
              </Form.Item>
              <Form.Item name="email" label="邮箱（可选）">
                <Input prefix={<MailOutlined />} placeholder="admin@example.com" />
              </Form.Item>
            </>
          )}

          <Form.Item
            name="password"
            label="密码"
            rules={[{ required: true, min: 6, message: "请输入至少 6 位密码" }]}
          >
            <Input.Password prefix={<LockOutlined />} placeholder="请输入密码" />
          </Form.Item>

          <Button type="primary" htmlType="submit" block loading={submitting} style={{ marginTop: 8 }}>
            {initialized ? "登 录" : "创建超级管理员并启动平台"}
          </Button>
        </Form>

        {initialized && ssoProviders.length > 0 && (
          <>
            <Divider plain style={{ marginTop: 20, marginBottom: 14 }}>
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                或使用企业 SSO 单点登录
              </Typography.Text>
            </Divider>
            <Space direction="vertical" style={{ width: "100%" }}>
              {ssoProviders.map((p) => (
                <Button
                  key={p.id}
                  block
                  icon={<SafetyOutlined />}
                  onClick={() => {
                    window.location.href = `/api/v1/auth/sso/${p.id}/authorize`;
                  }}
                >
                  使用 {p.name} ({String(p.provider_type || "OIDC").toUpperCase()}) 登录
                </Button>
              ))}
            </Space>
          </>
        )}
      </Card>
    </div>
  );
};
