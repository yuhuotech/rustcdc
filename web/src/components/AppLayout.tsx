import React, { useState } from "react";
import {
  AlertOutlined,
  AuditOutlined,
  ClusterOutlined,
  DashboardOutlined,
  DatabaseOutlined,
  FileTextOutlined,
  KeyOutlined,
  LogoutOutlined,
  ReconciliationOutlined,
  ScheduleOutlined,
  SettingOutlined,
  SyncOutlined,
  TeamOutlined,
  UserOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Avatar,
  Dropdown,
  Form,
  Input,
  Layout,
  Menu,
  Modal,
  Select,
  Space,
  Tag,
  Typography,
} from "antd";
import { Outlet, useLocation, useNavigate } from "react-router-dom";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

const { Header, Sider, Content } = Layout;

export const AppLayout: React.FC = () => {
  const { user, currentProjectId, setCurrentProjectId, logout, dbDialect, version } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const { message } = AntdApp.useApp();
  const [collapsed, setCollapsed] = useState(false);
  const [pwdOpen, setPwdOpen] = useState(false);
  const [pwdForm] = Form.useForm();
  const [savingPwd, setSavingPwd] = useState(false);

  const menuItems = [
    { key: "/", icon: <DashboardOutlined />, label: "全局概览" },
    { key: "/datasources", icon: <DatabaseOutlined />, label: "异构数据源" },
    { key: "/realtime", icon: <SyncOutlined />, label: "实时同步 (CDC)" },
    { key: "/offline", icon: <ScheduleOutlined />, label: "离线批量同步" },
    { key: "/reconcile", icon: <ReconciliationOutlined />, label: "数据对账与修复" },
    { key: "/runs", icon: <FileTextOutlined />, label: "运行实例与日志" },
    { key: "/cluster", icon: <ClusterOutlined />, label: "执行集群与节点" },
    { key: "/alerts", icon: <AlertOutlined />, label: "独立告警中心" },
    { key: "/audit", icon: <AuditOutlined />, label: "安全操作审计" },
    { key: "/iam", icon: <TeamOutlined />, label: "用户与权限 (IAM)" },
    { key: "/settings", icon: <SettingOutlined />, label: "系统与 OpenAPI" },
  ];

  const handleChangePwd = async () => {
    const vals = await pwdForm.validateFields();
    setSavingPwd(true);
    try {
      await api.put("/api/v1/auth/password", {
        old_password: vals.old_password,
        new_password: vals.new_password,
      });
      message.success("密码修改成功");
      setPwdOpen(false);
      pwdForm.resetFields();
    } catch (e: any) {
      message.error(e.message || "密码修改失败");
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
        width={228}
        theme="dark"
        style={{ background: "#001529" }}
      >
        <div className="rustcdc-logo">
          <div className="rustcdc-logo-badge">R</div>
          {!collapsed && (
            <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.2 }}>
              <span>RustCDC</span>
              <span style={{ fontSize: 11, color: "rgba(255,255,255,0.55)", fontWeight: 400 }}>
                v{version} · Rust Native
              </span>
            </div>
          )}
        </div>
        <Menu
          theme="dark"
          mode="inline"
          selectedKeys={[location.pathname === "" ? "/" : location.pathname]}
          items={menuItems}
          onClick={({ key }) => navigate(key)}
          style={{ marginTop: 8 }}
        />
      </Sider>

      <Layout>
        <Header
          style={{
            background: "#fff",
            padding: "0 24px",
            height: 56,
            lineHeight: "56px",
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            borderBottom: "1px solid #f0f0f0",
          }}
        >
          <Space size={16}>
            <Typography.Text type="secondary" style={{ fontSize: 13 }}>
              工作空间：
            </Typography.Text>
            <Select
              style={{ width: 220 }}
              value={currentProjectId ?? undefined}
              onChange={(v) => setCurrentProjectId(v)}
              options={(user?.projects || []).map((p) => ({
                value: p.id,
                label: `${p.name} (${p.code})`,
              }))}
              placeholder="选择工作空间"
            />
            <Tag color="blue" style={{ margin: 0 }}>
              元数据库: {dbDialect.toUpperCase()}
            </Tag>
          </Space>

          <Space size={14}>
            {user?.is_super_admin && <Tag color="gold">超级管理员</Tag>}
            <Dropdown
              menu={{
                items: [
                  {
                    key: "pwd",
                    icon: <KeyOutlined />,
                    label: "修改登录密码",
                    onClick: () => setPwdOpen(true),
                  },
                  { type: "divider" },
                  {
                    key: "logout",
                    icon: <LogoutOutlined />,
                    label: "退出登录",
                    danger: true,
                    onClick: async () => {
                      await logout();
                      navigate("/login");
                    },
                  },
                ],
              }}
            >
              <Space style={{ cursor: "pointer" }}>
                <Avatar size="small" icon={<UserOutlined />} style={{ backgroundColor: "#1677ff" }} />
                <Typography.Text strong>{user?.display_name || user?.username}</Typography.Text>
              </Space>
            </Dropdown>
          </Space>
        </Header>

        <Content style={{ padding: 20, overflow: "auto" }}>
          <Outlet />
        </Content>
      </Layout>

      <Modal
        title="修改登录密码"
        open={pwdOpen}
        onCancel={() => setPwdOpen(false)}
        onOk={handleChangePwd}
        confirmLoading={savingPwd}
      >
        <Form form={pwdForm} layout="vertical">
          <Form.Item name="old_password" label="原密码" rules={[{ required: true }]}>
            <Input.Password />
          </Form.Item>
          <Form.Item
            name="new_password"
            label="新密码"
            rules={[{ required: true, min: 6, message: "新密码至少 6 位" }]}
          >
            <Input.Password />
          </Form.Item>
        </Form>
      </Modal>
    </Layout>
  );
};
