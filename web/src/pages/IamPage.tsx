import React, { useCallback, useEffect, useState } from "react";
import {
  DeleteOutlined,
  EditOutlined,
  KeyOutlined,
  LockOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyOutlined,
  UnlockOutlined,
  UserAddOutlined,
} from "@ant-design/icons";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Checkbox,
  Col,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Row,
  Select,
  Space,
  Switch,
  Table,
  Tabs,
  Tag,
  Typography,
} from "antd";
import { api } from "../api/client";
import { useAuth } from "../context/AuthContext";

export const IamPage: React.FC = () => {
  const { currentProjectId, refreshAuth } = useAuth();
  const { message } = AntdApp.useApp();
  const [users, setUsers] = useState<any[]>([]);
  const [roles, setRoles] = useState<any[]>([]);
  const [permissions, setPermissions] = useState<any[]>([]);
  const [projects, setProjects] = useState<any[]>([]);
  const [members, setMembers] = useState<any[]>([]);
  const [tokens, setTokens] = useState<any[]>([]);
  const [acls, setAcls] = useState<any[]>([]);
  const [ssoProviders, setSsoProviders] = useState<any[]>([]);
  const [projDataSources, setProjDataSources] = useState<any[]>([]);
  const [projTasks, setProjTasks] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // Modals
  const [userOpen, setUserOpen] = useState(false);
  const [editingUser, setEditingUser] = useState<any | null>(null);
  const [userForm] = Form.useForm();
  const [resetPwdOpen, setResetPwdOpen] = useState(false);
  const [resetPwdUser, setResetPwdUser] = useState<any | null>(null);
  const [resetPwdForm] = Form.useForm();

  const [roleOpen, setRoleOpen] = useState(false);
  const [editingRole, setEditingRole] = useState<any | null>(null);
  const [roleForm] = Form.useForm();

  const [projOpen, setProjOpen] = useState(false);
  const [editingProj, setEditingProj] = useState<any | null>(null);
  const [projForm] = Form.useForm();

  const [memberOpen, setMemberOpen] = useState(false);
  const [memberForm] = Form.useForm();

  const [tokOpen, setTokOpen] = useState(false);
  const [tokForm] = Form.useForm();

  const [aclOpen, setAclOpen] = useState(false);
  const [aclForm] = Form.useForm();
  const aclResType = Form.useWatch("resource_type", aclForm) || "datasource";

  const [ssoOpen, setSsoOpen] = useState(false);
  const [editingSso, setEditingSso] = useState<any | null>(null);
  const [ssoForm] = Form.useForm();

  const origin = typeof window !== "undefined" ? window.location.origin : "http://localhost:8080";

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [rRes, pRes, prRes, tRes] = await Promise.all([
        api.get("/api/v1/roles"),
        api.get("/api/v1/permissions"),
        api.get("/api/v1/projects"),
        api.get("/api/v1/api-tokens"),
      ]);
      setRoles(rRes.items || []);
      setPermissions(pRes.items || []);
      setProjects(prRes.items || []);
      setTokens(tRes.items || []);

      try {
        const uRes = await api.get("/api/v1/users");
        setUsers(uRes.items || []);
      } catch {
        setUsers([]);
      }
      try {
        const ssoRes = await api.get("/api/v1/sso-providers");
        setSsoProviders(ssoRes.items || []);
      } catch {
        setSsoProviders([]);
      }
      if (currentProjectId) {
        const [mRes, aclRes, dsRes, taskRes] = await Promise.all([
          api.get(`/api/v1/projects/${currentProjectId}/members`).catch(() => ({ items: [] })),
          api.get(`/api/v1/projects/${currentProjectId}/acls`).catch(() => ({ items: [] })),
          api.get(`/api/v1/projects/${currentProjectId}/data-sources`).catch(() => ({ items: [] })),
          api.get(`/api/v1/projects/${currentProjectId}/tasks`).catch(() => ({ items: [] })),
        ]);
        setMembers(mRes.items || []);
        setAcls(aclRes.items || []);
        setProjDataSources(dsRes.items || []);
        setProjTasks(taskRes.items || []);
      }
    } catch (e: any) {
      message.error(e.message || "加载权限数据失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    load();
  }, [load]);

  const openUserModal = (u?: any) => {
    setEditingUser(u || null);
    userForm.resetFields();
    if (u) {
      userForm.setFieldsValue({
        username: u.username,
        display_name: u.display_name,
        email: u.email,
        status: u.status,
        is_super_admin: Boolean(u.is_super_admin),
        system_role_ids: (u.system_roles || []).map((r: any) => r.id),
      });
    } else {
      userForm.setFieldsValue({ status: "active", is_super_admin: false, system_role_ids: [] });
    }
    setUserOpen(true);
  };

  const openRoleModal = (r?: any) => {
    setEditingRole(r || null);
    roleForm.resetFields();
    if (r) {
      roleForm.setFieldsValue({
        code: r.code,
        name: r.name,
        description: r.description,
        scope: r.scope,
        permissions: Array.isArray(r.permissions) ? r.permissions : [],
      });
    } else {
      roleForm.setFieldsValue({ scope: "project", permissions: [] });
    }
    setRoleOpen(true);
  };

  const openProjectModal = (p?: any) => {
    setEditingProj(p || null);
    projForm.resetFields();
    if (p) {
      projForm.setFieldsValue({ code: p.code, name: p.name, description: p.description });
    }
    setProjOpen(true);
  };

  const openSsoModal = (s?: any) => {
    setEditingSso(s || null);
    ssoForm.resetFields();
    if (s) {
      ssoForm.setFieldsValue({
        ...s,
        auto_create_user: Boolean(s.auto_create_user),
        enabled: Boolean(s.enabled),
      });
    } else {
      ssoForm.setFieldsValue({
        provider_type: "oidc",
        scopes: "openid profile email",
        auto_create_user: true,
        default_role_code: "viewer",
        default_project_id: projects[0]?.id,
        enabled: true,
      });
    }
    setSsoOpen(true);
  };

  const resolveResourceLabel = (rtype: string, rid: number) => {
    if (rtype === "datasource") {
      const ds = projDataSources.find((d) => d.id === rid);
      return ds ? `${ds.name} (#${rid})` : `数据源 #${rid}`;
    }
    const tk = projTasks.find((t) => t.id === rid);
    return tk ? `${tk.name} (#${rid})` : `任务 #${rid}`;
  };

  return (
    <Card
      title="用户、角色权限、细粒度 ACL 与企业 SSO (IAM)"
      extra={
        <Button icon={<ReloadOutlined />} onClick={load}>
          刷新
        </Button>
      }
    >
      <Tabs
        items={[
          {
            key: "users",
            label: `系统用户 (${users.length})`,
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button type="primary" icon={<UserAddOutlined />} onClick={() => openUserModal()}>
                    新建用户
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  loading={loading}
                  dataSource={users}
                  columns={[
                    { title: "用户名", dataIndex: "username", render: (v: string) => <strong>{v}</strong> },
                    { title: "显示名称", dataIndex: "display_name" },
                    { title: "邮箱", dataIndex: "email", render: (v: string) => v || "-" },
                    {
                      title: "系统身份",
                      render: (_: any, r: any) =>
                        r.is_super_admin ? (
                          <Tag color="gold">超级管理员</Tag>
                        ) : (
                          <Space wrap>
                            {(r.system_roles || []).map((sr: any) => (
                              <Tag key={sr.id} color="blue">
                                {sr.name}
                              </Tag>
                            ))}
                          </Space>
                        ),
                    },
                    {
                      title: "状态 / 风控",
                      render: (_: any, r: any) => {
                        const isLocked = r.locked_until && r.locked_until > new Date().toISOString();
                        return (
                          <Space size={4}>
                            <Tag color={r.status === "active" ? "green" : "red"}>{r.status}</Tag>
                            {isLocked && (
                              <Tag color="orange" icon={<LockOutlined />}>
                                失败锁定中
                              </Tag>
                            )}
                          </Space>
                        );
                      },
                    },
                    { title: "最近登录", dataIndex: "last_login_at", render: (v: string) => v || "-" },
                    {
                      title: "操作",
                      width: 280,
                      render: (_: any, r: any) => {
                        const isLocked = r.locked_until && r.locked_until > new Date().toISOString();
                        return (
                          <Space size={4} wrap>
                            <Button size="small" icon={<EditOutlined />} onClick={() => openUserModal(r)}>
                              编辑
                            </Button>
                            <Button
                              size="small"
                              icon={<KeyOutlined />}
                              onClick={() => {
                                setResetPwdUser(r);
                                resetPwdForm.resetFields();
                                setResetPwdOpen(true);
                              }}
                            >
                              重设密码
                            </Button>
                            {isLocked && (
                              <Button
                                size="small"
                                icon={<UnlockOutlined />}
                                onClick={async () => {
                                  await api.put(`/api/v1/users/${r.id}`, { unlock: true });
                                  message.success("已解除登录锁定");
                                  load();
                                }}
                              >
                                解锁
                              </Button>
                            )}
                            <Popconfirm
                              title="确认删除该用户？"
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/users/${r.id}`);
                                  message.success("已删除");
                                  load();
                                } catch (e: any) {
                                  message.error(e.message);
                                }
                              }}
                            >
                              <Button size="small" danger icon={<DeleteOutlined />} />
                            </Popconfirm>
                          </Space>
                        );
                      },
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "projects",
            label: `工作空间与成员 (${projects.length})`,
            children: (
              <Space direction="vertical" size={16} style={{ width: "100%" }}>
                <div style={{ display: "flex", justifyContent: "space-between" }}>
                  <Typography.Text strong>全部工作空间</Typography.Text>
                  <Button type="primary" icon={<PlusOutlined />} onClick={() => openProjectModal()}>
                    新建工作空间
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  pagination={false}
                  dataSource={projects}
                  columns={[
                    { title: "名称", dataIndex: "name" },
                    { title: "标识 Code", dataIndex: "code", render: (v: string) => <Tag>{v}</Tag> },
                    { title: "数据源", dataIndex: "datasource_count" },
                    { title: "同步任务", dataIndex: "task_count" },
                    { title: "成员数", dataIndex: "member_count" },
                    { title: "描述", dataIndex: "description" },
                    {
                      title: "操作",
                      width: 130,
                      render: (_: any, r: any) => (
                        <Space size={4}>
                          <Button size="small" icon={<EditOutlined />} onClick={() => openProjectModal(r)} />
                          <Popconfirm
                            title="确认删除该工作空间？（存在关联任务/数据源时将拒绝）"
                            onConfirm={async () => {
                              try {
                                await api.delete(`/api/v1/projects/${r.id}`);
                                message.success("工作空间已删除");
                                await refreshAuth();
                                load();
                              } catch (e: any) {
                                message.error(e.message || "删除失败");
                              }
                            }}
                          >
                            <Button size="small" danger icon={<DeleteOutlined />} disabled={r.code === "default"} />
                          </Popconfirm>
                        </Space>
                      ),
                    },
                  ]}
                />
                <div style={{ display: "flex", justifyContent: "space-between", marginTop: 12 }}>
                  <Typography.Text strong>当前工作空间成员角色授权</Typography.Text>
                  <Button icon={<UserAddOutlined />} onClick={() => setMemberOpen(true)}>
                    添加 / 修改成员角色
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  pagination={false}
                  dataSource={members}
                  columns={[
                    { title: "用户名", dataIndex: "username" },
                    { title: "显示名称", dataIndex: "display_name" },
                    {
                      title: "项目角色",
                      dataIndex: "role_name",
                      render: (v: string) => <Tag color="blue">{v}</Tag>,
                    },
                    {
                      title: "操作",
                      width: 100,
                      render: (_: any, r: any) => (
                        <Popconfirm
                          title="确认移除该成员？"
                          onConfirm={async () => {
                            await api.delete(`/api/v1/projects/${currentProjectId}/members/${r.user_id}`);
                            load();
                          }}
                        >
                          <Button size="small" danger icon={<DeleteOutlined />} />
                        </Popconfirm>
                      ),
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "roles",
            label: `角色与权限矩阵 (${roles.length})`,
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button type="primary" icon={<PlusOutlined />} onClick={() => openRoleModal()}>
                    新建自定义角色
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  dataSource={roles}
                  columns={[
                    {
                      title: "角色名称",
                      render: (_: any, r: any) => (
                        <Space>
                          <strong>{r.name}</strong>
                          {r.is_builtin && <Tag color="blue">内置</Tag>}
                        </Space>
                      ),
                    },
                    { title: "编码", dataIndex: "code" },
                    { title: "层级", dataIndex: "scope", render: (s: string) => <Tag>{s}</Tag> },
                    {
                      title: "权限点",
                      dataIndex: "permissions",
                      render: (ps: string[]) => (
                        <Space wrap size={4}>
                          {(ps || []).map((p) => (
                            <Tag key={p}>{p}</Tag>
                          ))}
                        </Space>
                      ),
                    },
                    {
                      title: "操作",
                      width: 130,
                      render: (_: any, r: any) =>
                        !r.is_builtin ? (
                          <Space size={4}>
                            <Button size="small" icon={<EditOutlined />} onClick={() => openRoleModal(r)} />
                            <Popconfirm
                              title="确认删除该自定义角色？"
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/roles/${r.id}`);
                                  message.success("已删除");
                                  load();
                                } catch (e: any) {
                                  message.error(e.message || "删除失败");
                                }
                              }}
                            >
                              <Button size="small" danger icon={<DeleteOutlined />} />
                            </Popconfirm>
                          </Space>
                        ) : (
                          <Typography.Text type="secondary">只读</Typography.Text>
                        ),
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "acls",
            label: `资源级细粒度 ACL (${acls.length})`,
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <Alert
                  type="info"
                  showIcon
                  message="细粒度 ACL 叠加在项目 RBAC 之上：显式 DENY 优先拒绝，显式 ALLOW 可跨角色单独放行某张数据源或同步任务。"
                />
                <div style={{ textAlign: "right" }}>
                  <Button
                    type="primary"
                    icon={<PlusOutlined />}
                    onClick={() => {
                      aclForm.resetFields();
                      aclForm.setFieldsValue({
                        resource_type: "datasource",
                        effect: "allow",
                        actions: ["read"],
                      });
                      setAclOpen(true);
                    }}
                  >
                    新增资源级 ACL 规则
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={acls}
                  columns={[
                    {
                      title: "资源类型",
                      dataIndex: "resource_type",
                      width: 110,
                      render: (t: string) => (
                        <Tag color={t === "datasource" ? "purple" : "geekblue"}>
                          {t === "datasource" ? "数据源" : "同步任务"}
                        </Tag>
                      ),
                    },
                    {
                      title: "目标资源",
                      render: (_: any, r: any) => resolveResourceLabel(r.resource_type, r.resource_id),
                    },
                    {
                      title: "授权对象",
                      render: (_: any, r: any) => `${r.display_name} (${r.username})`,
                    },
                    {
                      title: "策略效果",
                      dataIndex: "effect",
                      width: 90,
                      render: (e: string) => (
                        <Tag color={e === "deny" ? "red" : "green"}>{e.toUpperCase()}</Tag>
                      ),
                    },
                    {
                      title: "作用动作",
                      dataIndex: "actions",
                      render: (arr: string[]) => (
                        <Space size={4}>
                          {(arr || []).map((a) => (
                            <Tag key={a}>{a}</Tag>
                          ))}
                        </Space>
                      ),
                    },
                    {
                      title: "操作",
                      width: 90,
                      render: (_: any, r: any) => (
                        <Popconfirm
                          title="确认删除该 ACL 规则？"
                          onConfirm={async () => {
                            await api.delete(`/api/v1/projects/${currentProjectId}/acls/${r.id}`);
                            message.success("已删除");
                            load();
                          }}
                        >
                          <Button size="small" danger icon={<DeleteOutlined />} />
                        </Popconfirm>
                      ),
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "sso",
            label: `企业 SSO (${ssoProviders.length})`,
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                  <Typography.Text type="secondary">
                    支持标准 OIDC / OAuth2（Keycloak、Okta、飞书、钉钉、Azure AD、GitHub），启用后登录页自动展示单点登录按钮。
                  </Typography.Text>
                  <Button type="primary" icon={<SafetyOutlined />} onClick={() => openSsoModal()}>
                    新增 SSO 提供商
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={ssoProviders}
                  columns={[
                    { title: "提供商名称", dataIndex: "name", render: (v: string) => <strong>{v}</strong> },
                    { title: "协议", dataIndex: "provider_type", render: (v: string) => <Tag>{v.toUpperCase()}</Tag> },
                    { title: "Client ID", dataIndex: "client_id", render: (v: string) => <code>{v}</code> },
                    {
                      title: "回调地址 (Redirect URI)",
                      render: (_: any, r: any) => (
                        <code>{`${origin}/api/v1/auth/sso/${r.id}/callback`}</code>
                      ),
                    },
                    {
                      title: "自动开户",
                      dataIndex: "auto_create_user",
                      render: (v: boolean) => (v ? <Tag color="cyan">JIT 开户</Tag> : <Tag>仅存量</Tag>),
                    },
                    {
                      title: "状态",
                      dataIndex: "enabled",
                      render: (v: boolean) => (v ? <Tag color="green">启用</Tag> : <Tag>停用</Tag>),
                    },
                    {
                      title: "操作",
                      width: 130,
                      render: (_: any, r: any) => (
                        <Space size={4}>
                          <Button size="small" icon={<EditOutlined />} onClick={() => openSsoModal(r)} />
                          <Popconfirm
                            title="确认删除该 SSO 提供商？"
                            onConfirm={async () => {
                              await api.delete(`/api/v1/sso-providers/${r.id}`);
                              message.success("已删除");
                              load();
                            }}
                          >
                            <Button size="small" danger icon={<DeleteOutlined />} />
                          </Popconfirm>
                        </Space>
                      ),
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "tokens",
            label: `OpenAPI 令牌 (${tokens.length})`,
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button type="primary" icon={<KeyOutlined />} onClick={() => setTokOpen(true)}>
                    签发 API Token
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  dataSource={tokens}
                  columns={[
                    { title: "名称", dataIndex: "name" },
                    { title: "前缀", dataIndex: "token_prefix", render: (v: string) => <code>{v}...</code> },
                    { title: "过期时间", dataIndex: "expires_at", render: (v: string) => v || "永不过期" },
                    { title: "最近使用", dataIndex: "last_used_at", render: (v: string) => v || "-" },
                    {
                      title: "状态",
                      render: (_: any, r: any) =>
                        r.revoked_at ? <Tag color="red">已吊销</Tag> : <Tag color="green">有效</Tag>,
                    },
                    {
                      title: "操作",
                      width: 100,
                      render: (_: any, r: any) =>
                        !r.revoked_at && (
                          <Popconfirm
                            title="确认吊销该 API Token？"
                            onConfirm={async () => {
                              await api.delete(`/api/v1/api-tokens/${r.id}`);
                              load();
                            }}
                          >
                            <Button size="small" danger>
                              吊销
                            </Button>
                          </Popconfirm>
                        ),
                    },
                  ]}
                />
              </Space>
            ),
          },
        ]}
      />

      {/* User Create / Edit Modal */}
      <Modal
        title={editingUser ? `编辑用户 - ${editingUser.username}` : "新建系统用户"}
        open={userOpen}
        onCancel={() => setUserOpen(false)}
        onOk={async () => {
          const v = await userForm.validateFields();
          try {
            if (editingUser) {
              await api.put(`/api/v1/users/${editingUser.id}`, {
                display_name: v.display_name,
                email: v.email,
                status: v.status,
                is_super_admin: Boolean(v.is_super_admin),
                system_role_ids: v.system_role_ids || [],
              });
              message.success("用户信息已更新");
            } else {
              await api.post("/api/v1/users", v);
              message.success("用户已创建");
            }
            setUserOpen(false);
            userForm.resetFields();
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={userForm} layout="vertical">
          <Form.Item name="username" label="用户名" rules={[{ required: true, min: 3 }]}>
            <Input disabled={Boolean(editingUser)} />
          </Form.Item>
          <Form.Item name="display_name" label="显示名称">
            <Input />
          </Form.Item>
          <Form.Item name="email" label="邮箱">
            <Input />
          </Form.Item>
          {!editingUser && (
            <Form.Item name="password" label="初始密码" rules={[{ required: true, min: 6 }]}>
              <Input.Password />
            </Form.Item>
          )}
          {editingUser && (
            <Form.Item name="status" label="账号状态">
              <Select
                options={[
                  { value: "active", label: "正常 (active)" },
                  { value: "disabled", label: "禁用 (disabled)" },
                ]}
              />
            </Form.Item>
          )}
          <Form.Item name="system_role_ids" label="系统级角色（可选）">
            <Select
              mode="multiple"
              options={roles
                .filter((r) => r.scope === "system")
                .map((r) => ({ value: r.id, label: r.name }))}
            />
          </Form.Item>
          <Form.Item name="is_super_admin" label="设为超级管理员" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>

      {/* Reset User Password Modal */}
      <Modal
        title={`重置用户密码 - ${resetPwdUser?.username || ""}`}
        open={resetPwdOpen}
        onCancel={() => setResetPwdOpen(false)}
        onOk={async () => {
          const v = await resetPwdForm.validateFields();
          try {
            await api.post(`/api/v1/users/${resetPwdUser.id}/reset-password`, {
              new_password: v.new_password,
            });
            message.success("密码已重置并撤销该用户原有刷新令牌");
            setResetPwdOpen(false);
            load();
          } catch (e: any) {
            message.error(e.message || "重置失败");
          }
        }}
      >
        <Form form={resetPwdForm} layout="vertical">
          <Form.Item
            name="new_password"
            label="新密码（至少 6 位）"
            rules={[{ required: true, min: 6 }]}
          >
            <Input.Password />
          </Form.Item>
        </Form>
      </Modal>

      {/* Role Create / Edit Modal */}
      <Modal
        title={editingRole ? `编辑自定义角色 - ${editingRole.name}` : "新建自定义角色"}
        open={roleOpen}
        onCancel={() => setRoleOpen(false)}
        onOk={async () => {
          const v = await roleForm.validateFields();
          try {
            if (editingRole) {
              await api.put(`/api/v1/roles/${editingRole.id}`, v);
              message.success("角色已更新");
            } else {
              await api.post("/api/v1/roles", v);
              message.success("角色已创建");
            }
            setRoleOpen(false);
            roleForm.resetFields();
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={roleForm} layout="vertical">
          <Form.Item name="code" label="角色编码" rules={[{ required: true }]}>
            <Input placeholder="例如：cdc_reviewer" disabled={Boolean(editingRole)} />
          </Form.Item>
          <Form.Item name="name" label="角色名称" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Form.Item name="scope" label="作用域">
            <Select
              disabled={Boolean(editingRole)}
              options={[
                { value: "project", label: "项目级" },
                { value: "system", label: "系统级" },
              ]}
            />
          </Form.Item>
          <Form.Item name="permissions" label="勾选权限点" rules={[{ required: true }]}>
            <Checkbox.Group
              options={permissions.map((p) => ({ value: p.code, label: `${p.label} (${p.code})` }))}
            />
          </Form.Item>
        </Form>
      </Modal>

      {/* Project Create / Edit Modal */}
      <Modal
        title={editingProj ? `编辑工作空间 - ${editingProj.name}` : "新建工作空间"}
        open={projOpen}
        onCancel={() => setProjOpen(false)}
        onOk={async () => {
          const v = await projForm.validateFields();
          try {
            if (editingProj) {
              await api.put(`/api/v1/projects/${editingProj.id}`, v);
              message.success("工作空间已更新");
            } else {
              await api.post("/api/v1/projects", v);
              message.success("工作空间已创建");
            }
            setProjOpen(false);
            projForm.resetFields();
            await refreshAuth();
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={projForm} layout="vertical">
          <Form.Item name="code" label="唯一标识 Code" rules={[{ required: true }]}>
            <Input placeholder="例如：finance-prod" disabled={Boolean(editingProj)} />
          </Form.Item>
          <Form.Item name="name" label="工作空间名称" rules={[{ required: true }]}>
            <Input placeholder="例如：金融核心数仓" />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input />
          </Form.Item>
        </Form>
      </Modal>

      {/* Project Member Modal */}
      <Modal
        title="授权当前工作空间成员"
        open={memberOpen}
        onCancel={() => setMemberOpen(false)}
        onOk={async () => {
          const v = await memberForm.validateFields();
          try {
            await api.post(`/api/v1/projects/${currentProjectId}/members`, v);
            message.success("成员角色已更新");
            setMemberOpen(false);
            load();
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={memberForm} layout="vertical">
          <Form.Item name="user_id" label="选择用户" rules={[{ required: true }]}>
            <Select
              showSearch
              optionFilterProp="label"
              options={users.map((u) => ({
                value: u.id,
                label: `${u.display_name} (${u.username})`,
              }))}
            />
          </Form.Item>
          <Form.Item name="role_id" label="分配项目角色" rules={[{ required: true }]}>
            <Select
              options={roles
                .filter((r) => r.scope === "project")
                .map((r) => ({ value: r.id, label: r.name }))}
            />
          </Form.Item>
        </Form>
      </Modal>

      {/* Resource ACL Modal */}
      <Modal
        title="新增 / 更新资源级细粒度 ACL"
        open={aclOpen}
        onCancel={() => setAclOpen(false)}
        onOk={async () => {
          const v = await aclForm.validateFields();
          try {
            await api.post(`/api/v1/projects/${currentProjectId}/acls`, v);
            message.success("资源 ACL 规则已生效");
            setAclOpen(false);
            load();
          } catch (e: any) {
            message.error(e.message || "保存失败");
          }
        }}
      >
        <Form form={aclForm} layout="vertical">
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="resource_type" label="资源类型" rules={[{ required: true }]}>
                <Select
                  onChange={() => aclForm.setFieldValue("resource_id", undefined)}
                  options={[
                    { value: "datasource", label: "数据源 (datasource)" },
                    { value: "task", label: "同步任务 (task)" },
                  ]}
                />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="effect" label="策略效果" rules={[{ required: true }]}>
                <Select
                  options={[
                    { value: "allow", label: "ALLOW (显式允许)" },
                    { value: "deny", label: "DENY (显式拒绝)" },
                  ]}
                />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="resource_id" label="目标资源" rules={[{ required: true }]}>
            <Select
              showSearch
              optionFilterProp="label"
              options={
                aclResType === "datasource"
                  ? projDataSources.map((d) => ({
                      value: d.id,
                      label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                    }))
                  : projTasks.map((t) => ({
                      value: t.id,
                      label: `${t.name} [${t.sync_mode}]`,
                    }))
              }
            />
          </Form.Item>
          <Form.Item name="user_id" label="用户" rules={[{ required: true }]}>
            <Select
              showSearch
              optionFilterProp="label"
              options={users.map((u) => ({
                value: u.id,
                label: `${u.display_name} (${u.username})`,
              }))}
            />
          </Form.Item>
          <Form.Item name="actions" label="控制动作" rules={[{ required: true }]}>
            <Checkbox.Group
              options={[
                { label: "read (查看/测通)", value: "read" },
                { label: "write (编辑/删除)", value: "write" },
                { label: "operate (启停/执行/对账)", value: "operate" },
              ]}
            />
          </Form.Item>
        </Form>
      </Modal>

      {/* SSO Provider Modal */}
      <Modal
        title={editingSso ? `编辑企业 SSO 提供商 - ${editingSso.name}` : "新增企业 OIDC / OAuth2 SSO"}
        open={ssoOpen}
        width={680}
        onCancel={() => setSsoOpen(false)}
        onOk={async () => {
          const v = await ssoForm.validateFields();
          try {
            if (editingSso) {
              await api.put(`/api/v1/sso-providers/${editingSso.id}`, v);
              message.success("SSO 配置已更新");
            } else {
              await api.post("/api/v1/sso-providers", v);
              message.success("SSO 提供商已创建");
            }
            setSsoOpen(false);
            load();
          } catch (e: any) {
            message.error(e.message || "保存失败");
          }
        }}
      >
        <Form form={ssoForm} layout="vertical">
          <Row gutter={12}>
            <Col span={14}>
              <Form.Item name="name" label="展示名称" rules={[{ required: true }]}>
                <Input placeholder="例如：企业统一认证 (Keycloak / 飞书)" />
              </Form.Item>
            </Col>
            <Col span={10}>
              <Form.Item name="provider_type" label="协议类型">
                <Select
                  options={[
                    { value: "oidc", label: "OIDC (自动 Discovery)" },
                    { value: "oauth2", label: "OAuth 2.0 (手动端点)" },
                  ]}
                />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="issuer_url" label="OIDC Issuer URL（推荐填写，自动发现授权/令牌端点）">
            <Input placeholder="https://keycloak.example.com/realms/company" />
          </Form.Item>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="client_id" label="Client ID" rules={[{ required: true }]}>
                <Input />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="client_secret" label="Client Secret">
                <Input.Password placeholder={editingSso ? "保持 ******** 不变" : "AES-256-GCM 加密存储"} />
              </Form.Item>
            </Col>
          </Row>
          <Row gutter={12}>
            <Col span={8}>
              <Form.Item name="auth_url" label="Authorization URL (可选覆盖)">
                <Input placeholder="手动 OAuth2 填写" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="token_url" label="Token URL (可选覆盖)">
                <Input placeholder="手动 OAuth2 填写" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="userinfo_url" label="UserInfo URL (可选)">
                <Input placeholder="手动 OAuth2 填写" />
              </Form.Item>
            </Col>
          </Row>
          <Row gutter={12}>
            <Col span={8}>
              <Form.Item name="scopes" label="Scopes">
                <Input placeholder="openid profile email" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="default_project_id" label="新用户默认工作空间">
                <Select
                  allowClear
                  options={projects.map((p) => ({ value: p.id, label: p.name }))}
                />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="default_role_code" label="新用户默认角色">
                <Select
                  options={roles
                    .filter((r) => r.scope === "project")
                    .map((r) => ({ value: r.code, label: r.name }))}
                />
              </Form.Item>
            </Col>
          </Row>
          <Space size={24}>
            <Form.Item name="auto_create_user" label="首次 SSO 登录自动开户 (JIT)" valuePropName="checked">
              <Switch />
            </Form.Item>
            <Form.Item name="enabled" label="启用状态" valuePropName="checked">
              <Switch />
            </Form.Item>
          </Space>
        </Form>
      </Modal>

      {/* API Token Modal */}
      <Modal
        title="签发 OpenAPI Personal Access Token"
        open={tokOpen}
        onCancel={() => setTokOpen(false)}
        onOk={async () => {
          const v = await tokForm.validateFields();
          try {
            const res = await api.post("/api/v1/api-tokens", {
              name: v.name,
              project_id: currentProjectId,
              expires_days: v.expires_days || 90,
            });
            setTokOpen(false);
            tokForm.resetFields();
            load();
            Modal.success({
              title: "API Token 签发成功（仅显示一次，请立即复制）",
              content: <div className="code-block">{res.token}</div>,
            });
          } catch (e: any) {
            message.error(e.message);
          }
        }}
      >
        <Form form={tokForm} layout="vertical">
          <Form.Item name="name" label="令牌名称" rules={[{ required: true }]}>
            <Input placeholder="例如：Airflow 外部调度集成" />
          </Form.Item>
          <Form.Item name="expires_days" label="有效期（天）" initialValue={90}>
            <InputNumber min={1} max={3650} style={{ width: "100%" }} />
          </Form.Item>
        </Form>
      </Modal>
    </Card>
  );
};
