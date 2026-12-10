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
import { useI18n } from "../i18n";

export const IamPage: React.FC = () => {
  const { currentProjectId, refreshAuth, hasSystemPerm, hasProjectPerm } = useAuth();
  const canManageIam = hasSystemPerm("iam:manage");
  const canManageProject = hasProjectPerm("project:manage");
  const { t } = useI18n();
  const { message, modal } = AntdApp.useApp();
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
  const [activeTab, setActiveTab] = useState<string>("users");

  useEffect(() => {
    const onSwitchTab = (e: Event) => {
      const target = (e as CustomEvent<string>).detail;
      if (target) setActiveTab(target);
    };
    window.addEventListener("rustcdc:iam-tab", onSwitchTab);
    return () => window.removeEventListener("rustcdc:iam-tab", onSwitchTab);
  }, []);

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
      title={t("nav.iam")}
      extra={
        <Button icon={<ReloadOutlined />} onClick={load}>
          {t("common.refresh")}
        </Button>
      }
    >
      <Tabs
        activeKey={activeTab}
        onChange={setActiveTab}
        items={[
          {
            key: "users",
            label: t("iam.tabUsers", { count: users.length }),
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button
                    type="primary"
                    icon={<UserAddOutlined />}
                    disabled={!canManageIam}
                    onClick={() => openUserModal()}
                  >
                    {t("iam.createUser")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  loading={loading}
                  dataSource={users}
                  columns={[
                    { title: t("iam.colUsername"), dataIndex: "username", render: (v: string) => <strong>{v}</strong> },
                    { title: t("iam.colDisplayName"), dataIndex: "display_name" },
                    { title: t("iam.colEmail"), dataIndex: "email", render: (v: string) => v || "-" },
                    {
                      title: t("iam.colIdentity"),
                      render: (_: any, r: any) =>
                        r.is_super_admin ? (
                          <Tag color="gold">{t("header.superAdmin")}</Tag>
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
                      title: t("iam.colRiskStatus"),
                      render: (_: any, r: any) => {
                        const isLocked = r.locked_until && r.locked_until > new Date().toISOString();
                        return (
                          <Space size={4}>
                            <Tag color={r.status === "active" ? "green" : "red"}>{r.status}</Tag>
                            {isLocked && (
                              <Tag color="orange" icon={<LockOutlined />}>
                                {t("iam.lockedTag")}
                              </Tag>
                            )}
                          </Space>
                        );
                      },
                    },
                    { title: t("iam.colLastLogin"), dataIndex: "last_login_at", render: (v: string) => v || "-" },
                    {
                      title: t("common.actions"),
                      width: 280,
                      render: (_: any, r: any) => {
                        const isLocked = r.locked_until && r.locked_until > new Date().toISOString();
                        return (
                          <Space size={4} wrap>
                            <Button
                              size="small"
                              icon={<EditOutlined />}
                              disabled={!canManageIam}
                              onClick={() => openUserModal(r)}
                            >
                              {t("common.edit")}
                            </Button>
                            <Button
                              size="small"
                              icon={<KeyOutlined />}
                              disabled={!canManageIam}
                              onClick={() => {
                                setResetPwdUser(r);
                                resetPwdForm.resetFields();
                                setResetPwdOpen(true);
                              }}
                            >
                              {t("iam.resetPwd")}
                            </Button>
                            {isLocked && (
                              <Button
                                size="small"
                                icon={<UnlockOutlined />}
                                disabled={!canManageIam}
                                onClick={async () => {
                                  try {
                                    await api.put(`/api/v1/users/${r.id}`, { unlock: true });
                                    message.success(t("iam.unlockedMsg"));
                                    load();
                                  } catch (e: any) {
                                    message.error(e?.message || "解锁账号失败");
                                  }
                                }}
                              >
                                {t("iam.unlock")}
                              </Button>
                            )}
                            <Popconfirm
                              title={t("iam.deleteUserConfirm")}
                              disabled={!canManageIam}
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/users/${r.id}`);
                                  message.success(t("cluster.deleted"));
                                  load();
                                } catch (e: any) {
                                  message.error(e.message);
                                }
                              }}
                            >
                              <Button size="small" danger icon={<DeleteOutlined />} disabled={!canManageIam} />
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
            label: t("iam.tabProjects", { count: projects.length }),
            children: (
              <Space direction="vertical" size={16} style={{ width: "100%" }}>
                <div style={{ display: "flex", justifyContent: "space-between" }}>
                  <Typography.Text strong>{t("iam.allProjects")}</Typography.Text>
                  <Button
                    type="primary"
                    icon={<PlusOutlined />}
                    disabled={!canManageIam}
                    onClick={() => openProjectModal()}
                  >
                    {t("iam.createProject")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  pagination={false}
                  dataSource={projects}
                  columns={[
                    { title: t("common.name"), dataIndex: "name" },
                    { title: t("iam.colCode"), dataIndex: "code", render: (v: string) => <Tag>{v}</Tag> },
                    { title: t("iam.colDatasources"), dataIndex: "datasource_count" },
                    { title: t("iam.colTasks"), dataIndex: "task_count" },
                    { title: t("iam.colMembers"), dataIndex: "member_count" },
                    { title: t("common.description"), dataIndex: "description" },
                    {
                      title: t("common.actions"),
                      width: 130,
                      render: (_: any, r: any) => {
                        const canEditProj = hasProjectPerm("project:manage", r.id);
                        return (
                          <Space size={4}>
                            <Button
                              size="small"
                              icon={<EditOutlined />}
                              disabled={!canEditProj}
                              onClick={() => openProjectModal(r)}
                            />
                            <Popconfirm
                              title={t("iam.deleteProjectConfirm")}
                              disabled={!canManageIam || r.code === "default"}
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/projects/${r.id}`);
                                  message.success(t("iam.projectDeleted"));
                                  await refreshAuth();
                                  load();
                                } catch (e: any) {
                                  message.error(e.message || t("common.failed"));
                                }
                              }}
                            >
                              <Button
                                size="small"
                                danger
                                icon={<DeleteOutlined />}
                                disabled={!canManageIam || r.code === "default"}
                              />
                            </Popconfirm>
                          </Space>
                        );
                      },
                    },
                  ]}
                />
                <div style={{ display: "flex", justifyContent: "space-between", marginTop: 12 }}>
                  <Typography.Text strong>{t("iam.currentProjectMembers")}</Typography.Text>
                  <Button
                    icon={<UserAddOutlined />}
                    disabled={!canManageProject}
                    onClick={() => {
                      memberForm.resetFields();
                      setMemberOpen(true);
                    }}
                  >
                    {t("iam.addMember")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  pagination={false}
                  dataSource={members}
                  columns={[
                    { title: t("iam.colUsername"), dataIndex: "username" },
                    { title: t("iam.colDisplayName"), dataIndex: "display_name" },
                    {
                      title: t("iam.colProjectRole"),
                      dataIndex: "role_name",
                      render: (v: string) => <Tag color="blue">{v}</Tag>,
                    },
                    {
                      title: t("common.actions"),
                      width: 100,
                      render: (_: any, r: any) => (
                        <Popconfirm
                          title={t("iam.removeMemberConfirm")}
                          disabled={!canManageProject}
                          onConfirm={async () => {
                            try {
                              await api.delete(`/api/v1/projects/${currentProjectId}/members/${r.user_id}`);
                              load();
                            } catch (e: any) {
                              message.error(e?.message || "移除成员失败");
                            }
                          }}
                        >
                          <Button size="small" danger icon={<DeleteOutlined />} disabled={!canManageProject} />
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
            label: t("iam.tabRoles", { count: roles.length }),
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button
                    type="primary"
                    icon={<PlusOutlined />}
                    disabled={!canManageIam}
                    onClick={() => openRoleModal()}
                  >
                    {t("iam.createRole")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  dataSource={roles}
                  columns={[
                    {
                      title: t("iam.colRoleName"),
                      render: (_: any, r: any) => (
                        <Space>
                          <strong>{r.name}</strong>
                          {r.is_builtin && <Tag color="blue">{t("iam.builtinTag")}</Tag>}
                        </Space>
                      ),
                    },
                    { title: t("iam.colRoleCode"), dataIndex: "code" },
                    { title: t("iam.colScope"), dataIndex: "scope", render: (s: string) => <Tag>{s}</Tag> },
                    {
                      title: t("iam.colPermissions"),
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
                      title: t("common.actions"),
                      width: 130,
                      render: (_: any, r: any) =>
                        !r.is_builtin ? (
                          <Space size={4}>
                            <Button
                              size="small"
                              icon={<EditOutlined />}
                              disabled={!canManageIam}
                              onClick={() => openRoleModal(r)}
                            />
                            <Popconfirm
                              title={t("iam.deleteRoleConfirm")}
                              disabled={!canManageIam}
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/roles/${r.id}`);
                                  message.success(t("cluster.deleted"));
                                  load();
                                } catch (e: any) {
                                  message.error(e.message || t("common.failed"));
                                }
                              }}
                            >
                              <Button size="small" danger icon={<DeleteOutlined />} disabled={!canManageIam} />
                            </Popconfirm>
                          </Space>
                        ) : (
                          <Typography.Text type="secondary">{t("iam.readOnly")}</Typography.Text>
                        ),
                    },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: "acls",
            label: t("iam.tabAcls", { count: acls.length }),
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <Alert
                  type="info"
                  showIcon
                  message={t("iam.aclHint")}
                />
                <div style={{ textAlign: "right" }}>
                  <Button
                    type="primary"
                    icon={<PlusOutlined />}
                    disabled={!canManageProject}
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
                    {t("iam.createAcl")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={acls}
                  columns={[
                    {
                      title: t("iam.colResType"),
                      dataIndex: "resource_type",
                      width: 110,
                      render: (resType: string) => (
                        <Tag color={resType === "datasource" ? "purple" : "geekblue"}>
                          {resType === "datasource" ? t("iam.resDatasource") : t("iam.resTask")}
                        </Tag>
                      ),
                    },
                    {
                      title: t("iam.colTargetRes"),
                      render: (_: any, r: any) => resolveResourceLabel(r.resource_type, r.resource_id),
                    },
                    {
                      title: t("iam.colSubject"),
                      render: (_: any, r: any) => `${r.display_name} (${r.username})`,
                    },
                    {
                      title: t("iam.colEffect"),
                      dataIndex: "effect",
                      width: 90,
                      render: (e: string) => (
                        <Tag color={e === "deny" ? "red" : "green"}>{e.toUpperCase()}</Tag>
                      ),
                    },
                    {
                      title: t("iam.colActions"),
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
                      title: t("common.actions"),
                      width: 90,
                      render: (_: any, r: any) => (
                        <Popconfirm
                          title={t("iam.deleteAclConfirm")}
                          disabled={!canManageProject}
                          onConfirm={async () => {
                            try {
                              await api.delete(`/api/v1/projects/${currentProjectId}/acls/${r.id}`);
                              message.success(t("cluster.deleted"));
                              load();
                            } catch (e: any) {
                              message.error(e?.message || "删除 ACL 规则失败");
                            }
                          }}
                        >
                          <Button size="small" danger icon={<DeleteOutlined />} disabled={!canManageProject} />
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
            label: t("iam.tabSso", { count: ssoProviders.length }),
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                  <Typography.Text type="secondary">
                    {t("iam.ssoHint")}
                  </Typography.Text>
                  <Button
                    type="primary"
                    icon={<SafetyOutlined />}
                    disabled={!canManageIam}
                    onClick={() => openSsoModal()}
                  >
                    {t("iam.createSso")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  size="small"
                  dataSource={ssoProviders}
                  columns={[
                    { title: t("iam.colProviderName"), dataIndex: "name", render: (v: string) => <strong>{v}</strong> },
                    { title: t("iam.colProtocol"), dataIndex: "provider_type", render: (v: string) => <Tag>{v.toUpperCase()}</Tag> },
                    { title: "Client ID", dataIndex: "client_id", render: (v: string) => <code>{v}</code> },
                    {
                      title: t("iam.colRedirectUri"),
                      render: (_: any, r: any) => (
                        <code>{`${origin}/api/v1/auth/sso/${r.id}/callback`}</code>
                      ),
                    },
                    {
                      title: t("iam.colAutoCreate"),
                      dataIndex: "auto_create_user",
                      render: (v: boolean) =>
                        v ? <Tag color="cyan">{t("iam.jitCreate")}</Tag> : <Tag>{t("iam.existingOnly")}</Tag>,
                    },
                    {
                      title: t("common.status"),
                      dataIndex: "enabled",
                      render: (v: boolean) =>
                        v ? <Tag color="green">{t("common.enable")}</Tag> : <Tag>{t("common.disable")}</Tag>,
                    },
                    {
                      title: t("common.actions"),
                      width: 130,
                      render: (_: any, r: any) => (
                        <Space size={4}>
                          <Button
                            size="small"
                            icon={<EditOutlined />}
                            disabled={!canManageIam}
                            onClick={() => openSsoModal(r)}
                          />
                          <Popconfirm
                            title={t("iam.deleteSsoConfirm")}
                            disabled={!canManageIam}
                            onConfirm={async () => {
                              try {
                                await api.delete(`/api/v1/sso-providers/${r.id}`);
                                message.success(t("cluster.deleted"));
                                load();
                              } catch (e: any) {
                                message.error(e?.message || "删除 SSO 提供商失败");
                              }
                            }}
                          >
                            <Button size="small" danger icon={<DeleteOutlined />} disabled={!canManageIam} />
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
            label: t("iam.tabTokens", { count: tokens.length }),
            children: (
              <Space direction="vertical" style={{ width: "100%" }}>
                <div style={{ textAlign: "right" }}>
                  <Button type="primary" icon={<KeyOutlined />} onClick={() => setTokOpen(true)}>
                    {t("iam.issueToken")}
                  </Button>
                </div>
                <Table
                  rowKey="id"
                  dataSource={tokens}
                  columns={[
                    { title: t("common.name"), dataIndex: "name" },
                    { title: t("iam.colPrefix"), dataIndex: "token_prefix", render: (v: string) => <code>{v}...</code> },
                    { title: t("iam.colExpiresAt"), dataIndex: "expires_at", render: (v: string) => v || t("iam.neverExpires") },
                    { title: t("iam.colLastUsed"), dataIndex: "last_used_at", render: (v: string) => v || "-" },
                    {
                      title: t("common.status"),
                      render: (_: any, r: any) =>
                        r.revoked_at ? (
                          <Tag color="red">{t("iam.tokenRevoked")}</Tag>
                        ) : (
                          <Tag color="green">{t("iam.tokenActive")}</Tag>
                        ),
                    },
                    {
                      title: t("common.actions"),
                      width: 100,
                      render: (_: any, r: any) =>
                        !r.revoked_at && (
                          <Popconfirm
                            title={t("iam.revokeTokenConfirm")}
                            onConfirm={async () => {
                              try {
                                await api.delete(`/api/v1/api-tokens/${r.id}`);
                                load();
                              } catch (e: any) {
                                message.error(e?.message || "吊销令牌失败");
                              }
                            }}
                          >
                            <Button size="small" danger>
                              {t("iam.revokeToken")}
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
          let v: any;
          try {
            v = await userForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await resetPwdForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await roleForm.validateFields();
          } catch {
            return;
          }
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
          <Form.Item name="description" label="描述">
            <Input placeholder="角色职责与权限范围说明" />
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
          let v: any;
          try {
            v = await projForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await memberForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await aclForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await ssoForm.validateFields();
          } catch {
            return;
          }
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
          let v: any;
          try {
            v = await tokForm.validateFields();
          } catch {
            return;
          }
          try {
            const res = await api.post("/api/v1/api-tokens", {
              name: v.name,
              project_id: currentProjectId,
              expires_days: v.expires_days || 90,
            });
            setTokOpen(false);
            tokForm.resetFields();
            load();
            modal.success({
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
