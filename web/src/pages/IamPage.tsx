import React, { useCallback, useEffect, useState } from "react";
import {
  DeleteOutlined,
  KeyOutlined,
  PlusOutlined,
  ReloadOutlined,
  UserAddOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
  Checkbox,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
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
  const [loading, setLoading] = useState(false);

  const [userOpen, setUserOpen] = useState(false);
  const [userForm] = Form.useForm();
  const [roleOpen, setRoleOpen] = useState(false);
  const [roleForm] = Form.useForm();
  const [projOpen, setProjOpen] = useState(false);
  const [projForm] = Form.useForm();
  const [memberOpen, setMemberOpen] = useState(false);
  const [memberForm] = Form.useForm();
  const [tokOpen, setTokOpen] = useState(false);
  const [tokForm] = Form.useForm();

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
      if (currentProjectId) {
        try {
          const mRes = await api.get(`/api/v1/projects/${currentProjectId}/members`);
          setMembers(mRes.items || []);
        } catch {
          setMembers([]);
        }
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

  return (
    <Card
      title="用户、角色权限与工作空间管理 (IAM / RBAC)"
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
                  <Button type="primary" icon={<UserAddOutlined />} onClick={() => setUserOpen(true)}>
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
                      title: "状态",
                      dataIndex: "status",
                      render: (s: string) => <Tag color={s === "active" ? "green" : "red"}>{s}</Tag>,
                    },
                    { title: "最近登录", dataIndex: "last_login_at", render: (v: string) => v || "-" },
                    {
                      title: "操作",
                      width: 140,
                      render: (_: any, r: any) => (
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
                      ),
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
                  <Button type="primary" icon={<PlusOutlined />} onClick={() => setProjOpen(true)}>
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
                            await api.delete(
                              `/api/v1/projects/${currentProjectId}/members/${r.user_id}`,
                            );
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
                  <Button type="primary" icon={<PlusOutlined />} onClick={() => setRoleOpen(true)}>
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

      <Modal
        title="新建系统用户"
        open={userOpen}
        onCancel={() => setUserOpen(false)}
        onOk={async () => {
          const v = await userForm.validateFields();
          try {
            await api.post("/api/v1/users", v);
            message.success("用户已创建");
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
            <Input />
          </Form.Item>
          <Form.Item name="display_name" label="显示名称">
            <Input />
          </Form.Item>
          <Form.Item name="email" label="邮箱">
            <Input />
          </Form.Item>
          <Form.Item name="password" label="初始密码" rules={[{ required: true, min: 6 }]}>
            <Input.Password />
          </Form.Item>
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

      <Modal
        title="新建自定义角色"
        open={roleOpen}
        onCancel={() => setRoleOpen(false)}
        onOk={async () => {
          const v = await roleForm.validateFields();
          try {
            await api.post("/api/v1/roles", v);
            message.success("角色已创建");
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
            <Input placeholder="例如：cdc_reviewer" />
          </Form.Item>
          <Form.Item name="name" label="角色名称" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Form.Item name="scope" label="作用域" initialValue="project">
            <Select options={[{ value: "project", label: "项目级" }, { value: "system", label: "系统级" }]} />
          </Form.Item>
          <Form.Item name="permissions" label="勾选权限点" rules={[{ required: true }]}>
            <Checkbox.Group
              options={permissions.map((p) => ({ value: p.code, label: `${p.label} (${p.code})` }))}
            />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title="新建工作空间"
        open={projOpen}
        onCancel={() => setProjOpen(false)}
        onOk={async () => {
          const v = await projForm.validateFields();
          try {
            await api.post("/api/v1/projects", v);
            message.success("工作空间已创建");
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
            <Input placeholder="例如：finance-prod" />
          </Form.Item>
          <Form.Item name="name" label="工作空间名称" rules={[{ required: true }]}>
            <Input placeholder="例如：金融核心数仓" />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input />
          </Form.Item>
        </Form>
      </Modal>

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
