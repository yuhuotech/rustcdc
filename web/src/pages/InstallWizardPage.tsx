import React, { useEffect, useState } from "react";
import {
  ApiOutlined,
  CheckCircleOutlined,
  CloudServerOutlined,
  CopyOutlined,
  DatabaseOutlined,
  KeyOutlined,
  LockOutlined,
  MailOutlined,
  ReloadOutlined,
  RocketOutlined,
  SafetyCertificateOutlined,
  SettingOutlined,
  UserOutlined,
} from "@ant-design/icons";
import {
  Alert,
  App as AntdApp,
  Button,
  Card,
  Col,
  Descriptions,
  Divider,
  Form,
  Input,
  InputNumber,
  Result,
  Row,
  Segmented,
  Select,
  Space,
  Spin,
  Steps,
  Switch,
  Tag,
  Typography,
} from "antd";
import { useNavigate } from "react-router-dom";
import { api, saveTokens } from "../api/client";
import { RustCdcLogo } from "../components/RustCdcLogo";
import { useAuth } from "../context/AuthContext";

type DbDialectId = "sqlite" | "postgres" | "mysql";
type ConnectMode = "form" | "url";

interface InstallStatusResp {
  installed: boolean;
  setup_required: boolean;
  version: string;
  listen_addr: string;
  config_path: string;
  default_public_url: string;
  default_wal_dir: string;
  default_sqlite_path: string;
  default_embedded_agent: boolean;
  suggested_master_key: string;
  latest_schema_version: string;
  total_migrations: number;
}

interface DbProbeInfo {
  dialect: string;
  server_version: string;
  is_existing_rustcdc_db: boolean;
  applied_migrations: string[];
  pending_migrations: string[];
  existing_user_count: number;
  target_schema_version: string;
  note?: string | null;
}

interface TestDbResp {
  ok: boolean;
  latency_ms: number;
  masked_url: string;
  probe: DbProbeInfo;
}

interface InstallCompleteResp {
  ok: boolean;
  installed: boolean;
  attached_existing_db: boolean;
  config_path: string;
  db_dialect: string;
  masked_database_url: string;
  embedded_agent: boolean;
  public_url: string;
  wal_dir: string;
  migration_report: {
    dialect: string;
    applied_before: string[];
    newly_applied: string[];
    current_version?: string | null;
    total_migrations: number;
  };
  access_token?: string;
  refresh_token?: string;
  user?: {
    id: number;
    username: string;
    display_name: string;
  };
}

const DIALECT_CARDS: Array<{
  id: DbDialectId;
  title: string;
  badge: string;
  badgeColor: string;
  desc: string;
  defaultPort?: number;
  urlPlaceholder: string;
}> = [
  {
    id: "sqlite",
    title: "SQLite 3",
    badge: "单机开箱即用",
    badgeColor: "green",
    desc: "本地 WAL 单文件，零外部依赖，适合快速部署与轻量运行。",
    urlPlaceholder: "sqlite://./rustcdc.db?mode=rwc",
  },
  {
    id: "postgres",
    title: "PostgreSQL 14+",
    badge: "生产推荐",
    badgeColor: "blue",
    desc: "支持多实例高可用与高并发，生产集群首选元数据库。",
    defaultPort: 5432,
    urlPlaceholder: "postgres://postgres:password@127.0.0.1:5432/rustcdc?sslmode=prefer",
  },
  {
    id: "mysql",
    title: "MySQL 8.0+",
    badge: "企业兼容",
    badgeColor: "orange",
    desc: "兼容 InnoDB / utf8mb4，无缝接入企业现有 MySQL 集群。",
    defaultPort: 3306,
    urlPlaceholder: "mysql://root:password@127.0.0.1:3306/rustcdc?ssl-mode=preferred",
  },
];

function generateClientHexKey(): string {
  const arr = new Uint8Array(32);
  if (typeof window !== "undefined" && window.crypto?.getRandomValues) {
    window.crypto.getRandomValues(arr);
  } else {
    for (let i = 0; i < arr.length; i++) {
      arr[i] = Math.floor(Math.random() * 256);
    }
  }
  return Array.from(arr)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

function resolveDefaultPublicUrl(serverDefault: string): string {
  if (typeof window === "undefined") return serverDefault || "http://127.0.0.1:8080";
  try {
    const parsed = new URL(serverDefault || "http://127.0.0.1:8080");
    const browserHost = window.location.hostname;
    if (
      (parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost" || parsed.hostname === "0.0.0.0") &&
      browserHost &&
      browserHost !== "127.0.0.1" &&
      browserHost !== "localhost"
    ) {
      parsed.hostname = browserHost;
      return parsed.origin;
    }
    return parsed.origin;
  } catch {
    return window.location.origin;
  }
}

export const InstallWizardPage: React.FC = () => {
  const { refreshAuth } = useAuth();
  const navigate = useNavigate();
  const { message } = AntdApp.useApp();

  const [loadingStatus, setLoadingStatus] = useState(true);
  const [statusInfo, setStatusInfo] = useState<InstallStatusResp | null>(null);
  const [step, setStep] = useState(0);

  // Step 2: Database state
  const [dialect, setDialect] = useState<DbDialectId>("sqlite");
  const [connectMode, setConnectMode] = useState<ConnectMode>("form");
  const [dbForm] = Form.useForm();
  const [testingDb, setTestingDb] = useState(false);
  const [dbTestResult, setDbTestResult] = useState<TestDbResp | null>(null);
  const [dbTestError, setDbTestError] = useState<string | null>(null);

  // Step 3: System & Admin state
  const [sysForm] = Form.useForm();
  const [sysValues, setSysValues] = useState<any>({
    public_url: "http://127.0.0.1:8080",
    wal_dir: "./wal",
    master_key: "",
    embedded_agent: true,
    metrics_token: "",
    admin_username: "admin",
    admin_display_name: "超级管理员",
    admin_email: "",
    admin_password: "",
  });

  // Step 4: Completion state
  const [installing, setInstalling] = useState(false);
  const [installError, setInstallError] = useState<string | null>(null);
  const [completed, setCompleted] = useState<InstallCompleteResp | null>(null);

  useEffect(() => {
    let active = true;
    (async () => {
      try {
        const res = await api.get<InstallStatusResp>("/api/v1/install/status");
        if (!active) return;
        if (res.installed && !res.setup_required) {
          await refreshAuth();
          navigate("/", { replace: true });
          return;
        }
        setStatusInfo(res);
        const defaultPublic = resolveDefaultPublicUrl(res.default_public_url);
        const initialSys = {
          public_url: defaultPublic,
          wal_dir: res.default_wal_dir || "./wal",
          master_key: res.suggested_master_key || generateClientHexKey(),
          embedded_agent: res.default_embedded_agent ?? true,
          metrics_token: "",
          admin_username: "admin",
          admin_display_name: "超级管理员",
          admin_email: "",
          admin_password: "",
          admin_password_confirm: "",
        };
        setSysValues(initialSys);
        sysForm.setFieldsValue(initialSys);
        dbForm.setFieldsValue({
          sqlite_path: res.default_sqlite_path || "./rustcdc.db",
          host: "127.0.0.1",
          port: 5432,
          database: "rustcdc",
          username: "postgres",
          password: "",
          ssl_mode: "prefer",
          database_url: "",
        });
      } catch (e: any) {
        message.error(e.message || "无法获取安装引导状态");
      } finally {
        if (active) setLoadingStatus(false);
      }
    })();
    return () => {
      active = false;
    };
  }, [dbForm, message, navigate, refreshAuth, sysForm]);

  const handleDialectChange = (next: DbDialectId) => {
    setDialect(next);
    setDbTestResult(null);
    setDbTestError(null);
    if (next === "postgres") {
      dbForm.setFieldsValue({ port: 5432, username: "postgres", ssl_mode: "prefer" });
    } else if (next === "mysql") {
      dbForm.setFieldsValue({ port: 3306, username: "root", ssl_mode: "preferred" });
    }
  };

  const buildDbPayload = () => {
    const v = dbForm.getFieldsValue(true);
    if (connectMode === "url") {
      return {
        connect_mode: "url",
        dialect,
        database_url: (v.database_url || "").trim(),
      };
    }
    if (dialect === "sqlite") {
      return {
        connect_mode: "form",
        dialect: "sqlite",
        sqlite_path: (v.sqlite_path || "./rustcdc.db").trim(),
      };
    }
    return {
      connect_mode: "form",
      dialect,
      host: (v.host || "").trim(),
      port: Number(v.port) || (dialect === "postgres" ? 5432 : 3306),
      database: (v.database || "").trim(),
      username: (v.username || "").trim(),
      password: v.password ?? "",
      ssl_mode: v.ssl_mode || undefined,
    };
  };

  const handleTestDb = async (): Promise<TestDbResp | null> => {
    try {
      await dbForm.validateFields();
    } catch {
      return null;
    }
    setTestingDb(true);
    setDbTestError(null);
    try {
      const res = await api.post<TestDbResp>("/api/v1/install/test-db", buildDbPayload());
      setDbTestResult(res);
      message.success(`数据库连接成功（耗时 ${res.latency_ms} ms）`);
      return res;
    } catch (e: any) {
      setDbTestResult(null);
      setDbTestError(e.message || "数据库连接失败");
      return null;
    } finally {
      setTestingDb(false);
    }
  };

  const goFromDbToSystem = async () => {
    if (!dbTestResult) {
      const tested = await handleTestDb();
      if (!tested) return;
    }
    setStep(2);
  };

  const goFromSystemToConfirm = async () => {
    try {
      const vals = await sysForm.validateFields();
      setSysValues((prev: any) => ({ ...prev, ...vals }));
      setInstallError(null);
      setStep(3);
    } catch {
      // inline form errors displayed
    }
  };

  const handleCompleteInstall = async () => {
    setInstalling(true);
    setInstallError(null);
    const attachedUsers = (dbTestResult?.probe?.existing_user_count ?? 0) > 0;
    try {
      const payload: any = {
        db: buildDbPayload(),
        master_key: (sysValues.master_key || "").trim(),
        public_url: (sysValues.public_url || "").trim(),
        wal_dir: (sysValues.wal_dir || "./wal").trim(),
        embedded_agent: Boolean(sysValues.embedded_agent),
        metrics_token: (sysValues.metrics_token || "").trim() || undefined,
      };
      if (!attachedUsers) {
        payload.admin = {
          username: (sysValues.admin_username || "").trim(),
          password: sysValues.admin_password,
          display_name: (sysValues.admin_display_name || "超级管理员").trim(),
          email: (sysValues.admin_email || "").trim() || undefined,
        };
      }
      const res = await api.post<InstallCompleteResp>("/api/v1/install/complete", payload);
      if (res.access_token) {
        saveTokens(res.access_token, res.refresh_token);
      }
      setCompleted(res);
      message.success("RustCDC 初始化安装完成，服务已自动切换至正式运行状态！");
    } catch (e: any) {
      setInstallError(e.message || "安装执行失败，请检查配置后重试");
    } finally {
      setInstalling(false);
    }
  };

  const enterConsole = async () => {
    await refreshAuth();
    if (completed?.attached_existing_db && !completed?.access_token) {
      navigate("/login", { replace: true });
    } else {
      navigate("/", { replace: true });
    }
  };

  const copyText = async (text: string, label: string) => {
    try {
      await navigator.clipboard.writeText(text);
      message.success(`已复制${label}`);
    } catch {
      message.warning("浏览器未授权剪贴板写入，请手动选中复制");
    }
  };

  if (loadingStatus) {
    return (
      <div className="rustcdc-entry-shell">
        <Spin size="large" tip="正在检测 RustCDC 安装环境..." />
      </div>
    );
  }

  const hasExistingUsers = (dbTestResult?.probe?.existing_user_count ?? 0) > 0;
  const activeDialectCard = DIALECT_CARDS.find((c) => c.id === dialect)!;

  return (
    <div className="rustcdc-entry-shell">
      <div className="rustcdc-split-card rustcdc-split-card--install">
        {/* Left Vertical Steps & Brand Sidebar */}
        <div className="rustcdc-split-aside rustcdc-split-aside--install">
          <div>
            <RustCdcLogo
              size={40}
              showWordmark
              subtitle="首次初始化安装向导"
              theme="dark"
            />

            <div style={{ marginTop: 28 }}>
              <Steps
                direction="vertical"
                size="small"
                current={completed ? 4 : step}
                className="rustcdc-dark-steps"
                items={[
                  {
                    title: "环境检查",
                    description: "核对版本、监听与落盘路径",
                    icon: <RocketOutlined />,
                  },
                  {
                    title: "元数据库",
                    description: "选择数据库类型并测试连通",
                    icon: <DatabaseOutlined />,
                  },
                  {
                    title: "系统与管理员",
                    description: "加密主密钥、运行参数与超管",
                    icon: <SettingOutlined />,
                  },
                  {
                    title: "确认并上线",
                    description: "建表迁移、落盘配置并热切换",
                    icon: <SafetyCertificateOutlined />,
                  },
                ]}
              />
            </div>
          </div>

          <div
            style={{
              paddingTop: 16,
              borderTop: "1px solid rgba(148, 163, 184, 0.16)",
              display: "flex",
              flexDirection: "column",
              gap: 8,
            }}
          >
            <Space wrap size={6}>
              <span className="rustcdc-aside-pill">v{statusInfo?.version || "0.1.0"}</span>
              <span className="rustcdc-aside-pill">Schema {statusInfo?.latest_schema_version}</span>
            </Space>
            <div style={{ fontSize: 12, color: "rgba(148, 163, 184, 0.78)", lineHeight: 1.5 }}>
              后续升级重启时将自动加载配置文件并执行增量数据库迁移，无需重复安装。
            </div>
          </div>
        </div>

        {/* Right Workspace Panel */}
        <div className="rustcdc-split-main rustcdc-split-main--install">
          {/* Step 0: Welcome & Environment Check */}
          {step === 0 && !completed && (
            <>
              <div>
                <div style={{ marginBottom: 18 }}>
                  <Typography.Title level={4} style={{ margin: 0, color: "var(--rcdc-text)" }}>
                    欢迎使用 RustCDC · 首次启动环境检查
                  </Typography.Title>
                  <Typography.Text type="secondary" style={{ fontSize: 13 }}>
                    未检测到现有运行配置文件，完成以下配置后服务将无缝切换进入控制台，无需手动重启进程。
                  </Typography.Text>
                </div>

                <Descriptions bordered size="small" column={{ xs: 1, sm: 2 }} style={{ marginBottom: 18 }}>
                  <Descriptions.Item label="程序版本">RustCDC v{statusInfo?.version}</Descriptions.Item>
                  <Descriptions.Item label="服务监听地址">
                    <code>{statusInfo?.listen_addr}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="配置文件路径">
                    <code>{statusInfo?.config_path}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="内置迁移版本">
                    <Tag color="cyan" style={{ marginRight: 6 }}>
                      {statusInfo?.latest_schema_version}
                    </Tag>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      共 {statusInfo?.total_migrations} 个版本脚本
                    </Typography.Text>
                  </Descriptions.Item>
                </Descriptions>

                <Typography.Text strong style={{ display: "block", marginBottom: 10, fontSize: 13 }}>
                  支持按需选择以下元数据库（安装时自动建表，后续升级自动增量迁移）
                </Typography.Text>
                <Row gutter={[12, 12]}>
                  {DIALECT_CARDS.map((card) => (
                    <Col xs={24} sm={8} key={card.id}>
                      <Card
                        size="small"
                        style={{ height: "100%", background: "var(--rcdc-surface-muted)", borderColor: "var(--rcdc-border)" }}
                        styles={{ body: { padding: 14 } }}
                      >
                        <Space style={{ justifyContent: "space-between", width: "100%", marginBottom: 6 }}>
                          <Typography.Text strong>{card.title}</Typography.Text>
                          <Tag color={card.badgeColor} style={{ margin: 0 }}>
                            {card.badge}
                          </Tag>
                        </Space>
                        <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.5, display: "block" }}>
                          {card.desc}
                        </Typography.Text>
                      </Card>
                    </Col>
                  ))}
                </Row>
              </div>

              <div className="rustcdc-install-footer">
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  配置文件落盘权限为 0600，仅当前系统用户可读
                </Typography.Text>
                <Button type="primary" size="large" onClick={() => setStep(1)}>
                  开始配置元数据库
                </Button>
              </div>
            </>
          )}

          {/* Step 1: Database Selection & Connection Test */}
          {step === 1 && !completed && (
            <>
              <div>
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    flexWrap: "wrap",
                    gap: 8,
                    marginBottom: 14,
                  }}
                >
                  <div>
                    <Typography.Title level={4} style={{ margin: 0, color: "var(--rcdc-text)" }}>
                      选择元数据库与连接方式
                    </Typography.Title>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      测试连接为只读探活，可自动识别全新库或已有 RustCDC 历史库
                    </Typography.Text>
                  </div>
                  <Segmented
                    value={connectMode}
                    onChange={(val) => {
                      setConnectMode(val as ConnectMode);
                      setDbTestResult(null);
                      setDbTestError(null);
                    }}
                    options={[
                      { label: "表单填写", value: "form" },
                      { label: "连接串 (URL)", value: "url" },
                    ]}
                  />
                </div>

                <Row gutter={[10, 10]} style={{ marginBottom: 16 }}>
                  {DIALECT_CARDS.map((card) => {
                    const selected = dialect === card.id;
                    return (
                      <Col xs={24} sm={8} key={card.id}>
                        <Card
                          hoverable
                          size="small"
                          onClick={() => handleDialectChange(card.id)}
                          styles={{ body: { padding: "12px 14px" } }}
                          style={{
                            height: "100%",
                            cursor: "pointer",
                            borderColor: selected ? "#2563eb" : "var(--rcdc-border)",
                            borderWidth: selected ? 2 : 1,
                            background: selected ? "var(--rcdc-selected-bg)" : "var(--rcdc-surface)",
                          }}
                        >
                          <Space style={{ justifyContent: "space-between", width: "100%", marginBottom: 4 }}>
                            <Typography.Text strong>{card.title}</Typography.Text>
                            <Tag color={card.badgeColor} style={{ margin: 0 }}>
                              {card.badge}
                            </Tag>
                          </Space>
                          <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.45, display: "block" }}>
                            {card.desc}
                          </Typography.Text>
                        </Card>
                      </Col>
                    );
                  })}
                </Row>

                <Form
                  form={dbForm}
                  layout="vertical"
                  requiredMark={false}
                  onValuesChange={() => {
                    setDbTestResult(null);
                    setDbTestError(null);
                  }}
                >
                  {connectMode === "url" ? (
                    <Form.Item
                      name="database_url"
                      label={`${activeDialectCard.title} 连接串 (DSN / URL)`}
                      rules={[{ required: true, message: "请输入完整的数据库连接串" }]}
                      extra="密码含 @、:、/、# 等特殊字符请先做 URL 编码，或切换「表单填写」自动编码。"
                      style={{ marginBottom: 14 }}
                    >
                      <Input prefix={<ApiOutlined />} placeholder={activeDialectCard.urlPlaceholder} />
                    </Form.Item>
                  ) : dialect === "sqlite" ? (
                    <Form.Item
                      name="sqlite_path"
                      label="SQLite 数据库文件路径"
                      rules={[{ required: true, message: "请填写 SQLite 文件路径" }]}
                      extra="路径不存在时将在安装执行阶段自动创建（启用 WAL 模式）；指向已有库则自动保留原数据并增量升级。"
                      style={{ marginBottom: 14 }}
                    >
                      <Input prefix={<DatabaseOutlined />} placeholder="./rustcdc.db" />
                    </Form.Item>
                  ) : (
                    <>
                      <Row gutter={12}>
                        <Col xs={24} sm={10}>
                          <Form.Item
                            name="host"
                            label="主机地址 (Host)"
                            rules={[{ required: true, message: "请填写主机地址" }]}
                            style={{ marginBottom: 12 }}
                          >
                            <Input prefix={<CloudServerOutlined />} placeholder="127.0.0.1" />
                          </Form.Item>
                        </Col>
                        <Col xs={12} sm={4}>
                          <Form.Item
                            name="port"
                            label="端口"
                            rules={[{ required: true, message: "必填" }]}
                            style={{ marginBottom: 12 }}
                          >
                            <InputNumber min={1} max={65535} style={{ width: "100%" }} />
                          </Form.Item>
                        </Col>
                        <Col xs={12} sm={5}>
                          <Form.Item
                            name="database"
                            label="数据库名"
                            rules={[{ required: true, message: "请填写库名" }]}
                            style={{ marginBottom: 12 }}
                          >
                            <Input placeholder="rustcdc" />
                          </Form.Item>
                        </Col>
                        <Col xs={24} sm={5}>
                          <Form.Item name="ssl_mode" label="SSL 模式" style={{ marginBottom: 12 }}>
                            <Select
                              options={
                                dialect === "postgres"
                                  ? [
                                      { value: "prefer", label: "prefer" },
                                      { value: "disable", label: "disable" },
                                      { value: "require", label: "require" },
                                      { value: "verify-ca", label: "verify-ca" },
                                      { value: "verify-full", label: "verify-full" },
                                    ]
                                  : [
                                      { value: "preferred", label: "preferred" },
                                      { value: "disabled", label: "disabled" },
                                      { value: "required", label: "required" },
                                    ]
                              }
                            />
                          </Form.Item>
                        </Col>
                      </Row>
                      <Row gutter={12}>
                        <Col xs={24} sm={12}>
                          <Form.Item
                            name="username"
                            label="数据库用户名"
                            rules={[{ required: true, message: "请填写数据库用户名" }]}
                            style={{ marginBottom: 14 }}
                          >
                            <Input prefix={<UserOutlined />} placeholder={dialect === "postgres" ? "postgres" : "root"} />
                          </Form.Item>
                        </Col>
                        <Col xs={24} sm={12}>
                          <Form.Item name="password" label="数据库密码" style={{ marginBottom: 14 }}>
                            <Input.Password prefix={<LockOutlined />} placeholder="特殊字符将自动 URL 编码" />
                          </Form.Item>
                        </Col>
                      </Row>
                    </>
                  )}
                </Form>

                <Space style={{ marginBottom: dbTestError || dbTestResult ? 12 : 0 }}>
                  <Button icon={<ApiOutlined />} onClick={handleTestDb} loading={testingDb}>
                    测试数据库连接
                  </Button>
                  {dbTestResult && (
                    <Tag color="success">
                      已通过 · {dbTestResult.probe.server_version} ({dbTestResult.latency_ms} ms)
                    </Tag>
                  )}
                </Space>

                {dbTestError && (
                  <Alert type="error" showIcon message="连接测试未通过" description={dbTestError} />
                )}

                {dbTestResult && (
                  <Alert
                    type="success"
                    showIcon
                    message={dbTestResult.probe.note || "数据库连接探活成功"}
                    description={
                      <Space wrap size={6} style={{ marginTop: 2 }}>
                        <code style={{ fontSize: 12 }}>{dbTestResult.masked_url}</code>
                        {dbTestResult.probe.is_existing_rustcdc_db ? (
                          <Tag color="gold">已有用户: {dbTestResult.probe.existing_user_count}</Tag>
                        ) : (
                          <Tag color="green">全新初始化</Tag>
                        )}
                        {dbTestResult.probe.pending_migrations.length > 0 ? (
                          <Tag color="cyan">
                            待自动执行迁移: {dbTestResult.probe.pending_migrations.join(", ")}
                          </Tag>
                        ) : (
                          <Tag color="success">表结构已是最新</Tag>
                        )}
                      </Space>
                    }
                  />
                )}
              </div>

              <div className="rustcdc-install-footer">
                <Button onClick={() => setStep(0)}>上一步</Button>
                <Button type="primary" size="large" loading={testingDb} onClick={goFromDbToSystem}>
                  {dbTestResult ? "下一步：系统与管理员" : "测试连接并继续"}
                </Button>
              </div>
            </>
          )}

          {/* Step 2: Core System Config & Super Admin */}
          {step === 2 && !completed && (
            <>
              <Form form={sysForm} layout="vertical" requiredMark={false} initialValues={sysValues}>
                <div style={{ marginBottom: 14 }}>
                  <Typography.Title level={4} style={{ margin: 0, color: "var(--rcdc-text)" }}>
                    系统核心参数与超级管理员
                  </Typography.Title>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    所有核心参数将加密或以 0600 权限安全持久化至本地配置文件
                  </Typography.Text>
                </div>

                <Row gutter={12}>
                  <Col xs={24} sm={14}>
                    <Form.Item
                      name="public_url"
                      label="外部访问地址 (Public URL)"
                      rules={[
                        { required: true, message: "请填写外部访问地址" },
                        { pattern: /^https?:\/\/.+/, message: "必须以 http:// 或 https:// 开头" },
                      ]}
                      style={{ marginBottom: 12 }}
                    >
                      <Input placeholder="http://192.168.1.10:8080" />
                    </Form.Item>
                  </Col>
                  <Col xs={24} sm={10}>
                    <Form.Item
                      name="wal_dir"
                      label="本地 WAL 缓存目录"
                      rules={[{ required: true, message: "请填写 WAL 目录" }]}
                      style={{ marginBottom: 12 }}
                    >
                      <Input placeholder="./wal" />
                    </Form.Item>
                  </Col>
                </Row>

                <Row gutter={12}>
                  <Col xs={24} sm={15}>
                    <Form.Item
                      label="数据加密主密钥 (AES-256-GCM & JWT，请妥善备份)"
                      style={{ marginBottom: 12 }}
                    >
                      <Space.Compact style={{ width: "100%" }}>
                        <Form.Item
                          name="master_key"
                          noStyle
                          rules={[
                            { required: true, message: "请设置主密钥" },
                            { min: 16, message: "主密钥至少 16 位字符" },
                          ]}
                        >
                          <Input.Password prefix={<KeyOutlined />} placeholder="至少 16 位随机密钥" />
                        </Form.Item>
                        <Button
                          icon={<ReloadOutlined />}
                          onClick={() => {
                            sysForm.setFieldValue("master_key", generateClientHexKey());
                            message.info("已重新生成 256-bit 随机主密钥");
                          }}
                        >
                          换一个
                        </Button>
                        <Button
                          icon={<CopyOutlined />}
                          onClick={() => copyText(sysForm.getFieldValue("master_key") || "", "主密钥")}
                        >
                          复制
                        </Button>
                      </Space.Compact>
                    </Form.Item>
                  </Col>
                  <Col xs={24} sm={9}>
                    <Form.Item
                      name="metrics_token"
                      label="Prometheus 抓取令牌（可选）"
                      style={{ marginBottom: 12 }}
                    >
                      <Input.Password placeholder="留空则内网免鉴权抓取" />
                    </Form.Item>
                  </Col>
                </Row>

                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    background: "var(--rcdc-surface-muted)",
                    border: "1px solid var(--rcdc-border)",
                    borderRadius: 8,
                    padding: "10px 14px",
                    marginBottom: 14,
                  }}
                >
                  <div>
                    <Typography.Text strong style={{ fontSize: 13 }}>
                      启动内嵌本地执行节点 (All-in-One)
                    </Typography.Text>
                    <Typography.Text type="secondary" style={{ fontSize: 12, display: "block" }}>
                      开启后安装完成即自动注册本机 Agent，单机即可直接运行实时/离线任务
                    </Typography.Text>
                  </div>
                  <Form.Item name="embedded_agent" valuePropName="checked" noStyle>
                    <Switch checkedChildren="开启" unCheckedChildren="关闭" />
                  </Form.Item>
                </div>

                <Divider style={{ margin: "12px 0" }} />

                {hasExistingUsers ? (
                  <Alert
                    type="info"
                    showIcon
                    message="检测到目标库已有用户账号，将自动跳过新建管理员"
                    description={`当前库内已有 ${dbTestResult?.probe.existing_user_count} 个账号，安装后保留原数据并请使用原有账号登录。`}
                  />
                ) : (
                  <>
                    <Row gutter={12}>
                      <Col xs={24} sm={8}>
                        <Form.Item
                          name="admin_username"
                          label="超级管理员用户名"
                          rules={[
                            { required: true, message: "请输入用户名" },
                            { min: 3, max: 64, message: "长度为 3~64 位" },
                          ]}
                          style={{ marginBottom: 10 }}
                        >
                          <Input prefix={<UserOutlined />} placeholder="admin" />
                        </Form.Item>
                      </Col>
                      <Col xs={24} sm={8}>
                        <Form.Item
                          name="admin_display_name"
                          label="显示名称"
                          style={{ marginBottom: 10 }}
                        >
                          <Input placeholder="超级管理员" />
                        </Form.Item>
                      </Col>
                      <Col xs={24} sm={8}>
                        <Form.Item name="admin_email" label="邮箱（可选）" style={{ marginBottom: 10 }}>
                          <Input prefix={<MailOutlined />} placeholder="admin@example.com" />
                        </Form.Item>
                      </Col>
                    </Row>
                    <Row gutter={12}>
                      <Col xs={24} sm={12}>
                        <Form.Item
                          name="admin_password"
                          label="管理员密码"
                          rules={[
                            { required: true, message: "请设置管理员密码" },
                            { min: 6, message: "密码长度至少 6 位" },
                          ]}
                          style={{ marginBottom: 0 }}
                        >
                          <Input.Password prefix={<LockOutlined />} placeholder="至少 6 位字符" />
                        </Form.Item>
                      </Col>
                      <Col xs={24} sm={12}>
                        <Form.Item
                          name="admin_password_confirm"
                          label="确认管理员密码"
                          dependencies={["admin_password"]}
                          rules={[
                            { required: true, message: "请再次输入密码" },
                            ({ getFieldValue }) => ({
                              validator(_, value) {
                                if (!value || getFieldValue("admin_password") === value) {
                                  return Promise.resolve();
                                }
                                return Promise.reject(new Error("两次输入的密码不一致"));
                              },
                            }),
                          ]}
                          style={{ marginBottom: 0 }}
                        >
                          <Input.Password prefix={<LockOutlined />} placeholder="再次输入管理员密码" />
                        </Form.Item>
                      </Col>
                    </Row>
                  </>
                )}
              </Form>

              <div className="rustcdc-install-footer">
                <Button onClick={() => setStep(1)}>上一步</Button>
                <Button type="primary" size="large" onClick={goFromSystemToConfirm}>
                  下一步：核对配置
                </Button>
              </div>
            </>
          )}

          {/* Step 3: Review & Execute */}
          {step === 3 && !completed && (
            <>
              <div>
                <div style={{ marginBottom: 16 }}>
                  <Typography.Title level={4} style={{ margin: 0, color: "var(--rcdc-text)" }}>
                    核对配置并执行初始化安装
                  </Typography.Title>
                  <Typography.Text type="secondary" style={{ fontSize: 13 }}>
                    确认无误后将依次执行：建表/增量迁移 → 初始化默认权限与工作空间 → 落盘配置（0600）→ 热切换上线并永久锁定安装接口。
                  </Typography.Text>
                </div>

                <Descriptions bordered size="small" column={{ xs: 1, sm: 2 }}>
                  <Descriptions.Item label="元数据库类型">
                    <Tag color="blue">{dialect.toUpperCase()}</Tag>
                  </Descriptions.Item>
                  <Descriptions.Item label="数据库状态">
                    {dbTestResult?.probe.is_existing_rustcdc_db ? (
                      <Tag color="gold">接入已有库（增量升级）</Tag>
                    ) : (
                      <Tag color="green">全新初始化建表</Tag>
                    )}
                  </Descriptions.Item>
                  <Descriptions.Item label="数据库连接目标" span={2}>
                    <code>{dbTestResult?.masked_url || "-"}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="待执行迁移脚本" span={2}>
                    {dbTestResult?.probe.pending_migrations.length ? (
                      <Space wrap size={6}>
                        {dbTestResult.probe.pending_migrations.map((m) => (
                          <Tag color="cyan" key={m}>
                            {m}
                          </Tag>
                        ))}
                      </Space>
                    ) : (
                      <Tag color="success">表结构已是最新（无需新增迁移）</Tag>
                    )}
                  </Descriptions.Item>
                  <Descriptions.Item label="外部访问地址">
                    <code>{sysValues.public_url}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="WAL 缓存目录">
                    <code>{sysValues.wal_dir}</code>
                  </Descriptions.Item>
                  <Descriptions.Item label="内嵌本地执行节点">
                    {sysValues.embedded_agent ? <Tag color="green">开启</Tag> : <Tag>关闭</Tag>}
                  </Descriptions.Item>
                  <Descriptions.Item label="数据加密主密钥">
                    已配置（{String(sysValues.master_key || "").length} 位）
                  </Descriptions.Item>
                  <Descriptions.Item label="超级管理员">
                    {hasExistingUsers
                      ? "沿用数据库现有账号"
                      : `${sysValues.admin_username} (${sysValues.admin_display_name || "超级管理员"})`}
                  </Descriptions.Item>
                  <Descriptions.Item label="配置文件落盘路径">
                    <code>{statusInfo?.config_path}</code>
                  </Descriptions.Item>
                </Descriptions>

                {installError && (
                  <Alert
                    type="error"
                    showIcon
                    message="初始化安装失败"
                    description={installError}
                    style={{ marginTop: 14 }}
                  />
                )}
              </div>

              <div className="rustcdc-install-footer">
                <Button disabled={installing} onClick={() => setStep(2)}>
                  返回修改
                </Button>
                <Button
                  type="primary"
                  size="large"
                  icon={<RocketOutlined />}
                  loading={installing}
                  onClick={handleCompleteInstall}
                >
                  {installing ? "正在初始化数据库并上线..." : "开始初始化并启动系统"}
                </Button>
              </div>
            </>
          )}

          {/* Completed Screen */}
          {completed && (
            <div style={{ margin: "auto 0" }}>
              <Result
                status="success"
                icon={<CheckCircleOutlined />}
                title="RustCDC 初始化安装完成！"
                subTitle="配置文件已安全落盘，服务已在线切换至正式运行状态，安装向导接口已永久锁定。"
                style={{ padding: "8px 0 16px" }}
                extra={[
                  <Button type="primary" size="large" key="enter" onClick={enterConsole}>
                    {completed.attached_existing_db && !completed.access_token
                      ? "前往登录页面"
                      : "立即进入控制台"}
                  </Button>,
                ]}
              />
              <Descriptions bordered size="small" column={{ xs: 1, sm: 2 }}>
                <Descriptions.Item label="元数据库">
                  <Tag color="blue">{completed.db_dialect.toUpperCase()}</Tag>{" "}
                  <code>{completed.masked_database_url}</code>
                </Descriptions.Item>
                <Descriptions.Item label="当前表结构版本">
                  <Tag color="cyan">{completed.migration_report.current_version || "-"}</Tag>
                </Descriptions.Item>
                <Descriptions.Item label="本次自动应用迁移" span={2}>
                  {completed.migration_report.newly_applied.length > 0 ? (
                    <Space wrap size={6}>
                      {completed.migration_report.newly_applied.map((v) => (
                        <Tag color="green" key={v}>
                          {v}
                        </Tag>
                      ))}
                    </Space>
                  ) : (
                    <Typography.Text type="secondary">无新增迁移（数据库已是最新）</Typography.Text>
                  )}
                </Descriptions.Item>
                <Descriptions.Item label="已保存配置文件" span={2}>
                  <code>{completed.config_path}</code>（后续重启和版本升级自动读取并执行增量迁移）
                </Descriptions.Item>
              </Descriptions>
            </div>
          )}
        </div>
      </div>
    </div>
  );
};
