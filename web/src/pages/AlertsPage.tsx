import React, { useCallback, useEffect, useState } from "react";
import {
  CheckCircleOutlined,
  DeleteOutlined,
  EditOutlined,
  PlusOutlined,
  ReloadOutlined,
  SendOutlined,
} from "@ant-design/icons";
import {
  App as AntdApp,
  Button,
  Card,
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
import { useI18n } from "../i18n";

const CHANNEL_TYPES = [
  { value: "feishu", label: "飞书机器人 (Feishu Webhook)" },
  { value: "dingtalk", label: "钉钉机器人 (DingTalk Webhook)" },
  { value: "wecom", label: "企业微信机器人 (WeCom Webhook)" },
  { value: "slack", label: "Slack Incoming Webhook" },
  { value: "webhook", label: "通用 JSON Webhook" },
  { value: "email", label: "邮件通知 (SMTP Email)" },
];

interface MetricThresholdRow {
  code: string;
  label: string;
  threshold: number;
  unit: string;
  enabled: boolean;
}

const DEFAULT_REALTIME_METRICS: MetricThresholdRow[] = [
  { code: "restart_burst", label: "每10分钟内累计重启次数超过阈值", threshold: 1, unit: "次/10min", enabled: true },
  { code: "business_lag", label: "作业业务延迟超过阈值", threshold: 600, unit: "秒", enabled: true },
  { code: "transport_lag", label: "作业传输延迟超过阈值", threshold: 600, unit: "秒", enabled: true },
  { code: "schedule_no_resource", label: "作业调度失败（执行节点资源不足）", threshold: 1, unit: "次", enabled: true },
  { code: "task_failed", label: "任务运行失败", threshold: 1, unit: "次", enabled: true },
  { code: "backpressure_high", label: "Worker 背压严重", threshold: 85, unit: "%", enabled: true },
  { code: "node_cpu_high", label: "执行节点 CPU 持续高负载（持续≥3min）", threshold: 90, unit: "%", enabled: true },
  { code: "write_error", label: "目标端写入异常", threshold: 1, unit: "次", enabled: true },
  { code: "worker_crash", label: "Worker 子进程异常退出", threshold: 1, unit: "次", enabled: true },
  { code: "worker_memory_high", label: "Worker 内存占用过高", threshold: 90, unit: "%", enabled: true },
  { code: "backpressure_warn", label: "Worker 背压偏高预警", threshold: 60, unit: "%", enabled: true },
  { code: "node_offline", label: "执行节点心跳超时失联", threshold: 75, unit: "秒", enabled: true },
];

const DEFAULT_OFFLINE_METRICS: MetricThresholdRow[] = [
  { code: "task_failed", label: "离线任务运行失败", threshold: 1, unit: "次", enabled: true },
  { code: "reconcile_diff", label: "数据对账存在差异", threshold: 1, unit: "表", enabled: true },
  { code: "dirty_threshold_exceeded", label: "脏数据超过阈值触发熔断", threshold: 1, unit: "次", enabled: true },
  { code: "write_error", label: "目标端写入异常/脏数据", threshold: 1, unit: "次", enabled: true },
];

function getDefaultMetricsForScope(scope: string): MetricThresholdRow[] {
  if (scope === "offline") return DEFAULT_OFFLINE_METRICS.map((m) => ({ ...m }));
  if (scope === "all") {
    const seen = new Set(DEFAULT_REALTIME_METRICS.map((m) => m.code));
    return [
      ...DEFAULT_REALTIME_METRICS.map((m) => ({ ...m })),
      ...DEFAULT_OFFLINE_METRICS.filter((m) => !seen.has(m.code)).map((m) => ({ ...m })),
    ];
  }
  return DEFAULT_REALTIME_METRICS.map((m) => ({ ...m }));
}

export const AlertsPage: React.FC = () => {
  const { currentProjectId, hasProjectPerm } = useAuth();
  const canWriteAlert = hasProjectPerm("alert:write");
  const { t } = useI18n();
  const { message } = AntdApp.useApp();
  const [incidents, setIncidents] = useState<any[]>([]);
  const [rules, setRules] = useState<any[]>([]);
  const [channels, setChannels] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // Channel Modal
  const [chOpen, setChOpen] = useState(false);
  const [editingCh, setEditingCh] = useState<any | null>(null);
  const [chForm] = Form.useForm();
  const chType = Form.useWatch("channel_type", chForm);

  // Rule Modal with structured metric rows
  const [ruleOpen, setRuleOpen] = useState(false);
  const [editingRule, setEditingRule] = useState<any | null>(null);
  const [ruleForm] = Form.useForm();
  const [metricRows, setMetricRows] = useState<MetricThresholdRow[]>([]);

  const load = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const [incRes, rRes, cRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/alert-incidents`),
        api.get(`/api/v1/projects/${currentProjectId}/alert-rules`),
        api.get(`/api/v1/projects/${currentProjectId}/alert-channels`),
      ]);
      setIncidents(incRes.items || []);
      setRules(rRes.items || []);
      setChannels(cRes.items || []);
    } catch (e: any) {
      message.error(e.message || "加载告警数据失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    load();
  }, [load]);

  const openChannelModal = (ch?: any) => {
    setEditingCh(ch || null);
    chForm.resetFields();
    if (ch) {
      chForm.setFieldsValue({
        name: ch.name,
        channel_type: ch.channel_type,
        enabled: ch.enabled,
        ...(ch.config || {}),
      });
    } else {
      chForm.setFieldsValue({ channel_type: "feishu", enabled: true, smtp_port: 465 });
    }
    setChOpen(true);
  };

  const saveChannel = async () => {
    if (!currentProjectId) return;
    let v: any;
    try {
      v = await chForm.validateFields();
    } catch {
      return;
    }
    const config =
      v.channel_type === "email"
        ? {
            smtp_host: v.smtp_host,
            smtp_port: v.smtp_port || 465,
            smtp_user: v.smtp_user,
            smtp_pass: v.smtp_pass,
            from: v.from,
            to: v.to,
          }
        : {
            webhook_url: v.webhook_url,
            secret: v.secret || "",
          };
    const payload = {
      name: v.name,
      channel_type: v.channel_type,
      enabled: Boolean(v.enabled),
      config,
    };
    try {
      if (editingCh) {
        await api.put(`/api/v1/projects/${currentProjectId}/alert-channels/${editingCh.id}`, payload);
      } else {
        await api.post(`/api/v1/projects/${currentProjectId}/alert-channels`, payload);
      }
      message.success("通知渠道已保存");
      setChOpen(false);
      load();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    }
  };

  const openRuleModal = (rule?: any) => {
    setEditingRule(rule || null);
    ruleForm.resetFields();
    if (rule) {
      ruleForm.setFieldsValue({
        name: rule.name,
        scope: rule.scope,
        enabled: rule.enabled,
        channel_ids: rule.channel_ids || [],
        cooldown_secs: rule.cooldown_secs ?? 300,
        notify_on_recovery: rule.notify_on_recovery ?? true,
      });
      const existing = Array.isArray(rule.metrics_config) ? rule.metrics_config : [];
      setMetricRows(
        existing.length > 0
          ? existing.map((m: any) => ({
              code: String(m.code || ""),
              label: String(m.label || m.code || ""),
              threshold: Number(m.threshold ?? 1),
              unit: String(m.unit || ""),
              enabled: m.enabled !== false,
            }))
          : getDefaultMetricsForScope(rule.scope || "realtime"),
      );
    } else {
      ruleForm.setFieldsValue({
        scope: "realtime",
        enabled: true,
        channel_ids: [],
        cooldown_secs: 300,
        notify_on_recovery: true,
      });
      setMetricRows(getDefaultMetricsForScope("realtime"));
    }
    setRuleOpen(true);
  };

  const saveRule = async () => {
    if (!currentProjectId) return;
    let v: any;
    try {
      v = await ruleForm.validateFields();
    } catch {
      return;
    }
    const payload = {
      name: v.name,
      scope: v.scope,
      enabled: Boolean(v.enabled),
      channel_ids: v.channel_ids || [],
      cooldown_secs: v.cooldown_secs ?? 300,
      notify_on_recovery: Boolean(v.notify_on_recovery),
      metrics_config: metricRows,
    };
    try {
      if (editingRule) {
        await api.put(`/api/v1/projects/${currentProjectId}/alert-rules/${editingRule.id}`, payload);
      } else {
        await api.post(`/api/v1/projects/${currentProjectId}/alert-rules`, payload);
      }
      message.success("告警规则已保存");
      setRuleOpen(false);
      load();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    }
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card
        title={t("alerts.cardTitle")}
        extra={
          <Button icon={<ReloadOutlined />} onClick={load}>
            {t("common.refresh")}
          </Button>
        }
      >
        <Tabs
          items={[
            {
              key: "incidents",
              label: t("alerts.tabIncidents", {
                count: incidents.filter((i) => i.status === "firing").length,
              }),
              children: (
                <Table
                  rowKey="id"
                  loading={loading}
                  dataSource={incidents}
                  columns={[
                    {
                      title: t("alerts.colSeverity"),
                      dataIndex: "severity",
                      width: 90,
                      render: (s: string) => (
                        <Tag color={s === "critical" ? "red" : s === "warning" ? "orange" : "blue"}>
                          {s.toUpperCase()}
                        </Tag>
                      ),
                    },
                    {
                      title: t("common.status"),
                      dataIndex: "status",
                      width: 100,
                      render: (s: string) => (
                        <Tag color={s === "firing" ? "red" : s === "resolved" ? "green" : "default"}>
                          {s}
                        </Tag>
                      ),
                    },
                    { title: t("alerts.colTitle"), dataIndex: "title" },
                    { title: t("alerts.colDetail"), dataIndex: "message", ellipsis: true },
                    { title: t("alerts.colFiredAt"), dataIndex: "fired_at", width: 180 },
                    {
                      title: t("alerts.colAction"),
                      width: 180,
                      render: (_: any, r: any) =>
                        r.status === "firing" ? (
                          <Space size={4}>
                            <Button
                              size="small"
                              disabled={!canWriteAlert}
                              onClick={async () => {
                                try {
                                  await api.post(
                                    `/api/v1/projects/${currentProjectId}/alert-incidents/${r.id}/silence`,
                                    { minutes: 60 },
                                  );
                                  message.success(t("alerts.silencedMsg"));
                                  load();
                                } catch (e: any) {
                                  message.error(e?.message || "静默告警失败");
                                }
                              }}
                            >
                              {t("alerts.silence1h")}
                            </Button>
                            <Button
                              size="small"
                              type="primary"
                              ghost
                              icon={<CheckCircleOutlined />}
                              disabled={!canWriteAlert}
                              onClick={async () => {
                                try {
                                  await api.post(
                                    `/api/v1/projects/${currentProjectId}/alert-incidents/${r.id}/resolve`,
                                  );
                                  message.success(t("alerts.resolvedMsg"));
                                  load();
                                } catch (e: any) {
                                  message.error(e?.message || "标记已恢复失败");
                                }
                              }}
                            >
                              {t("alerts.resolveBtn")}
                            </Button>
                          </Space>
                        ) : (
                          <Typography.Text type="secondary">{r.resolved_at || "-"}</Typography.Text>
                        ),
                    },
                  ]}
                />
              ),
            },
            {
              key: "rules",
              label: t("alerts.tabRules", { count: rules.length }),
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <div style={{ textAlign: "right" }}>
                    <Button
                      type="primary"
                      icon={<PlusOutlined />}
                      disabled={!canWriteAlert}
                      onClick={() => openRuleModal()}
                    >
                      {t("alerts.newRule")}
                    </Button>
                  </div>
                  <Table
                    rowKey="id"
                    loading={loading}
                    dataSource={rules}
                    columns={[
                      {
                        title: t("alerts.colRuleName"),
                        render: (_: any, r: any) => (
                          <Space>
                            <strong>{r.name}</strong>
                            {r.is_default && <Tag color="blue">{t("alerts.defaultPreset")}</Tag>}
                          </Space>
                        ),
                      },
                      { title: t("alerts.colScope"), dataIndex: "scope", render: (s: string) => <Tag>{s}</Tag> },
                      {
                        title: t("alerts.colEnabledMetrics"),
                        dataIndex: "metrics_config",
                        render: (arr: any[]) => {
                          const list = Array.isArray(arr) ? arr : [];
                          const on = list.filter((x) => x.enabled !== false).length;
                          return t("alerts.metricsRatio", { on, total: list.length });
                        },
                      },
                      {
                        title: t("alerts.colBoundChannels"),
                        dataIndex: "channel_ids",
                        render: (ids: number[]) => t("alerts.channelsCount", { count: (ids || []).length }),
                      },
                      { title: t("alerts.colCooldown"), dataIndex: "cooldown_secs", render: (s: number) => `${s}s` },
                      {
                        title: t("alerts.colRecoveryNotify"),
                        dataIndex: "notify_on_recovery",
                        render: (v: boolean) =>
                          v ? <Tag color="green">{t("alerts.on")}</Tag> : <Tag>{t("alerts.off")}</Tag>,
                      },
                      {
                        title: t("common.status"),
                        dataIndex: "enabled",
                        render: (v: boolean) =>
                          v ? <Tag color="green">{t("common.enable")}</Tag> : <Tag>{t("common.disable")}</Tag>,
                      },
                      {
                        title: t("common.actions"),
                        width: 140,
                        render: (_: any, r: any) => (
                          <Space size={4}>
                            <Button
                              size="small"
                              icon={<EditOutlined />}
                              disabled={!canWriteAlert}
                              onClick={() => openRuleModal(r)}
                            >
                              {t("alerts.configBtn")}
                            </Button>
                            {!r.is_default && (
                              <Popconfirm
                                title={t("alerts.deleteRuleConfirm")}
                                disabled={!canWriteAlert}
                                onConfirm={async () => {
                                  try {
                                    await api.delete(`/api/v1/projects/${currentProjectId}/alert-rules/${r.id}`);
                                    load();
                                  } catch (e: any) {
                                    message.error(e?.message || "删除告警规则失败");
                                  }
                                }}
                              >
                                <Button size="small" danger icon={<DeleteOutlined />} disabled={!canWriteAlert} />
                              </Popconfirm>
                            )}
                          </Space>
                        ),
                      },
                    ]}
                  />
                </Space>
              ),
            },
            {
              key: "channels",
              label: t("alerts.tabChannels", { count: channels.length }),
              children: (
                <Space direction="vertical" style={{ width: "100%" }}>
                  <div style={{ textAlign: "right" }}>
                    <Button
                      type="primary"
                      icon={<PlusOutlined />}
                      disabled={!canWriteAlert}
                      onClick={() => openChannelModal()}
                    >
                      {t("alerts.newChannel")}
                    </Button>
                  </div>
                  <Table
                    rowKey="id"
                    loading={loading}
                    dataSource={channels}
                    columns={[
                      { title: t("alerts.colChannelName"), dataIndex: "name", render: (v: string) => <strong>{v}</strong> },
                      {
                        title: t("alerts.colChannelType"),
                        dataIndex: "channel_type",
                        render: (chTypeVal: string) => <Tag color="geekblue">{chTypeVal.toUpperCase()}</Tag>,
                      },
                      {
                        title: t("common.status"),
                        dataIndex: "enabled",
                        render: (v: boolean) =>
                          v ? <Tag color="green">{t("common.enable")}</Tag> : <Tag>{t("common.disable")}</Tag>,
                      },
                      { title: t("common.createdAt"), dataIndex: "created_at" },
                      {
                        title: t("common.actions"),
                        width: 220,
                        render: (_: any, r: any) => (
                          <Space size={4}>
                            <Button
                              size="small"
                              icon={<SendOutlined />}
                              disabled={!canWriteAlert}
                              onClick={async () => {
                                try {
                                  const res = await api.post(
                                    `/api/v1/projects/${currentProjectId}/alert-channels/${r.id}/test`,
                                  );
                                  if (res.ok) message.success(res.message);
                                  else message.error(res.message);
                                } catch (e: any) {
                                  message.error(e?.message || "测试发送失败");
                                }
                              }}
                            >
                              {t("alerts.testSend")}
                            </Button>
                            <Button
                              size="small"
                              icon={<EditOutlined />}
                              disabled={!canWriteAlert}
                              onClick={() => openChannelModal(r)}
                            />
                            <Popconfirm
                              title={t("alerts.deleteChannelConfirm")}
                              disabled={!canWriteAlert}
                              onConfirm={async () => {
                                try {
                                  await api.delete(`/api/v1/projects/${currentProjectId}/alert-channels/${r.id}`);
                                  load();
                                } catch (e: any) {
                                  message.error(e?.message || "删除通知渠道失败");
                                }
                              }}
                            >
                              <Button size="small" danger icon={<DeleteOutlined />} disabled={!canWriteAlert} />
                            </Popconfirm>
                          </Space>
                        ),
                      },
                    ]}
                  />
                </Space>
              ),
            },
          ]}
        />
      </Card>

      <Modal
        title={editingCh ? "编辑通知渠道" : "新增通知渠道"}
        open={chOpen}
        onCancel={() => setChOpen(false)}
        onOk={saveChannel}
      >
        <Form form={chForm} layout="vertical">
          <Form.Item name="name" label="渠道名称" rules={[{ required: true }]}>
            <Input placeholder="例如：核心数仓值班飞书群" />
          </Form.Item>
          <Form.Item name="channel_type" label="渠道类型" rules={[{ required: true }]}>
            <Select options={CHANNEL_TYPES} />
          </Form.Item>
          {chType === "email" ? (
            <>
              <Form.Item name="smtp_host" label="SMTP 服务器" rules={[{ required: true }]}>
                <Input placeholder="smtp.exmail.qq.com" />
              </Form.Item>
              <Form.Item name="smtp_port" label="SMTP 端口" initialValue={465}>
                <InputNumber style={{ width: "100%" }} />
              </Form.Item>
              <Form.Item name="smtp_user" label="发件人账号">
                <Input />
              </Form.Item>
              <Form.Item name="from" label="发件人邮箱 (From)">
                <Input placeholder="可选，留空默认使用发件人账号" />
              </Form.Item>
              <Form.Item name="smtp_pass" label="授权码 / 密码">
                <Input.Password />
              </Form.Item>
              <Form.Item name="to" label="收件人邮箱（逗号分隔）" rules={[{ required: true }]}>
                <Input placeholder="ops@example.com,dba@example.com" />
              </Form.Item>
            </>
          ) : (
            <>
              <Form.Item name="webhook_url" label="Webhook URL" rules={[{ required: true }]}>
                <Input placeholder="https://open.feishu.cn/open-apis/bot/v2/hook/..." />
              </Form.Item>
              <Form.Item name="secret" label="签名密钥 / Token（可选）">
                <Input.Password />
              </Form.Item>
            </>
          )}
          <Form.Item name="enabled" label="启用状态" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={editingRule ? "配置告警规则" : "新建告警规则"}
        open={ruleOpen}
        width={820}
        onCancel={() => setRuleOpen(false)}
        onOk={saveRule}
      >
        <Form form={ruleForm} layout="vertical">
          <Form.Item name="name" label="规则名称" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Space style={{ width: "100%" }} size={12} wrap>
            <Form.Item name="scope" label="适用范围" style={{ width: 200 }}>
              <Select
                options={[
                  { value: "realtime", label: "实时任务与节点 (12项)" },
                  { value: "offline", label: "离线同步任务 (4项)" },
                  { value: "all", label: "全局 (全部指标)" },
                ]}
                onChange={(nextScope) => {
                  if (!editingRule) {
                    setMetricRows(getDefaultMetricsForScope(nextScope));
                  }
                }}
              />
            </Form.Item>
            <Form.Item name="cooldown_secs" label="防风暴冷却时间 (秒)" style={{ width: 180 }}>
              <InputNumber min={0} max={86400} style={{ width: "100%" }} />
            </Form.Item>
            <Form.Item name="notify_on_recovery" label="恢复通知" valuePropName="checked">
              <Switch />
            </Form.Item>
            <Form.Item name="enabled" label="规则总开关" valuePropName="checked">
              <Switch />
            </Form.Item>
          </Space>
          <Form.Item name="channel_ids" label="绑定通知渠道">
            <Select
              mode="multiple"
              placeholder="选择接收通知的渠道"
              options={channels.map((c) => ({
                value: c.id,
                label: `${c.name} (${c.channel_type})`,
              }))}
            />
          </Form.Item>
        </Form>

        <Card
          size="small"
          title="监控指标动态阈值表（实时生效于心跳与状态评估引擎）"
          extra={
            <Button
              size="small"
              onClick={() =>
                setMetricRows(getDefaultMetricsForScope(ruleForm.getFieldValue("scope") || "realtime"))
              }
            >
              恢复默认模板
            </Button>
          }
        >
          <Table
            rowKey="code"
            size="small"
            pagination={false}
            scroll={{ y: 300 }}
            dataSource={metricRows}
            columns={[
              {
                title: "启用",
                dataIndex: "enabled",
                width: 68,
                render: (val: boolean, _: MetricThresholdRow, idx: number) => (
                  <Switch
                    size="small"
                    checked={val}
                    onChange={(checked) => {
                      const next = [...metricRows];
                      next[idx] = { ...next[idx], enabled: checked };
                      setMetricRows(next);
                    }}
                  />
                ),
              },
              {
                title: "监控项说明",
                render: (_: any, r: MetricThresholdRow) => (
                  <Space direction="vertical" size={0}>
                    <span>{r.label}</span>
                    <Typography.Text type="secondary" style={{ fontSize: 11 }}>
                      <code>{r.code}</code>
                    </Typography.Text>
                  </Space>
                ),
              },
              {
                title: "触发阈值",
                width: 140,
                render: (_: any, r: MetricThresholdRow, idx: number) => (
                  <InputNumber
                    size="small"
                    min={0}
                    style={{ width: 110 }}
                    disabled={!r.enabled}
                    value={r.threshold}
                    onChange={(num) => {
                      const next = [...metricRows];
                      next[idx] = { ...next[idx], threshold: Number(num ?? 0) };
                      setMetricRows(next);
                    }}
                  />
                ),
              },
              { title: "单位", dataIndex: "unit", width: 90 },
            ]}
          />
        </Card>
      </Modal>
    </Space>
  );
};
