import React, { useCallback, useEffect, useState } from "react";
import {
  AutoComplete,
  App as AntdApp,
  Button,
  Card,
  Col,
  DatePicker,
  Divider,
  Drawer,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Row,
  Segmented,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Typography,
} from "antd";
import {
  BranchesOutlined,
  CheckOutlined,
  CodeOutlined,
  DeleteOutlined,
  DiffOutlined,
  EditOutlined,
  FormOutlined,
  HistoryOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  TableOutlined,
  UnorderedListOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { FieldMapperEditor, type FieldMappingRow } from "../components/FieldMapperEditor";
import { useAuth } from "../context/AuthContext";

export const OfflinePage: React.FC = () => {
  const { currentProjectId } = useAuth();
  const { message } = AntdApp.useApp();
  const [tasks, setTasks] = useState<any[]>([]);
  const [dataSources, setDataSources] = useState<any[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);

  // Offline Editor Drawer
  const [editorOpen, setEditorOpen] = useState(false);
  const [editing, setEditing] = useState<any | null>(null);
  const [saving, setSaving] = useState(false);
  const [configMode, setConfigMode] = useState<"form" | "script">("form");
  const [scriptText, setScriptText] = useState<string>("");
  const [form] = Form.useForm();
  const [fieldMappings, setFieldMappings] = useState<FieldMappingRow[]>([]);
  const watchSrcDsId = Form.useWatch("source_ds_id", form);
  const watchSrcDb = Form.useWatch("source_db", form);
  const watchSrcTable = Form.useWatch("source_table", form);
  const watchTgtDsId = Form.useWatch("target_ds_id", form);
  const watchTgtDb = Form.useWatch("target_db", form);
  const watchTgtTable = Form.useWatch("target_table", form);
  const watchWhereClause = Form.useWatch("where_clause", form);

  // Live Catalog discovery states for Source & Target
  const [srcNamespaces, setSrcNamespaces] = useState<string[]>([]);
  const [srcTables, setSrcTables] = useState<string[]>([]);
  const [tgtNamespaces, setTgtNamespaces] = useState<string[]>([]);
  const [tgtTables, setTgtTables] = useState<string[]>([]);

  // Backfill Modal
  const [backfillOpen, setBackfillOpen] = useState(false);
  const [backfillTask, setBackfillTask] = useState<any | null>(null);
  const [backfillRange, setBackfillRange] = useState<[any, any] | null>(null);

  // Batch Create Modal & History Drawer
  const [batchOpen, setBatchOpen] = useState(false);
  const [batchForm] = Form.useForm();
  const [batchJobsOpen, setBatchJobsOpen] = useState(false);
  const [batchJobs, setBatchJobs] = useState<any[]>([]);
  const [batchJobsLoading, setBatchJobsLoading] = useState(false);

  // Version History Drawer & Diff Modal
  const [verOpen, setVerOpen] = useState(false);
  const [verTask, setVerTask] = useState<any | null>(null);
  const [versions, setVersions] = useState<any[]>([]);
  const [diffOpen, setDiffOpen] = useState(false);
  const [diffData, setDiffData] = useState<any | null>(null);
  const [diffLabel, setDiffLabel] = useState<string>("");

  const loadAll = useCallback(async () => {
    if (!currentProjectId) return;
    setLoading(true);
    try {
      const [tRes, dsRes, rgRes] = await Promise.all([
        api.get(`/api/v1/projects/${currentProjectId}/tasks?sync_mode=offline`),
        api.get(`/api/v1/projects/${currentProjectId}/data-sources`),
        api.get("/api/v1/resource-groups"),
      ]);
      setTasks(tRes.items || []);
      setDataSources(dsRes.items || []);
      setResourceGroups(rgRes.items || []);
    } catch (e: any) {
      message.error(e.message || "加载离线任务失败");
    } finally {
      setLoading(false);
    }
  }, [currentProjectId, message]);

  useEffect(() => {
    loadAll();
  }, [loadAll]);

  const buildConfigAndScheduleFromForm = (v: any) => {
    const srcDs = dataSources.find((d) => d.id === v.source_ds_id);
    const tgtDs = dataSources.find((d) => d.id === v.target_ds_id);
    const targetAdv: Record<string, string> = {};
    if (v.atomic_swap) {
      targetAdv["sink.atomic-swap"] = "true";
    }
    return {
      config: {
        source: {
          engine_type: srcDs?.engine_type || "mysql",
          data_source_id: v.source_ds_id,
          database: v.source_db,
          table: v.source_table,
          split_pk: v.split_pk || null,
          where_clause: v.where_clause || null,
          advanced_params: {},
        },
        target: {
          engine_type: tgtDs?.engine_type || "doris",
          data_source_id: v.target_ds_id,
          database: v.target_db,
          table: v.target_table,
          write_mode: v.write_mode,
          truncate_before_write: Boolean(v.truncate_before_write),
          auto_create_table: Boolean(v.auto_create_table),
          pre_sql: v.pre_sql || null,
          post_sql: v.post_sql || null,
          advanced_params: targetAdv,
        },
        field_mappings: fieldMappings,
        channel: {
          concurrency: v.concurrency || 2,
          dirty_threshold: v.dirty_threshold || 0,
          rate_limit: v.rate_limit ?? -1,
        },
      },
      schedule: {
        schedule_type: v.schedule_type,
        cycle: v.cycle,
        execution_time: v.execution_time,
        cron_expression: v.cron_expression || null,
        self_dependency: v.self_dependency,
        max_retries: v.max_retries ?? 3,
        retry_wait_minutes: 5,
        callback_webhook_url: v.callback_webhook_url?.trim() || null,
        callback_webhook_secret: v.callback_webhook_secret?.trim() || null,
      },
    };
  };

  const openEditor = (task?: any) => {
    setEditing(task || null);
    setSrcNamespaces([]);
    setSrcTables([]);
    setTgtNamespaces([]);
    setTgtTables([]);
    form.resetFields();
    if (task) {
      const c = task.config || {};
      const s = task.schedule || {};
      const atomicSwap =
        c.target?.advanced_params?.["sink.atomic-swap"] === "true" ||
        c.target?.advanced_params?.["sink.atomic-swap"] === true;
      form.setFieldsValue({
        name: task.name,
        description: task.description,
        source_ds_id: task.source_ds_id,
        target_ds_id: task.target_ds_id,
        resource_group_id: task.resource_group_id,
        source_db: c.source?.database,
        source_table: c.source?.table,
        split_pk: c.source?.split_pk,
        where_clause: c.source?.where_clause,
        target_db: c.target?.database,
        target_table: c.target?.table,
        write_mode: c.target?.write_mode || "upsert",
        truncate_before_write: Boolean(c.target?.truncate_before_write),
        auto_create_table: c.target?.auto_create_table ?? true,
        atomic_swap: atomicSwap,
        pre_sql: c.target?.pre_sql,
        post_sql: c.target?.post_sql,
        concurrency: c.channel?.concurrency || 2,
        dirty_threshold: c.channel?.dirty_threshold || 0,
        rate_limit: c.channel?.rate_limit ?? -1,
        schedule_type: s.schedule_type || "periodic",
        cycle: s.cycle || "day",
        execution_time: s.execution_time || "01:00",
        cron_expression: s.cron_expression || "",
        self_dependency: s.self_dependency || "serial_on_success",
        max_retries: s.max_retries ?? 3,
        callback_webhook_url: s.callback_webhook_url || "",
        callback_webhook_secret: s.callback_webhook_secret || "",
      });
      setFieldMappings(c.field_mappings || []);
      const mode = task.config_mode === "script" ? "script" : "form";
      setConfigMode(mode);
      setScriptText(JSON.stringify({ config: c, schedule: s }, null, 2));
    } else {
      form.setFieldsValue({
        resource_group_id: resourceGroups[0]?.id,
        write_mode: "upsert",
        truncate_before_write: false,
        auto_create_table: true,
        atomic_swap: false,
        concurrency: 2,
        dirty_threshold: 0,
        rate_limit: -1,
        schedule_type: "periodic",
        cycle: "day",
        execution_time: "01:00",
        self_dependency: "serial_on_success",
        max_retries: 3,
      });
      setFieldMappings([]);
      setConfigMode("form");
      setScriptText("{}");
    }
    setEditorOpen(true);
  };

  const handleModeSwitch = (nextMode: "form" | "script") => {
    if (nextMode === "script" && configMode === "form") {
      const v = form.getFieldsValue(true);
      const { config, schedule } = buildConfigAndScheduleFromForm(v);
      setScriptText(JSON.stringify({ config, schedule }, null, 2));
      setConfigMode("script");
    } else if (nextMode === "form" && configMode === "script") {
      try {
        const parsed = JSON.parse(scriptText || "{}");
        const c = parsed.config || {};
        const s = parsed.schedule || {};
        form.setFieldsValue({
          source_db: c.source?.database,
          source_table: c.source?.table,
          split_pk: c.source?.split_pk,
          where_clause: c.source?.where_clause,
          target_db: c.target?.database,
          target_table: c.target?.table,
          write_mode: c.target?.write_mode || "upsert",
          truncate_before_write: Boolean(c.target?.truncate_before_write),
          auto_create_table: c.target?.auto_create_table ?? true,
          atomic_swap: c.target?.advanced_params?.["sink.atomic-swap"] === "true",
          pre_sql: c.target?.pre_sql,
          post_sql: c.target?.post_sql,
          concurrency: c.channel?.concurrency || 2,
          dirty_threshold: c.channel?.dirty_threshold || 0,
          rate_limit: c.channel?.rate_limit ?? -1,
          schedule_type: s.schedule_type || "periodic",
          cycle: s.cycle || "day",
          execution_time: s.execution_time || "01:00",
          cron_expression: s.cron_expression || "",
          self_dependency: s.self_dependency || "serial_on_success",
          max_retries: s.max_retries ?? 3,
        });
        if (Array.isArray(c.field_mappings)) {
          setFieldMappings(c.field_mappings);
        }
        setConfigMode("form");
      } catch {
        message.error("JSON 脚本格式无效，请修正后再切回表单模式");
      }
    }
  };

  // Live Catalog loaders
  const loadNamespacesFor = async (side: "source" | "target") => {
    if (!currentProjectId) return;
    const dsId = form.getFieldValue(side === "source" ? "source_ds_id" : "target_ds_id");
    if (!dsId) {
      message.warning(`请先选择${side === "source" ? "源" : "目标"}数据源`);
      return;
    }
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${dsId}/namespaces`,
      );
      if (side === "source") setSrcNamespaces(res.items || []);
      else setTgtNamespaces(res.items || []);
      message.success(`已获取 ${(res.items || []).length} 个库/命名空间`);
    } catch (e: any) {
      message.error(e.message || "拉取库列表失败");
    }
  };

  const loadTablesFor = async (side: "source" | "target", nsVal?: string) => {
    if (!currentProjectId) return;
    const dsId = form.getFieldValue(side === "source" ? "source_ds_id" : "target_ds_id");
    const ns = nsVal ?? form.getFieldValue(side === "source" ? "source_db" : "target_db");
    if (!dsId || !ns) return;
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/data-sources/${dsId}/resources?namespace=${encodeURIComponent(ns)}`,
      );
      if (side === "source") setSrcTables(res.items || []);
      else setTgtTables(res.items || []);
    } catch (e: any) {
      message.error(e.message || "拉取表列表失败");
    }
  };

  const handleSave = async (andSubmit: boolean) => {
    if (!currentProjectId) return;
    let payload: any;
    if (configMode === "script") {
      const v = await form.validateFields(["name", "source_ds_id", "target_ds_id"]);
      let parsed: any;
      try {
        parsed = JSON.parse(scriptText || "{}");
      } catch {
        message.error("JSON 脚本语法错误，请检查");
        return;
      }
      payload = {
        name: v.name,
        description: form.getFieldValue("description"),
        sync_mode: "offline",
        task_type: "single_table",
        config_mode: "script",
        source_ds_id: v.source_ds_id,
        target_ds_id: v.target_ds_id,
        resource_group_id: form.getFieldValue("resource_group_id"),
        config: parsed.config || parsed,
        schedule: parsed.schedule || null,
      };
    } else {
      const v = await form.validateFields();
      const { config, schedule } = buildConfigAndScheduleFromForm(v);
      payload = {
        name: v.name,
        description: v.description,
        sync_mode: "offline",
        task_type: "single_table",
        config_mode: "form",
        source_ds_id: v.source_ds_id,
        target_ds_id: v.target_ds_id,
        resource_group_id: v.resource_group_id,
        config,
        schedule,
      };
    }

    setSaving(true);
    try {
      let tid = editing?.id;
      if (editing) {
        await api.put(`/api/v1/projects/${currentProjectId}/tasks/${editing.id}`, payload);
      } else {
        const res = await api.post(`/api/v1/projects/${currentProjectId}/tasks`, payload);
        tid = res.id;
      }
      if (andSubmit && tid) {
        await api.post(`/api/v1/projects/${currentProjectId}/tasks/${tid}/submit`, {
          commit_message: "离线任务发布上线",
        });
      }
      message.success(andSubmit ? "离线任务已发布并加入定时调度" : "草稿已保存");
      setEditorOpen(false);
      loadAll();
    } catch (e: any) {
      message.error(e.message || "保存失败");
    } finally {
      setSaving(false);
    }
  };

  const openBatchJobs = async () => {
    if (!currentProjectId) return;
    setBatchJobsOpen(true);
    setBatchJobsLoading(true);
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/batch-create-jobs`);
      setBatchJobs(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载批量创建历史失败");
    } finally {
      setBatchJobsLoading(false);
    }
  };

  const openVersionsDrawer = async (task: any) => {
    if (!currentProjectId) return;
    setVerTask(task);
    setVerOpen(true);
    try {
      const res = await api.get(`/api/v1/projects/${currentProjectId}/tasks/${task.id}/versions`);
      setVersions(res.items || []);
    } catch (e: any) {
      message.error(e.message || "加载版本历史失败");
    }
  };

  const openDiff = async (fromVer: number, toVer: number) => {
    if (!currentProjectId || !verTask) return;
    setDiffLabel(`v${fromVer} → v${toVer}`);
    setDiffOpen(true);
    setDiffData(null);
    try {
      const res = await api.get(
        `/api/v1/projects/${currentProjectId}/tasks/${verTask.id}/versions/diff?from=${fromVer}&to=${toVer}`,
      );
      setDiffData(res);
    } catch (e: any) {
      message.error(e.message || "加载差异失败");
    }
  };

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 12 }}>
          <div>
            <Typography.Title level={4} style={{ margin: 0 }}>
              离线批量同步与调度中心
            </Typography.Title>
            <Typography.Text type="secondary">
              支持 8 大异构数据源并发分片同步、自动列映射与脱敏、Atomic Swap 原子换表、表单/脚本双模式、Cron 调度与区间补数
            </Typography.Text>
          </div>
          <Space wrap>
            <Button icon={<ReloadOutlined />} onClick={loadAll}>
              刷新
            </Button>
            <Button icon={<UnorderedListOutlined />} onClick={openBatchJobs}>
              批量创建记录
            </Button>
            <Button icon={<TableOutlined />} onClick={() => setBatchOpen(true)}>
              批量整库建任务
            </Button>
            <Button type="primary" icon={<PlusOutlined />} onClick={() => openEditor()}>
              新建离线任务
            </Button>
          </Space>
        </div>
      </Card>

      <Card>
        <Table
          rowKey="id"
          loading={loading}
          dataSource={tasks}
          columns={[
            {
              title: "任务名称",
              dataIndex: "name",
              render: (v: string, r: any) => (
                <Space direction="vertical" size={0}>
                  <Space size={6}>
                    <Typography.Text strong>{v}</Typography.Text>
                    <Tag>{r.config_mode === "script" ? "脚本模式" : "表单模式"}</Tag>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      v{r.current_version}
                    </Typography.Text>
                  </Space>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    {r.config?.source?.database}.{r.config?.source?.table} → {r.config?.target?.database}.{r.config?.target?.table}
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: "链路",
              render: (_: any, r: any) => (
                <Tag color="geekblue">
                  {r.source_engine?.toUpperCase()} → {r.target_engine?.toUpperCase()}
                </Tag>
              ),
            },
            {
              title: "调度周期",
              render: (_: any, r: any) => (
                <Space direction="vertical" size={0}>
                  <Tag color={r.is_submitted ? "green" : "default"}>
                    {r.is_submitted ? "调度生效中" : "草稿"}
                  </Tag>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    下次调度：{r.next_run_at || "-"}
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: "最近运行",
              render: (_: any, r: any) => {
                const lr = r.latest_run;
                if (!lr) return "-";
                return (
                  <Space direction="vertical" size={0}>
                    <Tag color={lr.status === "success" ? "green" : lr.status === "failed" ? "red" : "blue"}>
                      {lr.status}
                    </Tag>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      写入 {lr.rows_written} 行 / 脏数据 {lr.dirty_rows}
                    </Typography.Text>
                  </Space>
                );
              },
            },
            {
              title: "操作",
              width: 390,
              render: (_: any, r: any) => (
                <Space size={4} wrap>
                  {!r.is_submitted && (
                    <Button
                      size="small"
                      icon={<CheckOutlined />}
                      onClick={async () => {
                        try {
                          await api.post(`/api/v1/projects/${currentProjectId}/tasks/${r.id}/submit`, {});
                          message.success("已提交发布");
                          loadAll();
                        } catch (e: any) {
                          message.error(e.message);
                        }
                      }}
                    >
                      发布
                    </Button>
                  )}
                  <Button
                    size="small"
                    type="primary"
                    icon={<PlayCircleOutlined />}
                    onClick={async () => {
                      try {
                        await api.post(`/api/v1/projects/${currentProjectId}/tasks/${r.id}/run-now`, {});
                        message.success("已触发立即执行");
                        loadAll();
                      } catch (e: any) {
                        message.error(e.message);
                      }
                    }}
                  >
                    立即执行
                  </Button>
                  <Button
                    size="small"
                    icon={<HistoryOutlined />}
                    onClick={() => {
                      setBackfillTask(r);
                      setBackfillOpen(true);
                    }}
                  >
                    补数
                  </Button>
                  <Button
                    size="small"
                    icon={<BranchesOutlined />}
                    onClick={() => openVersionsDrawer(r)}
                  >
                    版本
                  </Button>
                  <Button size="small" icon={<EditOutlined />} onClick={() => openEditor(r)} />
                  <Popconfirm
                    title="确认删除该离线任务？"
                    onConfirm={async () => {
                      await api.delete(`/api/v1/projects/${currentProjectId}/tasks/${r.id}`);
                      message.success("已删除");
                      loadAll();
                    }}
                  >
                    <Button size="small" danger icon={<DeleteOutlined />} />
                  </Popconfirm>
                </Space>
              ),
            },
          ]}
        />
      </Card>

      {/* Offline Task Visual + Script Dual-Mode Editor Drawer */}
      <Drawer
        title={editing ? `编辑离线任务 - ${editing.name}` : "新建离线批量同步任务"}
        open={editorOpen}
        onClose={() => setEditorOpen(false)}
        width={980}
        extra={
          <Space>
            <Segmented
              value={configMode}
              onChange={(v) => handleModeSwitch(v as "form" | "script")}
              options={[
                { value: "form", label: "可视化表单", icon: <FormOutlined /> },
                { value: "script", label: "JSON 脚本", icon: <CodeOutlined /> },
              ]}
            />
            <Button loading={saving} onClick={() => handleSave(false)}>
              保存草稿
            </Button>
            <Button type="primary" loading={saving} onClick={() => handleSave(true)}>
              保存并提交调度
            </Button>
          </Space>
        }
      >
        <Form form={form} layout="vertical">
          <Row gutter={16}>
            <Col span={14}>
              <Form.Item name="name" label="任务名称" rules={[{ required: true }]}>
                <Input placeholder="例如：offline_orders_daily_sync" />
              </Form.Item>
            </Col>
            <Col span={10}>
              <Form.Item name="resource_group_id" label="执行资源组">
                <Select options={resourceGroups.map((g) => ({ value: g.id, label: g.name }))} />
              </Form.Item>
            </Col>
          </Row>

          {configMode === "script" ? (
            <Space direction="vertical" style={{ width: "100%" }}>
              <Row gutter={12}>
                <Col span={12}>
                  <Form.Item name="source_ds_id" label="源数据源" rules={[{ required: true }]}>
                    <Select
                      options={dataSources.map((d) => ({
                        value: d.id,
                        label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                      }))}
                    />
                  </Form.Item>
                </Col>
                <Col span={12}>
                  <Form.Item name="target_ds_id" label="目标数据源" rules={[{ required: true }]}>
                    <Select
                      options={dataSources.map((d) => ({
                        value: d.id,
                        label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                      }))}
                    />
                  </Form.Item>
                </Col>
              </Row>
              <Typography.Text type="secondary">
                高级 JSON 脚本模式（包含完整 config 与 schedule 对象，可直接编辑任意扩展参数）：
              </Typography.Text>
              <Input.TextArea
                rows={22}
                style={{ fontFamily: "monospace", fontSize: 12 }}
                value={scriptText}
                onChange={(e) => setScriptText(e.target.value)}
              />
            </Space>
          ) : (
            <>
              <Row gutter={16}>
                <Col span={12}>
                  <Card
                    size="small"
                    title="源端配置 (Source)"
                    extra={
                      <Button size="small" onClick={() => loadNamespacesFor("source")}>
                        拉取源库
                      </Button>
                    }
                  >
                    <Form.Item name="source_ds_id" label="源数据源" rules={[{ required: true }]}>
                      <Select
                        showSearch
                        optionFilterProp="label"
                        options={dataSources.map((d) => ({
                          value: d.id,
                          label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                        }))}
                      />
                    </Form.Item>
                    <Form.Item name="source_db" label="源库 / Schema / Bucket" rules={[{ required: true }]}>
                      <AutoComplete
                        options={srcNamespaces.map((n) => ({ value: n }))}
                        onSelect={(ns) => loadTablesFor("source", ns)}
                        onBlur={() => loadTablesFor("source")}
                        placeholder="下拉选择或手输库名"
                      />
                    </Form.Item>
                    <Form.Item name="source_table" label="源表 / 索引 / 路径前缀" rules={[{ required: true }]}>
                      <AutoComplete
                        options={srcTables.map((t) => ({ value: t }))}
                        placeholder="下拉选择或手输表名"
                      />
                    </Form.Item>
                    <Form.Item name="split_pk" label="并发分片切分键 (split_pk)">
                      <Input placeholder="例如：id（留空自动探测主键）" />
                    </Form.Item>
                    <Form.Item name="where_clause" label="增量过滤 WHERE（支持 ${yyyyMMdd-1d} 宏）">
                      <Input.TextArea rows={2} placeholder="updated_at >= '${yyyy-MM-dd-1d} 00:00:00'" />
                    </Form.Item>
                  </Card>
                </Col>
                <Col span={12}>
                  <Card
                    size="small"
                    title="目标端配置 (Target)"
                    extra={
                      <Button size="small" onClick={() => loadNamespacesFor("target")}>
                        拉取目标库
                      </Button>
                    }
                  >
                    <Form.Item name="target_ds_id" label="目标数据源" rules={[{ required: true }]}>
                      <Select
                        showSearch
                        optionFilterProp="label"
                        options={dataSources.map((d) => ({
                          value: d.id,
                          label: `${d.name} [${d.engine_type.toUpperCase()}]`,
                        }))}
                      />
                    </Form.Item>
                    <Form.Item name="target_db" label="目标库 / Schema / Bucket" rules={[{ required: true }]}>
                      <AutoComplete
                        options={tgtNamespaces.map((n) => ({ value: n }))}
                        onSelect={(ns) => loadTablesFor("target", ns)}
                        onBlur={() => loadTablesFor("target")}
                        placeholder="下拉选择或手输目标库"
                      />
                    </Form.Item>
                    <Form.Item name="target_table" label="目标表 / Topic / 路径模板" rules={[{ required: true }]}>
                      <AutoComplete
                        options={tgtTables.map((t) => ({ value: t }))}
                        placeholder="下拉选择或手输目标表"
                      />
                    </Form.Item>
                    <Space wrap>
                      <Form.Item name="write_mode" label="写入模式" style={{ width: 130 }}>
                        <Select
                          options={[
                            { value: "upsert", label: "Upsert" },
                            { value: "append", label: "Append" },
                            { value: "replace", label: "Replace" },
                          ]}
                        />
                      </Form.Item>
                      <Form.Item name="truncate_before_write" label="写前清空" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                      <Form.Item name="auto_create_table" label="自动建表" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                      <Form.Item name="atomic_swap" label="原子换表" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                    </Space>
                    <Form.Item name="pre_sql" label="前置 SQL (pre_sql)">
                      <Input placeholder="可选，例如：DELETE FROM t WHERE dt='${yyyyMMdd}'" />
                    </Form.Item>
                    <Form.Item name="post_sql" label="后置 SQL (post_sql)">
                      <Input placeholder="可选" />
                    </Form.Item>
                  </Card>
                </Col>
              </Row>

              <Divider orientation="left">字段映射与清洗转换（支持非关系型嵌套路径与 JSON 样本提取）</Divider>
              <FieldMapperEditor
                projectId={currentProjectId || undefined}
                sourceDsId={watchSrcDsId}
                sourceDb={watchSrcDb}
                sourceTable={watchSrcTable}
                sourceEngine={dataSources.find((d) => d.id === watchSrcDsId)?.engine_type}
                targetDsId={watchTgtDsId}
                targetDb={watchTgtDb}
                targetTable={watchTgtTable}
                targetEngine={dataSources.find((d) => d.id === watchTgtDsId)?.engine_type}
                value={fieldMappings}
                onChange={setFieldMappings}
                defaultWhereFilter={watchWhereClause || ""}
              />

              <Divider orientation="left">通道限流与定时调度配置</Divider>
              <Row gutter={12}>
                <Col span={6}>
                  <Form.Item name="concurrency" label="并发分片数">
                    <InputNumber min={1} max={32} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
                <Col span={6}>
                  <Form.Item name="dirty_threshold" label="脏数据容忍行数">
                    <InputNumber min={0} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
                <Col span={6}>
                  <Form.Item name="rate_limit" label="限流 (行/秒,-1不限)">
                    <InputNumber min={-1} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
                <Col span={6}>
                  <Form.Item name="max_retries" label="失败最大重试次数">
                    <InputNumber min={0} max={10} style={{ width: "100%" }} />
                  </Form.Item>
                </Col>
              </Row>
              <Row gutter={12}>
                <Col span={6}>
                  <Form.Item name="schedule_type" label="调度类型">
                    <Select
                      options={[
                        { value: "periodic", label: "周期调度" },
                        { value: "once", label: "仅手动/单次" },
                      ]}
                    />
                  </Form.Item>
                </Col>
                <Col span={5}>
                  <Form.Item name="cycle" label="周期">
                    <Select
                      options={[
                        { value: "minute", label: "每5分钟" },
                        { value: "hour", label: "小时" },
                        { value: "day", label: "天" },
                        { value: "week", label: "周" },
                        { value: "month", label: "月" },
                      ]}
                    />
                  </Form.Item>
                </Col>
                <Col span={5}>
                  <Form.Item name="execution_time" label="执行时间">
                    <Input placeholder="01:00" />
                  </Form.Item>
                </Col>
                <Col span={8}>
                  <Form.Item name="self_dependency" label="自依赖策略">
                    <Select
                      options={[
                        { value: "serial_on_success", label: "上一周期成功才执行" },
                        { value: "wait_previous_finish", label: "等待上一周期结束" },
                        { value: "parallel", label: "允许并发" },
                      ]}
                    />
                  </Form.Item>
                </Col>
              </Row>
              <Form.Item name="cron_expression" label="自定义 Cron 表达式（可选，填写后优先于周期配置）">
                <Input placeholder="例如：0 30 2 * * ? *" />
              </Form.Item>
              <Row gutter={12}>
                <Col span={16}>
                  <Form.Item
                    name="callback_webhook_url"
                    label="运行完成回调 Webhook URL（可选，供 Airflow / DolphinScheduler / 业务系统接收终态通知）"
                  >
                    <Input placeholder="https://scheduler.internal/hooks/rustcdc-done" />
                  </Form.Item>
                </Col>
                <Col span={8}>
                  <Form.Item name="callback_webhook_secret" label="回调签名密钥 (可选)">
                    <Input.Password placeholder="通过 X-RustCDC-Webhook-Secret 发送" />
                  </Form.Item>
                </Col>
              </Row>
            </>
          )}
        </Form>
      </Drawer>

      {/* Version History Drawer */}
      <Drawer
        title={`离线任务版本历史 - ${verTask?.name || ""}`}
        open={verOpen}
        onClose={() => setVerOpen(false)}
        width={760}
      >
        <Table
          rowKey="id"
          size="small"
          dataSource={versions}
          columns={[
            { title: "版本", dataIndex: "version", render: (v: number) => `v${v}` },
            {
              title: "状态",
              dataIndex: "is_submitted",
              render: (s: boolean) => (
                <Tag color={s ? "green" : "default"}>{s ? "已发布" : "草稿"}</Tag>
              ),
            },
            { title: "提交说明", dataIndex: "commit_message" },
            { title: "操作人", dataIndex: "created_by_name" },
            { title: "时间", dataIndex: "created_at" },
            {
              title: "操作",
              width: 190,
              render: (_: any, r: any) => (
                <Space size={4}>
                  {verTask && r.version !== verTask.current_version && (
                    <Button
                      size="small"
                      icon={<DiffOutlined />}
                      onClick={() => openDiff(r.version, verTask.current_version)}
                    >
                      对比当前
                    </Button>
                  )}
                  <Popconfirm
                    title={`确认基于 v${r.version} 回滚生成新版本？`}
                    onConfirm={async () => {
                      if (!currentProjectId || !verTask) return;
                      await api.post(
                        `/api/v1/projects/${currentProjectId}/tasks/${verTask.id}/versions/${r.version}/rollback`,
                        {},
                      );
                      message.success("已回滚生成新版本");
                      openVersionsDrawer(verTask);
                      loadAll();
                    }}
                  >
                    <Button size="small">回滚此版</Button>
                  </Popconfirm>
                </Space>
              ),
            },
          ]}
        />
      </Drawer>

      {/* Version Diff Modal */}
      <Modal
        title={`版本差异对比 (${diffLabel})`}
        open={diffOpen}
        width={780}
        onCancel={() => setDiffOpen(false)}
        footer={<Button onClick={() => setDiffOpen(false)}>关闭</Button>}
      >
        <Table
          rowKey={(r: any, idx?: number) => `${r.path}-${idx ?? 0}`}
          size="small"
          pagination={false}
          dataSource={diffData?.diffs || []}
          locale={{ emptyText: "两个版本配置无差异" }}
          columns={[
            { title: "变更字段", dataIndex: "path", render: (p: string) => <code>{p}</code> },
            { title: "类型", dataIndex: "kind", width: 90, render: (k: string) => <Tag>{k}</Tag> },
            { title: "变更前", dataIndex: "before", render: (v: any) => <code>{JSON.stringify(v)}</code> },
            { title: "变更后", dataIndex: "after", render: (v: any) => <code>{JSON.stringify(v)}</code> },
          ]}
        />
      </Modal>

      {/* Batch Create History Drawer */}
      <Drawer
        title="批量整库创建离线任务历史批次"
        open={batchJobsOpen}
        onClose={() => setBatchJobsOpen(false)}
        width={860}
      >
        <Table
          rowKey="id"
          size="small"
          loading={batchJobsLoading}
          dataSource={batchJobs}
          expandable={{
            expandedRowRender: (job: any) => (
              <Table
                rowKey={(d: any, idx?: number) => `${d.name}-${idx ?? 0}`}
                size="small"
                pagination={false}
                dataSource={Array.isArray(job.details) ? job.details : []}
                columns={[
                  { title: "生成任务名", dataIndex: "name" },
                  { title: "源表", dataIndex: "source_table" },
                  { title: "目标表", dataIndex: "target_table" },
                  {
                    title: "状态",
                    dataIndex: "status",
                    render: (s: string) => (
                      <Tag color={s === "success" ? "green" : "red"}>{s}</Tag>
                    ),
                  },
                  { title: "错误信息", dataIndex: "error" },
                ]}
              />
            ),
          }}
          columns={[
            { title: "批次名称", dataIndex: "name" },
            { title: "总数", dataIndex: "total_count", width: 70 },
            {
              title: "成功",
              dataIndex: "success_count",
              width: 70,
              render: (n: number) => <Tag color="green">{n}</Tag>,
            },
            {
              title: "失败",
              dataIndex: "failed_count",
              width: 70,
              render: (n: number) => <Tag color={n > 0 ? "red" : "default"}>{n}</Tag>,
            },
            { title: "操作人", dataIndex: "created_by_name" },
            { title: "创建时间", dataIndex: "created_at" },
          ]}
        />
      </Drawer>

      {/* Backfill Modal */}
      <Modal
        title={`历史区间补数 - ${backfillTask?.name || ""}`}
        open={backfillOpen}
        onCancel={() => setBackfillOpen(false)}
        onOk={async () => {
          if (!backfillRange || !backfillTask || !currentProjectId) {
            message.error("请选择补数日期区间");
            return;
          }
          try {
            const res = await api.post(
              `/api/v1/projects/${currentProjectId}/tasks/${backfillTask.id}/backfill`,
              {
                start_date: backfillRange[0].format("YYYY-MM-DD"),
                end_date: backfillRange[1].format("YYYY-MM-DD"),
              },
            );
            message.success(`成功生成 ${res.count} 个历史补数运行实例`);
            setBackfillOpen(false);
            loadAll();
          } catch (e: any) {
            message.error(e.message || "补数发起失败");
          }
        }}
      >
        <Space direction="vertical" style={{ width: "100%" }}>
          <Typography.Text type="secondary">
            系统将按该任务的调度周期自动展开日期范围内的业务批次，并精准渲染每个批次的时间宏变量。
          </Typography.Text>
          <DatePicker.RangePicker
            style={{ width: "100%" }}
            value={backfillRange as any}
            onChange={(vals) => setBackfillRange(vals as any)}
          />
        </Space>
      </Modal>

      {/* Batch Create Offline Tasks Modal */}
      <Modal
        title="批量整库生成离线同步任务"
        open={batchOpen}
        width={640}
        onCancel={() => setBatchOpen(false)}
        onOk={async () => {
          const v = await batchForm.validateFields();
          const lines = (v.tables_text as string)
            .split("\n")
            .map((s) => s.trim())
            .filter(Boolean);
          const tables = lines.map((line) => {
            const [sDb, sTbl] = line.split(".");
            return {
              source_db: sDb,
              source_table: sTbl,
              target_db: v.target_db || sDb,
              target_table: `${v.table_prefix || ""}${sTbl}`,
            };
          });
          if (tables.some((t) => !t.source_db || !t.source_table)) {
            message.error("每行请按 db.table 格式输入");
            return;
          }
          try {
            const res = await api.post(
              `/api/v1/projects/${currentProjectId}/tasks/batch-create-offline`,
              {
                batch_name: v.batch_name,
                source_ds_id: v.source_ds_id,
                target_ds_id: v.target_ds_id,
                resource_group_id: resourceGroups[0]?.id,
                name_prefix: v.name_prefix || "offline",
                write_mode: "upsert",
                auto_create_table: true,
                tables,
              },
            );
            message.success(`批量创建完成：成功 ${res.success_count}，失败 ${res.failed_count}`);
            setBatchOpen(false);
            loadAll();
          } catch (e: any) {
            message.error(e.message || "批量创建失败");
          }
        }}
      >
        <Form form={batchForm} layout="vertical">
          <Form.Item name="batch_name" label="批次名称" rules={[{ required: true }]} initialValue="批量离线导入">
            <Input />
          </Form.Item>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="source_ds_id" label="源数据源" rules={[{ required: true }]}>
                <Select options={dataSources.map((d) => ({ value: d.id, label: d.name }))} />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="target_ds_id" label="目标数据源" rules={[{ required: true }]}>
                <Select options={dataSources.map((d) => ({ value: d.id, label: d.name }))} />
              </Form.Item>
            </Col>
          </Row>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="target_db" label="目标库名（留空同源库）">
                <Input />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="table_prefix" label="目标表前缀（可选）">
                <Input placeholder="例如：ods_" />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="tables_text" label="待同步表清单（每行一个 db.table）" rules={[{ required: true }]}>
            <Input.TextArea rows={5} placeholder={"shop.users\nshop.orders"} />
          </Form.Item>
        </Form>
      </Modal>
    </Space>
  );
};
