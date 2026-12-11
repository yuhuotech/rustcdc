import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  App as AntdApp,
  Badge,
  Button,
  Card,
  Col,
  Collapse,
  Empty,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Radio,
  Row,
  Segmented,
  Select,
  Space,
  Spin,
  Steps,
  Table,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import {
  ApiOutlined,
  CheckCircleOutlined,
  CloseCircleOutlined,
  CloudDownloadOutlined,
  DeleteOutlined,
  EditOutlined,
  ExclamationCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
  SearchOutlined,
  SwapOutlined,
} from "@ant-design/icons";
import { api } from "../api/client";
import { DateTimeSecondPicker } from "./DateTimeSecondPicker";

const { Text } = Typography;

export type MigrationProviderKey = "tencent_wedata" | "aliyun_dataworks" | "aliyun_dts";

export interface MigrationAssistantModalProps {
  open: boolean;
  projectId: number | null;
  defaultSyncMode?: "all" | "realtime" | "offline";
  onClose: () => void;
  onImported: (result: { imported_count: number; skipped_count: number; imported: any[] }) => void;
}

interface MigrationProfile {
  id: number;
  project_id: number;
  name: string;
  provider: MigrationProviderKey;
  provider_label: string;
  region: string;
  endpoint?: string | null;
  project_ref: string;
  access_key_id_hint: string;
  has_secret: boolean;
  has_security_token: boolean;
  extra?: Record<string, any>;
  last_test_status: "untested" | "ok" | "failed" | string;
  last_test_message?: string | null;
  last_tested_at?: string | null;
  creator_name?: string | null;
  updated_at: string;
}

interface ExternalProject {
  id: string;
  name: string;
  display_name: string;
  status?: string | null;
  description?: string | null;
}

interface ExternalDataSource {
  external_id: string;
  name: string;
  raw_type: string;
  engine_type?: string | null;
  host?: string | null;
  port?: number | null;
  database?: string | null;
  env_hint?: string | null;
  matched_local_ds_id?: number | null;
  matched_local_ds_name?: string | null;
  match_reason?: string | null;
}

interface ExternalTaskSummary {
  external_id: string;
  name: string;
  provider: string;
  sync_mode: "realtime" | "offline";
  task_type: string;
  raw_task_type: string;
  source_engine?: string | null;
  target_engine?: string | null;
  source_raw_type: string;
  target_raw_type: string;
  source_ds_id?: string | null;
  source_ds_name?: string | null;
  target_ds_id?: string | null;
  target_ds_name?: string | null;
  status: string;
  owner?: string | null;
  create_time?: string | null;
  update_time?: string | null;
  current_sync_position?: string | null;
  business_latency_ms?: number | null;
  description?: string | null;
}

interface LocalDataSourceOption {
  id: number;
  name: string;
  engine_type: string;
  allowed_role: string;
  host: string;
  port: number;
  database_name: string;
}

interface ConvertedPreviewItem {
  external_id: string;
  external_name: string;
  provider: string;
  name: string;
  description: string;
  sync_mode: "realtime" | "offline";
  task_type: string;
  source_engine: string;
  target_engine: string;
  source_ds_id?: number | null;
  target_ds_id?: number | null;
  source_external_ds_id?: string | null;
  source_external_ds_name?: string | null;
  target_external_ds_id?: string | null;
  target_external_ds_name?: string | null;
  resource_group_id?: number | null;
  config: Record<string, any>;
  schedule?: Record<string, any> | null;
  warnings: string[];
  errors: string[];
  can_import: boolean;
  cutover_summary?: {
    mode?: string;
    label?: string;
    effective_timestamp_ms?: number | null;
  };
  table_count_hint: number;
  field_mapping_count: number;
  name_exists_locally: boolean;
}

const PROVIDER_META: Record<
  MigrationProviderKey,
  {
    label: string;
    vendor: string;
    badgeColor: string;
    summary: string;
    defaultRegion: string;
    regionOptions: string[];
    akLabel: string;
    skLabel: string;
    projectRefLabel: string;
    projectRefPlaceholder: string;
    projectRefRequired: boolean;
    endpointPlaceholder: string;
    readonlyHint: string;
  }
> = {
  tencent_wedata: {
    label: "腾讯云 WeData",
    vendor: "腾讯云",
    badgeColor: "#0052d9",
    summary: "支持 WeData 数据集成实时任务（整库/单表/分库分表）与离线同步任务",
    defaultRegion: "ap-shanghai",
    regionOptions: [
      "ap-shanghai",
      "ap-guangzhou",
      "ap-beijing",
      "ap-nanjing",
      "ap-chengdu",
      "ap-chongqing",
      "ap-hongkong",
      "ap-singapore",
    ],
    akLabel: "腾讯云 SecretId",
    skLabel: "腾讯云 SecretKey",
    projectRefLabel: "WeData 项目 ID (ProjectId)",
    projectRefPlaceholder: "例如：3014359436791181300",
    projectRefRequired: true,
    endpointPlaceholder: "留空默认 wedata.tencentcloudapi.com",
    readonlyHint: "DescribeIntegrationTasks / DescribeIntegrationTask / DescribeDataSourceList",
  },
  aliyun_dataworks: {
    label: "阿里云 DataWorks",
    vendor: "阿里云",
    badgeColor: "#ff6a00",
    summary: "支持 DataWorks 数据集成 DI（2024-05-18）实时同步与离线批量任务",
    defaultRegion: "cn-hangzhou",
    regionOptions: [
      "cn-hangzhou",
      "cn-shanghai",
      "cn-beijing",
      "cn-shenzhen",
      "cn-zhangjiakou",
      "cn-chengdu",
      "cn-hongkong",
      "ap-southeast-1",
    ],
    akLabel: "阿里云 AccessKeyId",
    skLabel: "阿里云 AccessKeySecret",
    projectRefLabel: "DataWorks 工作空间 ID (ProjectId)",
    projectRefPlaceholder: "可留空后点击「测试连接并拉取工作空间」自动选择",
    projectRefRequired: false,
    endpointPlaceholder: "留空默认 dataworks.{region}.aliyuncs.com",
    readonlyHint: "ListProjects / ListDataSources / ListDIJobs / GetDIJob",
  },
  aliyun_dts: {
    label: "阿里云 DTS",
    vendor: "阿里云",
    badgeColor: "#fa541c",
    summary: "支持阿里云数据传输服务 DTS 实时同步（SYNC）与实时迁移（MIGRATION）作业",
    defaultRegion: "cn-hangzhou",
    regionOptions: [
      "cn-hangzhou",
      "cn-shanghai",
      "cn-beijing",
      "cn-shenzhen",
      "cn-qingdao",
      "cn-chengdu",
      "cn-hongkong",
      "ap-southeast-1",
    ],
    akLabel: "阿里云 AccessKeyId",
    skLabel: "阿里云 AccessKeySecret",
    projectRefLabel: "阿里云资源组 ID（可选）",
    projectRefPlaceholder: "可选，例如 rg-aekxxxxxx，留空查询全部",
    projectRefRequired: false,
    endpointPlaceholder: "留空默认 dts.{region}.aliyuncs.com",
    readonlyHint: "DescribeDtsJobs / DescribeDtsJobDetail",
  },
};

const MATCH_REASON_LABELS: Record<string, { text: string; color: string }> = {
  host_port_name: { text: "地址+端口+名称精确匹配", color: "green" },
  host_port: { text: "地址+端口自动匹配", color: "green" },
  host_only: { text: "主机地址自动匹配", color: "cyan" },
  name_exact: { text: "数据源名称精确匹配", color: "blue" },
};

const ROLE_LABELS: Record<string, string> = {
  both: "双向",
  source_only: "仅源端",
  target_only: "仅目标端",
};

export const MigrationAssistantModal: React.FC<MigrationAssistantModalProps> = ({
  open,
  projectId,
  defaultSyncMode = "all",
  onClose,
  onImported,
}) => {
  const { message } = AntdApp.useApp();

  // Wizard step: 0 = platform & connection, 1 = select tasks, 2 = datasource mapping & cutover, 3 = preview & import
  const [step, setStep] = useState(0);
  const [provider, setProvider] = useState<MigrationProviderKey>("tencent_wedata");

  // Saved profiles (stored encrypted in metadata DB)
  const [profiles, setProfiles] = useState<MigrationProfile[]>([]);
  const [profilesLoading, setProfilesLoading] = useState(false);
  const [connMode, setConnMode] = useState<"saved" | "adhoc">("saved");
  const [selectedProfileId, setSelectedProfileId] = useState<number | null>(null);
  const [overrideRegion, setOverrideRegion] = useState("");
  const [overrideProjectRef, setOverrideProjectRef] = useState("");

  // Ad-hoc credentials (optional, never persisted)
  const [adhocRegion, setAdhocRegion] = useState("ap-shanghai");
  const [adhocEndpoint, setAdhocEndpoint] = useState("");
  const [adhocProjectRef, setAdhocProjectRef] = useState("");
  const [adhocAk, setAdhocAk] = useState("");
  const [adhocSk, setAdhocSk] = useState("");
  const [adhocToken, setAdhocToken] = useState("");

  // Profile create/edit sub-modal
  const [profileModalOpen, setProfileModalOpen] = useState(false);
  const [editingProfile, setEditingProfile] = useState<MigrationProfile | null>(null);
  const [profileSaving, setProfileSaving] = useState(false);
  const [profileForm] = Form.useForm();

  // Connectivity test & discovered workspaces (for DataWorks)
  const [testingConn, setTestingConn] = useState(false);
  const [testResult, setTestResult] = useState<{
    ok: boolean;
    message: string;
    projects?: ExternalProject[];
  } | null>(null);
  const [discoveredProjects, setDiscoveredProjects] = useState<ExternalProject[]>([]);

  // Step 2: discovered inventory
  const [discoverLoading, setDiscoverLoading] = useState(false);
  const [remoteTasks, setRemoteTasks] = useState<ExternalTaskSummary[]>([]);
  const [externalDataSources, setExternalDataSources] = useState<ExternalDataSource[]>([]);
  const [localDataSources, setLocalDataSources] = useState<LocalDataSourceOption[]>([]);
  const [resourceGroups, setResourceGroups] = useState<any[]>([]);
  const [existingTaskNames, setExistingTaskNames] = useState<Set<string>>(new Set());
  const [discoverWarnings, setDiscoverWarnings] = useState<string[]>([]);

  const [taskSearch, setTaskSearch] = useState("");
  const [taskModeFilter, setTaskModeFilter] = useState<"all" | "realtime" | "offline">(
    defaultSyncMode,
  );
  const [selectedTaskIds, setSelectedTaskIds] = useState<string[]>([]);

  // Step 3: datasource mapping & cutover
  const [dsMapping, setDsMapping] = useState<Record<string, number>>({});
  const [resourceGroupId, setResourceGroupId] = useState<number | undefined>(undefined);
  const [namePrefix, setNamePrefix] = useState("");
  const [nameSuffix, setNameSuffix] = useState("");
  const [cutoverMode, setCutoverMode] = useState<string>("from_sync_position");
  const [backtrackMinutes, setBacktrackMinutes] = useState<number>(5);
  const [customTimestampMs, setCustomTimestampMs] = useState<number | null>(null);

  // Step 4: conversion preview & import
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewItems, setPreviewItems] = useState<ConvertedPreviewItem[]>([]);
  const [editedNames, setEditedNames] = useState<Record<string, string>>({});
  const [importing, setImporting] = useState(false);
  const [importIssues, setImportIssues] = useState<string[]>([]);

  const providerMeta = PROVIDER_META[provider];

  const loadProfiles = useCallback(async () => {
    if (!projectId) return;
    setProfilesLoading(true);
    try {
      const res = await api.get<{ items: MigrationProfile[] }>(
        `/api/v1/projects/${projectId}/migration/profiles`,
      );
      const list = res.items || [];
      setProfiles(list);
    } catch (e: any) {
      message.error(`加载迁移连接配置失败：${e?.message || e}`);
    } finally {
      setProfilesLoading(false);
    }
  }, [projectId, message]);

  // Reset wizard when opened/closed or project switched
  useEffect(() => {
    if (!open) {
      setAdhocAk("");
      setAdhocSk("");
      setAdhocToken("");
      setResourceGroupId(undefined);
      setImportIssues([]);
      return;
    }
    if (projectId) {
      setStep(0);
      setTaskModeFilter(defaultSyncMode);
      setTestResult(null);
      setDiscoveredProjects([]);
      setSelectedProfileId(null);
      setSelectedTaskIds([]);
      setPreviewItems([]);
      setEditedNames({});
      setAdhocAk("");
      setAdhocSk("");
      setAdhocToken("");
      setResourceGroupId(undefined);
      setImportIssues([]);
      loadProfiles();
    }
  }, [open, projectId, defaultSyncMode, loadProfiles]);

  // Filter saved profiles for current provider
  const providerProfiles = useMemo(
    () => profiles.filter((p) => p.provider === provider),
    [profiles, provider],
  );

  // Track provider changes separately from profile list refreshes so testing a connection
  // (which reloads profile status) never wipes testResult, discoveredProjects, connMode,
  // or user-edited region/project_ref overrides.
  const prevProviderRef = useRef(provider);
  useEffect(() => {
    const providerChanged = prevProviderRef.current !== provider;
    prevProviderRef.current = provider;

    if (providerChanged) {
      setTestResult(null);
      setDiscoveredProjects([]);
      setAdhocRegion(PROVIDER_META[provider].defaultRegion);
      if (providerProfiles.length > 0) {
        const first = providerProfiles[0];
        setSelectedProfileId(first.id);
        setOverrideRegion(first.region || PROVIDER_META[provider].defaultRegion);
        setOverrideProjectRef(first.project_ref || "");
        setConnMode("saved");
      } else {
        setSelectedProfileId(null);
        setOverrideRegion(PROVIDER_META[provider].defaultRegion);
        setOverrideProjectRef("");
      }
      return;
    }

    if (providerProfiles.length === 0) {
      if (selectedProfileId !== null) {
        setSelectedProfileId(null);
        setOverrideRegion(PROVIDER_META[provider].defaultRegion);
        setOverrideProjectRef("");
      }
      return;
    }

    const stillValid = providerProfiles.some((p) => p.id === selectedProfileId);
    if (!stillValid) {
      const first = providerProfiles[0];
      setSelectedProfileId(first.id);
      setOverrideRegion(first.region || PROVIDER_META[provider].defaultRegion);
      setOverrideProjectRef(first.project_ref || "");
    }
  }, [provider, providerProfiles, selectedProfileId]);

  const handleSelectProfile = (prof: MigrationProfile) => {
    setSelectedProfileId(prof.id);
    setOverrideRegion(prof.region || PROVIDER_META[prof.provider].defaultRegion);
    setOverrideProjectRef(prof.project_ref || "");
    setTestResult(null);
  };

  const buildConnectionPayload = () => {
    if (connMode === "saved") {
      if (!selectedProfileId) {
        throw new Error("请先新建或选择一个已保存的连接配置，或切换到「临时凭证」");
      }
      return {
        profile_id: selectedProfileId,
        region: overrideRegion.trim() || undefined,
        project_ref: overrideProjectRef.trim() || undefined,
      };
    }
    if (!adhocAk.trim() || !adhocSk.trim()) {
      throw new Error(`请填写 ${providerMeta.akLabel} 和 ${providerMeta.skLabel}`);
    }
    return {
      provider,
      region: adhocRegion.trim() || providerMeta.defaultRegion,
      endpoint: adhocEndpoint.trim() || undefined,
      project_ref: adhocProjectRef.trim(),
      access_key_id: adhocAk.trim(),
      access_key_secret: adhocSk.trim(),
      security_token: adhocToken.trim() || undefined,
    };
  };

  const handleTestConnection = async () => {
    if (!projectId) return;
    let payload: any;
    try {
      payload = buildConnectionPayload();
    } catch (e: any) {
      message.warning(e.message);
      return;
    }
    setTestingConn(true);
    setTestResult(null);
    try {
      const res = await api.post<any>(
        `/api/v1/projects/${projectId}/migration/test`,
        payload,
      );
      setTestResult({
        ok: Boolean(res.ok),
        message: res.message || (res.ok ? "连接成功" : "连接失败"),
        projects: res.projects || [],
      });
      if (Array.isArray(res.projects) && res.projects.length > 0) {
        setDiscoveredProjects(res.projects);
      }
      if (res.ok) {
        message.success("云平台连通性验证通过");
        loadProfiles();
      } else {
        message.error(res.message || "连通性验证失败");
      }
    } catch (e: any) {
      const msg = e?.message || String(e);
      setTestResult({ ok: false, message: msg });
      message.error(`测试连接失败：${msg}`);
    } finally {
      setTestingConn(false);
    }
  };

  const handleTestProfileInline = async (prof: MigrationProfile) => {
    if (!projectId) return;
    setTestingConn(true);
    try {
      const res = await api.post<any>(
        `/api/v1/projects/${projectId}/migration/profiles/${prof.id}/test`,
        {},
      );
      if (Array.isArray(res.projects) && res.projects.length > 0) {
        setDiscoveredProjects(res.projects);
      }
      if (res.ok) {
        message.success(res.message || "连接正常");
      } else {
        message.error(res.message || "连接失败");
      }
      setTestResult({ ok: Boolean(res.ok), message: res.message, projects: res.projects });
      await loadProfiles();
    } catch (e: any) {
      message.error(`测试失败：${e?.message || e}`);
    } finally {
      setTestingConn(false);
    }
  };

  const openCreateProfileModal = () => {
    setEditingProfile(null);
    profileForm.resetFields();
    profileForm.setFieldsValue({
      provider,
      region: providerMeta.defaultRegion,
      endpoint: "",
      project_ref: "",
      name: `${providerMeta.label} 生产配置`,
    });
    setProfileModalOpen(true);
  };

  const openEditProfileModal = (prof: MigrationProfile) => {
    setEditingProfile(prof);
    profileForm.setFieldsValue({
      name: prof.name,
      provider: prof.provider,
      region: prof.region,
      endpoint: prof.endpoint || "",
      project_ref: prof.project_ref || "",
      access_key_id: prof.access_key_id_hint,
      access_key_secret: "********",
      security_token: prof.has_security_token ? "********" : "",
    });
    setProfileModalOpen(true);
  };

  const handleSaveProfile = async () => {
    if (!projectId) return;
    let vals: any;
    try {
      vals = await profileForm.validateFields();
    } catch {
      return;
    }
    setProfileSaving(true);
    try {
      if (editingProfile) {
        const updated = await api.put<MigrationProfile>(
          `/api/v1/projects/${projectId}/migration/profiles/${editingProfile.id}`,
          {
            name: vals.name,
            region: vals.region,
            endpoint: vals.endpoint || "",
            project_ref: vals.project_ref || "",
            access_key_id: vals.access_key_id,
            access_key_secret: vals.access_key_secret,
            security_token: vals.security_token ?? "",
          },
        );
        message.success("迁移连接配置已更新（密钥已加密存储）");
        setProfileModalOpen(false);
        await loadProfiles();
        handleSelectProfile(updated);
      } else {
        const created = await api.post<MigrationProfile>(
          `/api/v1/projects/${projectId}/migration/profiles`,
          {
            name: vals.name,
            provider: vals.provider || provider,
            region: vals.region,
            endpoint: vals.endpoint || undefined,
            project_ref: vals.project_ref || "",
            access_key_id: vals.access_key_id,
            access_key_secret: vals.access_key_secret,
            security_token: vals.security_token || undefined,
          },
        );
        message.success("迁移连接配置已加密保存到系统数据库");
        setProfileModalOpen(false);
        await loadProfiles();
        setConnMode("saved");
        handleSelectProfile(created);
      }
    } catch (e: any) {
      message.error(`保存连接配置失败：${e?.message || e}`);
    } finally {
      setProfileSaving(false);
    }
  };

  const handleDeleteProfile = async (profId: number) => {
    if (!projectId) return;
    try {
      await api.delete(`/api/v1/projects/${projectId}/migration/profiles/${profId}`);
      message.success("已删除连接配置");
      if (selectedProfileId === profId) {
        setSelectedProfileId(null);
      }
      await loadProfiles();
    } catch (e: any) {
      message.error(`删除失败：${e?.message || e}`);
    }
  };

  const handleDiscoverInventory = async () => {
    if (!projectId) return;
    let connPayload: any;
    try {
      connPayload = buildConnectionPayload();
    } catch (e: any) {
      message.warning(e.message);
      return;
    }

    const activeProjRef =
      connMode === "saved" ? overrideProjectRef.trim() : adhocProjectRef.trim();
    if (provider === "tencent_wedata" && !activeProjRef) {
      message.warning("请填写腾讯云 WeData 项目 ID (ProjectId)");
      return;
    }
    if (provider === "aliyun_dataworks" && !activeProjRef) {
      message.warning("请先填写阿里云 DataWorks 工作空间 ID，或先点击「测试连接」拉取工作空间列表");
      return;
    }

    setDiscoverLoading(true);
    try {
      const res = await api.post<any>(
        `/api/v1/projects/${projectId}/migration/discover`,
        {
          ...connPayload,
          limit: 300,
        },
      );
      const tasks: ExternalTaskSummary[] = res.tasks || [];
      const extDs: ExternalDataSource[] = res.external_data_sources || [];
      const locDs: LocalDataSourceOption[] = res.local_data_sources || [];
      const rgs: any[] = res.resource_groups || [];
      const existNames = new Set<string>(
        (res.existing_task_names || []).map((n: string) => n.toLowerCase()),
      );

      setRemoteTasks(tasks);
      setExternalDataSources(extDs);
      setLocalDataSources(locDs);
      setResourceGroups(rgs);
      setExistingTaskNames(existNames);
      setDiscoverWarnings(res.warnings || []);
      setSelectedTaskIds([]);

      // Initialize auto-matched datasource mapping
      const autoMap: Record<string, number> = {};
      for (const d of extDs) {
        if (d.matched_local_ds_id) {
          autoMap[d.external_id] = d.matched_local_ds_id;
        }
      }
      setDsMapping(autoMap);
      if (rgs.length > 0 && !resourceGroupId) {
        const defRg = rgs.find((r) => r.name === "default") || rgs[0];
        setResourceGroupId(defRg.id);
      }

      setStep(1);
      message.success(`只读拉取完成：发现 ${tasks.length} 个云端任务、${extDs.length} 个数据源`);
    } catch (e: any) {
      message.error(`拉取云端任务清单失败：${e?.message || e}`);
    } finally {
      setDiscoverLoading(false);
    }
  };

  // Filtered tasks in Step 2
  const filteredRemoteTasks = useMemo(() => {
    const kw = taskSearch.trim().toLowerCase();
    return remoteTasks.filter((t) => {
      if (taskModeFilter !== "all" && t.sync_mode !== taskModeFilter) return false;
      if (kw) {
        const hay =
          `${t.name} ${t.external_id} ${t.source_ds_name || ""} ${t.target_ds_name || ""} ${t.source_raw_type} ${t.target_raw_type} ${t.owner || ""}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [remoteTasks, taskModeFilter, taskSearch]);

  const selectedTaskObjects = useMemo(() => {
    const idSet = new Set(selectedTaskIds);
    return remoteTasks.filter((t) => idSet.has(t.external_id));
  }, [remoteTasks, selectedTaskIds]);

  const hasRealtimeSelected = useMemo(
    () => selectedTaskObjects.some((t) => t.sync_mode === "realtime"),
    [selectedTaskObjects],
  );

  // Only show external datasources referenced by the selected tasks in Step 3
  const referencedExternalDataSources = useMemo(() => {
    const extById = new Map<string, ExternalDataSource>();
    for (const d of externalDataSources) {
      extById.set(d.external_id, d);
    }
    const usedIds = new Map<string, { role: Set<"source" | "target">; fallbackName: string; rawType: string; eng?: string | null }>();
    for (const t of selectedTaskObjects) {
      if (t.source_ds_id) {
        const entry = usedIds.get(t.source_ds_id) || {
          role: new Set(),
          fallbackName: t.source_ds_name || t.source_ds_id,
          rawType: t.source_raw_type,
          eng: t.source_engine,
        };
        entry.role.add("source");
        usedIds.set(t.source_ds_id, entry);
      }
      if (t.target_ds_id) {
        const entry = usedIds.get(t.target_ds_id) || {
          role: new Set(),
          fallbackName: t.target_ds_name || t.target_ds_id,
          rawType: t.target_raw_type,
          eng: t.target_engine,
        };
        entry.role.add("target");
        usedIds.set(t.target_ds_id, entry);
      }
    }
    const list: Array<ExternalDataSource & { roles: Array<"source" | "target"> }> = [];
    for (const [extId, info] of usedIds.entries()) {
      const existing = extById.get(extId);
      if (existing) {
        list.push({ ...existing, roles: Array.from(info.role) });
      } else {
        list.push({
          external_id: extId,
          name: info.fallbackName,
          raw_type: info.rawType,
          engine_type: info.eng || null,
          host: null,
          port: null,
          database: null,
          roles: Array.from(info.role),
        });
      }
    }
    return list;
  }, [externalDataSources, selectedTaskObjects]);

  const unmappedDatasourceCount = useMemo(
    () => referencedExternalDataSources.filter((d) => !dsMapping[d.external_id]).length,
    [referencedExternalDataSources, dsMapping],
  );

  const handleGeneratePreview = async () => {
    if (!projectId) return;
    let connPayload: any;
    try {
      connPayload = buildConnectionPayload();
    } catch (e: any) {
      message.warning(e.message);
      return;
    }

    setPreviewLoading(true);
    try {
      const res = await api.post<any>(
        `/api/v1/projects/${projectId}/migration/preview`,
        {
          ...connPayload,
          external_ids: selectedTaskIds,
          task_hints: selectedTaskObjects,
          ds_mapping: dsMapping,
          cutover: {
            mode: cutoverMode,
            backtrack_minutes: backtrackMinutes,
            custom_timestamp_ms:
              cutoverMode === "custom_timestamp" ? customTimestampMs : null,
          },
          resource_group_id: resourceGroupId || null,
          name_prefix: namePrefix,
          name_suffix: nameSuffix,
        },
      );
      const items: ConvertedPreviewItem[] = res.items || [];
      setPreviewItems(items);
      const initialNames: Record<string, string> = {};
      for (const it of items) {
        initialNames[it.external_id] = it.name;
      }
      setEditedNames(initialNames);
      setImportIssues([]);
      setStep(3);
    } catch (e: any) {
      message.error(`生成转换预览失败：${e?.message || e}`);
    } finally {
      setPreviewLoading(false);
    }
  };

  const readyPreviewItems = useMemo(
    () => previewItems.filter((it) => it.can_import),
    [previewItems],
  );
  const warningPreviewCount = useMemo(
    () => previewItems.filter((it) => it.can_import && it.warnings.length > 0).length,
    [previewItems],
  );
  const errorPreviewCount = useMemo(
    () => previewItems.filter((it) => !it.can_import).length,
    [previewItems],
  );

  const handleImportDrafts = async () => {
    if (!projectId || readyPreviewItems.length === 0) return;
    setImporting(true);
    setImportIssues([]);
    try {
      const tasksPayload = readyPreviewItems.map((it) => ({
        external_id: it.external_id,
        provider: it.provider,
        name: (editedNames[it.external_id] || it.name).trim(),
        description: it.description,
        sync_mode: it.sync_mode,
        task_type: it.task_type,
        source_ds_id: it.source_ds_id,
        target_ds_id: it.target_ds_id,
        resource_group_id: it.resource_group_id ?? resourceGroupId ?? null,
        config: it.config,
        schedule: it.schedule ?? null,
      }));
      const res = await api.post<any>(
        `/api/v1/projects/${projectId}/migration/import`,
        {
          provider,
          skip_errors: true,
          tasks: tasksPayload,
        },
      );
      if (res.imported_count > 0) {
        message.success(
          `成功导入 ${res.imported_count} 个未发布草稿任务${
            res.skipped_count > 0 ? `（跳过 ${res.skipped_count} 个）` : ""
          }`,
        );
        onImported(res);
        onClose();
      } else {
        const issues: string[] = [];
        if (Array.isArray(res.skipped)) {
          for (const item of res.skipped) {
            if (typeof item === "string") {
              issues.push(item);
            } else if (item && typeof item === "object") {
              const label = item.name || item.external_id || "未命名任务";
              issues.push(`${label}：${item.reason || item.error || "校验未通过"}`);
            }
          }
        }
        if (Array.isArray(res.errors)) {
          for (const err of res.errors) {
            issues.push(typeof err === "string" ? err : JSON.stringify(err));
          }
        }
        if (issues.length === 0) {
          issues.push("所有待导入任务均未通过服务端校验，请调整配置后重试");
        }
        setImportIssues(issues);
        message.warning("未导入任何任务，请查看下方跳过/报错原因");
      }
    } catch (e: any) {
      message.error(`导入草稿失败：${e?.message || e}`);
    } finally {
      setImporting(false);
    }
  };

  // ==================== FOOTER RENDERER (strict left/right alignment) ====================
  const renderFooter = () => {
    if (step === 0) {
      return (
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <Button icon={<ApiOutlined />} loading={testingConn} onClick={handleTestConnection}>
            测试连通性{provider === "aliyun_dataworks" ? "并拉取工作空间" : ""}
          </Button>
          <Space>
            <Button onClick={onClose}>取消</Button>
            <Button
              type="primary"
              icon={<CloudDownloadOutlined />}
              loading={discoverLoading}
              onClick={handleDiscoverInventory}
            >
              连接并拉取任务清单
            </Button>
          </Space>
        </div>
      );
    }
    if (step === 1) {
      return (
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <Button onClick={() => setStep(0)}>上一步：切换连接</Button>
          <Space>
            <Button onClick={onClose}>取消</Button>
            <Button
              type="primary"
              disabled={selectedTaskIds.length === 0}
              onClick={() => setStep(2)}
            >
              下一步：数据源与切流（已选 {selectedTaskIds.length} 个）
            </Button>
          </Space>
        </div>
      );
    }
    if (step === 2) {
      return (
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <Button onClick={() => setStep(1)}>上一步：重选任务</Button>
          <Space>
            <Button onClick={onClose}>取消</Button>
            <Button
              type="primary"
              loading={previewLoading}
              onClick={handleGeneratePreview}
            >
              下一步：生成转换预览
              {unmappedDatasourceCount > 0 ? `（尚有 ${unmappedDatasourceCount} 个数据源未映射）` : ""}
            </Button>
          </Space>
        </div>
      );
    }
    return (
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <Button onClick={() => setStep(2)}>上一步：调整映射</Button>
        <Space>
          <Button onClick={onClose}>取消</Button>
          <Button
            type="primary"
            disabled={readyPreviewItems.length === 0}
            loading={importing}
            onClick={handleImportDrafts}
          >
            导入 {readyPreviewItems.length} 个任务为未发布草稿
          </Button>
        </Space>
      </div>
    );
  };

  return (
    <>
      <Modal
        open={open}
        onCancel={onClose}
        width={1080}
        destroyOnHidden
        maskClosable={false}
        title={
          <Space size={10}>
            <SwapOutlined style={{ color: "#1677ff", fontSize: 18 }} />
            <div>
              <div style={{ fontSize: 16, fontWeight: 600, lineHeight: 1.3 }}>迁移助手</div>
              <div style={{ fontSize: 12, fontWeight: 400, color: "var(--rcdc-text-muted)" }}>
                跨云只读拉取腾讯云 WeData、阿里云 DataWorks / DTS 同步任务，一键转换为 RustCDC 未发布草稿
              </div>
            </div>
          </Space>
        }
        footer={renderFooter()}
      >
        <Steps
          size="small"
          current={step}
          style={{ marginBottom: 16 }}
          items={[
            { title: "选择来源平台与配置" },
            { title: "选择待迁移任务" },
            { title: "数据源映射与切流" },
            { title: "转换预览与导入" },
          ]}
        />

        {/* ==================== STEP 0: PLATFORM & SYSTEM PROFILES ==================== */}
        {step === 0 && (
          <Space direction="vertical" size={14} style={{ width: "100%" }}>
            <Alert
              type="success"
              showIcon
              icon={<SafetyCertificateOutlined />}
              message="只读安全保障 & 系统级加密存储"
              description={
                <span>
                  仅调用源平台只读接口（<code>{providerMeta.readonlyHint}</code>），绝不会停止、修改或删除原平台任务；所有云端凭证均通过 AES-256-GCM 加密保存在系统数据库中，无需配置 <code>.env</code>。
                </span>
              }
            />

            {/* 3 Provider Cards */}
            <Row gutter={12}>
              {(["tencent_wedata", "aliyun_dataworks", "aliyun_dts"] as MigrationProviderKey[]).map(
                (key) => {
                  const meta = PROVIDER_META[key];
                  const active = provider === key;
                  const savedCount = profiles.filter((p) => p.provider === key).length;
                  return (
                    <Col span={8} key={key}>
                      <Card
                        size="small"
                        hoverable
                        onClick={() => setProvider(key)}
                        style={{
                          cursor: "pointer",
                          borderColor: active ? "#1677ff" : undefined,
                          boxShadow: active ? "0 0 0 2px rgba(22,119,255,0.16)" : undefined,
                          height: "100%",
                        }}
                      >
                        <div
                          style={{
                            display: "flex",
                            justifyContent: "space-between",
                            alignItems: "center",
                            marginBottom: 6,
                          }}
                        >
                          <Space size={6}>
                            <Tag color={meta.badgeColor} style={{ margin: 0 }}>
                              {meta.vendor}
                            </Tag>
                            <Text strong>{meta.label}</Text>
                          </Space>
                          {savedCount > 0 && (
                            <Badge count={`${savedCount} 配置`} color="#1677ff" />
                          )}
                        </div>
                        <div style={{ fontSize: 12, color: "var(--rcdc-text-muted)", lineHeight: 1.45 }}>
                          {meta.summary}
                        </div>
                      </Card>
                    </Col>
                  );
                },
              )}
            </Row>

            {/* Saved Profile Manager vs Ad-hoc */}
            <Card
              size="small"
              title={
                <Space>
                  <span>{providerMeta.label} 连接配置</span>
                  <Segmented
                    size="small"
                    value={connMode}
                    onChange={(v) => setConnMode(v as "saved" | "adhoc")}
                    options={[
                      { label: `系统已存配置 (${providerProfiles.length})`, value: "saved" },
                      { label: "临时填入凭证（不保存）", value: "adhoc" },
                    ]}
                  />
                </Space>
              }
              extra={
                connMode === "saved" && (
                  <Space size={6}>
                    <Button size="small" icon={<ReloadOutlined />} onClick={loadProfiles} loading={profilesLoading}>
                      刷新
                    </Button>
                    <Button
                      size="small"
                      type="primary"
                      icon={<PlusOutlined />}
                      onClick={openCreateProfileModal}
                    >
                      新增连接配置
                    </Button>
                  </Space>
                )
              }
            >
              {connMode === "saved" ? (
                <Spin spinning={profilesLoading}>
                  {providerProfiles.length === 0 ? (
                    <Empty
                      image={Empty.PRESENTED_IMAGE_SIMPLE}
                      description={`当前项目尚未配置「${providerMeta.label}」连接凭证`}
                    >
                      <Button type="primary" icon={<PlusOutlined />} onClick={openCreateProfileModal}>
                        立即新增加密连接配置
                      </Button>
                    </Empty>
                  ) : (
                    <Space direction="vertical" size={12} style={{ width: "100%" }}>
                      <Table
                        size="small"
                        rowKey="id"
                        pagination={false}
                        dataSource={providerProfiles}
                        rowSelection={{
                          type: "radio",
                          selectedRowKeys: selectedProfileId ? [selectedProfileId] : [],
                          onChange: (_, rows) => {
                            if (rows[0]) handleSelectProfile(rows[0]);
                          },
                        }}
                        onRow={(record) => ({
                          onClick: () => handleSelectProfile(record),
                          style: { cursor: "pointer" },
                        })}
                        columns={[
                          {
                            title: "配置名称",
                            dataIndex: "name",
                            render: (v: string, r: MigrationProfile) => (
                              <Space size={6}>
                                <Text strong>{v}</Text>
                                {r.endpoint && <Tag color="purple">自定义端点</Tag>}
                              </Space>
                            ),
                          },
                          {
                            title: "地域",
                            dataIndex: "region",
                            width: 120,
                            render: (v: string) => <Tag>{v || "-"}</Tag>,
                          },
                          {
                            title: "项目 / 工作空间 ID",
                            dataIndex: "project_ref",
                            width: 190,
                            render: (v: string) => (
                              <Text code style={{ fontSize: 12 }}>
                                {v || "(未指定)"}
                              </Text>
                            ),
                          },
                          {
                            title: "密钥标识",
                            dataIndex: "access_key_id_hint",
                            width: 140,
                            render: (v: string) => <Text type="secondary">{v || "-"}</Text>,
                          },
                          {
                            title: "连通状态",
                            dataIndex: "last_test_status",
                            width: 110,
                            render: (st: string, r: MigrationProfile) => (
                              <Tooltip title={r.last_test_message || "尚未测试"}>
                                {st === "ok" ? (
                                  <Tag icon={<CheckCircleOutlined />} color="success">
                                    已验证
                                  </Tag>
                                ) : st === "failed" ? (
                                  <Tag icon={<CloseCircleOutlined />} color="error">
                                    失败
                                  </Tag>
                                ) : (
                                  <Tag>未测试</Tag>
                                )}
                              </Tooltip>
                            ),
                          },
                          {
                            title: "操作",
                            width: 155,
                            render: (_: any, r: MigrationProfile) => (
                              <Space size={4} onClick={(e) => e.stopPropagation()}>
                                <Button
                                  size="small"
                                  type="link"
                                  onClick={() => handleTestProfileInline(r)}
                                >
                                  测试
                                </Button>
                                <Button
                                  size="small"
                                  type="link"
                                  icon={<EditOutlined />}
                                  onClick={() => openEditProfileModal(r)}
                                />
                                <Popconfirm
                                  title={`确认删除连接配置「${r.name}」？`}
                                  onConfirm={() => handleDeleteProfile(r.id)}
                                >
                                  <Button size="small" type="link" danger icon={<DeleteOutlined />} />
                                </Popconfirm>
                              </Space>
                            ),
                          },
                        ]}
                      />

                      {/* Quick runtime override for region & project_ref */}
                      {selectedProfileId && (
                        <Row gutter={12} style={{ paddingTop: 4 }}>
                          <Col span={8}>
                            <div style={{ fontSize: 12, marginBottom: 4, color: "var(--rcdc-text-muted)" }}>
                              本次拉取地域（可临时覆盖）
                            </div>
                            <Select
                              style={{ width: "100%" }}
                              value={overrideRegion}
                              onChange={setOverrideRegion}
                              showSearch
                              options={providerMeta.regionOptions.map((r) => ({ value: r, label: r }))}
                            />
                          </Col>
                          <Col span={16}>
                            <div style={{ fontSize: 12, marginBottom: 4, color: "var(--rcdc-text-muted)" }}>
                              {providerMeta.projectRefLabel}
                              {providerMeta.projectRefRequired && <span style={{ color: "#ff4d4f" }}> *</span>}
                            </div>
                            {provider === "aliyun_dataworks" && discoveredProjects.length > 0 ? (
                              <Select
                                style={{ width: "100%" }}
                                showSearch
                                allowClear
                                placeholder="从拉取到的工作空间中选择"
                                value={overrideProjectRef || undefined}
                                onChange={(v) => setOverrideProjectRef(v || "")}
                                options={discoveredProjects.map((p) => ({
                                  value: p.id,
                                  label: `${p.display_name} (${p.name} · ID: ${p.id})`,
                                }))}
                              />
                            ) : (
                              <Input
                                value={overrideProjectRef}
                                onChange={(e) => setOverrideProjectRef(e.target.value)}
                                placeholder={providerMeta.projectRefPlaceholder}
                              />
                            )}
                          </Col>
                        </Row>
                      )}
                    </Space>
                  )}
                </Spin>
              ) : (
                <Row gutter={[12, 10]}>
                  <Col span={8}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>地域 (Region)</div>
                    <Select
                      style={{ width: "100%" }}
                      value={adhocRegion}
                      onChange={setAdhocRegion}
                      showSearch
                      options={providerMeta.regionOptions.map((r) => ({ value: r, label: r }))}
                    />
                  </Col>
                  <Col span={16}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>
                      {providerMeta.projectRefLabel}
                      {providerMeta.projectRefRequired && <span style={{ color: "#ff4d4f" }}> *</span>}
                    </div>
                    {provider === "aliyun_dataworks" && discoveredProjects.length > 0 ? (
                      <Select
                        style={{ width: "100%" }}
                        showSearch
                        allowClear
                        placeholder="选择工作空间"
                        value={adhocProjectRef || undefined}
                        onChange={(v) => setAdhocProjectRef(v || "")}
                        options={discoveredProjects.map((p) => ({
                          value: p.id,
                          label: `${p.display_name} (${p.name} · ID: ${p.id})`,
                        }))}
                      />
                    ) : (
                      <Input
                        value={adhocProjectRef}
                        onChange={(e) => setAdhocProjectRef(e.target.value)}
                        placeholder={providerMeta.projectRefPlaceholder}
                      />
                    )}
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>
                      {providerMeta.akLabel} <span style={{ color: "#ff4d4f" }}>*</span>
                    </div>
                    <Input
                      value={adhocAk}
                      onChange={(e) => setAdhocAk(e.target.value)}
                      placeholder={`输入 ${providerMeta.akLabel}`}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>
                      {providerMeta.skLabel} <span style={{ color: "#ff4d4f" }}>*</span>
                    </div>
                    <Input.Password
                      value={adhocSk}
                      onChange={(e) => setAdhocSk(e.target.value)}
                      placeholder={`输入 ${providerMeta.skLabel}`}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>自定义 API 端点（可选，专有云/VPC）</div>
                    <Input
                      value={adhocEndpoint}
                      onChange={(e) => setAdhocEndpoint(e.target.value)}
                      placeholder={providerMeta.endpointPlaceholder}
                    />
                  </Col>
                  <Col span={12}>
                    <div style={{ fontSize: 12, marginBottom: 4 }}>STS 临时令牌 SecurityToken（可选）</div>
                    <Input.Password
                      value={adhocToken}
                      onChange={(e) => setAdhocToken(e.target.value)}
                      placeholder="仅临时 STS 授权时填写"
                    />
                  </Col>
                </Row>
              )}
            </Card>

            {testResult && (
              <Alert
                type={testResult.ok ? "success" : "error"}
                showIcon
                message={testResult.ok ? "连通性验证通过" : "连通性验证失败"}
                description={testResult.message}
              />
            )}
          </Space>
        )}

        {/* ==================== STEP 1: SELECT TASKS ==================== */}
        {step === 1 && (
          <Space direction="vertical" size={12} style={{ width: "100%" }}>
            {discoverWarnings.map((w, i) => (
              <Alert key={i} type="warning" showIcon message={w} />
            ))}
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
              <Space wrap>
                <Input
                  size="small"
                  allowClear
                  prefix={<SearchOutlined />}
                  placeholder="搜索任务名称 / ID / 数据源 / 负责人…"
                  value={taskSearch}
                  onChange={(e) => setTaskSearch(e.target.value)}
                  style={{ width: 260 }}
                />
                <Segmented
                  size="small"
                  value={taskModeFilter}
                  onChange={(v) => setTaskModeFilter(v as "all" | "realtime" | "offline")}
                  options={[
                    { label: `全部 (${remoteTasks.length})`, value: "all" },
                    {
                      label: `实时 (${remoteTasks.filter((t) => t.sync_mode === "realtime").length})`,
                      value: "realtime",
                    },
                    {
                      label: `离线 (${remoteTasks.filter((t) => t.sync_mode === "offline").length})`,
                      value: "offline",
                    },
                  ]}
                />
              </Space>
              <Text type="secondary" style={{ fontSize: 12 }}>
                已勾选 <Text strong>{selectedTaskIds.length}</Text> / {filteredRemoteTasks.length} 个任务
              </Text>
            </div>

            <Table
              size="small"
              rowKey="external_id"
              dataSource={filteredRemoteTasks}
              scroll={{ y: 380, x: 900 }}
              pagination={{ pageSize: 20, showSizeChanger: true, size: "small" }}
              rowSelection={{
                selectedRowKeys: selectedTaskIds,
                preserveSelectedRowKeys: true,
                onChange: (keys) => setSelectedTaskIds(keys.map(String)),
              }}
              columns={[
                {
                  title: "任务名称 / ID",
                  dataIndex: "name",
                  width: 260,
                  render: (name: string, r: ExternalTaskSummary) => (
                    <div>
                      <Space size={4} wrap>
                        <Text strong>{name}</Text>
                        {existingTaskNames.has(name.toLowerCase()) && (
                          <Tag color="gold" style={{ margin: 0 }}>
                            本地同名
                          </Tag>
                        )}
                      </Space>
                      <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>
                        {r.external_id}
                      </div>
                    </div>
                  ),
                },
                {
                  title: "类型",
                  dataIndex: "sync_mode",
                  width: 110,
                  render: (m: string, r: ExternalTaskSummary) => (
                    <Space direction="vertical" size={2}>
                      <Tag color={m === "realtime" ? "blue" : "purple"} style={{ margin: 0 }}>
                        {m === "realtime" ? "实时同步" : "离线同步"}
                      </Tag>
                      <Text type="secondary" style={{ fontSize: 11 }}>
                        {r.task_type}
                      </Text>
                    </Space>
                  ),
                },
                {
                  title: "同步链路",
                  width: 240,
                  render: (_: any, r: ExternalTaskSummary) => (
                    <div>
                      <Space size={4}>
                        <Tag style={{ margin: 0 }}>{r.source_engine || r.source_raw_type || "?"}</Tag>
                        <span>→</span>
                        <Tag style={{ margin: 0 }}>{r.target_engine || r.target_raw_type || "?"}</Tag>
                      </Space>
                      <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 2 }}>
                        {r.source_ds_name || r.source_ds_id || "-"} → {r.target_ds_name || r.target_ds_id || "-"}
                      </div>
                    </div>
                  ),
                },
                {
                  title: "源端状态 / 运行位点",
                  width: 180,
                  render: (_: any, r: ExternalTaskSummary) => (
                    <div>
                      <Tag color={r.status === "running" || r.status === "synchronizing" ? "success" : "default"}>
                        {r.status}
                      </Tag>
                      {r.current_sync_position && (
                        <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)", marginTop: 2 }}>
                          位点: {r.current_sync_position}
                        </div>
                      )}
                    </div>
                  ),
                },
                {
                  title: "负责人 / 更新时间",
                  width: 150,
                  render: (_: any, r: ExternalTaskSummary) => (
                    <div style={{ fontSize: 12 }}>
                      <div>{r.owner || "-"}</div>
                      <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>
                        {r.update_time || r.create_time || "-"}
                      </div>
                    </div>
                  ),
                },
              ]}
            />
          </Space>
        )}

        {/* ==================== STEP 2: DATASOURCE MAPPING & CUTOVER ==================== */}
        {step === 2 && (
          <Space direction="vertical" size={14} style={{ width: "100%" }}>
            <Card
              size="small"
              title={`数据源映射（涉及 ${referencedExternalDataSources.length} 个云端数据源）`}
              extra={
                unmappedDatasourceCount > 0 ? (
                  <Tag color="warning">尚有 {unmappedDatasourceCount} 个待映射</Tag>
                ) : (
                  <Tag color="success">全部已映射</Tag>
                )
              }
            >
              <Table
                size="small"
                rowKey="external_id"
                pagination={false}
                dataSource={referencedExternalDataSources}
                scroll={{ y: 240 }}
                columns={[
                  {
                    title: "云端数据源",
                    width: 260,
                    render: (_: any, d) => (
                      <div>
                        <Space size={4}>
                          <Text strong>{d.name}</Text>
                          {d.roles.map((role) => (
                            <Tag key={role} color={role === "source" ? "blue" : "green"} style={{ margin: 0 }}>
                              {role === "source" ? "源" : "目标"}
                            </Tag>
                          ))}
                        </Space>
                        <div style={{ fontSize: 11, color: "var(--rcdc-text-muted)" }}>
                          {d.raw_type || d.engine_type || "-"}
                          {d.host ? ` · ${d.host}${d.port ? `:${d.port}` : ""}` : ""}
                        </div>
                      </div>
                    ),
                  },
                  {
                    title: "自动匹配",
                    width: 170,
                    render: (_: any, d) => {
                      const info = d.match_reason ? MATCH_REASON_LABELS[d.match_reason] : null;
                      return info ? (
                        <Tag color={info.color}>{info.text}</Tag>
                      ) : (
                        <Tag>需手动指定</Tag>
                      );
                    },
                  },
                  {
                    title: "映射到 RustCDC 本地数据源",
                    render: (_: any, d) => {
                      const needsSource = d.roles.includes("source");
                      const needsTarget = d.roles.includes("target");
                      const compatibleLocalDs = localDataSources.filter((ld) => {
                        if (needsSource && ld.allowed_role === "target_only") return false;
                        if (needsTarget && ld.allowed_role === "source_only") return false;
                        return true;
                      });
                      return (
                        <Select
                          style={{ width: "100%" }}
                          showSearch
                          allowClear
                          placeholder="选择本地数据源…"
                          optionFilterProp="label"
                          value={dsMapping[d.external_id]}
                          onChange={(val) =>
                            setDsMapping((prev) => {
                              const next = { ...prev };
                              if (val) next[d.external_id] = val;
                              else delete next[d.external_id];
                              return next;
                            })
                          }
                          options={compatibleLocalDs.map((ld) => ({
                            value: ld.id,
                            label: `${ld.name} [${ld.engine_type}] (${ld.host}:${ld.port} · ${
                              ROLE_LABELS[ld.allowed_role] || ld.allowed_role
                            })`,
                          }))}
                        />
                      );
                    },
                  },
                ]}
              />
            </Card>

            <Card size="small" title="目标资源组与草稿命名">
              <Row gutter={12}>
                <Col span={8}>
                  <div style={{ fontSize: 12, marginBottom: 4 }}>归属执行资源组</div>
                  <Select
                    style={{ width: "100%" }}
                    allowClear
                    placeholder="默认资源组"
                    value={resourceGroupId}
                    onChange={setResourceGroupId}
                    options={resourceGroups.map((rg) => ({
                      value: rg.id,
                      label: rg.name,
                    }))}
                  />
                </Col>
                <Col span={8}>
                  <div style={{ fontSize: 12, marginBottom: 4 }}>任务名称前缀（可选）</div>
                  <Input
                    value={namePrefix}
                    onChange={(e) => setNamePrefix(e.target.value)}
                    placeholder="例如：[迁移] "
                  />
                </Col>
                <Col span={8}>
                  <div style={{ fontSize: 12, marginBottom: 4 }}>任务名称后缀（可选）</div>
                  <Input
                    value={nameSuffix}
                    onChange={(e) => setNameSuffix(e.target.value)}
                    placeholder="例如：_v2"
                  />
                </Col>
              </Row>
            </Card>

            {hasRealtimeSelected && (
              <Card size="small" title="实时任务切流起始位点策略">
                <Radio.Group
                  value={cutoverMode}
                  onChange={(e) => setCutoverMode(e.target.value)}
                  style={{ width: "100%" }}
                >
                  <Space direction="vertical" size={8} style={{ width: "100%" }}>
                    <Radio value="from_sync_position">
                      <Space wrap>
                        <Text strong>从云端运行位点回拨切流（推荐）</Text>
                        <Text type="secondary" style={{ fontSize: 12 }}>
                          自动读取云端同步位点并向前多回拨
                        </Text>
                        <InputNumber
                          size="small"
                          min={0}
                          max={1440}
                          value={backtrackMinutes}
                          onChange={(v) => setBacktrackMinutes(Number(v ?? 5))}
                          disabled={cutoverMode !== "from_sync_position"}
                          style={{ width: 76 }}
                        />
                        <Text type="secondary" style={{ fontSize: 12 }}>
                          分钟（幂等防漏；若原任务无运行位点将自动提示）
                        </Text>
                      </Space>
                    </Radio>
                    <Radio value="custom_timestamp">
                      <Space wrap>
                        <Text strong>统一指定增量起始时间</Text>
                        <DateTimeSecondPicker
                          size="small"
                          disabled={cutoverMode !== "custom_timestamp"}
                          value={customTimestampMs}
                          onChange={setCustomTimestampMs}
                          placeholder="选择切流起始时间"
                        />
                      </Space>
                    </Radio>
                    <Radio value="latest">
                      <Text strong>仅增量（从最新 Binlog / 位点开始）</Text>
                    </Radio>
                    <Radio value="initial_snapshot">
                      <Text strong>全量快照 + 增量（适用于新建空目标表）</Text>
                    </Radio>
                  </Space>
                </Radio.Group>
              </Card>
            )}
          </Space>
        )}

        {/* ==================== STEP 3: PREVIEW & IMPORT ==================== */}
        {step === 3 && (
          <Space direction="vertical" size={12} style={{ width: "100%" }}>
            {importIssues.length > 0 && (
              <Alert
                type="error"
                showIcon
                closable
                onClose={() => setImportIssues([])}
                message={`导入未成功：以下 ${importIssues.length} 项被跳过或报错`}
                description={
                  <ul style={{ margin: "4px 0 0 18px", padding: 0, fontSize: 12 }}>
                    {importIssues.map((issue, idx) => (
                      <li key={idx}>{issue}</li>
                    ))}
                  </ul>
                }
              />
            )}
            <Row gutter={12}>
              <Col span={8}>
                <Card size="small">
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    可安全导入草稿
                  </Text>
                  <div style={{ fontSize: 22, fontWeight: 600, color: "#52c41a" }}>
                    {readyPreviewItems.length}
                  </div>
                </Card>
              </Col>
              <Col span={8}>
                <Card size="small">
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    含人工复核提醒
                  </Text>
                  <div style={{ fontSize: 22, fontWeight: 600, color: "#faad14" }}>
                    {warningPreviewCount}
                  </div>
                </Card>
              </Col>
              <Col span={8}>
                <Card size="small">
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    存在阻塞错误（将跳过）
                  </Text>
                  <div style={{ fontSize: 22, fontWeight: 600, color: "#ff4d4f" }}>
                    {errorPreviewCount}
                  </div>
                </Card>
              </Col>
            </Row>

            <Table
              size="small"
              rowKey="external_id"
              dataSource={previewItems}
              pagination={false}
              scroll={{ y: 360 }}
              expandable={{
                expandedRowRender: (r: ConvertedPreviewItem) => (
                  <Space direction="vertical" size={8} style={{ width: "100%" }}>
                    {r.errors.length > 0 && (
                      <Alert
                        type="error"
                        showIcon
                        message="阻塞错误（无法导入）"
                        description={
                          <ul style={{ margin: 0, paddingLeft: 18 }}>
                            {r.errors.map((e, i) => (
                              <li key={i}>{e}</li>
                            ))}
                          </ul>
                        }
                      />
                    )}
                    {r.warnings.length > 0 && (
                      <Alert
                        type="warning"
                        showIcon
                        message="迁移复核提示"
                        description={
                          <ul style={{ margin: 0, paddingLeft: 18 }}>
                            {r.warnings.map((w, i) => (
                              <li key={i}>{w}</li>
                            ))}
                          </ul>
                        }
                      />
                    )}
                    <Collapse
                      size="small"
                      items={[
                        {
                          key: "json",
                          label: "查看转换后的 RustCDC 任务配置 JSON",
                          children: (
                            <pre
                              style={{
                                maxHeight: 240,
                                overflow: "auto",
                                fontSize: 11,
                                margin: 0,
                                padding: 8,
                                borderRadius: 4,
                                background: "var(--rcdc-surface-subtle, #f6f8fa)",
                              }}
                            >
                              {JSON.stringify(
                                { config: r.config, schedule: r.schedule },
                                null,
                                2,
                              )}
                            </pre>
                          ),
                        },
                      ]}
                    />
                  </Space>
                ),
              }}
              columns={[
                {
                  title: "状态",
                  width: 90,
                  render: (_: any, r: ConvertedPreviewItem) =>
                    !r.can_import ? (
                      <Tag icon={<CloseCircleOutlined />} color="error">
                        阻塞
                      </Tag>
                    ) : r.warnings.length > 0 ? (
                      <Tag icon={<ExclamationCircleOutlined />} color="warning">
                        含提醒
                      </Tag>
                    ) : (
                      <Tag icon={<CheckCircleOutlined />} color="success">
                        就绪
                      </Tag>
                    ),
                },
                {
                  title: "导入任务名称（可直接修改）",
                  width: 260,
                  render: (_: any, r: ConvertedPreviewItem) => (
                    <Input
                      size="small"
                      value={editedNames[r.external_id] ?? r.name}
                      onChange={(e) =>
                        setEditedNames((prev) => ({
                          ...prev,
                          [r.external_id]: e.target.value,
                        }))
                      }
                    />
                  ),
                },
                {
                  title: "类型 / 链路",
                  width: 190,
                  render: (_: any, r: ConvertedPreviewItem) => (
                    <Space size={4} wrap>
                      <Tag color={r.sync_mode === "realtime" ? "blue" : "purple"} style={{ margin: 0 }}>
                        {r.sync_mode === "realtime" ? "实时" : "离线"}
                      </Tag>
                      <Text style={{ fontSize: 12 }}>
                        {r.source_engine} → {r.target_engine}
                      </Text>
                    </Space>
                  ),
                },
                {
                  title: "切流 / 调度摘要",
                  render: (_: any, r: ConvertedPreviewItem) => (
                    <div style={{ fontSize: 12 }}>
                      <div>{r.cutover_summary?.label || "-"}</div>
                      <Text type="secondary" style={{ fontSize: 11 }}>
                        对象/规则: {r.table_count_hint}
                        {r.field_mapping_count > 0 ? ` · 字段映射: ${r.field_mapping_count}` : ""}
                      </Text>
                    </div>
                  ),
                },
              ]}
            />
          </Space>
        )}
      </Modal>

      {/* ==================== PROFILE CREATE / EDIT SUB-MODAL ==================== */}
      <Modal
        open={profileModalOpen}
        onCancel={() => setProfileModalOpen(false)}
        onOk={handleSaveProfile}
        confirmLoading={profileSaving}
        title={
          editingProfile
            ? `编辑连接配置：${editingProfile.name}`
            : `新增 ${providerMeta.label} 加密连接配置`
        }
        okText="加密保存"
        cancelText="取消"
        width={560}
        destroyOnHidden
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 14 }}
          message="所有密钥仅用于只读查询，通过 AES-256-GCM 加密落库，页面永不回显明文。"
        />
        <Form form={profileForm} layout="vertical" size="small">
          <Form.Item
            name="name"
            label="配置名称"
            rules={[{ required: true, message: "请输入便于识别的配置名称" }]}
          >
            <Input placeholder="例如：生产腾讯云 WeData" />
          </Form.Item>
          <Form.Item name="provider" label="云平台" hidden>
            <Input />
          </Form.Item>
          <Row gutter={12}>
            <Col span={10}>
              <Form.Item
                name="region"
                label="默认地域 (Region)"
                rules={[{ required: true, message: "请选择地域" }]}
              >
                <Select
                  showSearch
                  options={providerMeta.regionOptions.map((r) => ({ value: r, label: r }))}
                />
              </Form.Item>
            </Col>
            <Col span={14}>
              <Form.Item
                name="project_ref"
                label={providerMeta.projectRefLabel}
                rules={
                  providerMeta.projectRefRequired
                    ? [{ required: true, message: `请填写 ${providerMeta.projectRefLabel}` }]
                    : undefined
                }
              >
                <Input placeholder={providerMeta.projectRefPlaceholder} />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item
            name="access_key_id"
            label={providerMeta.akLabel}
            rules={[{ required: true, message: `请输入 ${providerMeta.akLabel}` }]}
            extra={editingProfile ? "保持脱敏显示不修改时将沿用已加密保存的原值" : undefined}
          >
            <Input placeholder={`输入只读子账号 ${providerMeta.akLabel}`} />
          </Form.Item>
          <Form.Item
            name="access_key_secret"
            label={providerMeta.skLabel}
            rules={[{ required: true, message: `请输入 ${providerMeta.skLabel}` }]}
            extra={editingProfile ? "保持 ******** 不修改时将沿用已加密保存的原密钥" : undefined}
          >
            <Input.Password placeholder={`输入 ${providerMeta.skLabel}`} />
          </Form.Item>
          <Form.Item name="endpoint" label="自定义 API 端点（可选，专有云或 VPC 内网域名）">
            <Input placeholder={providerMeta.endpointPlaceholder} />
          </Form.Item>
          <Form.Item name="security_token" label="STS 临时令牌 SecurityToken（可选）">
            <Input.Password placeholder="使用长期子账号 AK/SK 时留空" />
          </Form.Item>
        </Form>
      </Modal>
    </>
  );
};
