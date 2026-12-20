import React, { useEffect, useMemo, useState } from "react";
import { App as AntdApp, Button, Modal } from "antd";
import { ReloadOutlined } from "@ant-design/icons";
import {
  SourceTablePicker,
  type EngineCapabilityLite,
  type TableRefItem,
} from "./SourceTablePicker";

export type { EngineCapabilityLite, TableRefItem };

export interface DynamicAddTablesDialogProps {
  open: boolean;
  onClose: () => void;
  projectId: number | null;
  task: any;
  tableStatuses: any[];
  srcEngineMeta: EngineCapabilityLite | null;
  acting: boolean;
  onSubmit: (tables: TableRefItem[]) => Promise<boolean>;
}

export const DynamicAddTablesDialog: React.FC<DynamicAddTablesDialogProps> = ({
  open,
  onClose,
  projectId,
  task,
  tableStatuses,
  srcEngineMeta,
  acting,
  onSubmit,
}) => {
  const { message } = AntdApp.useApp();
  const srcDsId: number = task?.source_ds_id ?? task?.source_data_source_id ?? 0;
  const srcEngine: string = task?.source_engine || "mysql";
  const supportsCatalogDiscovery =
    srcEngineMeta?.supports_catalog_discovery ??
    ["mysql", "doris", "postgres", "rustsql", "elasticsearch", "clickhouse", "oracle", "sqlserver", "mongodb"].includes(
      srcEngine,
    );

  const [selectedTables, setSelectedTables] = useState<TableRefItem[]>([]);
  const [loadingDbs, setLoadingDbs] = useState(false);
  const [reloadSignal, setReloadSignal] = useState(0);

  const existingTables = useMemo<TableRefItem[]>(() => {
    const map = new Map<string, TableRefItem>();
    for (const ts of tableStatuses || []) {
      const db = String(ts?.source_db || "").trim();
      const tbl = String(ts?.source_table || "").trim();
      if (!db || !tbl) continue;
      const key = `${db.toLowerCase()}\u0000${tbl.toLowerCase()}`;
      if (!map.has(key)) {
        map.set(key, { database: db, table: tbl });
      }
    }
    const cfgSelected = task?.config?.source?.selected_tables;
    if (Array.isArray(cfgSelected)) {
      for (const item of cfgSelected) {
        const db = String(item?.database || "").trim();
        const tbl = String(item?.table || "").trim();
        if (!db || !tbl) continue;
        const key = `${db.toLowerCase()}\u0000${tbl.toLowerCase()}`;
        if (!map.has(key)) {
          map.set(key, { database: db, table: tbl });
        }
      }
    }
    return Array.from(map.values());
  }, [tableStatuses, task?.config]);

  useEffect(() => {
    if (!open) return;
    setSelectedTables([]);
    setReloadSignal((v) => v + 1);
  }, [open, srcDsId]);

  const handleConfirm = async () => {
    if (selectedTables.length === 0) {
      message.error("请至少选择一张需要动态加入的源表");
      return;
    }
    const ok = await onSubmit(selectedTables);
    if (ok) {
      onClose();
    }
  };

  return (
    <Modal
      open={open}
      width={860}
      closable={!acting}
      maskClosable={!acting}
      onCancel={() => {
        if (!acting) onClose();
      }}
      title={
        <div className="ddp-picker-modal-head">
          <div className="ddp-picker-modal-head-text">
            <div className="ddp-picker-modal-title">零停机动态加表</div>
            <div className="ddp-picker-modal-desc">
              支持跨库多选；新增表将在后台自动完成全量快照并独立追平增量，不阻塞存量表实时同步（当前已在同步中的{" "}
              {existingTables.length} 张表已自动置灰防重复添加）。
            </div>
          </div>
          {supportsCatalogDiscovery && (
            <Button
              size="small"
              icon={<ReloadOutlined spin={loadingDbs} />}
              disabled={loadingDbs || acting}
              onClick={() => setReloadSignal((v) => v + 1)}
              style={{ flexShrink: 0 }}
            >
              刷新库表
            </Button>
          )}
        </div>
      }
      footer={
        <div className="ddp-picker-modal-footer">
          <span className="ddp-ops-item-meta">
            {selectedTables.length > 0
              ? `已选择 ${selectedTables.length} 张新表待加入`
              : "请在左侧勾选要新增的库表，或在底部手工输入添加"}
          </span>
          <div style={{ display: "flex", gap: 8 }}>
            <Button size="small" disabled={acting} onClick={onClose}>
              取消
            </Button>
            <Button
              type="primary"
              size="small"
              loading={acting}
              disabled={acting || selectedTables.length === 0}
              onClick={() => void handleConfirm()}
            >
              {acting
                ? "提交中..."
                : selectedTables.length > 0
                ? `确认动态加入 (${selectedTables.length})`
                : "确认动态加入"}
            </Button>
          </div>
        </div>
      }
    >
      {open && (
        <SourceTablePicker
          projectId={projectId}
          sourceDsId={srcDsId}
          sourceEngine={srcEngine}
          engineMeta={srcEngineMeta}
          selectedTables={selectedTables}
          setSelectedTables={setSelectedTables}
          disabledTables={existingTables}
          disabledBadgeLabel="已在同步"
          rightPaneTitle="待动态加入对象"
          showRefreshButton={false}
          reloadSignal={reloadSignal}
          onLoadingChange={setLoadingDbs}
        />
      )}
    </Modal>
  );
};
