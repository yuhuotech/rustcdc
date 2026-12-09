-- RustCDC Metadata Schema v0003 (SQLite 3) - DataSource Role Guardrail & Dirty Record Replay Tracking

ALTER TABLE data_sources ADD COLUMN allowed_role VARCHAR(16) NOT NULL DEFAULT 'both';
ALTER TABLE sync_dirty_records ADD COLUMN replay_status VARCHAR(32) NOT NULL DEFAULT 'pending';
ALTER TABLE sync_dirty_records ADD COLUMN replayed_at VARCHAR(32);
