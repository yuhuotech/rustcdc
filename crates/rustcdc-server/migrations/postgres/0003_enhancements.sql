-- RustCDC Metadata Schema v0003 (PostgreSQL) - DataSource Role Guardrail & Dirty Record Replay Tracking

ALTER TABLE data_sources ADD COLUMN IF NOT EXISTS allowed_role VARCHAR(16) NOT NULL DEFAULT 'both';
ALTER TABLE sync_dirty_records ADD COLUMN IF NOT EXISTS replay_status VARCHAR(32) NOT NULL DEFAULT 'pending';
ALTER TABLE sync_dirty_records ADD COLUMN IF NOT EXISTS replayed_at VARCHAR(32);
