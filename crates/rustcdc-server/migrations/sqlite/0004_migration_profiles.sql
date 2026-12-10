-- RustCDC Metadata Schema v0004 (SQLite) - Multi-Cloud Migration Assistant Profiles

CREATE TABLE IF NOT EXISTS migration_profiles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name VARCHAR(128) NOT NULL,
    provider VARCHAR(32) NOT NULL,
    region VARCHAR(64) NOT NULL DEFAULT '',
    endpoint VARCHAR(256),
    project_ref VARCHAR(128) NOT NULL DEFAULT '',
    access_key_id_hint VARCHAR(64) NOT NULL DEFAULT '',
    credentials_enc TEXT NOT NULL,
    extra_json TEXT NOT NULL DEFAULT '{}',
    last_test_status VARCHAR(32) NOT NULL DEFAULT 'untested',
    last_test_message TEXT,
    last_tested_at VARCHAR(32),
    creator_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
    creator_name VARCHAR(128),
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE(project_id, name)
);
CREATE INDEX IF NOT EXISTS idx_migration_profiles_proj_provider
    ON migration_profiles(project_id, provider);
