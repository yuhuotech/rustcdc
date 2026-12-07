-- RustCDC Metadata Schema (SQLite 3 - WAL Mode)

CREATE TABLE IF NOT EXISTS schema_migrations (
    version VARCHAR(64) PRIMARY KEY,
    applied_at VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS leader_leases (
    lease_key VARCHAR(64) PRIMARY KEY,
    owner_id VARCHAR(128) NOT NULL,
    expires_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
);

-- 1. IAM & Workspace
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username VARCHAR(64) NOT NULL UNIQUE,
    email VARCHAR(160),
    display_name VARCHAR(128) NOT NULL,
    password_hash TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    is_super_admin INTEGER NOT NULL DEFAULT 0,
    failed_login_count INTEGER NOT NULL DEFAULT 0,
    locked_until VARCHAR(32),
    last_login_at VARCHAR(32),
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS roles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(128) NOT NULL,
    description TEXT,
    scope VARCHAR(32) NOT NULL DEFAULT 'project',
    permissions_json TEXT NOT NULL DEFAULT '[]',
    is_builtin INTEGER NOT NULL DEFAULT 0,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS user_system_roles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    role_id INTEGER NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    UNIQUE(user_id, role_id),
    FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY(role_id) REFERENCES roles(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS projects (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(128) NOT NULL,
    description TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS project_members (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    role_id INTEGER NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE(project_id, user_id),
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE,
    FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY(role_id) REFERENCES roles(id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS refresh_tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    user_agent VARCHAR(255),
    client_ip VARCHAR(64),
    expires_at VARCHAR(32) NOT NULL,
    revoked_at VARCHAR(32),
    created_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS api_tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    project_id INTEGER,
    name VARCHAR(128) NOT NULL,
    token_prefix VARCHAR(32) NOT NULL,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    scopes_json TEXT NOT NULL DEFAULT '[]',
    expires_at VARCHAR(32),
    last_used_at VARCHAR(32),
    revoked_at VARCHAR(32),
    created_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
);

-- 2. Data Sources & Cluster Resources
CREATE TABLE IF NOT EXISTS data_sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL,
    name VARCHAR(128) NOT NULL,
    engine_type VARCHAR(32) NOT NULL,
    env_tag VARCHAR(32) NOT NULL DEFAULT 'prod',
    protocol VARCHAR(32),
    host VARCHAR(255) NOT NULL,
    port INTEGER NOT NULL,
    http_port INTEGER,
    database_name VARCHAR(160) NOT NULL DEFAULT '',
    username VARCHAR(160) NOT NULL DEFAULT '',
    password_encrypted TEXT NOT NULL DEFAULT '',
    verify_ssl INTEGER NOT NULL DEFAULT 0,
    extra_config_encrypted TEXT NOT NULL DEFAULT '{}',
    description TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    connection_status VARCHAR(32) NOT NULL DEFAULT 'untested',
    last_test_message TEXT,
    last_tested_at VARCHAR(32),
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE(project_id, name),
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ix_data_sources_project_engine ON data_sources(project_id, engine_type);

CREATE TABLE IF NOT EXISTS resource_groups (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER,
    name VARCHAR(128) NOT NULL UNIQUE,
    description TEXT,
    group_type VARCHAR(32) NOT NULL DEFAULT 'mixed',
    max_concurrency INTEGER NOT NULL DEFAULT 32,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS agent_nodes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    resource_group_id INTEGER NOT NULL,
    name VARCHAR(128) NOT NULL,
    node_key VARCHAR(64) NOT NULL UNIQUE,
    node_secret_encrypted TEXT NOT NULL,
    host_ip VARCHAR(128),
    hostname VARCHAR(255),
    version VARCHAR(64),
    status VARCHAR(32) NOT NULL DEFAULT 'offline',
    max_slots INTEGER NOT NULL DEFAULT 24,
    used_slots INTEGER NOT NULL DEFAULT 0,
    cpu_usage REAL NOT NULL DEFAULT 0.0,
    mem_usage_mb INTEGER NOT NULL DEFAULT 0,
    mem_total_mb INTEGER NOT NULL DEFAULT 0,
    last_heartbeat_at VARCHAR(32),
    maintenance_until VARCHAR(32),
    boot_id VARCHAR(64),
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(resource_group_id) REFERENCES resource_groups(id) ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS ix_agent_nodes_rg_status ON agent_nodes(resource_group_id, status);

-- 3. Sync Tasks & Execution
CREATE TABLE IF NOT EXISTS sync_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_uid VARCHAR(64) NOT NULL UNIQUE,
    project_id INTEGER NOT NULL,
    name VARCHAR(160) NOT NULL,
    description TEXT,
    sync_mode VARCHAR(32) NOT NULL,
    task_type VARCHAR(32) NOT NULL,
    config_mode VARCHAR(32) NOT NULL DEFAULT 'form',
    source_engine VARCHAR(32) NOT NULL,
    target_engine VARCHAR(32) NOT NULL,
    source_ds_id INTEGER NOT NULL,
    target_ds_id INTEGER NOT NULL,
    resource_group_id INTEGER,
    status VARCHAR(32) NOT NULL DEFAULT 'draft',
    is_submitted INTEGER NOT NULL DEFAULT 0,
    current_version INTEGER NOT NULL DEFAULT 1,
    published_version INTEGER,
    published_source_ds_id INTEGER,
    published_target_ds_id INTEGER,
    published_config_json TEXT,
    published_schedule_json TEXT,
    lock_user_id INTEGER,
    lock_username VARCHAR(128),
    lock_expires_at VARCHAR(32),
    owner_ids_json TEXT NOT NULL DEFAULT '[]',
    config_json TEXT NOT NULL DEFAULT '{}',
    schedule_json TEXT,
    alert_rule_ids_json TEXT NOT NULL DEFAULT '[]',
    fencing_token INTEGER NOT NULL DEFAULT 0,
    assigned_node_id INTEGER,
    lease_expires_at VARCHAR(32),
    next_run_at VARCHAR(32),
    last_run_at VARCHAR(32),
    last_error TEXT,
    creator_id INTEGER,
    creator_name VARCHAR(128),
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE,
    FOREIGN KEY(source_ds_id) REFERENCES data_sources(id) ON DELETE RESTRICT,
    FOREIGN KEY(target_ds_id) REFERENCES data_sources(id) ON DELETE RESTRICT,
    FOREIGN KEY(resource_group_id) REFERENCES resource_groups(id) ON DELETE SET NULL,
    FOREIGN KEY(assigned_node_id) REFERENCES agent_nodes(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_sync_tasks_project_mode_status ON sync_tasks(project_id, sync_mode, status);
CREATE INDEX IF NOT EXISTS ix_sync_tasks_next_run ON sync_tasks(sync_mode, is_submitted, next_run_at);
CREATE INDEX IF NOT EXISTS ix_sync_tasks_node_status ON sync_tasks(assigned_node_id, status);
CREATE INDEX IF NOT EXISTS ix_sync_tasks_lease ON sync_tasks(sync_mode, status, lease_expires_at);

CREATE TABLE IF NOT EXISTS sync_task_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    source_ds_id INTEGER,
    target_ds_id INTEGER,
    config_json TEXT NOT NULL DEFAULT '{}',
    schedule_json TEXT,
    commit_message VARCHAR(500),
    is_submitted INTEGER NOT NULL DEFAULT 0,
    created_by INTEGER,
    created_by_name VARCHAR(128),
    created_at VARCHAR(32) NOT NULL,
    UNIQUE(task_id, version),
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sync_checkpoints (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL UNIQUE,
    fencing_token INTEGER NOT NULL DEFAULT 0,
    phase VARCHAR(32) NOT NULL DEFAULT 'snapshot',
    binlog_file VARCHAR(255),
    binlog_pos INTEGER,
    gtid_set TEXT,
    checkpoint_json TEXT NOT NULL DEFAULT '{}',
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS agent_commands (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id INTEGER NOT NULL,
    task_id INTEGER,
    run_id INTEGER,
    command_type VARCHAR(32) NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    dispatched_at VARCHAR(32),
    delivery_attempts INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    message TEXT,
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(node_id) REFERENCES agent_nodes(id) ON DELETE CASCADE,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_agent_commands_node_status ON agent_commands(node_id, status, id);
CREATE INDEX IF NOT EXISTS ix_agent_commands_status_created ON agent_commands(status, created_at);

CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    node_id INTEGER,
    run_type VARCHAR(32) NOT NULL DEFAULT 'manual',
    biz_date VARCHAR(32),
    scheduled_for VARCHAR(32),
    task_version INTEGER,
    config_snapshot_json TEXT,
    fencing_token INTEGER NOT NULL DEFAULT 0,
    worker_pid INTEGER,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at VARCHAR(32),
    rows_read INTEGER NOT NULL DEFAULT 0,
    rows_written INTEGER NOT NULL DEFAULT 0,
    bytes_written INTEGER NOT NULL DEFAULT 0,
    dirty_rows INTEGER NOT NULL DEFAULT 0,
    business_lag_ms INTEGER NOT NULL DEFAULT 0,
    transport_lag_ms INTEGER NOT NULL DEFAULT 0,
    backpressure_pct REAL NOT NULL DEFAULT 0.0,
    rss_mb REAL NOT NULL DEFAULT 0.0,
    restart_count INTEGER NOT NULL DEFAULT 0,
    telemetry_json TEXT,
    error_summary TEXT,
    started_at VARCHAR(32),
    finished_at VARCHAR(32),
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    FOREIGN KEY(node_id) REFERENCES agent_nodes(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_sync_runs_task_id ON sync_runs(task_id, id);
CREATE INDEX IF NOT EXISTS ix_sync_runs_status ON sync_runs(status, created_at);
CREATE INDEX IF NOT EXISTS ix_sync_runs_retry ON sync_runs(status, next_retry_at);
CREATE INDEX IF NOT EXISTS ix_sync_runs_node_status ON sync_runs(node_id, status);

CREATE TABLE IF NOT EXISTS sync_table_statuses (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    target_db VARCHAR(128) NOT NULL,
    target_table VARCHAR(255) NOT NULL,
    stage VARCHAR(32) NOT NULL DEFAULT 'pending_snapshot',
    snapshot_total_rows INTEGER NOT NULL DEFAULT 0,
    snapshot_done_rows INTEGER NOT NULL DEFAULT 0,
    snapshot_total_bytes INTEGER NOT NULL DEFAULT 0,
    snapshot_done_bytes INTEGER NOT NULL DEFAULT 0,
    snapshot_eta_secs INTEGER,
    inc_rows INTEGER NOT NULL DEFAULT 0,
    last_event_at VARCHAR(32),
    last_error TEXT,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE(task_id, source_db, source_table),
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sync_batch_create_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL,
    name VARCHAR(160) NOT NULL,
    source_ds_id INTEGER,
    target_ds_id INTEGER,
    total_count INTEGER NOT NULL DEFAULT 0,
    success_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'completed',
    details_json TEXT NOT NULL DEFAULT '[]',
    created_by INTEGER,
    created_by_name VARCHAR(128),
    created_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
);

-- 4. Quality, Logs, Metrics & Audit
CREATE TABLE IF NOT EXISTS sync_ddl_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    ddl_type VARCHAR(64) NOT NULL,
    source_ddl TEXT NOT NULL,
    target_ddl TEXT,
    policy_applied VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_message TEXT,
    created_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ix_sync_ddl_logs_task_created ON sync_ddl_logs(task_id, created_at);

CREATE TABLE IF NOT EXISTS sync_dirty_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    run_id INTEGER,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    reason TEXT NOT NULL,
    raw_sample_json TEXT,
    external_error_url VARCHAR(1024),
    created_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_sync_dirty_records_task_run ON sync_dirty_records(task_id, run_id, created_at);

CREATE TABLE IF NOT EXISTS sync_reconcile_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    run_id INTEGER,
    trigger_type VARCHAR(32) NOT NULL DEFAULT 'manual',
    mode VARCHAR(32) NOT NULL DEFAULT 'row_count',
    status VARCHAR(32) NOT NULL DEFAULT 'running',
    total_tables INTEGER NOT NULL DEFAULT 0,
    matched_tables INTEGER NOT NULL DEFAULT 0,
    diff_tables INTEGER NOT NULL DEFAULT 0,
    details_json TEXT NOT NULL DEFAULT '[]',
    started_at VARCHAR(32) NOT NULL,
    finished_at VARCHAR(32),
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_sync_reconcile_task_started ON sync_reconcile_jobs(task_id, started_at);

CREATE TABLE IF NOT EXISTS sync_run_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    run_id INTEGER NOT NULL,
    level VARCHAR(16) NOT NULL DEFAULT 'INFO',
    message TEXT NOT NULL,
    fields_json TEXT,
    logged_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ix_sync_run_logs_run_id ON sync_run_logs(run_id, id);
CREATE INDEX IF NOT EXISTS ix_sync_run_logs_logged_at ON sync_run_logs(logged_at, id);

CREATE TABLE IF NOT EXISTS metric_samples (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scope_type VARCHAR(16) NOT NULL,
    scope_id INTEGER NOT NULL,
    ts VARCHAR(32) NOT NULL,
    rps REAL NOT NULL DEFAULT 0.0,
    bps REAL NOT NULL DEFAULT 0.0,
    business_lag_ms INTEGER NOT NULL DEFAULT 0,
    transport_lag_ms INTEGER NOT NULL DEFAULT 0,
    backpressure_pct REAL NOT NULL DEFAULT 0.0,
    cpu_pct REAL NOT NULL DEFAULT 0.0,
    rss_mb REAL NOT NULL DEFAULT 0.0
);
CREATE INDEX IF NOT EXISTS ix_metric_samples_scope_ts ON metric_samples(scope_type, scope_id, ts);

CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER,
    actor_id INTEGER,
    actor_name VARCHAR(128),
    actor_ip VARCHAR(64),
    action VARCHAR(64) NOT NULL,
    resource_type VARCHAR(32) NOT NULL,
    resource_id INTEGER,
    detail_json TEXT,
    created_at VARCHAR(32) NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_audit_logs_created ON audit_logs(created_at);
CREATE INDEX IF NOT EXISTS ix_audit_logs_project_created ON audit_logs(project_id, created_at);

-- 5. Standalone Alerting Center
CREATE TABLE IF NOT EXISTS alert_channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER,
    name VARCHAR(128) NOT NULL,
    channel_type VARCHAR(32) NOT NULL,
    config_encrypted TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 1,
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS alert_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER,
    name VARCHAR(160) NOT NULL,
    scope VARCHAR(32) NOT NULL DEFAULT 'realtime',
    enabled INTEGER NOT NULL DEFAULT 1,
    metrics_config_json TEXT NOT NULL DEFAULT '[]',
    channel_ids_json TEXT NOT NULL DEFAULT '[]',
    cooldown_secs INTEGER NOT NULL DEFAULT 300,
    notify_on_recovery INTEGER NOT NULL DEFAULT 1,
    is_default INTEGER NOT NULL DEFAULT 0,
    created_by INTEGER,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS alert_incidents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id INTEGER,
    group_key VARCHAR(160) NOT NULL,
    project_id INTEGER,
    task_id INTEGER,
    node_id INTEGER,
    event_type VARCHAR(64) NOT NULL,
    severity VARCHAR(32) NOT NULL DEFAULT 'warning',
    status VARCHAR(32) NOT NULL DEFAULT 'firing',
    title VARCHAR(255) NOT NULL,
    message TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    fired_at VARCHAR(32) NOT NULL,
    resolved_at VARCHAR(32),
    last_notified_at VARCHAR(32),
    silenced_until VARCHAR(32),
    FOREIGN KEY(rule_id) REFERENCES alert_rules(id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS ix_alert_incidents_group_status ON alert_incidents(group_key, status);
CREATE INDEX IF NOT EXISTS ix_alert_incidents_fired ON alert_incidents(fired_at);
