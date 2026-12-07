-- RustCDC Metadata Schema (MySQL 8.0+ / InnoDB / utf8mb4)

CREATE TABLE IF NOT EXISTS schema_migrations (
    version VARCHAR(64) PRIMARY KEY,
    applied_at VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS leader_leases (
    lease_key VARCHAR(64) PRIMARY KEY,
    owner_id VARCHAR(128) NOT NULL,
    expires_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 1. IAM & Workspace
CREATE TABLE IF NOT EXISTS users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    username VARCHAR(64) NOT NULL UNIQUE,
    email VARCHAR(160) NULL,
    display_name VARCHAR(128) NOT NULL,
    password_hash TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    is_super_admin INT NOT NULL DEFAULT 0,
    failed_login_count INT NOT NULL DEFAULT 0,
    locked_until VARCHAR(32) NULL,
    last_login_at VARCHAR(32) NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS roles (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(128) NOT NULL,
    description TEXT NULL,
    scope VARCHAR(32) NOT NULL DEFAULT 'project',
    permissions_json LONGTEXT NOT NULL,
    is_builtin INT NOT NULL DEFAULT 0,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS user_system_roles (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    role_id BIGINT NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_user_system_roles (user_id, role_id),
    CONSTRAINT fk_usr_user FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    CONSTRAINT fk_usr_role FOREIGN KEY(role_id) REFERENCES roles(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS projects (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(128) NOT NULL,
    description TEXT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS project_members (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    role_id BIGINT NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_project_member (project_id, user_id),
    CONSTRAINT fk_pm_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE,
    CONSTRAINT fk_pm_user FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    CONSTRAINT fk_pm_role FOREIGN KEY(role_id) REFERENCES roles(id) ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS refresh_tokens (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    user_agent VARCHAR(255) NULL,
    client_ip VARCHAR(64) NULL,
    expires_at VARCHAR(32) NOT NULL,
    revoked_at VARCHAR(32) NULL,
    created_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_rt_user FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS api_tokens (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    project_id BIGINT NULL,
    name VARCHAR(128) NOT NULL,
    token_prefix VARCHAR(32) NOT NULL,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    scopes_json LONGTEXT NOT NULL,
    expires_at VARCHAR(32) NULL,
    last_used_at VARCHAR(32) NULL,
    revoked_at VARCHAR(32) NULL,
    created_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_at_user FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE,
    CONSTRAINT fk_at_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Data Sources & Cluster Resources
CREATE TABLE IF NOT EXISTS data_sources (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    engine_type VARCHAR(32) NOT NULL,
    env_tag VARCHAR(32) NOT NULL DEFAULT 'prod',
    protocol VARCHAR(32) NULL,
    host VARCHAR(255) NOT NULL,
    port BIGINT NOT NULL,
    http_port BIGINT NULL,
    database_name VARCHAR(160) NOT NULL DEFAULT '',
    username VARCHAR(160) NOT NULL DEFAULT '',
    password_encrypted LONGTEXT NOT NULL,
    verify_ssl INT NOT NULL DEFAULT 0,
    extra_config_encrypted LONGTEXT NOT NULL,
    description TEXT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    connection_status VARCHAR(32) NOT NULL DEFAULT 'untested',
    last_test_message TEXT NULL,
    last_tested_at VARCHAR(32) NULL,
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_ds_project_name (project_id, name),
    INDEX ix_data_sources_project_engine (project_id, engine_type),
    CONSTRAINT fk_ds_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS resource_groups (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NULL,
    name VARCHAR(128) NOT NULL UNIQUE,
    description TEXT NULL,
    group_type VARCHAR(32) NOT NULL DEFAULT 'mixed',
    max_concurrency BIGINT NOT NULL DEFAULT 32,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_rg_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS agent_nodes (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    resource_group_id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    node_key VARCHAR(64) NOT NULL UNIQUE,
    node_secret_encrypted LONGTEXT NOT NULL,
    host_ip VARCHAR(128) NULL,
    hostname VARCHAR(255) NULL,
    version VARCHAR(64) NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'offline',
    max_slots BIGINT NOT NULL DEFAULT 24,
    used_slots BIGINT NOT NULL DEFAULT 0,
    cpu_usage DOUBLE NOT NULL DEFAULT 0.0,
    mem_usage_mb BIGINT NOT NULL DEFAULT 0,
    mem_total_mb BIGINT NOT NULL DEFAULT 0,
    last_heartbeat_at VARCHAR(32) NULL,
    maintenance_until VARCHAR(32) NULL,
    boot_id VARCHAR(64) NULL,
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    INDEX ix_agent_nodes_rg_status (resource_group_id, status),
    CONSTRAINT fk_node_rg FOREIGN KEY(resource_group_id) REFERENCES resource_groups(id) ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Sync Tasks & Execution
CREATE TABLE IF NOT EXISTS sync_tasks (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_uid VARCHAR(64) NOT NULL UNIQUE,
    project_id BIGINT NOT NULL,
    name VARCHAR(160) NOT NULL,
    description TEXT NULL,
    sync_mode VARCHAR(32) NOT NULL,
    task_type VARCHAR(32) NOT NULL,
    config_mode VARCHAR(32) NOT NULL DEFAULT 'form',
    source_engine VARCHAR(32) NOT NULL,
    target_engine VARCHAR(32) NOT NULL,
    source_ds_id BIGINT NOT NULL,
    target_ds_id BIGINT NOT NULL,
    resource_group_id BIGINT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'draft',
    is_submitted INT NOT NULL DEFAULT 0,
    current_version BIGINT NOT NULL DEFAULT 1,
    published_version BIGINT NULL,
    published_source_ds_id BIGINT NULL,
    published_target_ds_id BIGINT NULL,
    published_config_json LONGTEXT NULL,
    published_schedule_json LONGTEXT NULL,
    lock_user_id BIGINT NULL,
    lock_username VARCHAR(128) NULL,
    lock_expires_at VARCHAR(32) NULL,
    owner_ids_json LONGTEXT NOT NULL,
    config_json LONGTEXT NOT NULL,
    schedule_json LONGTEXT NULL,
    alert_rule_ids_json LONGTEXT NOT NULL,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    assigned_node_id BIGINT NULL,
    lease_expires_at VARCHAR(32) NULL,
    next_run_at VARCHAR(32) NULL,
    last_run_at VARCHAR(32) NULL,
    last_error TEXT NULL,
    creator_id BIGINT NULL,
    creator_name VARCHAR(128) NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    INDEX ix_sync_tasks_project_mode_status (project_id, sync_mode, status),
    INDEX ix_sync_tasks_next_run (sync_mode, is_submitted, next_run_at),
    INDEX ix_sync_tasks_node_status (assigned_node_id, status),
    INDEX ix_sync_tasks_lease (sync_mode, status, lease_expires_at),
    CONSTRAINT fk_task_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE,
    CONSTRAINT fk_task_src_ds FOREIGN KEY(source_ds_id) REFERENCES data_sources(id) ON DELETE RESTRICT,
    CONSTRAINT fk_task_tgt_ds FOREIGN KEY(target_ds_id) REFERENCES data_sources(id) ON DELETE RESTRICT,
    CONSTRAINT fk_task_rg FOREIGN KEY(resource_group_id) REFERENCES resource_groups(id) ON DELETE SET NULL,
    CONSTRAINT fk_task_node FOREIGN KEY(assigned_node_id) REFERENCES agent_nodes(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_task_versions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    version BIGINT NOT NULL,
    source_ds_id BIGINT NULL,
    target_ds_id BIGINT NULL,
    config_json LONGTEXT NOT NULL,
    schedule_json LONGTEXT NULL,
    commit_message VARCHAR(500) NULL,
    is_submitted INT NOT NULL DEFAULT 0,
    created_by BIGINT NULL,
    created_by_name VARCHAR(128) NULL,
    created_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_task_version (task_id, version),
    CONSTRAINT fk_tv_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_checkpoints (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL UNIQUE,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    phase VARCHAR(32) NOT NULL DEFAULT 'snapshot',
    binlog_file VARCHAR(255) NULL,
    binlog_pos BIGINT NULL,
    gtid_set LONGTEXT NULL,
    checkpoint_json LONGTEXT NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_cp_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS agent_commands (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    node_id BIGINT NOT NULL,
    task_id BIGINT NULL,
    run_id BIGINT NULL,
    command_type VARCHAR(32) NOT NULL,
    payload_json LONGTEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    dispatched_at VARCHAR(32) NULL,
    delivery_attempts BIGINT NOT NULL DEFAULT 0,
    result_json LONGTEXT NULL,
    message TEXT NULL,
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    INDEX ix_agent_commands_node_status (node_id, status, id),
    INDEX ix_agent_commands_status_created (status, created_at),
    CONSTRAINT fk_cmd_node FOREIGN KEY(node_id) REFERENCES agent_nodes(id) ON DELETE CASCADE,
    CONSTRAINT fk_cmd_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_runs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    node_id BIGINT NULL,
    run_type VARCHAR(32) NOT NULL DEFAULT 'manual',
    biz_date VARCHAR(32) NULL,
    scheduled_for VARCHAR(32) NULL,
    task_version BIGINT NULL,
    config_snapshot_json LONGTEXT NULL,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    worker_pid BIGINT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    retry_count BIGINT NOT NULL DEFAULT 0,
    next_retry_at VARCHAR(32) NULL,
    rows_read BIGINT NOT NULL DEFAULT 0,
    rows_written BIGINT NOT NULL DEFAULT 0,
    bytes_written BIGINT NOT NULL DEFAULT 0,
    dirty_rows BIGINT NOT NULL DEFAULT 0,
    business_lag_ms BIGINT NOT NULL DEFAULT 0,
    transport_lag_ms BIGINT NOT NULL DEFAULT 0,
    backpressure_pct DOUBLE NOT NULL DEFAULT 0.0,
    rss_mb DOUBLE NOT NULL DEFAULT 0.0,
    restart_count BIGINT NOT NULL DEFAULT 0,
    telemetry_json LONGTEXT NULL,
    error_summary TEXT NULL,
    started_at VARCHAR(32) NULL,
    finished_at VARCHAR(32) NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    INDEX ix_sync_runs_task_id (task_id, id),
    INDEX ix_sync_runs_status (status, created_at),
    INDEX ix_sync_runs_retry (status, next_retry_at),
    INDEX ix_sync_runs_node_status (node_id, status),
    CONSTRAINT fk_run_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    CONSTRAINT fk_run_node FOREIGN KEY(node_id) REFERENCES agent_nodes(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_table_statuses (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    target_db VARCHAR(128) NOT NULL,
    target_table VARCHAR(255) NOT NULL,
    stage VARCHAR(32) NOT NULL DEFAULT 'pending_snapshot',
    snapshot_total_rows BIGINT NOT NULL DEFAULT 0,
    snapshot_done_rows BIGINT NOT NULL DEFAULT 0,
    snapshot_total_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_done_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_eta_secs BIGINT NULL,
    inc_rows BIGINT NOT NULL DEFAULT 0,
    last_event_at VARCHAR(32) NULL,
    last_error TEXT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_task_table_status (task_id, source_db, source_table),
    CONSTRAINT fk_ts_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_batch_create_jobs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NOT NULL,
    name VARCHAR(160) NOT NULL,
    source_ds_id BIGINT NULL,
    target_ds_id BIGINT NULL,
    total_count BIGINT NOT NULL DEFAULT 0,
    success_count BIGINT NOT NULL DEFAULT 0,
    failed_count BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'completed',
    details_json LONGTEXT NOT NULL,
    created_by BIGINT NULL,
    created_by_name VARCHAR(128) NULL,
    created_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_bc_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. Quality, Logs, Metrics & Audit
CREATE TABLE IF NOT EXISTS sync_ddl_logs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    ddl_type VARCHAR(64) NOT NULL,
    source_ddl LONGTEXT NOT NULL,
    target_ddl LONGTEXT NULL,
    policy_applied VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_message TEXT NULL,
    created_at VARCHAR(32) NOT NULL,
    INDEX ix_sync_ddl_logs_task_created (task_id, created_at),
    CONSTRAINT fk_ddl_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_dirty_records (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    run_id BIGINT NULL,
    source_db VARCHAR(128) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    reason TEXT NOT NULL,
    raw_sample_json LONGTEXT NULL,
    external_error_url VARCHAR(1024) NULL,
    created_at VARCHAR(32) NOT NULL,
    INDEX ix_sync_dirty_records_task_run (task_id, run_id, created_at),
    CONSTRAINT fk_dirty_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    CONSTRAINT fk_dirty_run FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_reconcile_jobs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    run_id BIGINT NULL,
    trigger_type VARCHAR(32) NOT NULL DEFAULT 'manual',
    mode VARCHAR(32) NOT NULL DEFAULT 'row_count',
    status VARCHAR(32) NOT NULL DEFAULT 'running',
    total_tables BIGINT NOT NULL DEFAULT 0,
    matched_tables BIGINT NOT NULL DEFAULT 0,
    diff_tables BIGINT NOT NULL DEFAULT 0,
    details_json LONGTEXT NOT NULL,
    started_at VARCHAR(32) NOT NULL,
    finished_at VARCHAR(32) NULL,
    INDEX ix_sync_reconcile_task_started (task_id, started_at),
    CONSTRAINT fk_rec_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    CONSTRAINT fk_rec_run FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_run_logs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT NOT NULL,
    run_id BIGINT NOT NULL,
    level VARCHAR(16) NOT NULL DEFAULT 'INFO',
    message LONGTEXT NOT NULL,
    fields_json LONGTEXT NULL,
    logged_at VARCHAR(32) NOT NULL,
    INDEX ix_sync_run_logs_run_id (run_id, id),
    INDEX ix_sync_run_logs_logged_at (logged_at, id),
    CONSTRAINT fk_log_task FOREIGN KEY(task_id) REFERENCES sync_tasks(id) ON DELETE CASCADE,
    CONSTRAINT fk_log_run FOREIGN KEY(run_id) REFERENCES sync_runs(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS metric_samples (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    scope_type VARCHAR(16) NOT NULL,
    scope_id BIGINT NOT NULL,
    ts VARCHAR(32) NOT NULL,
    rps DOUBLE NOT NULL DEFAULT 0.0,
    bps DOUBLE NOT NULL DEFAULT 0.0,
    business_lag_ms BIGINT NOT NULL DEFAULT 0,
    transport_lag_ms BIGINT NOT NULL DEFAULT 0,
    backpressure_pct DOUBLE NOT NULL DEFAULT 0.0,
    cpu_pct DOUBLE NOT NULL DEFAULT 0.0,
    rss_mb DOUBLE NOT NULL DEFAULT 0.0,
    INDEX ix_metric_samples_scope_ts (scope_type, scope_id, ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS audit_logs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NULL,
    actor_id BIGINT NULL,
    actor_name VARCHAR(128) NULL,
    actor_ip VARCHAR(64) NULL,
    action VARCHAR(64) NOT NULL,
    resource_type VARCHAR(32) NOT NULL,
    resource_id BIGINT NULL,
    detail_json LONGTEXT NULL,
    created_at VARCHAR(32) NOT NULL,
    INDEX ix_audit_logs_created (created_at),
    INDEX ix_audit_logs_project_created (project_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. Standalone Alerting Center
CREATE TABLE IF NOT EXISTS alert_channels (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NULL,
    name VARCHAR(128) NOT NULL,
    channel_type VARCHAR(32) NOT NULL,
    config_encrypted LONGTEXT NOT NULL,
    enabled INT NOT NULL DEFAULT 1,
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_ac_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS alert_rules (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NULL,
    name VARCHAR(160) NOT NULL,
    scope VARCHAR(32) NOT NULL DEFAULT 'realtime',
    enabled INT NOT NULL DEFAULT 1,
    metrics_config_json LONGTEXT NOT NULL,
    channel_ids_json LONGTEXT NOT NULL,
    cooldown_secs BIGINT NOT NULL DEFAULT 300,
    notify_on_recovery INT NOT NULL DEFAULT 1,
    is_default INT NOT NULL DEFAULT 0,
    created_by BIGINT NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_ar_project FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS alert_incidents (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    rule_id BIGINT NULL,
    group_key VARCHAR(160) NOT NULL,
    project_id BIGINT NULL,
    task_id BIGINT NULL,
    node_id BIGINT NULL,
    event_type VARCHAR(64) NOT NULL,
    severity VARCHAR(32) NOT NULL DEFAULT 'warning',
    status VARCHAR(32) NOT NULL DEFAULT 'firing',
    title VARCHAR(255) NOT NULL,
    message LONGTEXT NOT NULL,
    payload_json LONGTEXT NOT NULL,
    fired_at VARCHAR(32) NOT NULL,
    resolved_at VARCHAR(32) NULL,
    last_notified_at VARCHAR(32) NULL,
    silenced_until VARCHAR(32) NULL,
    INDEX ix_alert_incidents_group_status (group_key, status),
    INDEX ix_alert_incidents_fired (fired_at),
    CONSTRAINT fk_ai_rule FOREIGN KEY(rule_id) REFERENCES alert_rules(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
