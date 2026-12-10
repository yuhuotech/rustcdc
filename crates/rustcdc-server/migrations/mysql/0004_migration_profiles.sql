-- RustCDC Metadata Schema v0004 (MySQL 8.0) - Multi-Cloud Migration Assistant Profiles

CREATE TABLE IF NOT EXISTS migration_profiles (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    provider VARCHAR(32) NOT NULL,
    region VARCHAR(64) NOT NULL DEFAULT '',
    endpoint VARCHAR(256),
    project_ref VARCHAR(128) NOT NULL DEFAULT '',
    access_key_id_hint VARCHAR(64) NOT NULL DEFAULT '',
    credentials_enc LONGTEXT NOT NULL,
    extra_json LONGTEXT NOT NULL,
    last_test_status VARCHAR(32) NOT NULL DEFAULT 'untested',
    last_test_message TEXT,
    last_tested_at VARCHAR(32),
    creator_id BIGINT,
    creator_name VARCHAR(128),
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_mig_profile_proj_name (project_id, name),
    INDEX idx_migration_profiles_proj_provider (project_id, provider),
    CONSTRAINT fk_mig_profile_proj FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE,
    CONSTRAINT fk_mig_profile_creator FOREIGN KEY (creator_id) REFERENCES users(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
