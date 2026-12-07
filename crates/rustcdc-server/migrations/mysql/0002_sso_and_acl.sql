-- RustCDC Metadata Schema v0002 (MySQL 8.0) - Enterprise OIDC/OAuth2 SSO & Fine-Grained Resource ACLs

CREATE TABLE IF NOT EXISTS sso_providers (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(128) NOT NULL UNIQUE,
    provider_type VARCHAR(32) NOT NULL DEFAULT 'oidc',
    issuer_url VARCHAR(512),
    auth_url VARCHAR(512),
    token_url VARCHAR(512),
    userinfo_url VARCHAR(512),
    client_id VARCHAR(256) NOT NULL,
    client_secret_encrypted LONGTEXT NOT NULL,
    scopes VARCHAR(256) NOT NULL DEFAULT 'openid profile email',
    auto_create_user INT NOT NULL DEFAULT 1,
    default_project_id BIGINT,
    default_role_code VARCHAR(64) NOT NULL DEFAULT 'viewer',
    enabled INT NOT NULL DEFAULT 1,
    created_by BIGINT,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    CONSTRAINT fk_sso_proj FOREIGN KEY (default_project_id) REFERENCES projects(id) ON DELETE SET NULL,
    CONSTRAINT fk_sso_creator FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sso_auth_states (
    state VARCHAR(128) PRIMARY KEY,
    provider_id BIGINT NOT NULL,
    redirect_after VARCHAR(256),
    expires_at VARCHAR(32) NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    INDEX idx_sso_states_exp (expires_at),
    CONSTRAINT fk_sso_state_prov FOREIGN KEY (provider_id) REFERENCES sso_providers(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS resource_acls (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    project_id BIGINT NOT NULL,
    resource_type VARCHAR(32) NOT NULL,
    resource_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    effect VARCHAR(16) NOT NULL DEFAULT 'allow',
    actions_json LONGTEXT NOT NULL,
    created_by BIGINT,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE KEY uq_acl_target (project_id, resource_type, resource_id, user_id),
    INDEX idx_acl_lookup (project_id, resource_type, resource_id, user_id),
    CONSTRAINT fk_acl_proj FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE,
    CONSTRAINT fk_acl_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    CONSTRAINT fk_acl_creator FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
