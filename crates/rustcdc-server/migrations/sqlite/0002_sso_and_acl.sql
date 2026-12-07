-- RustCDC Metadata Schema v0002 (SQLite) - Enterprise OIDC/OAuth2 SSO & Fine-Grained Resource ACLs

CREATE TABLE IF NOT EXISTS sso_providers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name VARCHAR(128) NOT NULL UNIQUE,
    provider_type VARCHAR(32) NOT NULL DEFAULT 'oidc',
    issuer_url VARCHAR(512),
    auth_url VARCHAR(512),
    token_url VARCHAR(512),
    userinfo_url VARCHAR(512),
    client_id VARCHAR(256) NOT NULL,
    client_secret_encrypted TEXT NOT NULL,
    scopes VARCHAR(256) NOT NULL DEFAULT 'openid profile email',
    auto_create_user INTEGER NOT NULL DEFAULT 1,
    default_project_id INTEGER REFERENCES projects(id) ON DELETE SET NULL,
    default_role_code VARCHAR(64) NOT NULL DEFAULT 'viewer',
    enabled INTEGER NOT NULL DEFAULT 1,
    created_by INTEGER REFERENCES users(id) ON DELETE SET NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS sso_auth_states (
    state VARCHAR(128) PRIMARY KEY,
    provider_id INTEGER NOT NULL REFERENCES sso_providers(id) ON DELETE CASCADE,
    redirect_after VARCHAR(256),
    expires_at VARCHAR(32) NOT NULL,
    created_at VARCHAR(32) NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sso_states_exp ON sso_auth_states(expires_at);

CREATE TABLE IF NOT EXISTS resource_acls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    resource_type VARCHAR(32) NOT NULL,
    resource_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    effect VARCHAR(16) NOT NULL DEFAULT 'allow',
    actions_json TEXT NOT NULL,
    created_by INTEGER REFERENCES users(id) ON DELETE SET NULL,
    created_at VARCHAR(32) NOT NULL,
    updated_at VARCHAR(32) NOT NULL,
    UNIQUE(project_id, resource_type, resource_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_acl_lookup ON resource_acls(project_id, resource_type, resource_id, user_id);
