use crate::crypto::CryptoService;
use crate::db::{now_iso, MetaDb};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const PERM_ALL: &str = "*";

/// All standardized RBAC permission codes across RustCDC.
pub const ALL_PERMISSIONS: &[(&str, &str)] = &[
    ("project:read", "查看项目"),
    ("project:manage", "管理项目与成员"),
    ("datasource:read", "查看数据源与元数据"),
    ("datasource:write", "创建/编辑/删除数据源"),
    ("task:read", "查看同步任务、运行状态与日志"),
    ("task:write", "创建/编辑/提交/删除同步任务"),
    ("task:operate", "启停/暂停/恢复/补数/重跑/加表/对账"),
    ("alert:read", "查看告警规则、渠道与事件"),
    ("alert:write", "管理告警规则、渠道与静默事件"),
    ("cluster:read", "查看资源组与执行节点"),
    ("cluster:manage", "管理资源组、节点注册/排水/密钥轮换"),
    ("audit:read", "查看平台操作审计日志"),
    ("iam:manage", "管理系统用户、角色与全局设置"),
];

pub struct BuiltinRoleSpec {
    pub code: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub scope: &'static str,
    pub permissions: &'static [&'static str],
}

pub const BUILTIN_ROLES: &[BuiltinRoleSpec] = &[
    BuiltinRoleSpec {
        code: "super_admin",
        name: "超级管理员",
        description: "拥有平台全部系统与项目级管理权限",
        scope: "system",
        permissions: &[PERM_ALL],
    },
    BuiltinRoleSpec {
        code: "ops_admin",
        name: "集群运维管理员",
        description: "管理资源组、执行节点、系统监控与全局告警通道",
        scope: "system",
        permissions: &[
            "project:read",
            "cluster:read",
            "cluster:manage",
            "alert:read",
            "alert:write",
            "task:read",
            "audit:read",
        ],
    },
    BuiltinRoleSpec {
        code: "security_auditor",
        name: "安全审计员",
        description: "只读查看全平台操作审计日志、任务与集群状态",
        scope: "system",
        permissions: &[
            "project:read",
            "datasource:read",
            "task:read",
            "alert:read",
            "cluster:read",
            "audit:read",
        ],
    },
    BuiltinRoleSpec {
        code: "project_admin",
        name: "项目管理员",
        description: "管理项目成员、数据源、任务全生命周期与项目告警",
        scope: "project",
        permissions: &[
            "project:read",
            "project:manage",
            "datasource:read",
            "datasource:write",
            "task:read",
            "task:write",
            "task:operate",
            "alert:read",
            "alert:write",
            "cluster:read",
            "audit:read",
        ],
    },
    BuiltinRoleSpec {
        code: "data_engineer",
        name: "数据研发工程师",
        description: "开发、编辑、提交和运维项目内同步任务与数据源",
        scope: "project",
        permissions: &[
            "project:read",
            "datasource:read",
            "datasource:write",
            "task:read",
            "task:write",
            "task:operate",
            "alert:read",
            "cluster:read",
        ],
    },
    BuiltinRoleSpec {
        code: "operator",
        name: "任务运维人员",
        description: "仅可执行任务启停、补数、重跑、动态加表与对账，不可修改配置",
        scope: "project",
        permissions: &[
            "project:read",
            "datasource:read",
            "task:read",
            "task:operate",
            "alert:read",
            "cluster:read",
        ],
    },
    BuiltinRoleSpec {
        code: "viewer",
        name: "只读访客",
        description: "只读查看同步任务、运行进度、监控日志与对账报告",
        scope: "project",
        permissions: &[
            "project:read",
            "datasource:read",
            "task:read",
            "alert:read",
            "cluster:read",
        ],
    },
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthUser {
    pub id: i64,
    pub username: String,
    pub display_name: String,
    pub email: Option<String>,
    pub is_super_admin: bool,
    pub system_permissions: HashSet<String>,
    /// True when authenticated via Personal Access Token (`rcdc_pat_*`), false for JWT session.
    #[serde(default)]
    pub is_api_token: bool,
    /// Optional token-scoped restrictions (for API tokens / PATs)
    pub token_project_id: Option<i64>,
    pub token_scopes: Option<HashSet<String>>,
}

impl AuthUser {
    /// True only when the actor is a super-admin AND (for API tokens / PATs) is not pinned to a
    /// project and carries the wildcard `*` scope.
    pub fn is_effective_super_admin(&self) -> bool {
        if !self.is_super_admin || self.token_project_id.is_some() {
            return false;
        }
        if let Some(scopes) = &self.token_scopes {
            return scopes.contains(PERM_ALL);
        }
        true
    }

    pub fn has_system_perm(&self, perm: &str) -> bool {
        if self.token_project_id.is_some() {
            return false;
        }
        if let Some(scopes) = &self.token_scopes {
            if !scopes.contains(PERM_ALL) && !scopes.contains(perm) {
                return false;
            }
        }
        self.is_super_admin
            || self.system_permissions.contains(PERM_ALL)
            || self.system_permissions.contains(perm)
    }

    pub async fn has_project_perm(&self, db: &MetaDb, project_id: i64, perm: &str) -> Result<bool> {
        if let Some(bound_pid) = self.token_project_id {
            if bound_pid != project_id {
                return Ok(false);
            }
        }
        if let Some(scopes) = &self.token_scopes {
            if !scopes.contains(PERM_ALL) && !scopes.contains(perm) {
                return Ok(false);
            }
        }
        if self.is_super_admin
            || self.system_permissions.contains(PERM_ALL)
            || self.system_permissions.contains(perm)
        {
            return Ok(true);
        }
        let row = db
            .fetch_optional(
                "SELECT r.permissions_json FROM project_members pm \
                 JOIN roles r ON r.id = pm.role_id \
                 WHERE pm.project_id = ? AND pm.user_id = ?",
                vec![project_id.into(), self.id.into()],
            )
            .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let perms: Vec<String> = serde_json::from_str(&row.get_str("permissions_json")?)
            .unwrap_or_default();
        Ok(perms.iter().any(|p| p == PERM_ALL || p == perm))
    }
}

/// Seeds builtin RBAC roles, default resource group, and default project (and optional default admin if configured).
pub async fn seed_defaults(
    db: &MetaDb,
    crypto: &CryptoService,
    bootstrap_admin_user: Option<&str>,
    bootstrap_admin_pass: Option<&str>,
) -> Result<()> {
    let now = now_iso();

    // 1. Seed built-in roles
    for r in BUILTIN_ROLES {
        let exists = db
            .fetch_optional("SELECT id FROM roles WHERE code = ?", vec![r.code.into()])
            .await?;
        if exists.is_none() {
            let perms = serde_json::to_string(r.permissions)?;
            db.execute(
                "INSERT INTO roles (code, name, description, scope, permissions_json, is_builtin, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, 1, ?, ?)",
                vec![
                    r.code.into(),
                    r.name.into(),
                    r.description.into(),
                    r.scope.into(),
                    perms.into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await?;
        }
    }

    // 2. Seed default project
    let default_project = db
        .fetch_optional("SELECT id FROM projects WHERE code = 'default'", vec![])
        .await?;
    let default_project_id = match default_project {
        Some(row) => row.get_i64("id")?,
        None => {
            db.insert_returning_id(
                "INSERT INTO projects (code, name, description, status, created_at, updated_at) \
                 VALUES ('default', '默认工作空间', '系统预置默认数据集成工作空间', 'active', ?, ?)",
                vec![now.clone().into(), now.clone().into()],
            )
            .await?
        }
    };

    // 3. Seed default global resource group
    let default_rg = db
        .fetch_optional("SELECT id FROM resource_groups WHERE name = 'default'", vec![])
        .await?;
    if default_rg.is_none() {
        db.execute(
            "INSERT INTO resource_groups (project_id, name, description, group_type, max_concurrency, status, created_at, updated_at) \
             VALUES (NULL, 'default', '默认混合执行资源组（支持实时与离线任务）', 'mixed', 32, 'active', ?, ?)",
            vec![now.clone().into(), now.clone().into()],
        )
        .await?;
    }

    // 4. Seed default realtime & offline alert rules for default project
    crate::services::alerting::ensure_default_alert_rules(db, Some(default_project_id)).await?;

    // 5. Optional automatic admin bootstrap from env/CLI if zero users exist
    let user_cnt = db.fetch_count("SELECT COUNT(*) AS cnt FROM users", vec![]).await?;
    if user_cnt == 0 {
        if let (Some(u), Some(p)) = (bootstrap_admin_user, bootstrap_admin_pass) {
            if !u.trim().is_empty() && p.len() >= 6 {
                let hash = crypto.hash_password(p)?;
                let uid = db
                    .insert_returning_id(
                        "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
                         VALUES (?, ?, ?, ?, 'active', 1, ?, ?)",
                        vec![
                            u.trim().into(),
                            format!("{}@rustcdc.local", u.trim()).into(),
                            "系统管理员".into(),
                            hash.into(),
                            now.clone().into(),
                            now.clone().into(),
                        ],
                    )
                    .await?;
                if let Some(role) = db
                    .fetch_optional("SELECT id FROM roles WHERE code = 'project_admin'", vec![])
                    .await?
                {
                    let rid = role.get_i64("id")?;
                    let _ = db
                        .execute(
                            "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                            vec![
                                default_project_id.into(),
                                uid.into(),
                                rid.into(),
                                now.clone().into(),
                                now.into(),
                            ],
                        )
                        .await;
                }
                tracing::info!("Bootstrapped initial super admin user '{}'", u.trim());
            }
        }
    }

    Ok(())
}
