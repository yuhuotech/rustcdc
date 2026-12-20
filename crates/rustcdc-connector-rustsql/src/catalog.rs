use crate::types::{
    apply_consistency_hint, escape_sqlite_ident, parse_ddl_db_and_rewrite_for_sqlite,
};
use crate::wire::{EngineHint, RustSqlWireClient, SqlValue};
use crate::RustSqlConnector;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use std::collections::BTreeMap;
use tracing::warn;
use rustcdc_connector_api::CatalogClient;
use rustcdc_protocol::ResourceId;
use rustcdc_schema::{build_create_table_ddl, ColumnSchema, CreateTableOptions, TableSchema};

#[async_trait]
impl CatalogClient for RustSqlConnector {
    async fn ping(&self) -> Result<()> {
        let mut client = self.connect_db(None).await?;
        client.ping().await
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let mut client = self.connect_db(None).await?;
        match client
            .query("SHOW RUSTSQL DATABASES", &[], EngineHint::Sqlite)
            .await
        {
            Ok(out) => {
                let mut dbs: Vec<String> = out
                    .rows
                    .into_iter()
                    .filter_map(|r| r.into_iter().next().and_then(|v| v.as_str().map(String::from)))
                    .filter(|s| !s.is_empty())
                    .collect();
                dbs.sort();
                dbs.dedup();
                if dbs.is_empty() && !client.current_db().is_empty() {
                    dbs.push(client.current_db().to_string());
                }
                Ok(dbs)
            }
            Err(e) => {
                warn!(
                    "RustSQL SHOW RUSTSQL DATABASES unavailable ({}); returning negotiated default database",
                    e
                );
                let fallback = if !client.current_db().is_empty() {
                    client.current_db().to_string()
                } else if !self.cfg.default_database.is_empty() {
                    self.cfg.default_database.clone()
                } else {
                    "default".to_string()
                };
                Ok(vec![fallback])
            }
        }
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let db = self.resolve_db_name(namespace);
        let mut client = self.connect_db(Some(&db)).await?;
        let sql = apply_consistency_hint(
            "SELECT name FROM sqlite_master \
             WHERE type = 'table' \
               AND name NOT LIKE 'sqlite_%' \
               AND name NOT LIKE '_rustsql_%' \
             ORDER BY name",
            self.cfg.consistency.as_deref(),
        );
        let out = client.query(&sql, &[], EngineHint::Sqlite).await?;
        Ok(out
            .rows
            .into_iter()
            .filter_map(|r| r.into_iter().next().and_then(|v| v.as_str().map(String::from)))
            .collect())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let db = self.resolve_db_name(&resource.namespace);
        let mut client = self.connect_db(Some(&db)).await?;
        introspect_table_on_client(&mut client, &db, &resource.name, self.cfg.consistency.as_deref())
            .await
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        rustcdc_schema::validate_create_table_overrides(opts)?;
        let db = self.resolve_db_name(&resource.namespace);
        let mut client = match self.connect_db(Some(&db)).await {
            Ok(c) => c,
            Err(err)
                if err
                    .downcast_ref::<crate::wire::ServerWireError>()
                    .is_some_and(|we| we.code == 1003) =>
            {
                // Database does not exist yet (code 1003 = DatabaseNotFound); connect to default DB and create it.
                let mut admin = self.connect_db(None).await?;
                let create_db = format!(
                    "CREATE DATABASE IF NOT EXISTS {}",
                    escape_sqlite_ident(&db)
                );
                admin
                    .execute(&create_db, &[])
                    .await
                    .with_context(|| format!("创建 RustSQL 数据库 '{}' 失败", db))?;
                admin.use_database(&db).await?;
                admin
            }
            Err(err) => return Err(err),
        };

        let mut eff_opts = opts.clone();
        eff_opts.target_db = db.clone();
        eff_opts.target_table = resource.name.clone();
        let built = build_create_table_ddl(source_schema, &eff_opts);
        if built.ddl.trim().is_empty() {
            return Err(anyhow!(
                "无法为 RustSQL 目标表 {}.{} 生成建表 DDL",
                db,
                resource.name
            ));
        }
        client
            .execute(&built.ddl, &[])
            .await
            .with_context(|| format!("RustSQL 自动建表 {}.{} 失败: {}", db, resource.name, built.ddl))?;
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let db = self.resolve_db_name(&resource.namespace);
        let mut client = self.connect_db(Some(&db)).await?;
        let tbl = escape_sqlite_ident(&resource.name);
        let base_sql = match filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => format!("SELECT COUNT(*) FROM {} WHERE {}", tbl, w),
            None => format!("SELECT COUNT(*) FROM {}", tbl),
        };
        let sql = apply_consistency_hint(&base_sql, self.cfg.consistency.as_deref());
        let out = client.query(&sql, &[], self.cfg.engine_hint).await?;
        let cnt = out
            .rows
            .first()
            .and_then(|r| r.first())
            .and_then(SqlValue::as_i64);
        Ok(cnt)
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let mut client = self.connect_db(None).await?;
        for raw_stmt in split_ddl_statements(ddl) {
            let trimmed = raw_stmt.trim();
            if trimmed.is_empty() {
                continue;
            }
            let (opt_db, rewritten) = parse_ddl_db_and_rewrite_for_sqlite(trimmed);
            if let Some(db) = opt_db {
                client.use_database(&db).await?;
            }
            client
                .execute(&rewritten, &[])
                .await
                .with_context(|| format!("RustSQL execute_ddl 失败: {}", rewritten))?;
        }
        Ok(true)
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let mut client = self.connect_db(None).await?;
        // Prefer cluster-level identity over single-database db_uuid so multi-database topologies
        // on the same RustSQL cluster resolve to a consistent cluster fingerprint.
        if let Ok(out) = client
            .query("SHOW RUSTSQL CLUSTER", &[], EngineHint::Sqlite)
            .await
        {
            let mut kv = BTreeMap::new();
            for row in out.rows {
                if let (Some(k), Some(v)) = (
                    row.first().and_then(SqlValue::as_str),
                    row.get(1).and_then(SqlValue::as_str),
                ) {
                    kv.insert(k.to_string(), v.to_string());
                }
            }
            if !kv.is_empty() {
                let mode = kv.get("mode").map(String::as_str).unwrap_or("standalone");
                let node_id = kv.get("node_id").map(String::as_str).unwrap_or("0");
                let leader = kv.get("leader_id").map(String::as_str).unwrap_or("0");
                let eps: Vec<String> = self
                    .cfg
                    .endpoints
                    .iter()
                    .map(|e| format!("{}:{}", e.host.to_ascii_lowercase(), e.port))
                    .collect();
                return Ok(Some(format!(
                    "rustsql:{}:{}:{}:{}",
                    mode,
                    node_id,
                    leader,
                    eps.join(",")
                )));
            }
        }
        if client.supports_cdc() {
            if let Ok(st) = client.cdc_status().await {
                if !st.db_uuid.is_empty() {
                    return Ok(Some(format!("rustsql:uuid:{}", st.db_uuid)));
                }
            }
        }
        Ok(None)
    }
}

pub(crate) async fn introspect_table_on_client(
    client: &mut RustSqlWireClient,
    db: &str,
    table: &str,
    consistency: Option<&str>,
) -> Result<TableSchema> {
    let escaped_tbl = table.replace('"', "\"\"");
    let pragma_sql = apply_consistency_hint(
        &format!("PRAGMA table_xinfo(\"{}\")", escaped_tbl),
        consistency,
    );
    let out = client
        .query(&pragma_sql, &[], EngineHint::Sqlite)
        .await
        .with_context(|| format!("查询 RustSQL 表结构 {}.{} 失败", db, table))?;
    if out.rows.is_empty() {
        return Err(anyhow!("RustSQL 表 {}.{} 不存在", db, table));
    }

    // Fetch CREATE TABLE SQL to detect AUTOINCREMENT & WITHOUT ROWID
    let ddl_sql_out = client
        .query(
            &apply_consistency_hint(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
                consistency,
            ),
            &[SqlValue::Text(table.to_string())],
            EngineHint::Sqlite,
        )
        .await
        .ok();
    let create_sql_upper = ddl_sql_out
        .and_then(|o| {
            o.rows
                .first()
                .and_then(|r| r.first())
                .and_then(SqlValue::as_str)
                .map(|s| s.to_ascii_uppercase())
        })
        .unwrap_or_default();
    let has_autoinc_kw = create_sql_upper.contains("AUTOINCREMENT");

    let is_without_rowid = create_sql_upper.contains("WITHOUT ROWID");
    let pk_col_count = out
        .rows
        .iter()
        .filter(|r| {
            let hidden = r.get(6).and_then(SqlValue::as_i64).unwrap_or(0);
            let pk_ord = r.get(5).and_then(SqlValue::as_i64).unwrap_or(0);
            hidden != 1 && pk_ord > 0
        })
        .count();

    let mut columns = Vec::with_capacity(out.rows.len());
    let mut pk_pairs: Vec<(i64, String)> = Vec::new();
    for row in &out.rows {
        let name = row
            .get(1)
            .and_then(SqlValue::as_str)
            .unwrap_or("")
            .to_string();
        let decl_type = row
            .get(2)
            .and_then(SqlValue::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let notnull = row.get(3).and_then(SqlValue::as_i64).unwrap_or(0) != 0;
        let dflt = match row.get(4) {
            Some(SqlValue::Null) | None => None,
            Some(SqlValue::Text(s)) => Some(s.clone()),
            Some(SqlValue::Integer(n)) => Some(n.to_string()),
            Some(SqlValue::Real(f)) => Some(f.to_string()),
            Some(SqlValue::Blob(_)) => None,
        };
        let pk_ord = row.get(5).and_then(SqlValue::as_i64).unwrap_or(0);
        let hidden = row.get(6).and_then(SqlValue::as_i64).unwrap_or(0);
        if hidden == 1 || name.is_empty() {
            continue;
        }
        let raw_type = if decl_type.is_empty() {
            "TEXT".to_string()
        } else {
            decl_type.clone()
        };
        let mut col = ColumnSchema::from_raw_type(name.clone(), &raw_type);
        // In SQLite, only `INTEGER PRIMARY KEY` (exact `INTEGER`, non-WITHOUT ROWID, single PK)
        // or WITHOUT ROWID PKs are implicitly NOT NULL; `INT PRIMARY KEY` without NOT NULL allows NULL.
        let implicitly_not_null = pk_ord > 0
            && (is_without_rowid || (pk_col_count == 1 && decl_type.eq_ignore_ascii_case("INTEGER")));
        col.nullable = !notnull && !implicitly_not_null;
        col.default_value = dflt;
        col.is_primary_key = pk_ord > 0;
        col.is_generated = hidden == 2 || hidden == 3;
        if pk_ord > 0 {
            pk_pairs.push((pk_ord, name));
        }
        columns.push(col);
    }
    pk_pairs.sort_by_key(|(ord, _)| *ord);
    let primary_keys: Vec<String> = pk_pairs.into_iter().map(|(_, n)| n).collect();

    if primary_keys.len() == 1 && has_autoinc_kw {
        if let Some(pk_col) = columns.iter_mut().find(|c| c.name == primary_keys[0]) {
            pk_col.auto_increment = true;
        }
    }

    // Introspect UNIQUE indexes for tie-breaker / upsert metadata
    let mut unique_keys: Vec<Vec<String>> = Vec::new();
    let idx_list_sql = apply_consistency_hint(
        &format!("PRAGMA index_list(\"{}\")", escaped_tbl),
        consistency,
    );
    if let Ok(idx_out) = client.query(&idx_list_sql, &[], EngineHint::Sqlite).await {
        for r in &idx_out.rows {
            let idx_name = r.get(1).and_then(SqlValue::as_str).unwrap_or("");
            let is_unique = r.get(2).and_then(SqlValue::as_i64).unwrap_or(0) != 0;
            let origin = r.get(3).and_then(SqlValue::as_str).unwrap_or("");
            let is_partial = r.get(4).and_then(SqlValue::as_i64).unwrap_or(0) != 0;
            if !is_unique || is_partial || origin == "pk" || idx_name.is_empty() {
                continue;
            }
            let esc_idx = idx_name.replace('"', "\"\"");
            let info_sql = apply_consistency_hint(
                &format!("PRAGMA index_info(\"{}\")", esc_idx),
                consistency,
            );
            if let Ok(info_out) = client.query(&info_sql, &[], EngineHint::Sqlite).await {
                let mut cols_with_seq: Vec<(i64, String)> = info_out
                    .rows
                    .iter()
                    .filter_map(|ir| {
                        let seq = ir.first().and_then(SqlValue::as_i64).unwrap_or(0);
                        let cname = ir.get(2).and_then(SqlValue::as_str)?;
                        Some((seq, cname.to_string()))
                    })
                    .collect();
                cols_with_seq.sort_by_key(|(seq, _)| *seq);
                let uk: Vec<String> = cols_with_seq.into_iter().map(|(_, c)| c).collect();
                if !uk.is_empty() && uk != primary_keys {
                    unique_keys.push(uk);
                }
            }
        }
    }

    Ok(TableSchema {
        database: db.to_string(),
        table: table.to_string(),
        columns,
        primary_keys,
        unique_keys,
        comment: None,
        table_model: Some(
            if create_sql_upper.contains("WITHOUT ROWID") {
                "RUSTSQL_WITHOUT_ROWID"
            } else {
                "RUSTSQL"
            }
            .to_string(),
        ),
    })
}

/// Split semicolon-delimited DDL statements outside string literals and quoted identifiers.
pub fn split_ddl_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    while let Some(ch) = chars.next() {
        if in_single {
            cur.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            cur.push(ch);
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        match ch {
            '\'' => {
                in_single = true;
                cur.push(ch);
            }
            '"' => {
                in_double = true;
                cur.push(ch);
            }
            '-' if chars.peek() == Some(&'-') => {
                cur.push(ch);
                cur.push(chars.next().unwrap());
                for c2 in chars.by_ref() {
                    cur.push(c2);
                    if c2 == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                cur.push(ch);
                cur.push(chars.next().unwrap());
                while let Some(c2) = chars.next() {
                    cur.push(c2);
                    if c2 == '*' && chars.peek() == Some(&'/') {
                        cur.push(chars.next().unwrap());
                        break;
                    }
                }
            }
            ';' => {
                let t = cur.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let t = cur.trim();
    if !t.is_empty() {
        out.push(t.to_string());
    }
    out
}
