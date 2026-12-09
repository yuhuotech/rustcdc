use crate::types::{
    build_mssql_composite_cursor_predicate, build_mssql_select_list, build_mssql_upsert_sql,
    escape_mssql_ident, qualify_mssql_table, tiberius_row_to_record,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tracing::{debug, info, warn};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, SinkWriteOutcome, SplitPlan,
    StreamCallback, StreamMessage, StreamingSource,
};
use rustcdc_protocol::{
    ChangeEvent, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{
    build_create_table_ddl, ColumnSchema, CreateTableOptions, TableIndexMeta, TableSchema,
};

const MSSQL_MAX_PARAMS_PER_BATCH: usize = 1800; // SQL Server hard limit is 2100 params/RPC

pub type MssqlClient = Client<Compat<TcpStream>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MssqlSplitSpec {
    #[serde(default)]
    custom_where: Option<String>,
    #[serde(default)]
    custom_sql: Option<String>,
    #[serde(default)]
    primary_keys: Vec<String>,
}

#[derive(Clone)]
pub struct SqlServerConnector {
    pub(crate) ds: DataSourceSpec,
    #[allow(dead_code)]
    pub(crate) adv: EffectiveAdvancedParams,
    pub(crate) timeout: Duration,
}

impl SqlServerConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        Ok(Self {
            ds: ds.clone(),
            adv: adv.clone(),
            timeout: Duration::from_secs(adv.query_timeout_secs.clamp(10, 3600)),
        })
    }

    pub(crate) fn resolve_schema(&self, res: &ResourceId) -> String {
        if let Some(s) = res.schema.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return s.to_string();
        }
        if !res.namespace.trim().is_empty() && res.namespace.trim() != "_default" {
            return res.namespace.trim().to_string();
        }
        self.ds
            .extra_config
            .get("schema")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("dbo")
            .to_string()
    }

    pub(crate) async fn connect(&self) -> Result<MssqlClient> {
        let mut config = Config::new();
        config.host(&self.ds.host);
        config.port(if self.ds.port == 0 { 1433 } else { self.ds.port });
        if !self.ds.database.trim().is_empty() {
            config.database(self.ds.database.trim());
        }
        config.authentication(AuthMethod::sql_server(&self.ds.username, &self.ds.password));

        let enc_mode = self
            .ds
            .extra_config
            .get("encrypt")
            .and_then(|v| v.as_str())
            .unwrap_or("on")
            .to_ascii_lowercase();
        match enc_mode.as_str() {
            "off" | "false" | "disable" | "not_supported" => {
                config.encryption(EncryptionLevel::NotSupported);
            }
            "required" | "strict" => {
                config.encryption(EncryptionLevel::Required);
            }
            _ => {
                config.encryption(EncryptionLevel::On);
            }
        }
        let trust_cert = self
            .ds
            .extra_config
            .get("trust_server_certificate")
            .and_then(|v| v.as_bool())
            .unwrap_or(!self.ds.verify_ssl);
        if trust_cert {
            config.trust_cert();
        }

        let addr = config.get_addr();
        let tcp = tokio::time::timeout(Duration::from_secs(15), TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow!("SQL Server TCP connect timed out: {}:{}", self.ds.host, self.ds.port))?
            .with_context(|| format!("SQL Server TCP connect failed: {}:{}", self.ds.host, self.ds.port))?;
        tcp.set_nodelay(true)?;
        let client = tokio::time::timeout(
            Duration::from_secs(15),
            Client::connect(config, tcp.compat_write()),
        )
        .await
        .map_err(|_| anyhow!("SQL Server TDS handshake timed out"))?
        .context("SQL Server TDS handshake failed")?;
        Ok(client)
    }

    /// Queries a single scalar string (used by reconciliation).
    pub async fn query_scalar_string(&self, sql: &str) -> Result<Option<String>> {
        let mut client = self.connect().await?;
        let row = tokio::time::timeout(self.timeout, client.simple_query(sql))
            .await
            .map_err(|_| anyhow!("SQL Server query_scalar_string timed out"))??
            .into_row()
            .await?;
        Ok(row.and_then(|r| {
            let rec = tiberius_row_to_record(&r, None);
            rec.values.first().and_then(|v| v.to_display_string())
        }))
    }

    /// Queries the first column as strings (used by reconciliation).
    pub async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let rows = tokio::time::timeout(self.timeout, client.simple_query(sql))
            .await
            .map_err(|_| anyhow!("SQL Server query_string_column timed out"))??
            .into_first_result()
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let rec = tiberius_row_to_record(&r, None);
            if let Some(s) = rec.values.first().and_then(|v| v.to_display_string()) {
                out.push(s);
            }
        }
        Ok(out)
    }

    /// Queries full `RowRecord` rows from a read-only SQL statement (used for field diff & DQL-on-CDC).
    pub async fn query_records(
        &self,
        sql: &str,
        params: &[Option<String>],
        schema: Option<&TableSchema>,
    ) -> Result<Vec<RowRecord>> {
        let mut client = self.connect().await?;
        let mut q = Query::new(sql);
        for p in params {
            q.bind(p.as_deref());
        }
        let stream = tokio::time::timeout(self.timeout, q.query(&mut client))
            .await
            .map_err(|_| anyhow!("SQL Server query_records timed out"))??;
        let rows = stream.into_first_result().await?;
        Ok(rows
            .iter()
            .map(|r| tiberius_row_to_record(r, schema))
            .collect())
    }
}

#[async_trait]
impl CatalogClient for SqlServerConnector {
    async fn ping(&self) -> Result<()> {
        let mut client = self.connect().await?;
        let _ = client.simple_query("SELECT 1").await?.into_row().await?;
        debug!("SQL Server ping ok: {}:{}", self.ds.host, self.ds.port);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let rows = client
            .simple_query(
                "SELECT name FROM sys.schemas \
                 WHERE name NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest', 'db_owner', 'db_accessadmin', \
                                    'db_securityadmin', 'db_ddladmin', 'db_backupoperator', 'db_datareader', \
                                    'db_datawriter', 'db_denydatareader', 'db_denydatawriter', 'cdc') \
                 ORDER BY name",
            )
            .await?
            .into_first_result()
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect())
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let schema = if namespace.trim().is_empty() || namespace == "_default" {
            "dbo"
        } else {
            namespace.trim()
        };
        let mut q = Query::new(
            "SELECT t.name FROM sys.tables t \
             JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = @P1 AND t.is_ms_shipped = 0 \
             ORDER BY t.name",
        );
        q.bind(schema);
        let rows = q.query(&mut client).await?.into_first_result().await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();

        let mut pk_q = Query::new(
            "SELECT col.name \
             FROM sys.indexes idx \
             JOIN sys.index_columns ic ON idx.object_id = ic.object_id AND idx.index_id = ic.index_id \
             JOIN sys.columns col ON ic.object_id = col.object_id AND ic.column_id = col.column_id \
             JOIN sys.tables tbl ON idx.object_id = tbl.object_id \
             JOIN sys.schemas sch ON tbl.schema_id = sch.schema_id \
             WHERE idx.is_primary_key = 1 AND sch.name = @P1 AND tbl.name = @P2 \
             ORDER BY ic.key_ordinal",
        );
        pk_q.bind(schema.as_str());
        pk_q.bind(table);
        let pk_rows = pk_q.query(&mut client).await?.into_first_result().await?;
        let primary_keys: Vec<String> = pk_rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect();

        let mut col_q = Query::new(
            "SELECT c.name, ty.name AS type_name, CAST(c.max_length AS INT), \
                    CAST(c.precision AS INT), CAST(c.scale AS INT), \
                    c.is_nullable, c.is_identity, c.is_computed, \
                    OBJECT_DEFINITION(c.default_object_id) AS default_def \
             FROM sys.columns c \
             JOIN sys.types ty ON c.user_type_id = ty.user_type_id \
             JOIN sys.tables t ON c.object_id = t.object_id \
             JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = @P1 AND t.name = @P2 \
             ORDER BY c.column_id",
        );
        col_q.bind(schema.as_str());
        col_q.bind(table);
        let col_rows = col_q.query(&mut client).await?.into_first_result().await?;
        if col_rows.is_empty() {
            return Err(anyhow!("SQL Server table {}.{} not found", schema, table));
        }

        let mut columns = Vec::with_capacity(col_rows.len());
        for r in col_rows {
            let name = r.get::<&str, _>(0).unwrap_or_default().to_string();
            let type_name = r.get::<&str, _>(1).unwrap_or_default().to_ascii_lowercase();
            let max_len = r.get::<i32, _>(2).unwrap_or(0);
            let prec = r.get::<i32, _>(3).unwrap_or(0);
            let scale = r.get::<i32, _>(4).unwrap_or(0);
            let nullable = r.get::<bool, _>(5).unwrap_or(true);
            let is_identity = r.get::<bool, _>(6).unwrap_or(false);
            let is_computed = r.get::<bool, _>(7).unwrap_or(false);
            let default_value = r.get::<&str, _>(8).map(String::from);

            let is_nchar = matches!(type_name.as_str(), "nchar" | "nvarchar");
            let char_max_len = if matches!(type_name.as_str(), "char" | "varchar" | "nchar" | "nvarchar") {
                if max_len < 0 {
                    None // (MAX)
                } else if is_nchar {
                    Some((max_len / 2) as u64)
                } else {
                    Some(max_len as u64)
                }
            } else {
                None
            };
            let raw_column_type = match type_name.as_str() {
                "varchar" | "nvarchar" | "varbinary" if max_len < 0 => format!("{}(max)", type_name),
                "char" | "varchar" | "nchar" | "nvarchar" => {
                    if let Some(n) = char_max_len {
                        format!("{}({})", type_name, n)
                    } else {
                        type_name.clone()
                    }
                }
                "decimal" | "numeric" => format!("{}({}, {})", type_name, prec, scale),
                "datetime2" | "datetimeoffset" | "time" => format!("{}({})", type_name, scale),
                _ => type_name.clone(),
            };
            let pk_pos = primary_keys
                .iter()
                .position(|p| p.eq_ignore_ascii_case(&name))
                .map(|i| (i + 1) as u32);
            columns.push(ColumnSchema {
                name,
                raw_column_type,
                data_type: type_name.clone(),
                char_max_len,
                numeric_precision: if matches!(type_name.as_str(), "decimal" | "numeric") {
                    Some(prec.max(0) as u32)
                } else {
                    None
                },
                numeric_scale: if matches!(type_name.as_str(), "decimal" | "numeric") {
                    Some(scale.max(0) as u32)
                } else {
                    None
                },
                datetime_precision: if matches!(
                    type_name.as_str(),
                    "datetime2" | "datetimeoffset" | "time"
                ) {
                    Some(scale.clamp(0, 7) as u8)
                } else {
                    None
                },
                // SQL Server TINYINT is unsigned 0..255
                is_unsigned: type_name == "tinyint",
                nullable,
                default_value,
                default_is_expr: false,
                comment: None,
                is_primary_key: pk_pos.is_some(),
                pk_ordinal: pk_pos,
                auto_increment: is_identity,
                is_identity,
                identity_always: false,
                is_generated: is_computed,
                is_virtual_generated: false,
            });
        }

        Ok(TableSchema {
            database: schema,
            table: table.to_string(),
            columns,
            primary_keys,
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".to_string()),
        })
    }

    async fn list_indexes(&self, resource: &ResourceId) -> Result<Vec<TableIndexMeta>> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();
        let mut q = Query::new(
            "SELECT idx.name, idx.is_unique, idx.is_primary_key, col.name \
             FROM sys.indexes idx \
             JOIN sys.index_columns ic ON idx.object_id = ic.object_id AND idx.index_id = ic.index_id \
             JOIN sys.columns col ON ic.object_id = col.object_id AND ic.column_id = col.column_id \
             JOIN sys.tables tbl ON idx.object_id = tbl.object_id \
             JOIN sys.schemas sch ON tbl.schema_id = sch.schema_id \
             WHERE idx.is_primary_key = 0 AND idx.name IS NOT NULL AND ic.is_included_column = 0 \
               AND sch.name = @P1 AND tbl.name = @P2 \
             ORDER BY idx.name, ic.key_ordinal",
        );
        q.bind(schema.as_str());
        q.bind(table);
        let rows = q.query(&mut client).await?.into_first_result().await?;
        let mut map: BTreeMap<String, (bool, bool, Vec<String>)> = BTreeMap::new();
        for r in rows {
            let idx_name = r.get::<&str, _>(0).unwrap_or_default().to_string();
            let unique = r.get::<bool, _>(1).unwrap_or(false);
            let primary = r.get::<bool, _>(2).unwrap_or(false);
            let col_name = r.get::<&str, _>(3).unwrap_or_default().to_string();
            if idx_name.is_empty() || col_name.is_empty() {
                continue;
            }
            let entry = map
                .entry(idx_name)
                .or_insert_with(|| (unique, primary, Vec::new()));
            entry.2.push(col_name);
        }
        Ok(map
            .into_iter()
            .map(|(name, (unique, primary, columns))| TableIndexMeta {
                name,
                columns,
                unique,
                primary,
            })
            .collect())
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let schema_lit = schema.replace('\'', "''");
        let create_schema_sql = format!(
            "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schema_lit}') EXEC(N'CREATE SCHEMA {}');",
            escape_mssql_ident(&schema).replace('\'', "''")
        );
        client.simple_query(&create_schema_sql).await?.into_results().await?;

        let mut mssql_opts = opts.clone();
        mssql_opts.target_engine = EngineType::Sqlserver;
        mssql_opts.target_db = schema;
        let built = build_create_table_ddl(source_schema, &mssql_opts);
        if !built.ddl.is_empty() {
            client.simple_query(&built.ddl).await?.into_results().await?;
        }
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let mut client = self.connect().await?;
        let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);
        let sql = match filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => format!("SELECT CAST(COUNT_BIG(*) AS BIGINT) FROM {} WHERE {}", fq, w),
            None => format!("SELECT CAST(COUNT_BIG(*) AS BIGINT) FROM {}", fq),
        };
        let row = client.simple_query(&sql).await?.into_row().await?;
        Ok(row.and_then(|r| r.get::<i64, _>(0)))
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let trimmed = ddl.trim();
        if trimmed.is_empty() {
            return Ok(true);
        }
        let mut client = self.connect().await?;
        tokio::time::timeout(self.timeout, client.simple_query(trimmed))
            .await
            .map_err(|_| anyhow!("SQL Server execute_ddl timed out"))??
            .into_results()
            .await
            .with_context(|| format!("SQL Server execute_ddl failed: {}", trimmed))?;
        Ok(true)
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let mut client = self.connect().await?;
        let row = client
            .simple_query("SELECT CAST(@@SERVERNAME AS NVARCHAR(256)) + N'/' + DB_NAME()")
            .await?
            .into_row()
            .await?;
        Ok(row
            .and_then(|r| r.get::<&str, _>(0).map(|s| format!("sqlserver:{}", s.trim())))
            .filter(|s| s != "sqlserver:"))
    }
}

#[async_trait]
impl BatchSource for SqlServerConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let custom_sql = self
            .ds
            .extra_config
            .get("__custom_sql__")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let base_where = filter.map(str::trim).filter(|s| !s.is_empty()).map(String::from);

        let schema = if custom_sql.is_none() {
            self.introspect_schema(resource).await.ok()
        } else {
            None
        };
        let pks = if custom_sql.is_some() {
            split_key
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| vec![s.to_string()])
                .unwrap_or_default()
        } else {
            match &schema {
                Some(ts) if !ts.primary_keys.is_empty() => ts.primary_keys.clone(),
                _ => split_key
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| vec![s.to_string()])
                    .unwrap_or_default(),
            }
        };

        // Parallel range splitting on integer, ASCII string/uniqueidentifier, or temporal split_key
        if custom_sql.is_none() && concurrency > 1 {
            let eff_pk = split_key
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .or_else(|| pks.first().cloned());
            if let (Some(pk_col), Some(ts)) = (eff_pk, &schema) {
                if let Some(col_meta) = ts.column(&pk_col) {
                    let dt = col_meta.data_type.to_ascii_lowercase();
                    let kind = match dt.as_str() {
                        "tinyint" | "smallint" | "int" | "bigint" => "numeric",
                        "varchar" | "char" | "nvarchar" | "nchar" | "uniqueidentifier" => "string",
                        "date" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
                            "temporal"
                        }
                        _ => "other",
                    };
                    if kind != "other" {
                        let fq = format!(
                            "{}.{}",
                            escape_mssql_ident(&self.resolve_schema(resource)),
                            escape_mssql_ident(&resource.name)
                        );
                        let pk_id = escape_mssql_ident(&pk_col);
                        let mm_sql = if kind == "numeric" {
                            match &base_where {
                                Some(w) => format!(
                                    "SELECT CAST(MIN({0}) AS NVARCHAR(64)), CAST(MAX({0}) AS NVARCHAR(64)) FROM {1} WHERE ({2})",
                                    pk_id, fq, w
                                ),
                                None => format!(
                                    "SELECT CAST(MIN({0}) AS NVARCHAR(64)), CAST(MAX({0}) AS NVARCHAR(64)) FROM {1}",
                                    pk_id, fq
                                ),
                            }
                        } else if kind == "temporal" {
                            match &base_where {
                                Some(w) => format!(
                                    "SELECT CONVERT(NVARCHAR(64), MIN({0}), 121), CONVERT(NVARCHAR(64), MAX({0}), 121) FROM {1} WHERE ({2})",
                                    pk_id, fq, w
                                ),
                                None => format!(
                                    "SELECT CONVERT(NVARCHAR(64), MIN({0}), 121), CONVERT(NVARCHAR(64), MAX({0}), 121) FROM {1}",
                                    pk_id, fq
                                ),
                            }
                        } else {
                            match &base_where {
                                Some(w) => format!(
                                    "SELECT CAST(MIN(CAST({0} AS NVARCHAR(256))) AS NVARCHAR(256)), CAST(MAX(CAST({0} AS NVARCHAR(256))) AS NVARCHAR(256)) FROM {1} WHERE ({2})",
                                    pk_id, fq, w
                                ),
                                None => format!(
                                    "SELECT CAST(MIN(CAST({0} AS NVARCHAR(256))) AS NVARCHAR(256)), CAST(MAX(CAST({0} AS NVARCHAR(256))) AS NVARCHAR(256)) FROM {1}",
                                    pk_id, fq
                                ),
                            }
                        };
                        if let Ok(rows) = self.query_records(&mm_sql, &[], None).await {
                            if let Some(first) = rows.first() {
                                let lo_s = first.values.first().and_then(|v| v.to_display_string());
                                let hi_s = first.values.get(1).and_then(|v| v.to_display_string());
                                if let (Some(lo), Some(hi)) = (lo_s, hi_s) {
                                    let parts = concurrency.clamp(1, 256) as usize;
                                    let mut splits: Vec<SplitPlan> = Vec::new();
                                    if kind == "numeric" {
                                        if let (Ok(n_lo), Ok(n_hi)) =
                                            (lo.trim().parse::<i128>(), hi.trim().parse::<i128>())
                                        {
                                            let ranges =
                                                rustcdc_connector_api::split_util::split_i128_range(
                                                    n_lo, n_hi, parts,
                                                );
                                            for (idx, (r_lo, r_hi, is_last)) in
                                                ranges.into_iter().enumerate()
                                            {
                                                let op = if is_last { "<=" } else { "<" };
                                                let pred = format!(
                                                    "({0} >= {1} AND {0} {2} {3})",
                                                    pk_id, r_lo, op, r_hi
                                                );
                                                let combined = match &base_where {
                                                    Some(w) => format!("({}) AND {}", w, pred),
                                                    None => pred,
                                                };
                                                splits.push(SplitPlan {
                                                    split_id: idx as u64,
                                                    description: format!(
                                                        "SQL Server numeric split {}",
                                                        idx
                                                    ),
                                                    spec: serde_json::to_value(MssqlSplitSpec {
                                                        custom_where: Some(combined),
                                                        custom_sql: None,
                                                        primary_keys: pks.clone(),
                                                    })?,
                                                    estimated_rows: None,
                                                });
                                            }
                                        }
                                    } else {
                                        let ranges_res = if kind == "temporal" {
                                            rustcdc_connector_api::split_util::split_timestamp_range(
                                                &lo, &hi, parts,
                                            )
                                        } else {
                                            rustcdc_connector_api::split_util::split_ascii_string_range(
                                                &lo, &hi, parts,
                                            )
                                        };
                                        if let Ok(ranges) = ranges_res {
                                            let lhs = if dt == "uniqueidentifier" {
                                                format!("CAST({} AS NVARCHAR(64))", pk_id)
                                            } else {
                                                pk_id.clone()
                                            };
                                            for (idx, (r_lo, r_hi, is_last)) in
                                                ranges.into_iter().enumerate()
                                            {
                                                let op = if is_last { "<=" } else { "<" };
                                                let pred = format!(
                                                    "({0} >= '{1}' AND {0} {2} '{3}')",
                                                    lhs,
                                                    r_lo.replace('\'', "''"),
                                                    op,
                                                    r_hi.replace('\'', "''"),
                                                );
                                                let combined = match &base_where {
                                                    Some(w) => format!("({}) AND {}", w, pred),
                                                    None => pred,
                                                };
                                                splits.push(SplitPlan {
                                                    split_id: idx as u64,
                                                    description: format!(
                                                        "SQL Server {} split {}",
                                                        kind, idx
                                                    ),
                                                    spec: serde_json::to_value(MssqlSplitSpec {
                                                        custom_where: Some(combined),
                                                        custom_sql: None,
                                                        primary_keys: pks.clone(),
                                                    })?,
                                                    estimated_rows: None,
                                                });
                                            }
                                        }
                                    }
                                    if splits.len() > 1 {
                                        if col_meta.nullable {
                                            let np = format!("{} IS NULL", pk_id);
                                            let combined = match &base_where {
                                                Some(w) => format!("({}) AND ({})", w, np),
                                                None => np,
                                            };
                                            splits.push(SplitPlan {
                                                split_id: splits.len() as u64,
                                                description: format!(
                                                    "SQL Server {} IS NULL",
                                                    pk_col
                                                ),
                                                spec: serde_json::to_value(MssqlSplitSpec {
                                                    custom_where: Some(combined),
                                                    custom_sql: None,
                                                    primary_keys: pks.clone(),
                                                })?,
                                                estimated_rows: None,
                                            });
                                        }
                                        return Ok(splits);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let spec = MssqlSplitSpec {
            custom_where: base_where,
            custom_sql,
            primary_keys: pks,
        };
        Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("SQL Server scan {}", resource),
            spec: serde_json::to_value(spec)?,
            estimated_rows: None,
        }])
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: MssqlSplitSpec = serde_json::from_value(split.spec.clone())
            .unwrap_or(MssqlSplitSpec {
                custom_where: None,
                custom_sql: None,
                primary_keys: vec![],
            });
        let page_size = batch_size.clamp(100, 10_000);
        let mut client = self.connect().await?;

        // Custom SQL subquery mode: stream directly from wrapped subquery
        if let Some(ref csql) = spec.custom_sql {
            let trimmed = csql.trim().trim_end_matches(';');
            let mut sql = format!("SELECT * FROM ({trimmed}) _rcdc_q");
            if let Some(ref w) = spec.custom_where {
                sql.push_str(&format!(" WHERE ({w})"));
            }
            let mut stream = client.simple_query(&sql).await?.into_row_stream();
            let mut total = 0u64;
            let mut buf = Vec::with_capacity(page_size);
            while let Some(row) = stream.try_next().await? {
                buf.push(tiberius_row_to_record(&row, None));
                if buf.len() >= page_size {
                    total += buf.len() as u64;
                    let batch = std::mem::take(&mut buf);
                    on_batch(batch).await?;
                }
            }
            if !buf.is_empty() {
                total += buf.len() as u64;
                on_batch(buf).await?;
            }
            return Ok(total);
        }

        let schema_opt = self.introspect_schema(resource).await.ok();
        let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);
        let select_cols = build_mssql_select_list(columns, schema_opt.as_ref());

        // Portable composite-PK keyset pagination when PKs are present
        if !spec.primary_keys.is_empty() {
            let order_by = spec
                .primary_keys
                .iter()
                .map(|k| format!("{} ASC", escape_mssql_ident(k)))
                .collect::<Vec<_>>()
                .join(", ");
            let mut cursor: Option<Vec<String>> = None;
            let mut total = 0u64;
            loop {
                let mut where_parts = Vec::new();
                let mut params: Vec<String> = Vec::new();
                if let Some(ref w) = spec.custom_where {
                    where_parts.push(format!("({w})"));
                }
                if let Some(ref cur_vals) = cursor {
                    let (pred, p) =
                        build_mssql_composite_cursor_predicate(&spec.primary_keys, cur_vals, 1);
                    where_parts.push(pred);
                    params.extend(p);
                }
                let where_sql = if where_parts.is_empty() {
                    String::new()
                } else {
                    format!(" WHERE {}", where_parts.join(" AND "))
                };
                let sql = format!(
                    "SELECT TOP ({page_size}) {select_cols} FROM {fq}{where_sql} ORDER BY {order_by}"
                );
                let mut q = Query::new(&sql);
                for p in &params {
                    q.bind(p.as_str());
                }
                let rows = q.query(&mut client).await?.into_first_result().await?;
                if rows.is_empty() {
                    break;
                }
                let fetched = rows.len();
                let records: Vec<RowRecord> = rows
                    .iter()
                    .map(|r| tiberius_row_to_record(r, schema_opt.as_ref()))
                    .collect();
                if let Some(last) = records.last() {
                    let next_cur: Option<Vec<String>> = spec
                        .primary_keys
                        .iter()
                        .map(|pk| last.get(pk).and_then(|v| v.to_display_string()))
                        .collect();
                    cursor = next_cur;
                }
                total += fetched as u64;
                on_batch(records).await?;
                if fetched < page_size || cursor.is_none() {
                    break;
                }
            }
            return Ok(total);
        }

        // Keyless fallback: single streaming cursor scan
        let mut sql = format!("SELECT {select_cols} FROM {fq}");
        if let Some(ref w) = spec.custom_where {
            sql.push_str(&format!(" WHERE ({w})"));
        }
        let mut stream = client.simple_query(&sql).await?.into_row_stream();
        let mut total = 0u64;
        let mut buf = Vec::with_capacity(page_size);
        while let Some(row) = stream.try_next().await? {
            buf.push(tiberius_row_to_record(&row, schema_opt.as_ref()));
            if buf.len() >= page_size {
                total += buf.len() as u64;
                let batch = std::mem::take(&mut buf);
                on_batch(batch).await?;
            }
        }
        if !buf.is_empty() {
            total += buf.len() as u64;
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl BatchSink for SqlServerConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            client.simple_query(sql).await?.into_results().await?;
        }
        if truncate_before_write {
            let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);
            client
                .simple_query(format!("TRUNCATE TABLE {fq};"))
                .await?
                .into_results()
                .await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();
        let fq = qualify_mssql_table(&schema, table);
        let pks: Vec<String> = target_schema
            .map(|ts| ts.primary_keys.clone())
            .unwrap_or_default();

        let mut outcome = SinkWriteOutcome::default();

        // Partition contiguous DML ops into Delete vs Upsert/Insert groups preserving order
        let mut idx = 0usize;
        while idx < events.len() {
            if events[idx].0 == DmlOp::Delete {
                if pks.is_empty() {
                    outcome.filtered_rows += 1;
                    idx += 1;
                    continue;
                }
                let row = &events[idx].1;
                let where_parts: Vec<String> = pks
                    .iter()
                    .enumerate()
                    .map(|(i, k)| format!("{} = @P{}", escape_mssql_ident(k), i + 1))
                    .collect();
                let sql = format!("DELETE FROM {fq} WHERE {};", where_parts.join(" AND "));
                let mut q = Query::new(&sql);
                let mut vals = Vec::with_capacity(pks.len());
                for pk in &pks {
                    vals.push(row.get(pk).and_then(|v| v.to_display_string()));
                }
                for v in &vals {
                    q.bind(v.as_deref());
                }
                match q.execute(&mut client).await {
                    Ok(_) => outcome.written_rows += 1,
                    Err(e) if isolate_dirty => {
                        outcome.dirty_rows.push((row.clone(), e.to_string()));
                    }
                    Err(e) => return Err(anyhow!("SQL Server DELETE failed on {}: {}", fq, e)),
                }
                idx += 1;
                continue;
            }

            // Collect contiguous non-delete rows with identical column lists
            let start = idx;
            let first_cols = &events[start].1.columns;
            let max_rows = (MSSQL_MAX_PARAMS_PER_BATCH / first_cols.len().max(1).saturating_mul(2)).max(1);
            while idx < events.len()
                && events[idx].0 != DmlOp::Delete
                && &events[idx].1.columns == first_cols
                && (idx - start) < max_rows
            {
                idx += 1;
            }
            let slice = &events[start..idx];
            let row_refs: Vec<&RowRecord> = slice.iter().map(|(_, r)| r).collect();
            let (sql, params, needs_id_insert) = build_mssql_upsert_sql(
                &schema,
                table,
                first_cols,
                &pks,
                &row_refs,
                mode,
                target_schema,
            );
            let exec_res = execute_mssql_write_tx(&mut client, &fq, &sql, &params, needs_id_insert).await;
            match exec_res {
                Ok(()) => {
                    outcome.written_rows += slice.len() as u64;
                }
                Err(_e) if isolate_dirty && slice.len() > 1 => {
                    for (_, single_row) in slice {
                        let (s_sql, s_params, s_id) = build_mssql_upsert_sql(
                            &schema,
                            table,
                            &single_row.columns,
                            &pks,
                            &[single_row],
                            mode,
                            target_schema,
                        );
                        match execute_mssql_write_tx(&mut client, &fq, &s_sql, &s_params, s_id).await {
                            Ok(()) => outcome.written_rows += 1,
                            Err(row_err) => {
                                outcome.dirty_rows.push((single_row.clone(), row_err.to_string()));
                            }
                        }
                    }
                }
                Err(e) if isolate_dirty => {
                    for (_, single_row) in slice {
                        outcome.dirty_rows.push((single_row.clone(), e.to_string()));
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(outcome)
    }

    async fn finalize_target(&self, _resource: &ResourceId, post_sql: Option<&str>) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            let mut client = self.connect().await?;
            client.simple_query(sql).await?.into_results().await?;
        }
        Ok(())
    }
}

async fn execute_mssql_write_tx(
    client: &mut MssqlClient,
    fq: &str,
    sql: &str,
    params: &[Option<String>],
    needs_identity_insert: bool,
) -> Result<()> {
    if needs_identity_insert {
        client.simple_query("BEGIN TRAN;").await?.into_results().await?;
        if let Err(e) = client
            .simple_query(format!("SET IDENTITY_INSERT {fq} ON;"))
            .await
            .and_then(|_| Ok(()))
        {
            let _ = client.simple_query("ROLLBACK TRAN;").await;
            return Err(anyhow!("SET IDENTITY_INSERT ON failed on {}: {}", fq, e));
        }
        let mut q = Query::new(sql);
        for p in params {
            q.bind(p.as_deref());
        }
        let res = q.execute(client).await;
        let _ = client
            .simple_query(format!("SET IDENTITY_INSERT {fq} OFF;"))
            .await;
        match res {
            Ok(_) => {
                client.simple_query("COMMIT TRAN;").await?.into_results().await?;
                Ok(())
            }
            Err(e) => {
                let _ = client.simple_query("ROLLBACK TRAN;").await;
                Err(anyhow!("SQL Server write failed on {}: {}", fq, e))
            }
        }
    } else {
        let mut q = Query::new(sql);
        for p in params {
            q.bind(p.as_deref());
        }
        q.execute(client)
            .await
            .map_err(|e| anyhow!("SQL Server write failed on {}: {}", fq, e))?;
        Ok(())
    }
}

#[async_trait]
impl StreamingSource for SqlServerConnector {
    async fn capture_initial_anchor(
        &self,
        resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        let cdc_mode = self
            .ds
            .extra_config
            .get("cdc_mode")
            .and_then(|v| v.as_str())
            .unwrap_or("cdc")
            .to_ascii_lowercase();
        if cdc_mode == "watermark" {
            return Ok(None);
        }
        let mut client = self.connect().await?;
        let row = client
            .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
            .await
            .ok()
            .and_then(|_| None::<String>);
        // Query cleanly
        let lsn_hex: Option<String> = match client
            .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
            .await
        {
            Ok(s) => s
                .into_row()
                .await
                .ok()
                .flatten()
                .and_then(|r| r.get::<&str, _>(0).map(String::from)),
            Err(_) => row,
        };
        let Some(lsn) = lsn_hex.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let _ = resources;
        Ok(Some(json!({
            "mode": "sqlserver_cdc",
            "lsn": lsn,
            "anchored_before_snapshot": true,
        })))
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let poll_ms = self
            .ds
            .extra_config
            .get("poll_interval_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(1000)
            .clamp(200, 30_000);

        let mut client = self.connect().await?;

        // Discover CDC capture instances strictly for the subscribed resources ONLY
        let mut captures: Vec<(ResourceId, String, TableSchema)> = Vec::new();
        for res in resources {
            let schema = self.resolve_schema(res);
            let mut q = Query::new(
                "SELECT ct.capture_instance \
                 FROM cdc.change_tables ct \
                 JOIN sys.tables t ON ct.source_object_id = t.object_id \
                 JOIN sys.schemas s ON t.schema_id = s.schema_id \
                 WHERE s.name = @P1 AND t.name = @P2",
            );
            q.bind(schema.as_str());
            q.bind(res.name.as_str());
            let rows = q
                .query(&mut client)
                .await
                .with_context(|| {
                    format!(
                        "SQL Server CDC query failed on {}.{} (ensure sp_cdc_enable_db and sp_cdc_enable_table are enabled)",
                        schema, res.name
                    )
                })?
                .into_first_result()
                .await?;
            if let Some(cap) = rows.first().and_then(|r| r.get::<&str, _>(0)) {
                let ts = self.introspect_schema(res).await?;
                captures.push((res.clone(), cap.to_string(), ts));
            } else {
                warn!(
                    "SQL Server table {}.{} has no CDC capture instance; skipping in CDC stream",
                    schema, res.name
                );
            }
        }
        if captures.is_empty() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 所选 SQL Server 表均未启用 CDC 捕获实例，请先执行 sys.sp_cdc_enable_db 与 sys.sp_cdc_enable_table"
            ));
        }

        let mut last_lsn: Option<String> = initial_offset
            .as_ref()
            .and_then(|v| v.get("lsn"))
            .and_then(|v| v.as_str())
            .map(String::from);

        if last_lsn.is_none() {
            let max_row = client
                .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
                .await?
                .into_row()
                .await?;
            last_lsn = max_row.and_then(|r| r.get::<&str, _>(0).map(String::from));
            info!("SQL Server CDC starting from current max LSN {:?}", last_lsn);
        }

        while !*stop_rx.borrow() {
            let max_lsn: Option<String> = client
                .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
                .await?
                .into_row()
                .await?
                .and_then(|r| r.get::<&str, _>(0).map(String::from));

            if let (Some(from_hex), Some(to_hex)) = (&last_lsn, &max_lsn) {
                if !to_hex.eq_ignore_ascii_case(from_hex) {
                    for (res, cap_inst, ts) in &captures {
                        if *stop_rx.borrow() {
                            break;
                        }
                        // Advance strictly past previous LSN via `sys.fn_cdc_increment_lsn`
                        let safe_cap = cap_inst.replace(']', "]]");
                        let sql = format!(
                            "DECLARE @from BINARY(10) = sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), @P1, 1)); \
                             DECLARE @to   BINARY(10) = CONVERT(BINARY(10), @P2, 1); \
                             DECLARE @min  BINARY(10) = sys.fn_cdc_get_min_lsn(N'{cap_lit}'); \
                             IF @min IS NOT NULL AND @from < @min SET @from = @min; \
                             IF @from <= @to \
                               SELECT * FROM cdc.[fn_cdc_get_all_changes_{safe_cap}](@from, @to, N'all update old') \
                               ORDER BY __$start_lsn, __$seqval;",
                            cap_lit = cap_inst.replace('\'', "''"),
                            safe_cap = safe_cap
                        );
                        let mut q = Query::new(&sql);
                        q.bind(from_hex.as_str());
                        q.bind(to_hex.as_str());
                        let rows = q.query(&mut client).await?.into_first_result().await?;

                        let mut pending_before: Option<RowRecord> = None;
                        for r in rows {
                            let full_rec = tiberius_row_to_record(&r, Some(ts));
                            let op_code = full_rec
                                .get("__$operation")
                                .and_then(|v| v.to_display_string())
                                .and_then(|s| s.parse::<i32>().ok())
                                .unwrap_or(0);
                            // Strip internal CDC metadata columns (`__$...`)
                            let mut data_cols = Vec::new();
                            let mut data_vals = Vec::new();
                            for (c, v) in full_rec.columns.into_iter().zip(full_rec.values.into_iter()) {
                                if !c.starts_with("__$") {
                                    data_cols.push(c);
                                    data_vals.push(v);
                                }
                            }
                            let data_row = RowRecord {
                                columns: data_cols,
                                values: data_vals,
                            };
                            let now_ms = Utc::now().timestamp_millis();
                            match op_code {
                                1 => {
                                    on_message(StreamMessage::Change(ChangeEvent {
                                        source_db: res.namespace.clone(),
                                        source_table: res.name.clone(),
                                        op: DmlOp::Delete,
                                        row: data_row,
                                        before_row: None,
                                        event_ts_ms: now_ms,
                                        read_ts_ms: now_ms,
                                    }))
                                    .await?;
                                }
                                2 => {
                                    on_message(StreamMessage::Change(ChangeEvent {
                                        source_db: res.namespace.clone(),
                                        source_table: res.name.clone(),
                                        op: DmlOp::Insert,
                                        row: data_row,
                                        before_row: None,
                                        event_ts_ms: now_ms,
                                        read_ts_ms: now_ms,
                                    }))
                                    .await?;
                                }
                                3 => {
                                    // Update before-image (paired with following op=4)
                                    pending_before = Some(data_row);
                                }
                                4 => {
                                    on_message(StreamMessage::Change(ChangeEvent {
                                        source_db: res.namespace.clone(),
                                        source_table: res.name.clone(),
                                        op: DmlOp::Update,
                                        row: data_row,
                                        before_row: pending_before.take(),
                                        event_ts_ms: now_ms,
                                        read_ts_ms: now_ms,
                                    }))
                                    .await?;
                                }
                                _ => {}
                            }
                        }
                    }
                    // Commit LSN ONLY AFTER all subscribed tables' events were delivered downstream
                    on_message(StreamMessage::Offset(json!({
                        "mode": "sqlserver_cdc",
                        "lsn": to_hex,
                    })))
                    .await?;
                    last_lsn = Some(to_hex.clone());
                }
            }

            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;

            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
