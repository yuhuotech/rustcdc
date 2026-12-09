//! Pure-Rust Local Filesystem / FTP / FTPS / SFTP offline file connector, inspired by Alibaba
//! DataX's `txtfilereader`/`txtfilewriter` and `ftpreader`/`ftpwriter`.
//!
//! Directly reuses `rustcdc-connector-objectstore::formats` for CSV, TSV, JSONL, Parquet,
//! UTF-8/GBK/GB18030 encoding, custom delimiters (`\x01`, `|`), `null_format` (`\N`),
//! GZIP/ZSTD/Snappy compression, rolling `max_file_size_mb`, `non_conflict` guard, and
//! temp-directory atomic rename commit.

pub mod ftp;
pub mod sftp;

use crate::ftp::FtpClient;
use crate::sftp::{SftpAuth, SftpClient};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_connector_objectstore::formats::{
    compress_bytes, decompress_bounded, encode_delimited_with_options, encode_jsonl_with_encoding,
    encode_parquet_with_schema, parse_delimited_with_options, parse_delimiter_escapes,
    parse_jsonl_with_encoding, parse_parquet, FileCompression, ObjectFileFormat, TextFormatOptions,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

static FILE_PART_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileProtocol {
    Local,
    Ftp,
    Ftps,
    Sftp,
}

impl FileProtocol {
    pub fn parse(ds: &DataSourceSpec) -> Self {
        let raw = ds
            .protocol
            .as_deref()
            .or_else(|| ds.extra_config.get("protocol").and_then(|v| v.as_str()))
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        match raw.as_str() {
            "sftp" | "ssh" => Self::Sftp,
            "ftps" => Self::Ftps,
            "ftp" => Self::Ftp,
            "local" | "file" | "fs" => Self::Local,
            _ => {
                if ds.port == 22 {
                    Self::Sftp
                } else if ds.port == 21 || ds.port == 990 {
                    Self::Ftp
                } else {
                    Self::Local
                }
            }
        }
    }
}

fn is_marker_file(name: &str) -> bool {
    name.is_empty()
        || name.starts_with('.')
        || name.starts_with('_')
        || name.ends_with(".crc")
        || name.ends_with(".tmp")
        || name.eq_ignore_ascii_case("SUCCESS")
}

/// Validates a relative path component against `..` traversal attacks.
fn sanitize_relative_subpath(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_start_matches('/');
    if trimmed.is_empty() || trimmed == "_default" {
        return Ok(String::new());
    }
    let mut parts = Vec::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(os) => {
                let s = os.to_string_lossy();
                if !s.is_empty() {
                    parts.push(s.into_owned());
                }
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 文件路径 '{}' 包含非法的上级目录或绝对路径跳转",
                    raw
                ));
            }
        }
    }
    Ok(parts.join("/"))
}

fn join_posix_path(base: &str, child: &str) -> String {
    let b = base.trim_end_matches('/');
    let c = child.trim_start_matches('/');
    if c.is_empty() {
        if b.is_empty() {
            "/".to_string()
        } else {
            b.to_string()
        }
    } else if b.is_empty() {
        format!("/{}", c)
    } else {
        format!("{}/{}", b, c)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FileSplitSpec {
    files: Vec<String>,
}

#[derive(Debug, Default)]
struct FileWriteBuffer {
    rows: Vec<RowRecord>,
    approx_bytes: usize,
    target_schema: Option<TableSchema>,
    staged_renames: Vec<(String, String)>,
    staging_dirs: Vec<String>,
}

#[derive(Clone)]
pub struct FileConnector {
    ds: DataSourceSpec,
    protocol: FileProtocol,
    base_path: String,
    configured_format: Option<String>,
    compression: FileCompression,
    encoding: String,
    field_delimiter: Option<String>,
    line_delimiter: String,
    null_format: Option<String>,
    has_header: bool,
    max_file_size_bytes: usize,
    max_object_bytes: usize,
    write_conflict_mode: String,
    staging_commit: bool,
    timeout: Duration,
    write_buf: Arc<tokio::sync::Mutex<FileWriteBuffer>>,
}

impl FileConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let protocol = FileProtocol::parse(ds);
        let base_path = ds
            .extra_config
            .get("base_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| {
                let db = ds.database.trim();
                if db.is_empty() {
                    None
                } else {
                    Some(db.to_string())
                }
            })
            .unwrap_or_else(|| match protocol {
                FileProtocol::Local => "/tmp/rustcdc_files".to_string(),
                _ => "/".to_string(),
            });
        let configured_format = ds
            .extra_config
            .get("file_format")
            .or_else(|| ds.extra_config.get("format"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let legacy_gzip = ds
            .extra_config
            .get("gzip")
            .or_else(|| ds.extra_config.get("compress"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let compression = FileCompression::parse(
            ds.extra_config.get("compression").and_then(|v| v.as_str()),
            legacy_gzip,
        );
        let encoding = ds
            .extra_config
            .get("encoding")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("UTF-8")
            .to_string();
        let field_delimiter = ds
            .extra_config
            .get("field_delimiter")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(parse_delimiter_escapes);
        let line_delimiter = ds
            .extra_config
            .get("line_delimiter")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(parse_delimiter_escapes)
            .unwrap_or_else(|| "\n".to_string());
        let null_format = ds
            .extra_config
            .get("null_format")
            .and_then(|v| v.as_str())
            .map(String::from);
        let has_header = ds
            .extra_config
            .get("csv_header")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let max_file_size_bytes = ds
            .extra_config
            .get("max_file_size_mb")
            .and_then(|v| v.as_u64())
            .map(|mb| (mb as usize).saturating_mul(1024 * 1024))
            .unwrap_or(0);
        let max_object_bytes = ds
            .extra_config
            .get("max_object_bytes")
            .and_then(|v| v.as_u64())
            .map(|n| n as usize)
            .unwrap_or(512 * 1024 * 1024);
        let write_conflict_mode = ds
            .extra_config
            .get("write_conflict_mode")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "append".to_string());
        let staging_commit = ds
            .extra_config
            .get("staging_commit")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(15, 600));

        Ok(Self {
            ds: ds.clone(),
            protocol,
            base_path,
            configured_format,
            compression,
            encoding,
            field_delimiter,
            line_delimiter,
            null_format,
            has_header,
            max_file_size_bytes,
            max_object_bytes,
            write_conflict_mode,
            staging_commit,
            timeout,
            write_buf: Arc::new(tokio::sync::Mutex::new(FileWriteBuffer::default())),
        })
    }

    fn text_format_options(&self, default_delim: &str) -> TextFormatOptions {
        TextFormatOptions {
            encoding: self.encoding.clone(),
            field_delimiter: self
                .field_delimiter
                .clone()
                .unwrap_or_else(|| default_delim.to_string()),
            line_delimiter: self.line_delimiter.clone(),
            null_format: self.null_format.clone(),
            has_header: self.has_header,
        }
    }

    fn resolve_target_path(&self, resource: &ResourceId) -> Result<String> {
        let ns_clean = sanitize_relative_subpath(&resource.namespace)?;
        let name_clean = sanitize_relative_subpath(&resource.name)?;
        match self.protocol {
            FileProtocol::Local => {
                let mut pb = PathBuf::from(&self.base_path);
                if !ns_clean.is_empty() {
                    pb.push(&ns_clean);
                }
                if !name_clean.is_empty() {
                    pb.push(&name_clean);
                }
                Ok(pb.to_string_lossy().into_owned())
            }
            _ => {
                let mut p = self.base_path.clone();
                if !ns_clean.is_empty() {
                    p = join_posix_path(&p, &ns_clean);
                }
                if !name_clean.is_empty() {
                    p = join_posix_path(&p, &name_clean);
                }
                Ok(p)
            }
        }
    }

    fn sftp_auth(&self) -> SftpAuth {
        SftpAuth {
            username: self.ds.username.clone(),
            password: self.ds.password.clone(),
            private_key_pem: self
                .ds
                .extra_config
                .get("private_key")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from),
            private_key_path: self
                .ds
                .extra_config
                .get("private_key_path")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from),
            passphrase: self
                .ds
                .extra_config
                .get("passphrase")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(String::from),
        }
    }

    async fn connect_ftp(&self) -> Result<FtpClient> {
        let port = if self.ds.port > 0 { self.ds.port } else { 21 };
        FtpClient::connect(
            &self.ds.host,
            port,
            &self.ds.username,
            &self.ds.password,
            self.protocol == FileProtocol::Ftps,
            self.ds.verify_ssl,
            self.timeout,
        )
        .await
    }

    async fn connect_sftp(&self) -> Result<SftpClient> {
        let port = if self.ds.port > 0 { self.ds.port } else { 22 };
        SftpClient::connect(&self.ds.host, port, &self.sftp_auth(), self.timeout).await
    }

    fn decode_file_bytes(&self, file_path: &str, raw: Vec<u8>) -> Result<Vec<RowRecord>> {
        if raw.is_empty() {
            return Ok(Vec::new());
        }
        let fmt = ObjectFileFormat::detect(self.configured_format.as_deref(), file_path);
        let max_uncompressed = self.max_object_bytes as u64;
        match fmt {
            ObjectFileFormat::Parquet => parse_parquet(raw),
            ObjectFileFormat::Jsonl => {
                let data = decompress_bounded(file_path, raw, max_uncompressed)?;
                parse_jsonl_with_encoding(&data, &self.encoding)
            }
            ObjectFileFormat::Csv => {
                let data = decompress_bounded(file_path, raw, max_uncompressed)?;
                parse_delimited_with_options(&data, &self.text_format_options(","))
            }
            ObjectFileFormat::Tsv => {
                let data = decompress_bounded(file_path, raw, max_uncompressed)?;
                parse_delimited_with_options(&data, &self.text_format_options("\t"))
            }
        }
    }

    fn encode_rows(
        &self,
        hint: &str,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(Vec<u8>, String)> {
        let fmt = ObjectFileFormat::detect(
            self.configured_format.as_deref().or(Some("csv")),
            hint,
        );
        let comp_suf = self.compression.ext_suffix();
        match fmt {
            ObjectFileFormat::Parquet => Ok((
                encode_parquet_with_schema(rows, target_schema)?,
                "parquet".to_string(),
            )),
            ObjectFileFormat::Csv => {
                let raw = encode_delimited_with_options(rows, &self.text_format_options(","))?;
                Ok((compress_bytes(self.compression, raw)?, format!("csv{}", comp_suf)))
            }
            ObjectFileFormat::Tsv => {
                let raw = encode_delimited_with_options(rows, &self.text_format_options("\t"))?;
                Ok((compress_bytes(self.compression, raw)?, format!("tsv{}", comp_suf)))
            }
            ObjectFileFormat::Jsonl => {
                let raw = encode_jsonl_with_encoding(rows, &self.encoding)?;
                Ok((compress_bytes(self.compression, raw)?, format!("jsonl{}", comp_suf)))
            }
        }
    }

    async fn list_data_files(&self, root: &str) -> Result<Vec<String>> {
        match self.protocol {
            FileProtocol::Local => {
                let p = Path::new(root);
                if p.is_file() {
                    return Ok(vec![root.to_string()]);
                }
                if !p.exists() {
                    return Ok(Vec::new());
                }
                let mut files = Vec::new();
                let mut stack = vec![p.to_path_buf()];
                while let Some(dir) = stack.pop() {
                    let mut rd = tokio::fs::read_dir(&dir).await?;
                    while let Some(entry) = rd.next_entry().await? {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if is_marker_file(&name) {
                            continue;
                        }
                        let ft = entry.file_type().await?;
                        if ft.is_dir() {
                            stack.push(entry.path());
                        } else if ft.is_file() {
                            files.push(entry.path().to_string_lossy().into_owned());
                        }
                    }
                }
                files.sort();
                Ok(files)
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                let mut files = Vec::new();
                let mut stack = vec![root.to_string()];
                let mut visited = 0usize;
                while let Some(dir) = stack.pop() {
                    if visited >= 512 {
                        break;
                    }
                    visited += 1;
                    match client.list_entries(&dir).await {
                        Ok(entries) => {
                            for (name, is_dir) in entries {
                                let base_name = name.rsplit('/').next().unwrap_or(&name);
                                if is_marker_file(base_name) {
                                    continue;
                                }
                                let child = if name.starts_with('/') {
                                    name
                                } else {
                                    join_posix_path(&dir, &name)
                                };
                                if is_dir {
                                    stack.push(child);
                                } else {
                                    files.push(child);
                                }
                            }
                        }
                        Err(_) if visited == 1 => {
                            // `root` may itself be a single file
                            files.push(dir);
                        }
                        Err(_) => {}
                    }
                }
                client.quit().await;
                files.sort();
                Ok(files)
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let mut files = Vec::new();
                let mut stack = vec![root.to_string()];
                let mut visited = 0usize;
                while let Some(dir) = stack.pop() {
                    if visited >= 512 {
                        break;
                    }
                    visited += 1;
                    match client.read_dir(&dir).await {
                        Ok(entries) => {
                            for (name, is_dir, _len) in entries {
                                if is_marker_file(&name) {
                                    continue;
                                }
                                let child = join_posix_path(&dir, &name);
                                if is_dir {
                                    stack.push(child);
                                } else {
                                    files.push(child);
                                }
                            }
                        }
                        Err(_) if visited == 1 => {
                            files.push(dir);
                        }
                        Err(_) => {}
                    }
                }
                files.sort();
                Ok(files)
            }
        }
    }

    async fn read_raw_file(&self, path: &str) -> Result<Vec<u8>> {
        match self.protocol {
            FileProtocol::Local => {
                let meta = tokio::fs::metadata(path)
                    .await
                    .with_context(|| format!("failed to stat local file '{}'", path))?;
                if meta.len() as usize > self.max_object_bytes {
                    return Err(anyhow!(
                        "local file '{}' size {} exceeds max_object_bytes {}",
                        path,
                        meta.len(),
                        self.max_object_bytes
                    ));
                }
                tokio::fs::read(path)
                    .await
                    .with_context(|| format!("failed to read local file '{}'", path))
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                let data = client.retr(path, self.max_object_bytes).await?;
                client.quit().await;
                Ok(data)
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                client.read_file(path, self.max_object_bytes).await
            }
        }
    }

    async fn flush_rows_part(
        &self,
        target_dir: &str,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(u64, Option<(String, String, String)>)> {
        if rows.is_empty() {
            return Ok((0, None));
        }
        let (payload, ext) = self.encode_rows(target_dir, rows, target_schema)?;
        let bytes_written = payload.len() as u64;
        let seq = FILE_PART_SEQ.fetch_add(1, Ordering::Relaxed);
        let ts = Utc::now().format("%Y%m%d_%H%M%S_%3f");
        let file_name = format!("part_{}_p{}_{:06}.{}", ts, std::process::id(), seq, ext);

        match self.protocol {
            FileProtocol::Local => {
                let dir_pb = PathBuf::from(target_dir);
                tokio::fs::create_dir_all(&dir_pb).await?;
                let final_path = dir_pb.join(&file_name);
                if self.staging_commit {
                    let stg_dir = dir_pb.join(format!("_rcdc_tmp_p{}", std::process::id()));
                    tokio::fs::create_dir_all(&stg_dir).await?;
                    let stg_path = stg_dir.join(&file_name);
                    tokio::fs::write(&stg_path, &payload).await?;
                    Ok((
                        bytes_written,
                        Some((
                            stg_dir.to_string_lossy().into_owned(),
                            stg_path.to_string_lossy().into_owned(),
                            final_path.to_string_lossy().into_owned(),
                        )),
                    ))
                } else {
                    tokio::fs::write(&final_path, &payload).await?;
                    Ok((bytes_written, None))
                }
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                client.mkdir_all(target_dir).await?;
                let final_path = join_posix_path(target_dir, &file_name);
                let out = if self.staging_commit {
                    let stg_dir =
                        join_posix_path(target_dir, &format!("_rcdc_tmp_p{}", std::process::id()));
                    client.mkdir_all(&stg_dir).await?;
                    let stg_path = join_posix_path(&stg_dir, &file_name);
                    client.stor(&stg_path, &payload).await?;
                    Some((stg_dir, stg_path, final_path))
                } else {
                    client.stor(&final_path, &payload).await?;
                    None
                };
                client.quit().await;
                Ok((bytes_written, out))
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                client.mkdir_all(target_dir).await?;
                let final_path = join_posix_path(target_dir, &file_name);
                let out = if self.staging_commit {
                    let stg_dir =
                        join_posix_path(target_dir, &format!("_rcdc_tmp_p{}", std::process::id()));
                    client.mkdir_all(&stg_dir).await?;
                    let stg_path = join_posix_path(&stg_dir, &file_name);
                    client.write_file(&stg_path, &payload).await?;
                    Some((stg_dir, stg_path, final_path))
                } else {
                    client.write_file(&final_path, &payload).await?;
                    None
                };
                Ok((bytes_written, out))
            }
        }
    }
}

fn infer_cell_sql_type(v: &CellValue) -> &'static str {
    match v {
        CellValue::Bool(_) => "boolean",
        CellValue::Int(_) | CellValue::UInt(_) => "bigint",
        CellValue::Float(_) => "double",
        CellValue::Decimal(_) => "decimal",
        CellValue::Bytes(_) => "binary",
        CellValue::Json(_) | CellValue::Map(_) => "json",
        CellValue::Array(_) => "array",
        _ => "string",
    }
}

#[async_trait]
impl CatalogClient for FileConnector {
    async fn ping(&self) -> Result<()> {
        match self.protocol {
            FileProtocol::Local => {
                let p = Path::new(&self.base_path);
                if !p.exists() {
                    tokio::fs::create_dir_all(p)
                        .await
                        .with_context(|| format!("failed to access/create local base_path '{}'", self.base_path))?;
                }
                Ok(())
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                let _ = client.pwd().await?;
                client.quit().await;
                Ok(())
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let _ = client.canonicalize(".").await?;
                Ok(())
            }
        }
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        Ok(vec!["_default".to_string()])
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let dir = self.resolve_target_path(&ResourceId::new(namespace, ""))?;
        match self.protocol {
            FileProtocol::Local => {
                let p = Path::new(&dir);
                if !p.exists() {
                    return Ok(Vec::new());
                }
                let mut out = Vec::new();
                let mut rd = tokio::fs::read_dir(p).await?;
                while let Some(e) = rd.next_entry().await? {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if !is_marker_file(&name) {
                        out.push(name);
                    }
                }
                out.sort();
                Ok(out)
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                let entries = client.list_entries(&dir).await.unwrap_or_default();
                client.quit().await;
                let mut out: Vec<String> = entries
                    .into_iter()
                    .map(|(n, _)| n)
                    .filter(|n| !is_marker_file(n))
                    .collect();
                out.sort();
                Ok(out)
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let entries = client.read_dir(&dir).await.unwrap_or_default();
                let mut out: Vec<String> = entries
                    .into_iter()
                    .map(|(n, _, _)| n)
                    .filter(|n| !is_marker_file(n))
                    .collect();
                out.sort();
                Ok(out)
            }
        }
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let path = self.resolve_target_path(resource)?;
        let files = self.list_data_files(&path).await?;
        let Some(first) = files.first() else {
            return Ok(TableSchema {
                database: resource.namespace.clone(),
                table: resource.name.clone(),
                columns: Vec::new(),
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: Some("FILE".to_string()),
            });
        };
        let raw = self.read_raw_file(first).await?;
        let rows = self.decode_file_bytes(first, raw)?;
        let mut cols: Vec<ColumnSchema> = Vec::new();
        for r in rows.iter().take(100) {
            for (c, v) in r.columns.iter().zip(r.values.iter()) {
                if let Some(ex) = cols.iter_mut().find(|x| x.name == *c) {
                    if ex.data_type == "string" && !matches!(v, CellValue::Null | CellValue::String(_))
                    {
                        ex.data_type = infer_cell_sql_type(v).to_string();
                        ex.raw_column_type = ex.data_type.clone();
                    }
                } else {
                    let dt = infer_cell_sql_type(v);
                    let mut col = ColumnSchema::from_raw_type(c, dt);
                    col.nullable = true;
                    cols.push(col);
                }
            }
        }
        Ok(TableSchema {
            database: resource.namespace.clone(),
            table: resource.name.clone(),
            columns: cols,
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("FILE".to_string()),
        })
    }
}

#[async_trait]
impl BatchSource for FileConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        _filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let path = self.resolve_target_path(resource)?;
        let files = self.list_data_files(&path).await?;
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let parts = (concurrency.clamp(1, 256) as usize).min(files.len());
        let mut buckets: Vec<Vec<String>> = vec![Vec::new(); parts];
        for (i, f) in files.into_iter().enumerate() {
            buckets[i % parts].push(f);
        }
        let mut splits = Vec::with_capacity(parts);
        for (idx, bucket) in buckets.into_iter().enumerate() {
            splits.push(SplitPlan {
                split_id: idx as u64,
                description: format!("file {} split {} ({} files)", resource, idx, bucket.len()),
                spec: serde_json::to_value(FileSplitSpec { files: bucket })?,
                estimated_rows: None,
            });
        }
        Ok(splits)
    }

    async fn read_split(
        &self,
        _resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: FileSplitSpec = serde_json::from_value(split.spec.clone())?;
        let mut buf = Vec::with_capacity(batch_size.clamp(1, 10_000));
        let mut total = 0u64;
        for fpath in &spec.files {
            let raw = self.read_raw_file(fpath).await?;
            let rows = self.decode_file_bytes(fpath, raw)?;
            for row in rows {
                let projected = if columns.is_empty() {
                    row
                } else {
                    let vals = columns
                        .iter()
                        .map(|c| row.get(c).cloned().unwrap_or(CellValue::Null))
                        .collect();
                    RowRecord {
                        columns: columns.to_vec(),
                        values: vals,
                    }
                };
                buf.push(projected);
                total += 1;
                if buf.len() >= batch_size.max(1) {
                    let b = std::mem::take(&mut buf);
                    on_batch(b).await?;
                }
            }
        }
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl BatchSink for FileConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 文件连接器不支持前置 SQL (pre_sql)"
            ));
        }
        let target_dir = self.resolve_target_path(resource)?;
        if self.write_conflict_mode == "non_conflict" || self.write_conflict_mode == "nonconflict" {
            let existing = self.list_data_files(&target_dir).await.unwrap_or_default();
            if !existing.is_empty() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 文件目标路径 '{}' 已存在 {} 个数据文件，write_conflict_mode=non_conflict 拒绝覆盖写入",
                    target_dir,
                    existing.len()
                ));
            }
        } else if truncate_before_write || self.write_conflict_mode == "truncate" {
            let existing = self.list_data_files(&target_dir).await.unwrap_or_default();
            match self.protocol {
                FileProtocol::Local => {
                    for f in existing {
                        let _ = tokio::fs::remove_file(f).await;
                    }
                }
                FileProtocol::Ftp | FileProtocol::Ftps => {
                    let mut client = self.connect_ftp().await?;
                    for f in existing {
                        let _ = client.delete_file(&f).await;
                    }
                    client.quit().await;
                }
                FileProtocol::Sftp => {
                    let client = self.connect_sftp().await?;
                    for f in existing {
                        let _ = client.remove_file(&f).await;
                    }
                }
            }
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        _mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        let rows: Vec<RowRecord> = events
            .iter()
            .filter(|(op, _)| *op != DmlOp::Delete)
            .map(|(_, r)| r.clone())
            .collect();
        if rows.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let row_count = rows.len() as u64;
        let target_dir = self.resolve_target_path(resource)?;

        if self.max_file_size_bytes > 0 {
            let mut flush_rows: Option<(Vec<RowRecord>, Option<TableSchema>)> = None;
            {
                let mut guard = self.write_buf.lock().await;
                if guard.target_schema.is_none() {
                    guard.target_schema = target_schema.cloned();
                }
                for r in rows {
                    guard.approx_bytes = guard
                        .approx_bytes
                        .saturating_add(r.values.len().saturating_mul(24).max(32));
                    guard.rows.push(r);
                }
                if guard.approx_bytes >= self.max_file_size_bytes {
                    let drained = std::mem::take(&mut guard.rows);
                    guard.approx_bytes = 0;
                    flush_rows = Some((drained, guard.target_schema.clone()));
                }
            }
            let mut bytes_written = 0u64;
            if let Some((to_flush, schema_opt)) = flush_rows {
                let (b, staged) = self
                    .flush_rows_part(&target_dir, &to_flush, schema_opt.as_ref())
                    .await?;
                bytes_written = b;
                if let Some((stg_dir, stg_path, final_path)) = staged {
                    let mut guard = self.write_buf.lock().await;
                    guard.staged_renames.push((stg_path, final_path));
                    if !guard.staging_dirs.contains(&stg_dir) {
                        guard.staging_dirs.push(stg_dir);
                    }
                }
            }
            return Ok(SinkWriteOutcome {
                written_rows: row_count,
                bytes_written,
                filtered_rows: 0,
                dirty_rows: Vec::new(),
                extra_error_url: None,
            });
        }

        let (bytes_written, staged) = self
            .flush_rows_part(&target_dir, &rows, target_schema)
            .await?;
        if let Some((stg_dir, stg_path, final_path)) = staged {
            let mut guard = self.write_buf.lock().await;
            guard.staged_renames.push((stg_path, final_path));
            if !guard.staging_dirs.contains(&stg_dir) {
                guard.staging_dirs.push(stg_dir);
            }
        }
        Ok(SinkWriteOutcome {
            written_rows: row_count,
            bytes_written,
            filtered_rows: 0,
            dirty_rows: Vec::new(),
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if post_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 文件连接器不支持后置 SQL (post_sql)"
            ));
        }
        let target_dir = self.resolve_target_path(resource)?;
        let (rem_rows, schema_opt) = {
            let mut guard = self.write_buf.lock().await;
            guard.approx_bytes = 0;
            (std::mem::take(&mut guard.rows), guard.target_schema.clone())
        };
        if !rem_rows.is_empty() {
            let (_, staged) = self
                .flush_rows_part(&target_dir, &rem_rows, schema_opt.as_ref())
                .await?;
            if let Some((stg_dir, stg_path, final_path)) = staged {
                let mut guard = self.write_buf.lock().await;
                guard.staged_renames.push((stg_path, final_path));
                if !guard.staging_dirs.contains(&stg_dir) {
                    guard.staging_dirs.push(stg_dir);
                }
            }
        }
        let (renames, stg_dirs) = {
            let mut guard = self.write_buf.lock().await;
            (
                std::mem::take(&mut guard.staged_renames),
                std::mem::take(&mut guard.staging_dirs),
            )
        };
        if renames.is_empty() && stg_dirs.is_empty() {
            return Ok(());
        }
        match self.protocol {
            FileProtocol::Local => {
                for (src, dst) in renames {
                    tokio::fs::rename(&src, &dst).await?;
                }
                for dir in stg_dirs {
                    let _ = tokio::fs::remove_dir_all(&dir).await;
                }
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                for (src, dst) in renames {
                    client.rename(&src, &dst).await?;
                }
                client.quit().await;
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                for (src, dst) in renames {
                    client.rename(&src, &dst).await?;
                }
                for dir in stg_dirs {
                    let _ = client.remove_dir(&dir).await;
                }
            }
        }
        Ok(())
    }
}

pub struct FileConnectorFactory;

impl ConnectorFactory for FileConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::File
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: false,
            streaming_sink: false,
            supports_ddl: false,
            supports_upsert: false,
            supports_delete: false,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(FileConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(FileConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(FileConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[tokio::test]
    async fn local_file_connector_supports_gbk_zstd_rolling_staging_commit_and_non_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!(dir.path().to_string_lossy()));
        extra.insert("file_format".into(), serde_json::json!("csv"));
        extra.insert("encoding".into(), serde_json::json!("GBK"));
        extra.insert("field_delimiter".into(), serde_json::json!("|"));
        extra.insert("null_format".into(), serde_json::json!("\\N"));
        extra.insert("compression".into(), serde_json::json!("zstd"));
        extra.insert("max_file_size_mb".into(), serde_json::json!(1));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        extra.insert("write_conflict_mode".into(), serde_json::json!("non_conflict"));

        let ds = DataSourceSpec {
            id: 1,
            name: "local_files".into(),
            engine_type: EngineType::File,
            protocol: Some("local".into()),
            host: "localhost".into(),
            port: 0,
            http_port: None,
            database: String::new(),
            username: String::new(),
            password: String::new(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = FileConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("_default", "exports");

        conn.prepare_target(&res, false, None).await.unwrap();
        let batch1 = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into(), "city".into(), "remark".into()],
                values: vec![
                    CellValue::Int(1),
                    CellValue::String("北京".into()),
                    CellValue::Null,
                ],
            },
        )];
        let batch2 = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into(), "city".into(), "remark".into()],
                values: vec![
                    CellValue::Int(2),
                    CellValue::String("上海".into()),
                    CellValue::String("完成".into()),
                ],
            },
        )];
        // Rolling buffer merges both small batches into ONE output file committed on finalize_target
        conn.write_batch(&res, &batch1, WriteMode::Append, None, false)
            .await
            .unwrap();
        conn.write_batch(&res, &batch2, WriteMode::Append, None, false)
            .await
            .unwrap();
        conn.finalize_target(&res, None).await.unwrap();

        let files = conn
            .list_data_files(&conn.resolve_target_path(&res).unwrap())
            .await
            .unwrap();
        assert_eq!(files.len(), 1, "rolling buffer should emit 1 consolidated file");
        assert!(files[0].ends_with(".csv.zst"));

        // non_conflict rejects second write into non-empty directory
        assert!(conn.prepare_target(&res, false, None).await.is_err());

        // Path traversal guard rejects `..`
        assert!(conn
            .resolve_target_path(&ResourceId::new("_default", "../escape"))
            .is_err());

        // Read back through BatchSource and verify GBK + `|` + `\N` + zstd roundtrip
        let splits = conn.plan_splits(&res, None, None, 2).await.unwrap();
        assert_eq!(splits.len(), 1);
        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let c_ref = collected.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |b: Vec<RowRecord>| {
            let c = c_ref.clone();
            Box::pin(async move {
                c.lock().unwrap().extend(b);
                Ok(())
            })
        });
        conn.read_split(&res, &[], &splits[0], 10, &mut cb)
            .await
            .unwrap();
        let rows = collected.lock().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("city"), Some(&CellValue::String("北京".into())));
        assert_eq!(rows[0].get("remark"), Some(&CellValue::Null));
        assert_eq!(rows[1].get("city"), Some(&CellValue::String("上海".into())));
        assert_eq!(rows[1].get("remark"), Some(&CellValue::String("完成".into())));
    }

    #[tokio::test]
    async fn ftp_client_parses_pasv_epsv_and_roundtrips_against_mock_ftp_server() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        assert_eq!(
            ftp::parse_pasv_addr("227 Entering Passive Mode (127,0,0,1,19,136)").unwrap(),
            ("127.0.0.1".to_string(), 5000)
        );
        assert_eq!(
            ftp::parse_epsv_port("229 Entering Extended Passive Mode (|||61234|)").unwrap(),
            61234
        );

        // Spin up a minimal RFC 959 passive-mode mock FTP server on loopback
        let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ctrl_port = ctrl_listener.local_addr().unwrap().port();
        let stored_file = Arc::new(Mutex::new(Vec::<u8>::new()));
        let stored_srv = stored_file.clone();

        tokio::spawn(async move {
            let (sock, _) = ctrl_listener.accept().await.unwrap();
            let mut reader = BufReader::new(sock);
            reader
                .get_mut()
                .write_all(b"220 Mock FTP Ready\r\n")
                .await
                .unwrap();
            let mut pending_data_listener: Option<TcpListener> = None;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                let cmd = line.trim();
                if cmd.starts_with("USER ") {
                    reader.get_mut().write_all(b"331 Password required\r\n").await.unwrap();
                } else if cmd.starts_with("PASS ") {
                    reader.get_mut().write_all(b"230 Logged in\r\n").await.unwrap();
                } else if cmd == "TYPE I" {
                    reader.get_mut().write_all(b"200 Binary mode\r\n").await.unwrap();
                } else if cmd == "PWD" {
                    reader.get_mut().write_all(b"257 \"/\" is current dir\r\n").await.unwrap();
                } else if cmd == "EPSV" {
                    let dl = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let dp = dl.local_addr().unwrap().port();
                    pending_data_listener = Some(dl);
                    let resp = format!("229 Entering Extended Passive Mode (|||{}|)\r\n", dp);
                    reader.get_mut().write_all(resp.as_bytes()).await.unwrap();
                } else if cmd.starts_with("STOR ") {
                    reader.get_mut().write_all(b"150 Opening data connection\r\n").await.unwrap();
                    if let Some(dl) = pending_data_listener.take() {
                        let (mut dsock, _) = dl.accept().await.unwrap();
                        let mut buf = Vec::new();
                        dsock.read_to_end(&mut buf).await.unwrap();
                        *stored_srv.lock().unwrap() = buf;
                    }
                    reader.get_mut().write_all(b"226 Transfer complete\r\n").await.unwrap();
                } else if cmd.starts_with("RETR ") {
                    reader.get_mut().write_all(b"150 Opening data connection\r\n").await.unwrap();
                    if let Some(dl) = pending_data_listener.take() {
                        let (mut dsock, _) = dl.accept().await.unwrap();
                        let data = stored_srv.lock().unwrap().clone();
                        dsock.write_all(&data).await.unwrap();
                        let _ = dsock.shutdown().await;
                    }
                    reader.get_mut().write_all(b"226 Transfer complete\r\n").await.unwrap();
                } else if cmd == "QUIT" {
                    reader.get_mut().write_all(b"221 Bye\r\n").await.unwrap();
                    break;
                } else {
                    reader.get_mut().write_all(b"200 OK\r\n").await.unwrap();
                }
            }
        });

        let mut client = FtpClient::connect(
            "127.0.0.1",
            ctrl_port,
            "ftpuser",
            "ftppass",
            false,
            false,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(client.pwd().await.unwrap(), "/");
        client.stor("/data/test.csv", b"id,name\n1,alice\n").await.unwrap();
        let got = client.retr("/data/test.csv", 1024 * 1024).await.unwrap();
        assert_eq!(got, b"id,name\n1,alice\n");
        client.quit().await;
    }
}
