//! Pure-Rust Local Filesystem / FTP / FTPS / SFTP offline file connector, inspired by Alibaba
//! DataX's `txtfilereader`/`txtfilewriter` and `ftpreader`/`ftpwriter`.
//!
//! Directly reuses `rustcdc-connector-objectstore::formats` for CSV, TSV, JSONL, Parquet,
//! UTF-8/GBK/GB18030 encoding, custom delimiters (`\x01`, `|`), `null_format` (`\N`),
//! GZIP/ZSTD/Snappy compression, rolling `max_file_size_mb`, `non_conflict` guard, and
//! temp-directory atomic rename commit.

pub mod ftp;
pub mod sftp;

use crate::ftp::{FtpClient, FtpPathKind, FtpTlsMode};
use crate::sftp::{SftpAuth, SftpClient, SftpPathKind};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;
use uuid::Uuid;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_connector_objectstore::formats::{
    compress_bytes, decompress_bounded, encode_delimited_with_options, encode_jsonl_with_encoding,
    encode_parquet_with_schema_and_compression, estimate_row_record_bytes,
    introspect_parquet_schema, parse_delimited_headers_and_rows_with_options,
    parse_delimited_with_options, parse_delimiter_escapes, parse_jsonl_with_encoding,
    parse_parquet, truncate_delimited_head_sample_with_delim, FileCompression, ObjectFileFormat,
    TextFormatOptions,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

const MAX_TRAVERSE_DIRS: usize = 512;
const INTROSPECT_SAMPLE_BYTES: usize = 64 * 1024;
static FILE_PART_SEQ: AtomicU64 = AtomicU64::new(1);

fn is_ascii_compatible_file_encoding(enc: &str) -> bool {
    let lower = enc.trim().to_ascii_lowercase();
    lower.is_empty()
        || matches!(
            lower.as_str(),
            "utf-8" | "utf8" | "ascii" | "us-ascii" | "latin1" | "iso-8859-1"
        )
}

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
            "ftps" | "ftps_implicit" | "ftpsi" => Self::Ftps,
            "ftp" => Self::Ftp,
            "local" | "file" | "fs" => Self::Local,
            _ => {
                if ds.port == 22 {
                    Self::Sftp
                } else if ds.port == 990 {
                    Self::Ftps
                } else if ds.port == 21 {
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

/// Validates a relative path component against `..` traversal attacks and CR/LF/NUL injection.
fn sanitize_relative_subpath(raw: &str) -> Result<String> {
    if raw.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')) {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 文件路径包含非法的控制字符 (CR/LF/NUL)"
        ));
    }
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

fn normalize_posix_path(path: &str) -> Result<String> {
    if path.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')) {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 文件路径包含非法的控制字符 (CR/LF/NUL)"
        ));
    }
    let mut parts = Vec::new();
    for seg in path.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 文件路径 '{}' 包含非法的 '..' 上级目录跳转",
                path
            ));
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

fn is_posix_under_root(root: &str, candidate: &str) -> bool {
    if root == "/" {
        return candidate.starts_with('/');
    }
    candidate == root
        || candidate
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn resolve_safe_ftp_entry(root_norm: &str, current_dir: &str, entry_name: &str) -> Option<String> {
    if entry_name
        .bytes()
        .any(|b| matches!(b, b'\r' | b'\n' | b'\0'))
    {
        return None;
    }
    if entry_name.split('/').any(|seg| seg == "..") {
        return None;
    }
    let raw_child = if entry_name.starts_with('/') {
        entry_name.to_string()
    } else {
        join_posix_path(current_dir, entry_name)
    };
    let child_norm = normalize_posix_path(&raw_child).ok()?;
    if !is_posix_under_root(root_norm, &child_norm) || child_norm == current_dir {
        return None;
    }
    let base_name = child_norm.rsplit('/').next().unwrap_or("");
    if is_marker_file(base_name) {
        return None;
    }
    Some(child_norm)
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
struct FileTableBuffer {
    rows: Vec<RowRecord>,
    approx_bytes: usize,
    target_schema: Option<TableSchema>,
    staged_renames: Vec<(String, String)>,
    staging_dirs: Vec<String>,
}

#[derive(Debug, Default)]
struct FileWriteBuffer {
    tables: HashMap<String, FileTableBuffer>,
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
    instance_nonce: String,
    write_buf: Arc<tokio::sync::Mutex<FileWriteBuffer>>,
}

impl FileConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let protocol = FileProtocol::parse(ds);
        let raw_base_path = ds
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
        let base_path = match protocol {
            FileProtocol::Local => {
                sftp::validate_safe_local_fs_path(&raw_base_path, "本地 base_path")?;
                raw_base_path
            }
            _ => normalize_posix_path(&raw_base_path)?,
        };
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
        let instance_nonce = Uuid::new_v4().simple().to_string();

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
            instance_nonce,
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
            verify_host_key: self.ds.verify_ssl,
            host_key_fingerprint: self
                .ds
                .extra_config
                .get("host_key_fingerprint")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from),
        }
    }

    fn ftp_tls_mode(&self, port: u16) -> FtpTlsMode {
        if self.protocol != FileProtocol::Ftps {
            return FtpTlsMode::None;
        }
        let raw_proto = self
            .ds
            .protocol
            .as_deref()
            .or_else(|| self.ds.extra_config.get("protocol").and_then(|v| v.as_str()))
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let implicit_cfg = self
            .ds
            .extra_config
            .get("implicit_tls")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if implicit_cfg || port == 990 || matches!(raw_proto.as_str(), "ftps_implicit" | "ftpsi") {
            FtpTlsMode::Implicit
        } else {
            FtpTlsMode::Explicit
        }
    }

    async fn connect_ftp(&self) -> Result<FtpClient> {
        let port = if self.ds.port > 0 { self.ds.port } else { 21 };
        let tls_mode = self.ftp_tls_mode(port);
        FtpClient::connect_with_mode(
            &self.ds.host,
            port,
            &self.ds.username,
            &self.ds.password,
            tls_mode,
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
                encode_parquet_with_schema_and_compression(rows, target_schema, self.compression)?,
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

    /// Resolves a local path (existing or with missing tail segments) to a canonical path
    /// by canonicalizing its deepest existing ancestor and re-appending remaining normal segments.
    async fn resolve_canonical_local_path(p: &Path) -> Result<PathBuf> {
        let mut cur = p.to_path_buf();
        let mut tail: Vec<std::ffi::OsString> = Vec::new();
        loop {
            match tokio::fs::canonicalize(&cur).await {
                Ok(mut canon) => {
                    for seg in tail.into_iter().rev() {
                        canon.push(seg);
                    }
                    return Ok(canon);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let Some(name) = cur.file_name() else {
                        return Err(e).with_context(|| {
                            format!("failed to canonicalize local path '{}'", p.display())
                        });
                    };
                    tail.push(name.to_os_string());
                    if !cur.pop() {
                        return Err(e).with_context(|| {
                            format!("failed to canonicalize local path '{}'", p.display())
                        });
                    }
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("failed to canonicalize local path '{}'", p.display())
                    });
                }
            }
        }
    }

    /// Ensures a local filesystem path resolves strictly inside `self.base_path` (blocking
    /// direct symlinks and ancestor symlinks that escape the configured root).
    async fn ensure_local_path_within_base(&self, candidate: &Path) -> Result<PathBuf> {
        let canon_base = Self::resolve_canonical_local_path(Path::new(&self.base_path)).await?;
        let canon_target = Self::resolve_canonical_local_path(candidate).await?;
        if !canon_target.starts_with(&canon_base) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 本地文件路径 '{}' 解析后越界离开 base_path '{}'",
                candidate.display(),
                self.base_path
            ));
        }
        sftp::validate_safe_local_fs_path(
            &canon_target.to_string_lossy(),
            "本地目标路径",
        )?;
        Ok(canon_target)
    }

    fn is_forbidden_truncate_root(&self, target_dir: &str) -> bool {
        match self.protocol {
            FileProtocol::Local => {
                let trimmed = target_dir.trim();
                trimmed.is_empty() || trimmed == "/" || Path::new(trimmed).parent().is_none()
            }
            _ => normalize_posix_path(target_dir).map_or(true, |p| p == "/"),
        }
    }

    async fn list_data_files(&self, root: &str) -> Result<Vec<String>> {
        self.list_data_files_with_limit(root, MAX_TRAVERSE_DIRS)
            .await
    }

    async fn list_data_files_with_limit(
        &self,
        root: &str,
        max_dirs: usize,
    ) -> Result<Vec<String>> {
        match self.protocol {
            FileProtocol::Local => {
                let p = Path::new(root);
                let lmeta = match tokio::fs::symlink_metadata(p).await {
                    Ok(m) => m,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => {
                        return Err(e)
                            .with_context(|| format!("failed to stat local path '{}'", root))
                    }
                };
                // Verify target stays within base_path even if `root` (or an ancestor) is a symlink.
                let canon_root = self.ensure_local_path_within_base(p).await?;
                if lmeta.file_type().is_symlink() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: 拒绝跟随本地符号链接路径 '{}'",
                        root
                    ));
                }
                if lmeta.is_file() {
                    return Ok(vec![canon_root.to_string_lossy().into_owned()]);
                }
                let mut files = Vec::new();
                let mut stack = vec![canon_root];
                let mut visited = 0usize;
                while let Some(dir) = stack.pop() {
                    if visited >= max_dirs {
                        return Err(anyhow!(
                            "local directory traversal on '{}' exceeded MAX_DIRS limit ({})",
                            root,
                            max_dirs
                        ));
                    }
                    visited += 1;
                    let mut rd = tokio::fs::read_dir(&dir).await?;
                    while let Some(entry) = rd.next_entry().await? {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if is_marker_file(&name) {
                            continue;
                        }
                        let ft = entry.file_type().await?;
                        if ft.is_symlink() {
                            continue;
                        }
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
                let root_norm = normalize_posix_path(root)?;
                let mut client = self.connect_ftp().await?;
                let res = self
                    .list_ftp_files_with_client(&mut client, &root_norm, max_dirs)
                    .await;
                client.quit().await;
                res
            }
            FileProtocol::Sftp => {
                let root_norm = normalize_posix_path(root)?;
                let client = self.connect_sftp().await?;
                let res = self
                    .list_sftp_files_with_client(&client, &root_norm, max_dirs)
                    .await;
                client.close().await;
                res
            }
        }
    }

    async fn list_ftp_files_with_client(
        &self,
        client: &mut FtpClient,
        root_norm: &str,
        max_dirs: usize,
    ) -> Result<Vec<String>> {
        // Distinguish regular file, existing dir, and missing path without guessing on LIST error.
        let kind = match client.mlst(root_norm).await? {
            Some(k) => k,
            None => {
                if client.size(root_norm).await?.is_some() {
                    FtpPathKind::File
                } else if client.cwd(root_norm).await? {
                    FtpPathKind::Dir
                } else {
                    FtpPathKind::NotFound
                }
            }
        };
        match kind {
            FtpPathKind::NotFound => return Ok(Vec::new()),
            FtpPathKind::File => return Ok(vec![root_norm.to_string()]),
            FtpPathKind::Dir => {}
        }

        let mut files = Vec::new();
        let mut stack = vec![root_norm.to_string()];
        let mut visited = 0usize;
        while let Some(dir) = stack.pop() {
            if visited >= max_dirs {
                return Err(anyhow!(
                    "FTP directory traversal on '{}' exceeded MAX_DIRS limit ({})",
                    root_norm,
                    max_dirs
                ));
            }
            visited += 1;
            let entries = client.list_entries(&dir).await?;
            for (name, is_dir) in entries {
                let Some(child) = resolve_safe_ftp_entry(root_norm, &dir, &name) else {
                    warn!(
                        "ignoring unsafe or out-of-root FTP LIST entry '{}' under '{}'",
                        name, root_norm
                    );
                    continue;
                };
                if is_dir {
                    stack.push(child);
                } else {
                    files.push(child);
                }
            }
        }
        files.sort();
        Ok(files)
    }

    async fn list_sftp_files_with_client(
        &self,
        client: &SftpClient,
        root_norm: &str,
        max_dirs: usize,
    ) -> Result<Vec<String>> {
        match client.stat_kind(root_norm).await? {
            SftpPathKind::NotFound | SftpPathKind::Other => return Ok(Vec::new()),
            SftpPathKind::File => return Ok(vec![root_norm.to_string()]),
            SftpPathKind::Dir => {}
        }

        let mut files = Vec::new();
        let mut stack = vec![root_norm.to_string()];
        let mut visited = 0usize;
        while let Some(dir) = stack.pop() {
            if visited >= max_dirs {
                return Err(anyhow!(
                    "SFTP directory traversal on '{}' exceeded MAX_DIRS limit ({})",
                    root_norm,
                    max_dirs
                ));
            }
            visited += 1;
            let entries = client.read_dir(&dir).await?;
            for (name, is_dir, _len) in entries {
                let Some(child) = resolve_safe_ftp_entry(root_norm, &dir, &name) else {
                    warn!(
                        "ignoring unsafe or out-of-root SFTP entry '{}' under '{}'",
                        name, root_norm
                    );
                    continue;
                };
                if is_dir {
                    stack.push(child);
                } else {
                    files.push(child);
                }
            }
        }
        files.sort();
        Ok(files)
    }

    async fn read_raw_local_file(&self, path: &str) -> Result<Vec<u8>> {
        let p = Path::new(path);
        let lmeta = tokio::fs::symlink_metadata(p)
            .await
            .with_context(|| format!("failed to stat local file '{}'", path))?;
        if lmeta.file_type().is_symlink() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 拒绝读取本地符号链接文件 '{}'",
                path
            ));
        }
        let safe_path = self.ensure_local_path_within_base(p).await?;
        let meta = tokio::fs::metadata(&safe_path)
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
        tokio::fs::read(&safe_path)
            .await
            .with_context(|| format!("failed to read local file '{}'", path))
    }

    async fn read_local_file_head_sample(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Vec<u8>, bool)> {
        use tokio::io::AsyncReadExt;

        let p = Path::new(path);
        let lmeta = tokio::fs::symlink_metadata(p)
            .await
            .with_context(|| format!("failed to stat local file '{}'", path))?;
        if lmeta.file_type().is_symlink() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 拒绝读取本地符号链接文件 '{}'",
                path
            ));
        }
        let safe_path = self.ensure_local_path_within_base(p).await?;
        let meta = tokio::fs::metadata(&safe_path)
            .await
            .with_context(|| format!("failed to stat local file '{}'", path))?;
        let total_len = meta.len() as usize;
        let to_read = total_len.min(max_bytes);
        let mut f = tokio::fs::File::open(&safe_path)
            .await
            .with_context(|| format!("failed to open local file '{}'", path))?;
        let mut buf = vec![0u8; to_read];
        let mut read_so_far = 0usize;
        while read_so_far < to_read {
            let n = f.read(&mut buf[read_so_far..]).await?;
            if n == 0 {
                break;
            }
            read_so_far += n;
        }
        buf.truncate(read_so_far);
        Ok((buf, total_len > read_so_far))
    }

    async fn read_raw_file(&self, path: &str) -> Result<Vec<u8>> {
        match self.protocol {
            FileProtocol::Local => self.read_raw_local_file(path).await,
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = self.connect_ftp().await?;
                let res = client.retr(path, self.max_object_bytes).await;
                client.quit().await;
                res
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let res = client.read_file(path, self.max_object_bytes).await;
                client.close().await;
                res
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
        let file_name = format!("part_{}_{}_{:06}.{}", ts, self.instance_nonce, seq, ext);
        let stg_dir_name = format!("_rcdc_tmp_{}", self.instance_nonce);

        match self.protocol {
            FileProtocol::Local => {
                let dir_pb = self.ensure_local_path_within_base(Path::new(target_dir)).await?;
                if let Ok(lm) = tokio::fs::symlink_metadata(Path::new(target_dir)).await {
                    if lm.file_type().is_symlink() {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: 拒绝写入本地符号链接目录 '{}'",
                            target_dir
                        ));
                    }
                }
                tokio::fs::create_dir_all(&dir_pb).await?;
                let final_path = dir_pb.join(&file_name);
                if self.staging_commit {
                    let stg_dir = dir_pb.join(&stg_dir_name);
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
                let res = async {
                    client.mkdir_all(target_dir).await?;
                    let final_path = join_posix_path(target_dir, &file_name);
                    if self.staging_commit {
                        let stg_dir = join_posix_path(target_dir, &stg_dir_name);
                        client.mkdir_all(&stg_dir).await?;
                        let stg_path = join_posix_path(&stg_dir, &file_name);
                        client.stor(&stg_path, &payload).await?;
                        Ok((bytes_written, Some((stg_dir, stg_path, final_path))))
                    } else {
                        client.stor(&final_path, &payload).await?;
                        Ok((bytes_written, None))
                    }
                }
                .await;
                client.quit().await;
                res
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let res = async {
                    client.mkdir_all(target_dir).await?;
                    let final_path = join_posix_path(target_dir, &file_name);
                    if self.staging_commit {
                        let stg_dir = join_posix_path(target_dir, &stg_dir_name);
                        client.mkdir_all(&stg_dir).await?;
                        let stg_path = join_posix_path(&stg_dir, &file_name);
                        client.write_file(&stg_path, &payload).await?;
                        Ok((bytes_written, Some((stg_dir, stg_path, final_path))))
                    } else {
                        client.write_file(&final_path, &payload).await?;
                        Ok((bytes_written, None))
                    }
                }
                .await;
                client.close().await;
                res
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

/// Unidirectional type widening for schema inference across sampled rows (never narrows `string` -> `bigint`).
fn widen_inferred_sql_type(existing: &str, next: &'static str) -> &'static str {
    if existing == next {
        return next;
    }
    match (existing, next) {
        ("bigint", "double") | ("double", "bigint") => "double",
        ("bigint", "decimal") | ("decimal", "bigint") => "decimal",
        ("decimal", "double") | ("double", "decimal") => "double",
        _ => "string",
    }
}

fn infer_columns_from_rows_and_headers(
    headers: Vec<String>,
    rows: &[RowRecord],
) -> Vec<ColumnSchema> {
    let mut cols: Vec<ColumnSchema> = Vec::new();
    let mut seen_non_null: Vec<bool> = Vec::new();
    for h in headers {
        let mut col = ColumnSchema::from_raw_type(h, "string");
        col.nullable = true;
        cols.push(col);
        seen_non_null.push(false);
    }
    for r in rows.iter().take(100) {
        for (c, v) in r.columns.iter().zip(r.values.iter()) {
            let is_non_null = !v.is_null();
            if let Some(pos) = cols.iter().position(|x| x.name == *c) {
                if is_non_null {
                    let next_ty = infer_cell_sql_type(v);
                    if !seen_non_null[pos] {
                        cols[pos].data_type = next_ty.to_string();
                        cols[pos].raw_column_type = next_ty.to_string();
                        seen_non_null[pos] = true;
                    } else {
                        let widened = widen_inferred_sql_type(&cols[pos].data_type, next_ty);
                        cols[pos].data_type = widened.to_string();
                        cols[pos].raw_column_type = widened.to_string();
                    }
                }
            } else {
                let dt = if is_non_null {
                    infer_cell_sql_type(v)
                } else {
                    "string"
                };
                let mut col = ColumnSchema::from_raw_type(c, dt);
                col.nullable = true;
                cols.push(col);
                seen_non_null.push(is_non_null);
            }
        }
    }
    cols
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
                let res = client.pwd().await.map(|_| ());
                client.quit().await;
                res
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let res = client.canonicalize(".").await.map(|_| ());
                client.close().await;
                res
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
                let lmeta = match tokio::fs::symlink_metadata(p).await {
                    Ok(m) => m,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => {
                        return Err(e)
                            .with_context(|| format!("failed to stat local directory '{}'", dir))
                    }
                };
                if lmeta.file_type().is_symlink() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: 拒绝通过本地符号链接列举目录 '{}'",
                        dir
                    ));
                }
                let canon_dir = self.ensure_local_path_within_base(p).await?;
                let mut out = Vec::new();
                let mut rd = tokio::fs::read_dir(&canon_dir).await?;
                while let Some(e) = rd.next_entry().await? {
                    if e.file_type().await.is_ok_and(|ft| ft.is_symlink()) {
                        continue;
                    }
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
                let res = async {
                    if !client.cwd(&dir).await? {
                        return Ok(Vec::new());
                    }
                    let entries = client.list_entries(&dir).await?;
                    let mut out: Vec<String> = entries
                        .into_iter()
                        .map(|(n, _)| n)
                        .filter(|n| !is_marker_file(n))
                        .collect();
                    out.sort();
                    Ok(out)
                }
                .await;
                client.quit().await;
                res
            }
            FileProtocol::Sftp => {
                let client = self.connect_sftp().await?;
                let res = async {
                    if client.stat_kind(&dir).await? != SftpPathKind::Dir {
                        return Ok(Vec::new());
                    }
                    let entries = client.read_dir(&dir).await?;
                    let mut out: Vec<String> = entries
                        .into_iter()
                        .map(|(n, _, _)| n)
                        .filter(|n| !is_marker_file(n))
                        .collect();
                    out.sort();
                    Ok(out)
                }
                .await;
                client.close().await;
                res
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
        let first = first.clone();
        let fmt = ObjectFileFormat::detect(self.configured_format.as_deref(), &first);
        let is_compressed =
            FileCompression::detect_from_key_and_magic(&first, &[]) != FileCompression::None;
        let utf8_safe = is_ascii_compatible_file_encoding(&self.encoding);
        let can_head_sample = self.protocol == FileProtocol::Local
            && !is_compressed
            && utf8_safe
            && match fmt {
                ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                    let default_delim = if fmt == ObjectFileFormat::Tsv { "\t" } else { "," };
                    let opts = self.text_format_options(default_delim);
                    opts.field_delimiter.len() == 1
                        && (opts.line_delimiter == "\n" || opts.line_delimiter == "\r\n")
                }
                ObjectFileFormat::Jsonl => true,
                ObjectFileFormat::Parquet => false,
            };

        let (raw, was_truncated) = if can_head_sample {
            let (mut sample, truncated) = self
                .read_local_file_head_sample(&first, INTROSPECT_SAMPLE_BYTES)
                .await?;
            if truncated {
                if FileCompression::detect_from_key_and_magic(&first, &sample)
                    != FileCompression::None
                {
                    (self.read_raw_file(&first).await?, false)
                } else {
                    match fmt {
                        ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                            let default_delim = if fmt == ObjectFileFormat::Tsv {
                                "\t"
                            } else {
                                ","
                            };
                            let delim_byte = self
                                .text_format_options(default_delim)
                                .field_delimiter
                                .as_bytes()[0];
                            if let Some(cut) =
                                truncate_delimited_head_sample_with_delim(&sample, delim_byte)
                            {
                                sample.truncate(cut);
                                (sample, true)
                            } else {
                                (self.read_raw_file(&first).await?, false)
                            }
                        }
                        _ => {
                            if let Some(last_nl) = sample.iter().rposition(|&b| b == b'\n') {
                                sample.truncate(last_nl + 1);
                                (sample, true)
                            } else {
                                (self.read_raw_file(&first).await?, false)
                            }
                        }
                    }
                }
            } else {
                (sample, false)
            }
        } else {
            (self.read_raw_file(&first).await?, false)
        };

        let max_uncompressed = self.max_object_bytes as u64;
        let encoding = self.encoding.clone();
        let csv_opts = self.text_format_options(",");
        let tsv_opts = self.text_format_options("\t");
        let file_for_decode = first.clone();

        let decode_schema = move |bytes: Vec<u8>| -> Result<(Vec<ColumnSchema>, bool)> {
            if bytes.is_empty() {
                return Ok((Vec::new(), false));
            }
            match fmt {
                ObjectFileFormat::Parquet => {
                    let cols = introspect_parquet_schema(bytes)?;
                    Ok((cols, true))
                }
                ObjectFileFormat::Csv => {
                    let data = decompress_bounded(&file_for_decode, bytes, max_uncompressed)?;
                    let (headers, rows) =
                        parse_delimited_headers_and_rows_with_options(&data, &csv_opts)?;
                    let has_rows = !rows.is_empty();
                    Ok((infer_columns_from_rows_and_headers(headers, &rows), has_rows))
                }
                ObjectFileFormat::Tsv => {
                    let data = decompress_bounded(&file_for_decode, bytes, max_uncompressed)?;
                    let (headers, rows) =
                        parse_delimited_headers_and_rows_with_options(&data, &tsv_opts)?;
                    let has_rows = !rows.is_empty();
                    Ok((infer_columns_from_rows_and_headers(headers, &rows), has_rows))
                }
                ObjectFileFormat::Jsonl => {
                    let data = decompress_bounded(&file_for_decode, bytes, max_uncompressed)?;
                    let rows = parse_jsonl_with_encoding(&data, &encoding)?;
                    let has_rows = !rows.is_empty();
                    Ok((infer_columns_from_rows_and_headers(Vec::new(), &rows), has_rows))
                }
            }
        };

        let (mut cols, has_rows) = tokio::task::spawn_blocking({
            let f = decode_schema.clone();
            move || f(raw)
        })
        .await
        .map_err(|e| anyhow!("file introspect worker panicked: {}", e))??;

        if !has_rows && was_truncated {
            let full_raw = self.read_raw_file(&first).await?;
            let (full_cols, _) = tokio::task::spawn_blocking(move || decode_schema(full_raw))
                .await
                .map_err(|e| anyhow!("file introspect worker panicked: {}", e))??;
            cols = full_cols;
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
        if spec.files.is_empty() {
            return Ok(0);
        }
        let chunk_sz = batch_size.max(1);
        let mut buf = Vec::with_capacity(batch_size.clamp(1, 10_000));
        let mut total = 0u64;

        // Reuse a single remote FTP/SFTP session across all files in this split and always close cleanly.
        let mut ftp_client = match self.protocol {
            FileProtocol::Ftp | FileProtocol::Ftps => Some(self.connect_ftp().await?),
            _ => None,
        };
        let sftp_client = match self.protocol {
            FileProtocol::Sftp => Some(self.connect_sftp().await?),
            _ => None,
        };

        let result: Result<u64> = async {
            for fpath in &spec.files {
                let raw = match self.protocol {
                    FileProtocol::Local => self.read_raw_local_file(fpath).await?,
                    FileProtocol::Ftp | FileProtocol::Ftps => {
                        ftp_client
                            .as_mut()
                            .expect("FTP client connected")
                            .retr(fpath, self.max_object_bytes)
                            .await?
                    }
                    FileProtocol::Sftp => {
                        sftp_client
                            .as_ref()
                            .expect("SFTP client connected")
                            .read_file(fpath, self.max_object_bytes)
                            .await?
                    }
                };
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
                    if buf.len() >= chunk_sz {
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
        .await;

        if let Some(client) = ftp_client {
            client.quit().await;
        }
        if let Some(client) = sftp_client {
            client.close().await;
        }
        result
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
            let existing = self.list_data_files(&target_dir).await?;
            if !existing.is_empty() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 文件目标路径 '{}' 已存在 {} 个数据文件，write_conflict_mode=non_conflict 拒绝覆盖写入",
                    target_dir,
                    existing.len()
                ));
            }
        } else if truncate_before_write || self.write_conflict_mode == "truncate" {
            if self.is_forbidden_truncate_root(&target_dir) {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 禁止对根目录 '{}' 执行清空/覆盖 (truncate) 操作",
                    target_dir
                ));
            }
            let existing = self.list_data_files(&target_dir).await?;
            if !existing.is_empty() {
                match self.protocol {
                    FileProtocol::Local => {
                        for f in existing {
                            let safe_f = self.ensure_local_path_within_base(Path::new(&f)).await?;
                            match tokio::fs::remove_file(&safe_f).await {
                                Ok(()) => {}
                                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                                Err(e) => {
                                    return Err(e).with_context(|| {
                                        format!("failed to delete local file '{}' during truncate", f)
                                    });
                                }
                            }
                        }
                    }
                    FileProtocol::Ftp | FileProtocol::Ftps => {
                        let mut client = self.connect_ftp().await?;
                        let res = async {
                            for f in existing {
                                client.delete_file(&f).await?;
                            }
                            Ok::<(), anyhow::Error>(())
                        }
                        .await;
                        client.quit().await;
                        res?;
                    }
                    FileProtocol::Sftp => {
                        let client = self.connect_sftp().await?;
                        let res = async {
                            for f in existing {
                                client.remove_file(&f).await?;
                            }
                            Ok::<(), anyhow::Error>(())
                        }
                        .await;
                        client.close().await;
                        res?;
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
                let entry = guard.tables.entry(target_dir.clone()).or_default();
                if entry.target_schema.is_none() {
                    entry.target_schema = target_schema.cloned();
                }
                for r in rows {
                    entry.approx_bytes = entry
                        .approx_bytes
                        .saturating_add(estimate_row_record_bytes(&r));
                    entry.rows.push(r);
                }
                if entry.approx_bytes >= self.max_file_size_bytes {
                    let drained = std::mem::take(&mut entry.rows);
                    entry.approx_bytes = 0;
                    flush_rows = Some((drained, entry.target_schema.clone()));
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
                    let entry = guard.tables.entry(target_dir).or_default();
                    entry.staged_renames.push((stg_path, final_path));
                    if !entry.staging_dirs.contains(&stg_dir) {
                        entry.staging_dirs.push(stg_dir);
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
            let entry = guard.tables.entry(target_dir).or_default();
            entry.staged_renames.push((stg_path, final_path));
            if !entry.staging_dirs.contains(&stg_dir) {
                entry.staging_dirs.push(stg_dir);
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
        let mut table_buf = {
            let mut guard = self.write_buf.lock().await;
            guard.tables.remove(&target_dir).unwrap_or_default()
        };
        if !table_buf.rows.is_empty() {
            match self
                .flush_rows_part(
                    &target_dir,
                    &table_buf.rows,
                    table_buf.target_schema.as_ref(),
                )
                .await
            {
                Ok((_, staged)) => {
                    table_buf.rows.clear();
                    table_buf.approx_bytes = 0;
                    if let Some((stg_dir, stg_path, final_path)) = staged {
                        table_buf.staged_renames.push((stg_path, final_path));
                        if !table_buf.staging_dirs.contains(&stg_dir) {
                            table_buf.staging_dirs.push(stg_dir);
                        }
                    }
                }
                Err(e) => {
                    let mut guard = self.write_buf.lock().await;
                    let entry = guard.tables.entry(target_dir).or_default();
                    let newer_rows = std::mem::take(&mut entry.rows);
                    table_buf.rows.extend(newer_rows);
                    table_buf.approx_bytes = table_buf
                        .approx_bytes
                        .saturating_add(entry.approx_bytes);
                    table_buf.staged_renames.append(&mut entry.staged_renames);
                    for d in entry.staging_dirs.drain(..) {
                        if !table_buf.staging_dirs.contains(&d) {
                            table_buf.staging_dirs.push(d);
                        }
                    }
                    *entry = table_buf;
                    return Err(e);
                }
            }
        }
        let renames = std::mem::take(&mut table_buf.staged_renames);
        let stg_dirs = std::mem::take(&mut table_buf.staging_dirs);
        if renames.is_empty() && stg_dirs.is_empty() {
            return Ok(());
        }
        let restore_remaining = |write_buf: &Arc<tokio::sync::Mutex<FileWriteBuffer>>,
                                 target_dir: String,
                                 remaining_renames: Vec<(String, String)>,
                                 stg_dirs: Vec<String>,
                                 target_schema: Option<TableSchema>| {
            let wb = write_buf.clone();
            async move {
                let mut guard = wb.lock().await;
                let entry = guard.tables.entry(target_dir).or_default();
                let mut merged = remaining_renames;
                merged.append(&mut entry.staged_renames);
                entry.staged_renames = merged;
                for d in stg_dirs {
                    if !entry.staging_dirs.contains(&d) {
                        entry.staging_dirs.push(d);
                    }
                }
                if entry.target_schema.is_none() {
                    entry.target_schema = target_schema;
                }
            }
        };
        match self.protocol {
            FileProtocol::Local => {
                for (idx, (src, dst)) in renames.iter().enumerate() {
                    let step = async {
                        let safe_src = self.ensure_local_path_within_base(Path::new(src)).await?;
                        let safe_dst = self.ensure_local_path_within_base(Path::new(dst)).await?;
                        tokio::fs::rename(&safe_src, &safe_dst).await?;
                        Ok::<(), anyhow::Error>(())
                    }
                    .await;
                    if let Err(e) = step {
                        restore_remaining(
                            &self.write_buf,
                            target_dir,
                            renames[idx..].to_vec(),
                            stg_dirs,
                            table_buf.target_schema,
                        )
                        .await;
                        return Err(e);
                    }
                }
                for dir in stg_dirs {
                    if let Ok(safe_dir) = self.ensure_local_path_within_base(Path::new(&dir)).await {
                        let _ = tokio::fs::remove_dir_all(&safe_dir).await;
                    }
                }
            }
            FileProtocol::Ftp | FileProtocol::Ftps => {
                let mut client = match self.connect_ftp().await {
                    Ok(c) => c,
                    Err(e) => {
                        restore_remaining(
                            &self.write_buf,
                            target_dir,
                            renames,
                            stg_dirs,
                            table_buf.target_schema,
                        )
                        .await;
                        return Err(e);
                    }
                };
                let mut failed_idx: Option<(usize, anyhow::Error)> = None;
                for (idx, (src, dst)) in renames.iter().enumerate() {
                    if let Err(e) = client.rename(src, dst).await {
                        failed_idx = Some((idx, e));
                        break;
                    }
                }
                if let Some((idx, e)) = failed_idx {
                    client.quit().await;
                    restore_remaining(
                        &self.write_buf,
                        target_dir,
                        renames[idx..].to_vec(),
                        stg_dirs,
                        table_buf.target_schema,
                    )
                    .await;
                    return Err(e);
                }
                for dir in stg_dirs {
                    let _ = client.remove_dir(&dir).await;
                }
                client.quit().await;
            }
            FileProtocol::Sftp => {
                let client = match self.connect_sftp().await {
                    Ok(c) => c,
                    Err(e) => {
                        restore_remaining(
                            &self.write_buf,
                            target_dir,
                            renames,
                            stg_dirs,
                            table_buf.target_schema,
                        )
                        .await;
                        return Err(e);
                    }
                };
                let mut failed_idx: Option<(usize, anyhow::Error)> = None;
                for (idx, (src, dst)) in renames.iter().enumerate() {
                    if let Err(e) = client.rename(src, dst).await {
                        failed_idx = Some((idx, e));
                        break;
                    }
                }
                if let Some((idx, e)) = failed_idx {
                    client.close().await;
                    restore_remaining(
                        &self.write_buf,
                        target_dir,
                        renames[idx..].to_vec(),
                        stg_dirs,
                        table_buf.target_schema,
                    )
                    .await;
                    return Err(e);
                }
                for dir in stg_dirs {
                    let _ = client.remove_dir(&dir).await;
                }
                client.close().await;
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

    #[test]
    fn file1_file2_file8_protocol_port990_subpath_control_chars_and_sftp_auth_wiring() {
        // FILE-2: reject CR/LF/NUL in sanitize_relative_subpath
        assert!(sanitize_relative_subpath("safe/sub_dir").is_ok());
        assert!(sanitize_relative_subpath("bad\r\nDELE x").is_err());
        assert!(sanitize_relative_subpath("bad\nline").is_err());
        assert!(sanitize_relative_subpath("bad\0nul").is_err());

        // FILE-8: port 990 maps cleanly to Ftps (implicit TLS), never plaintext Ftp
        let ds_990 = DataSourceSpec {
            id: 10,
            name: "implicit_ftps".into(),
            engine_type: EngineType::File,
            protocol: None,
            host: "ftps.example.com".into(),
            port: 990,
            http_port: None,
            database: "/".into(),
            username: String::new(),
            password: String::new(),
            verify_ssl: true,
            extra_config: BTreeMap::new(),
        };
        assert_eq!(FileProtocol::parse(&ds_990), FileProtocol::Ftps);
        let conn_990 = FileConnector::new(&ds_990, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(conn_990.ftp_tls_mode(990), FtpTlsMode::Implicit);

        // FILE-1: sftp_auth propagates verify_ssl and host_key_fingerprint
        let mut sftp_extra = BTreeMap::new();
        sftp_extra.insert(
            "host_key_fingerprint".into(),
            serde_json::json!("SHA256:testfp123"),
        );
        let ds_sftp = DataSourceSpec {
            id: 11,
            name: "sftp_cfg".into(),
            engine_type: EngineType::File,
            protocol: Some("sftp".into()),
            host: "sftp.example.com".into(),
            port: 22,
            http_port: None,
            database: "/".into(),
            username: "u".into(),
            password: "p".into(),
            verify_ssl: true,
            extra_config: sftp_extra,
        };
        let conn_sftp = FileConnector::new(&ds_sftp, &EffectiveAdvancedParams::default()).unwrap();
        let auth = conn_sftp.sftp_auth();
        assert!(auth.verify_host_key);
        assert_eq!(auth.host_key_fingerprint.as_deref(), Some("SHA256:testfp123"));

        // FILE-8: resolve_safe_ftp_entry blocks `..` and out-of-root absolute paths
        assert!(resolve_safe_ftp_entry("/data", "/data", "../secret.csv").is_none());
        assert!(resolve_safe_ftp_entry("/data", "/data", "/etc/passwd").is_none());
        assert!(resolve_safe_ftp_entry("/data", "/data", "/data_evil/a.csv").is_none());
        assert!(resolve_safe_ftp_entry("/data", "/data", "/data").is_none());
        assert_eq!(
            resolve_safe_ftp_entry("/data", "/data", "my file 1.csv").as_deref(),
            Some("/data/my file 1.csv")
        );
    }

    #[tokio::test]
    async fn file8_multitable_write_buffer_isolation_nonce_and_dir_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut extra = BTreeMap::new();
        extra.insert(
            "base_path".into(),
            serde_json::json!(dir.path().to_string_lossy()),
        );
        extra.insert("file_format".into(), serde_json::json!("jsonl"));
        extra.insert("max_file_size_mb".into(), serde_json::json!(1));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 2,
            name: "local_multi".into(),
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
        let conn1 = FileConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let conn2 = FileConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_ne!(conn1.instance_nonce, conn2.instance_nonce);

        let res_a = ResourceId::new("_default", "tbl_a");
        let res_b = ResourceId::new("_default", "tbl_b");
        conn1
            .write_batch(
                &res_a,
                &[(
                    DmlOp::Insert,
                    RowRecord {
                        columns: vec!["k".into()],
                        values: vec![CellValue::String("val_a".into())],
                    },
                )],
                WriteMode::Append,
                None,
                false,
            )
            .await
            .unwrap();
        conn1
            .write_batch(
                &res_b,
                &[(
                    DmlOp::Insert,
                    RowRecord {
                        columns: vec!["k".into()],
                        values: vec![CellValue::String("val_b".into())],
                    },
                )],
                WriteMode::Append,
                None,
                false,
            )
            .await
            .unwrap();

        // Finalize only tbl_a: tbl_a contains only val_a with instance_nonce in filename; tbl_b untouched
        conn1.finalize_target(&res_a, None).await.unwrap();
        let a_files = conn1
            .list_data_files(&conn1.resolve_target_path(&res_a).unwrap())
            .await
            .unwrap();
        let b_files = conn1
            .list_data_files(&conn1.resolve_target_path(&res_b).unwrap())
            .await
            .unwrap();
        assert_eq!(a_files.len(), 1);
        assert!(a_files[0].contains(&conn1.instance_nonce));
        let a_text = std::fs::read_to_string(&a_files[0]).unwrap();
        assert!(a_text.contains("val_a"));
        assert!(!a_text.contains("val_b"));
        assert!(b_files.is_empty());

        // Finalize tbl_b
        conn1.finalize_target(&res_b, None).await.unwrap();
        let b_files = conn1
            .list_data_files(&conn1.resolve_target_path(&res_b).unwrap())
            .await
            .unwrap();
        assert_eq!(b_files.len(), 1);
        let b_text = std::fs::read_to_string(&b_files[0]).unwrap();
        assert!(b_text.contains("val_b"));
        assert!(!b_text.contains("val_a"));

        // Local directory traversal exceeding max_dirs returns Err
        let err = conn1
            .list_data_files_with_limit(dir.path().to_str().unwrap(), 2)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("MAX_DIRS"));
    }

    #[tokio::test]
    async fn file4_file5_file7_file8_ftp_end_to_end_missing_dir_pasv_host_rmd_and_single_session() {
        use std::collections::{BTreeMap as StdBTreeMap, BTreeSet};
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        #[derive(Default)]
        struct MockFtpState {
            dirs: BTreeSet<String>,
            files: StdBTreeMap<String, Vec<u8>>,
            rmd_calls: Vec<String>,
            fail_dele: bool,
        }

        let state = Arc::new(Mutex::new(MockFtpState {
            dirs: BTreeSet::from(["/".into(), "/exports".into()]),
            files: StdBTreeMap::from([
                ("/exports/f1.csv".into(), b"id,name\n1,alice\n".to_vec()),
                (
                    "/exports/my report 2.csv".into(),
                    b"id,name\n2,bob\n".to_vec(),
                ),
            ]),
            rmd_calls: Vec::new(),
            fail_dele: false,
        }));
        let conn_count = Arc::new(AtomicUsize::new(0));

        let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ctrl_port = ctrl_listener.local_addr().unwrap().port();
        let st_srv = state.clone();
        let cnt_srv = conn_count.clone();

        tokio::spawn(async move {
            while let Ok((sock, _)) = ctrl_listener.accept().await {
                cnt_srv.fetch_add(1, Ordering::SeqCst);
                let st = st_srv.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(sock);
                    if reader
                        .get_mut()
                        .write_all(b"220 Mock FTP \xff Ready\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let mut pending_dl: Option<TcpListener> = None;
                    let mut pending_rnfr: Option<String> = None;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let cmd = line.trim();
                        if cmd.starts_with("USER ") {
                            let _ = reader.get_mut().write_all(b"331 Pass\r\n").await;
                        } else if cmd.starts_with("PASS ") {
                            let _ = reader.get_mut().write_all(b"230 OK\r\n").await;
                        } else if cmd == "TYPE I" {
                            let _ = reader.get_mut().write_all(b"200 OK\r\n").await;
                        } else if cmd == "EPSV" {
                            // Force PASV path to verify FILE-5 ignores bogus PASV IP and uses control host
                            let _ = reader.get_mut().write_all(b"502 EPSV unsupported\r\n").await;
                        } else if cmd == "PASV" {
                            let dl = TcpListener::bind("127.0.0.1:0").await.unwrap();
                            let dp = dl.local_addr().unwrap().port();
                            pending_dl = Some(dl);
                            // Advertise unreachable NAT IP 10.255.255.1; client MUST connect to 127.0.0.1
                            let resp = format!(
                                "227 Entering Passive Mode (10,255,255,1,{},{})\r\n",
                                dp / 256,
                                dp % 256
                            );
                            let _ = reader.get_mut().write_all(resp.as_bytes()).await;
                        } else if let Some(path) = cmd.strip_prefix("MLST ") {
                            let _ = reader.get_mut().write_all(b"502 MLST unsupported\r\n").await;
                            let _ = path;
                        } else if let Some(path) = cmd.strip_prefix("SIZE ") {
                            let sz = st.lock().unwrap().files.get(path).map(|b| b.len());
                            if let Some(n) = sz {
                                let _ = reader
                                    .get_mut()
                                    .write_all(format!("213 {}\r\n", n).as_bytes())
                                    .await;
                            } else {
                                let _ = reader.get_mut().write_all(b"550 Not a file\r\n").await;
                            }
                        } else if let Some(path) = cmd.strip_prefix("CWD ") {
                            let exists = st.lock().unwrap().dirs.contains(path);
                            if exists {
                                let _ = reader.get_mut().write_all(b"250 CWD OK\r\n").await;
                            } else {
                                let _ = reader.get_mut().write_all(b"550 No such dir\r\n").await;
                            }
                        } else if let Some(path) = cmd.strip_prefix("LIST ") {
                            let listing = {
                                let g = st.lock().unwrap();
                                if !g.dirs.contains(path) {
                                    None
                                } else {
                                    let prefix = if path == "/" {
                                        "/".to_string()
                                    } else {
                                        format!("{}/", path)
                                    };
                                    let mut lines = Vec::new();
                                    // Inject unsafe out-of-root and traversal lines to verify filtering
                                    lines.push("-rw-r--r-- 1 u g 10 Jan 01 00:00 ../evil.csv".to_string());
                                    lines.push("-rw-r--r-- 1 u g 10 Jan 01 00:00 /etc/passwd".to_string());
                                    for (f, data) in &g.files {
                                        if let Some(rest) = f.strip_prefix(&prefix) {
                                            if !rest.contains('/') {
                                                lines.push(format!(
                                                    "-rw-r--r-- 1 user grp {} Jan  5 12:00 {}",
                                                    data.len(),
                                                    rest
                                                ));
                                            }
                                        }
                                    }
                                    Some(lines.join("\r\n") + "\r\n")
                                }
                            };
                            if let Some(body) = listing {
                                let _ = reader.get_mut().write_all(b"150 Opening\r\n").await;
                                if let Some(dl) = pending_dl.take() {
                                    let (mut ds, _) = dl.accept().await.unwrap();
                                    let _ = ds.write_all(body.as_bytes()).await;
                                    let _ = ds.shutdown().await;
                                }
                                let _ = reader.get_mut().write_all(b"226 Done\r\n").await;
                            } else {
                                let _ = reader.get_mut().write_all(b"550 Not found\r\n").await;
                            }
                        } else if let Some(path) = cmd.strip_prefix("RETR ") {
                            let data = st.lock().unwrap().files.get(path).cloned();
                            if let Some(bytes) = data {
                                let _ = reader.get_mut().write_all(b"150 Opening\r\n").await;
                                if let Some(dl) = pending_dl.take() {
                                    let (mut ds, _) = dl.accept().await.unwrap();
                                    let _ = ds.write_all(&bytes).await;
                                    let _ = ds.shutdown().await;
                                }
                                let _ = reader.get_mut().write_all(b"226 Done\r\n").await;
                            } else {
                                let _ = reader.get_mut().write_all(b"550 No file\r\n").await;
                            }
                        } else if let Some(path) = cmd.strip_prefix("STOR ") {
                            let _ = reader.get_mut().write_all(b"150 Opening\r\n").await;
                            if let Some(dl) = pending_dl.take() {
                                let (mut ds, _) = dl.accept().await.unwrap();
                                let mut buf = Vec::new();
                                let _ = ds.read_to_end(&mut buf).await;
                                st.lock().unwrap().files.insert(path.to_string(), buf);
                            }
                            let _ = reader.get_mut().write_all(b"226 Done\r\n").await;
                        } else if let Some(path) = cmd.strip_prefix("MKD ") {
                            st.lock().unwrap().dirs.insert(path.to_string());
                            let _ = reader.get_mut().write_all(b"257 Created\r\n").await;
                        } else if let Some(path) = cmd.strip_prefix("RNFR ") {
                            pending_rnfr = Some(path.to_string());
                            let _ = reader.get_mut().write_all(b"350 Ready\r\n").await;
                        } else if let Some(dst) = cmd.strip_prefix("RNTO ") {
                            if let Some(src) = pending_rnfr.take() {
                                let mut g = st.lock().unwrap();
                                if let Some(b) = g.files.remove(&src) {
                                    g.files.insert(dst.to_string(), b);
                                }
                            }
                            let _ = reader.get_mut().write_all(b"250 Renamed\r\n").await;
                        } else if let Some(path) = cmd.strip_prefix("RMD ") {
                            {
                                let mut g = st.lock().unwrap();
                                g.dirs.remove(path);
                                g.rmd_calls.push(path.to_string());
                            }
                            let _ = reader.get_mut().write_all(b"250 Removed\r\n").await;
                        } else if let Some(path) = cmd.strip_prefix("DELE ") {
                            let failed = {
                                let mut g = st.lock().unwrap();
                                if g.fail_dele {
                                    true
                                } else {
                                    g.files.remove(path);
                                    false
                                }
                            };
                            if failed {
                                let _ = reader.get_mut().write_all(b"450 Permission denied\r\n").await;
                            } else {
                                let _ = reader.get_mut().write_all(b"250 Deleted\r\n").await;
                            }
                        } else if cmd == "QUIT" {
                            let _ = reader.get_mut().write_all(b"221 Bye\r\n").await;
                            break;
                        } else {
                            let _ = reader.get_mut().write_all(b"200 OK\r\n").await;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/"));
        extra.insert("file_format".into(), serde_json::json!("csv"));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 3,
            name: "mock_ftp".into(),
            engine_type: EngineType::File,
            protocol: Some("ftp".into()),
            host: "127.0.0.1".into(),
            port: ctrl_port,
            http_port: None,
            database: "/".into(),
            username: "u".into(),
            password: "p".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = FileConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // FILE-4: missing directory returns empty vec (never [dir]!)
        assert!(conn.list_data_files("/does_not_exist").await.unwrap().is_empty());

        // FILE-4 + FILE-5 + FILE-6 + FILE-8: lists files with spaces, filters out `../evil.csv` and `/etc/passwd`,
        // and connects to 127.0.0.1 ignoring advertised PASV IP 10.255.255.1!
        let files = conn.list_data_files("/exports").await.unwrap();
        assert_eq!(
            files,
            vec![
                "/exports/f1.csv".to_string(),
                "/exports/my report 2.csv".to_string()
            ]
        );

        // Single regular file path works via SIZE probe
        assert_eq!(
            conn.list_data_files("/exports/f1.csv").await.unwrap(),
            vec!["/exports/f1.csv".to_string()]
        );

        // FILE-8: read_split reuses ONE FTP connection for both files in the split!
        let splits = conn
            .plan_splits(&ResourceId::new("_default", "exports"), None, None, 1)
            .await
            .unwrap();
        assert_eq!(splits.len(), 1);
        let before_conns = conn_count.load(Ordering::SeqCst);
        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let c_ref = collected.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |b: Vec<RowRecord>| {
            let c = c_ref.clone();
            Box::pin(async move {
                c.lock().unwrap().extend(b);
                Ok(())
            })
        });
        let read_rows = conn
            .read_split(&ResourceId::new("_default", "exports"), &[], &splits[0], 10, &mut cb)
            .await
            .unwrap();
        assert_eq!(read_rows, 2);
        assert_eq!(
            conn_count.load(Ordering::SeqCst) - before_conns,
            1,
            "read_split must reuse a single FTP connection across all files in a split"
        );

        // FILE-8: staging commit + finalize_target removes staging dir via RMD
        let write_res = ResourceId::new("_default", "out");
        conn.write_batch(
            &write_res,
            &[(
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into()],
                    values: vec![CellValue::Int(42)],
                },
            )],
            WriteMode::Append,
            None,
            false,
        )
        .await
        .unwrap();
        conn.finalize_target(&write_res, None).await.unwrap();
        {
            let g = state.lock().unwrap();
            assert!(
                g.rmd_calls
                    .iter()
                    .any(|d| d.contains(&format!("_rcdc_tmp_{}", conn.instance_nonce))),
                "expected RMD on staging dir, got {:?}",
                g.rmd_calls
            );
        }

        // FILE-8: prepare_target propagates DELE errors instead of swallowing them
        state.lock().unwrap().fail_dele = true;
        assert!(conn
            .prepare_target(&ResourceId::new("_default", "exports"), true, None)
            .await
            .is_err());

        // FILE-7: stalled FTP server triggers timeout error
        let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stall_port = stall_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (_s, _) = stall_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let timeout_err = FtpClient::connect(
            "127.0.0.1",
            stall_port,
            "u",
            "p",
            false,
            false,
            Duration::from_millis(150),
        )
        .await
        .err()
        .expect("expected timeout error on stalled FTP server");
        assert!(timeout_err.to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn file_connector_blocks_local_symlink_escape_root_truncate_and_remote_dotdot_base() {
        // 1. Remote base_path with `..` is rejected at construction
        let mut ftp_extra = BTreeMap::new();
        ftp_extra.insert("base_path".into(), serde_json::json!("/exports/../../etc"));
        let ftp_ds = DataSourceSpec {
            id: 91,
            name: "ftp_bad_base".into(),
            engine_type: EngineType::File,
            protocol: Some("ftp".into()),
            host: "127.0.0.1".into(),
            port: 21,
            http_port: None,
            database: String::new(),
            username: "u".into(),
            password: "p".into(),
            verify_ssl: false,
            extra_config: ftp_extra,
        };
        let err = FileConnector::new(&ftp_ds, &EffectiveAdvancedParams::default())
            .err()
            .expect("remote base_path containing '..' must be rejected");
        assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

        // 2. Truncating root "/" is forbidden
        let mut root_extra = BTreeMap::new();
        root_extra.insert("base_path".into(), serde_json::json!("/"));
        let root_ds = DataSourceSpec {
            id: 92,
            name: "local_root".into(),
            engine_type: EngineType::File,
            protocol: Some("local".into()),
            host: "localhost".into(),
            port: 0,
            http_port: None,
            database: String::new(),
            username: String::new(),
            password: String::new(),
            verify_ssl: false,
            extra_config: root_extra,
        };
        let root_err = match FileConnector::new(&root_ds, &EffectiveAdvancedParams::default()) {
            Ok(_) => panic!("expected FileConnector::new to reject local base_path '/'"),
            Err(e) => e,
        };
        assert!(
            root_err.to_string().contains("FATAL_POLICY_ERROR"),
            "expected FATAL_POLICY_ERROR on local root base_path '/', got: {}",
            root_err
        );

        // 3. Local symlink pointing outside base_path must be blocked on read and truncate
        #[cfg(unix)]
        {
            let base = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let secret_file = outside.path().join("secret.csv");
            std::fs::write(&secret_file, "id\n1\n").unwrap();
            let link_file = base.path().join("escape_file.csv");
            std::os::unix::fs::symlink(&secret_file, &link_file).unwrap();
            let link_dir = base.path().join("escape_dir");
            std::os::unix::fs::symlink(outside.path(), &link_dir).unwrap();

            let mut local_extra = BTreeMap::new();
            local_extra.insert(
                "base_path".into(),
                serde_json::json!(base.path().to_string_lossy()),
            );
            let local_ds = DataSourceSpec {
                id: 93,
                name: "local_sym".into(),
                engine_type: EngineType::File,
                protocol: Some("local".into()),
                host: "localhost".into(),
                port: 0,
                http_port: None,
                database: String::new(),
                username: String::new(),
                password: String::new(),
                verify_ssl: false,
                extra_config: local_extra,
            };
            let local_conn =
                FileConnector::new(&local_ds, &EffectiveAdvancedParams::default()).unwrap();

            let file_err = local_conn
                .list_data_files(link_file.to_str().unwrap())
                .await
                .unwrap_err();
            assert!(file_err.to_string().contains("FATAL_POLICY_ERROR"));

            let dir_err = local_conn
                .prepare_target(&ResourceId::new("_default", "escape_dir"), true, None)
                .await
                .unwrap_err();
            assert!(dir_err.to_string().contains("FATAL_POLICY_ERROR"));
            assert!(
                secret_file.exists(),
                "outside file must NOT be deleted through symlink"
            );

            // list_resources must reject symlinked namespace dir and skip symlink children
            let list_err = local_conn.list_resources("escape_dir").await.unwrap_err();
            assert!(list_err.to_string().contains("FATAL_POLICY_ERROR"));
            let root_entries = local_conn.list_resources("_default").await.unwrap();
            assert!(!root_entries.contains(&"escape.csv".to_string()));
            assert!(!root_entries.contains(&"escape_dir".to_string()));
        }
    }

    #[test]
    fn local_file_connector_rejects_sensitive_system_base_paths() {
        for bad_dir in ["/", "/etc", "/etc/ssh", "/proc", "/sys", "/dev"] {
            let mut extra = BTreeMap::new();
            extra.insert("base_path".into(), serde_json::json!(bad_dir));
            let ds = DataSourceSpec {
                id: 94,
                name: "bad_local".into(),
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
            assert!(
                FileConnector::new(&ds, &EffectiveAdvancedParams::default()).is_err(),
                "FileConnector::new must reject sensitive system base_path '{}'",
                bad_dir
            );
        }
    }

    #[tokio::test]
    async fn file_introspect_widening_zero_row_parquet_header_only_csv_and_retryable_finalize() {
        let base = tempfile::tempdir().unwrap();
        let make_conn = |fmt: &str| {
            let mut extra = BTreeMap::new();
            extra.insert("base_path".into(), serde_json::json!(base.path().to_str().unwrap()));
            extra.insert("file_format".into(), serde_json::json!(fmt));
            let ds = DataSourceSpec {
                id: 95,
                name: "local_introspect".into(),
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
            FileConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap()
        };

        // 1. Mixed JSONL types: never narrow string -> bigint; widen null -> bigint & bigint -> double
        let jsonl_dir = base.path().join("mixed_jsonl");
        std::fs::create_dir_all(&jsonl_dir).unwrap();
        std::fs::write(
            jsonl_dir.join("part0.jsonl"),
            "{\"code\":\"ABC\",\"opt_id\":null,\"amt\":10}\n{\"code\":123,\"opt_id\":42,\"amt\":10.5}\n",
        )
        .unwrap();
        let jsonl_schema = make_conn("jsonl")
            .introspect_schema(&ResourceId::new("_default", "mixed_jsonl"))
            .await
            .unwrap();
        assert_eq!(jsonl_schema.column("code").unwrap().data_type, "string");
        assert_eq!(jsonl_schema.column("opt_id").unwrap().data_type, "bigint");
        assert_eq!(jsonl_schema.column("amt").unwrap().data_type, "double");

        // 2. Header-only (0-row) CSV preserves header columns
        let csv_dir = base.path().join("header_only_csv");
        std::fs::create_dir_all(&csv_dir).unwrap();
        std::fs::write(csv_dir.join("empty.csv"), "id,name,created_at\n").unwrap();
        let csv_schema = make_conn("csv")
            .introspect_schema(&ResourceId::new("_default", "header_only_csv"))
            .await
            .unwrap();
        assert_eq!(
            csv_schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "name", "created_at"]
        );

        // 3. 0-row Parquet preserves Parquet schema via introspect_parquet_schema
        let pq_dir = base.path().join("empty_pq");
        std::fs::create_dir_all(&pq_dir).unwrap();
        let pq_target_schema = TableSchema {
            database: "_default".into(),
            table: "empty_pq".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ColumnSchema::from_raw_type("title", "varchar(64)"),
            ],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let empty_pq_bytes = encode_parquet_with_schema_and_compression(
            &[],
            Some(&pq_target_schema),
            FileCompression::None,
        )
        .unwrap();
        std::fs::write(pq_dir.join("zero.parquet"), empty_pq_bytes).unwrap();
        let pq_schema = make_conn("parquet")
            .introspect_schema(&ResourceId::new("_default", "empty_pq"))
            .await
            .unwrap();
        assert_eq!(
            pq_schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "title"]
        );

        // 4. finalize_target failure preserves staged_renames for retry
        let conn = make_conn("csv");
        let res = ResourceId::new("_default", "retry_out");
        let events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::Int(7)],
            },
        )];
        conn.write_batch(&res, &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        let final_path = {
            let guard = conn.write_buf.lock().await;
            let target_dir = conn.resolve_target_path(&res).unwrap();
            guard.tables[&target_dir].staged_renames[0].1.clone()
        };
        // Block the final_path with a non-empty directory so rename fails on first attempt
        std::fs::create_dir_all(Path::new(&final_path).join("blocker")).unwrap();
        assert!(conn.finalize_target(&res, None).await.is_err());
        // Remove blocker and retry finalize_target: must still rename the staged file!
        std::fs::remove_dir_all(&final_path).unwrap();
        conn.finalize_target(&res, None).await.unwrap();
        assert!(
            Path::new(&final_path).is_file(),
            "retried finalize_target must commit preserved staged file at {}",
            final_path
        );
    }
}
