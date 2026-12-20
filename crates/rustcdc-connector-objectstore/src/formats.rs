use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use parquet::basic::{
    Compression as ParquetCompression, ConvertedType, GzipLevel, LogicalType, Repetition,
    Type as PhysicalType,
};
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::SerializedFileWriter;
use parquet::record::Field;
use parquet::schema::types::Type;
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;
use rustcdc_protocol::{CellValue, RowRecord};
use rustcdc_schema::{ColumnSchema, TableSchema};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectFileFormat {
    Jsonl,
    Csv,
    Tsv,
    Parquet,
}

impl ObjectFileFormat {
    pub fn detect(configured: Option<&str>, key: &str) -> Self {
        if let Some(c) = configured.map(str::trim).filter(|s| !s.is_empty()) {
            match c.to_ascii_lowercase().as_str() {
                "csv" => return Self::Csv,
                "tsv" => return Self::Tsv,
                "parquet" | "pq" => return Self::Parquet,
                "json" | "jsonl" | "ndjson" => return Self::Jsonl,
                _ => {}
            }
        }
        let low = key.to_ascii_lowercase();
        let bare = low
            .strip_suffix(".gz")
            .or_else(|| low.strip_suffix(".zst"))
            .or_else(|| low.strip_suffix(".zstd"))
            .or_else(|| low.strip_suffix(".snappy"))
            .or_else(|| low.strip_suffix(".sz"))
            .unwrap_or(&low);
        if bare.ends_with(".parquet") || bare.ends_with(".pq") {
            Self::Parquet
        } else if bare.ends_with(".csv") || bare.ends_with(".txt") || bare.ends_with(".dat") {
            Self::Csv
        } else if bare.ends_with(".tsv") {
            Self::Tsv
        } else {
            Self::Jsonl
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FileCompression {
    #[default]
    None,
    Gzip,
    Zstd,
    Snappy,
}

impl FileCompression {
    pub fn parse(configured: Option<&str>, legacy_gzip: bool) -> Self {
        if let Some(c) = configured.map(str::trim).filter(|s| !s.is_empty()) {
            match c.to_ascii_lowercase().as_str() {
                "gz" | "gzip" => return Self::Gzip,
                "zst" | "zstd" => return Self::Zstd,
                "snappy" | "sz" => return Self::Snappy,
                "none" | "raw" | "uncompressed" | "false" => return Self::None,
                _ => {}
            }
        }
        if legacy_gzip {
            Self::Gzip
        } else {
            Self::None
        }
    }

    pub fn detect_from_key_and_magic(key: &str, raw: &[u8]) -> Self {
        let low = key.to_ascii_lowercase();
        if low.ends_with(".gz") || (raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b) {
            return Self::Gzip;
        }
        if low.ends_with(".zst")
            || low.ends_with(".zstd")
            || (raw.len() >= 4 && raw[0..4] == [0x28, 0xb5, 0x2f, 0xfd])
        {
            return Self::Zstd;
        }
        if low.ends_with(".snappy")
            || low.ends_with(".sz")
            || (raw.len() >= 10 && raw[0..10] == [0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59])
        {
            return Self::Snappy;
        }
        Self::None
    }

    pub fn ext_suffix(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Gzip => ".gz",
            Self::Zstd => ".zst",
            Self::Snappy => ".snappy",
        }
    }
}

/// Parses common DataX/Hive delimiter escape sequences such as `\t`, `\n`, `\r`, `\x01`, `\u0001`.
pub fn parse_delimiter_escapes(raw: &str) -> String {
    if !raw.contains('\\') {
        return raw.to_string();
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some('x') => {
                let h1 = chars.next();
                let h2 = chars.next();
                if let (Some(a), Some(b)) = (h1, h2) {
                    let hex_s: String = [a, b].into_iter().collect();
                    if let Ok(byte) = u8::from_str_radix(&hex_s, 16) {
                        out.push(byte as char);
                        continue;
                    }
                }
                out.push_str("\\x");
            }
            Some('u') => {
                let mut hex_s = String::with_capacity(4);
                for _ in 0..4 {
                    if let Some(h) = chars.next() {
                        hex_s.push(h);
                    }
                }
                if hex_s.len() == 4 {
                    if let Ok(cp) = u32::from_str_radix(&hex_s, 16) {
                        if let Some(ch) = char::from_u32(cp) {
                            out.push(ch);
                            continue;
                        }
                    }
                }
                out.push_str("\\u");
                out.push_str(&hex_s);
            }
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// Text/delimited format options shared across ObjectStore, HDFS, and File/FTP/SFTP connectors.
#[derive(Debug, Clone)]
pub struct TextFormatOptions {
    pub encoding: String,
    pub field_delimiter: String,
    pub line_delimiter: String,
    pub null_format: Option<String>,
    pub has_header: bool,
}

impl Default for TextFormatOptions {
    fn default() -> Self {
        Self {
            encoding: "UTF-8".to_string(),
            field_delimiter: ",".to_string(),
            line_delimiter: "\n".to_string(),
            null_format: None,
            has_header: true,
        }
    }
}

const DEFAULT_MAX_UNCOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

pub fn maybe_gunzip(key: &str, raw: Vec<u8>) -> Result<Vec<u8>> {
    decompress_bounded(key, raw, DEFAULT_MAX_UNCOMPRESSED_BYTES)
}

/// Decompresses GZIP, ZSTD, or Snappy (framed or raw) objects with a strict output byte cap
/// (`Read::take(max + 1)`) to prevent decompression-bomb OOM across all formats.
pub fn decompress_bounded(key: &str, raw: Vec<u8>, max_uncompressed: u64) -> Result<Vec<u8>> {
    match FileCompression::detect_from_key_and_magic(key, &raw) {
        FileCompression::None => Ok(raw),
        FileCompression::Gzip => {
            let dec = MultiGzDecoder::new(raw.as_slice());
            let mut limited = dec.take(max_uncompressed.saturating_add(1));
            let mut out = Vec::new();
            limited
                .read_to_end(&mut out)
                .with_context(|| format!("failed to decompress gzip object '{}'", key))?;
            if out.len() as u64 > max_uncompressed {
                return Err(anyhow!(
                    "gzip object '{}' decompressed size exceeds limit ({} bytes)",
                    key,
                    max_uncompressed
                ));
            }
            Ok(out)
        }
        FileCompression::Zstd => {
            let dec = zstd::stream::read::Decoder::new(raw.as_slice())
                .with_context(|| format!("failed to init zstd decoder for '{}'", key))?;
            let mut limited = dec.take(max_uncompressed.saturating_add(1));
            let mut out = Vec::new();
            limited
                .read_to_end(&mut out)
                .with_context(|| format!("failed to decompress zstd object '{}'", key))?;
            if out.len() as u64 > max_uncompressed {
                return Err(anyhow!(
                    "zstd object '{}' decompressed size exceeds limit ({} bytes)",
                    key,
                    max_uncompressed
                ));
            }
            Ok(out)
        }
        FileCompression::Snappy => {
            // Try framed snappy stream first (standard `.sz`/`.snappy` stream), fall back to raw snappy block
            let is_framed = raw.len() >= 10
                && raw[0..10] == [0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59];
            if is_framed {
                let dec = snap::read::FrameDecoder::new(raw.as_slice());
                let mut limited = dec.take(max_uncompressed.saturating_add(1));
                let mut out = Vec::new();
                limited
                    .read_to_end(&mut out)
                    .with_context(|| format!("failed to decompress snappy frame '{}'", key))?;
                if out.len() as u64 > max_uncompressed {
                    return Err(anyhow!(
                        "snappy object '{}' decompressed size exceeds limit ({} bytes)",
                        key,
                        max_uncompressed
                    ));
                }
                Ok(out)
            } else {
                let expected_len = snap::raw::decompress_len(&raw)
                    .with_context(|| format!("invalid raw snappy header in '{}'", key))?;
                if expected_len as u64 > max_uncompressed {
                    return Err(anyhow!(
                        "snappy object '{}' decompressed size ({}) exceeds limit ({} bytes)",
                        key,
                        expected_len,
                        max_uncompressed
                    ));
                }
                let mut dec = snap::raw::Decoder::new();
                dec.decompress_vec(&raw)
                    .with_context(|| format!("failed to decompress raw snappy '{}'", key))
            }
        }
    }
}

/// Backward-compatible alias for bounded decompression (supports gzip/zstd/snappy).
pub fn maybe_gunzip_bounded(key: &str, raw: Vec<u8>, max_uncompressed: u64) -> Result<Vec<u8>> {
    decompress_bounded(key, raw, max_uncompressed)
}

pub fn compress_bytes(comp: FileCompression, raw: Vec<u8>) -> Result<Vec<u8>> {
    match comp {
        FileCompression::None => Ok(raw),
        FileCompression::Gzip => {
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(&raw)?;
            Ok(enc.finish()?)
        }
        FileCompression::Zstd => {
            let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
            enc.write_all(&raw)?;
            Ok(enc.finish()?)
        }
        FileCompression::Snappy => {
            let mut enc = snap::write::FrameEncoder::new(Vec::new());
            enc.write_all(&raw)?;
            enc.into_inner()
                .map_err(|e| anyhow!("snappy frame finish failed: {}", e))
        }
    }
}

pub fn maybe_gzip(compress: bool, raw: Vec<u8>) -> Result<Vec<u8>> {
    compress_bytes(
        if compress {
            FileCompression::Gzip
        } else {
            FileCompression::None
        },
        raw,
    )
}

/// Truncates a byte slice from a CSV/TSV head sample to the end of the last complete RFC 4180
/// record outside of quoted fields, so multiline quoted fields truncated mid-record never poison parsing.
/// Returns `None` if no complete record boundary exists within `sample`.
pub fn truncate_delimited_head_sample(sample: &[u8]) -> Option<usize> {
    truncate_delimited_head_sample_with_delim(sample, b',')
}

/// Delimiter-aware variant of [`truncate_delimited_head_sample`] for arbitrary single-byte field delimiters
/// (e.g. `,`, `\t`, `|`, `\x01`).
pub fn truncate_delimited_head_sample_with_delim(sample: &[u8], delim: u8) -> Option<usize> {
    let mut i = if sample.starts_with(&[0xEF, 0xBB, 0xBF]) {
        3
    } else {
        0
    };
    let mut in_quotes = false;
    let mut at_field_start = true;
    let mut last_complete_end: Option<usize> = None;

    while i < sample.len() {
        let b = sample[i];
        if in_quotes {
            if b == b'"' {
                if i + 1 < sample.len() && sample[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_quotes = false;
                i += 1;
                continue;
            }
            i += 1;
        } else if b == b'"' && at_field_start {
            in_quotes = true;
            at_field_start = false;
            i += 1;
        } else if b == b'\r' {
            if i + 1 < sample.len() && sample[i + 1] == b'\n' {
                i += 2;
            } else {
                i += 1;
            }
            last_complete_end = Some(i);
            at_field_start = true;
        } else if b == b'\n' {
            i += 1;
            last_complete_end = Some(i);
            at_field_start = true;
        } else if b == delim {
            at_field_start = true;
            i += 1;
        } else {
            at_field_start = false;
            i += 1;
        }
    }
    last_complete_end
}

/// Parses RFC 4180 CSV/TSV bytes into `RowRecord`s (first line treated as header when `has_header=true`).
pub fn parse_delimited(
    data: &[u8],
    delimiter: u8,
    has_header: bool,
) -> Result<Vec<RowRecord>> {
    let opts = TextFormatOptions {
        encoding: "UTF-8".to_string(),
        field_delimiter: (delimiter as char).to_string(),
        line_delimiter: "\n".to_string(),
        null_format: None,
        has_header,
    };
    parse_delimited_with_options(data, &opts)
}

/// Full-featured delimited parser supporting custom charsets (UTF-8/GBK/GB18030/...), single or
/// multi-character delimiters (`\x01`, `|`, `||`, `,`, `\t`), RFC 4180 quoting, and `null_format` (`\N`).
pub fn parse_delimited_with_options(
    data: &[u8],
    opts: &TextFormatOptions,
) -> Result<Vec<RowRecord>> {
    let (_, rows) = parse_delimited_headers_and_rows_with_options(data, opts)?;
    Ok(rows)
}

/// Variant of `parse_delimited_with_options` that also returns detected headers even when 0 data rows exist.
pub fn parse_delimited_headers_and_rows_with_options(
    data: &[u8],
    opts: &TextFormatOptions,
) -> Result<(Vec<String>, Vec<RowRecord>)> {
    let decoded = rustcdc_connector_api::split_util::decode_bytes_with_encoding(
        data,
        &opts.encoding,
    )
    .context("CSV/TSV object charset decoding failed")?;
    let text = decoded.strip_prefix('\u{feff}').unwrap_or(&decoded);
    let delim = if opts.field_delimiter.is_empty() {
        ","
    } else {
        opts.field_delimiter.as_str()
    };
    let delim_bytes = delim.as_bytes();
    let custom_line_delim = if !opts.line_delimiter.is_empty()
        && opts.line_delimiter != "\n"
        && opts.line_delimiter != "\r\n"
    {
        Some(opts.line_delimiter.as_bytes())
    } else {
        None
    };
    let mut raw_rows: Vec<Vec<(String, bool)>> = Vec::new();
    let mut cur_row: Vec<(String, bool)> = Vec::new();
    let mut cur_field = String::new();
    let mut cur_was_quoted = false;
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut in_quotes = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_quotes {
            if b == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    cur_field.push('"');
                    i += 2;
                } else {
                    in_quotes = false;
                    i += 1;
                }
            } else {
                let ch = text[i..].chars().next().unwrap();
                cur_field.push(ch);
                i += ch.len_utf8();
            }
        } else if b == b'"' && cur_field.is_empty() && !cur_was_quoted {
            in_quotes = true;
            cur_was_quoted = true;
            i += 1;
        } else {
            let match_delim = bytes[i..].starts_with(delim_bytes);
            let match_custom_ld = custom_line_delim.filter(|ld| bytes[i..].starts_with(ld));
            if let Some(ld) =
                match_custom_ld.filter(|ld| !match_delim || ld.len() > delim_bytes.len())
            {
                cur_row.push((std::mem::take(&mut cur_field), cur_was_quoted));
                cur_was_quoted = false;
                if !cur_row.is_empty()
                    && !(cur_row.len() == 1 && cur_row[0].0.is_empty() && !cur_row[0].1)
                {
                    raw_rows.push(std::mem::take(&mut cur_row));
                } else {
                    cur_row.clear();
                }
                i += ld.len();
            } else if match_delim {
                cur_row.push((std::mem::take(&mut cur_field), cur_was_quoted));
                cur_was_quoted = false;
                i += delim_bytes.len();
            } else if custom_line_delim.is_none() && b == b'\r' {
                cur_row.push((std::mem::take(&mut cur_field), cur_was_quoted));
                cur_was_quoted = false;
                if !cur_row.is_empty()
                    && !(cur_row.len() == 1 && cur_row[0].0.is_empty() && !cur_row[0].1)
                {
                    raw_rows.push(std::mem::take(&mut cur_row));
                } else {
                    cur_row.clear();
                }
                if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                    i += 2;
                } else {
                    i += 1;
                }
            } else if custom_line_delim.is_none() && b == b'\n' {
                cur_row.push((std::mem::take(&mut cur_field), cur_was_quoted));
                cur_was_quoted = false;
                if !cur_row.is_empty()
                    && !(cur_row.len() == 1 && cur_row[0].0.is_empty() && !cur_row[0].1)
                {
                    raw_rows.push(std::mem::take(&mut cur_row));
                } else {
                    cur_row.clear();
                }
                i += 1;
            } else {
                let ch = text[i..].chars().next().unwrap();
                cur_field.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    if in_quotes {
        return Err(anyhow!(
            "CSV/TSV parse error: unclosed quoted field at end of input (parsed {} complete rows)",
            raw_rows.len()
        ));
    }
    if !cur_field.is_empty() || cur_was_quoted || !cur_row.is_empty() {
        cur_row.push((cur_field, cur_was_quoted));
        raw_rows.push(cur_row);
    }
    if raw_rows.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    let (headers, data_start) = if opts.has_header {
        (
            raw_rows[0].iter().map(|(s, _)| s.clone()).collect::<Vec<_>>(),
            1usize,
        )
    } else {
        let cols = (0..raw_rows[0].len())
            .map(|idx| format!("col_{}", idx + 1))
            .collect();
        (cols, 0usize)
    };

    let null_marker = opts.null_format.as_deref();
    let mut out = Vec::with_capacity(raw_rows.len().saturating_sub(data_start));
    for r in &raw_rows[data_start..] {
        let mut vals = Vec::with_capacity(headers.len());
        for idx in 0..headers.len() {
            match r.get(idx) {
                None => vals.push(CellValue::Null),
                Some((s, was_quoted)) => {
                    let is_null = match null_marker {
                        Some(nf) => !was_quoted && s == nf,
                        None => !was_quoted && s.is_empty(),
                    };
                    if is_null {
                        vals.push(CellValue::Null);
                    } else {
                        vals.push(CellValue::String(s.clone()));
                    }
                }
            }
        }
        out.push(RowRecord {
            columns: headers.clone(),
            values: vals,
        });
    }
    Ok((headers, out))
}

pub fn encode_delimited(rows: &[RowRecord], delimiter: char, include_header: bool) -> Vec<u8> {
    let opts = TextFormatOptions {
        encoding: "UTF-8".to_string(),
        field_delimiter: delimiter.to_string(),
        line_delimiter: "\n".to_string(),
        null_format: None,
        has_header: include_header,
    };
    encode_delimited_with_options(rows, &opts).unwrap_or_default()
}

pub fn encode_delimited_with_options(
    rows: &[RowRecord],
    opts: &TextFormatOptions,
) -> Result<Vec<u8>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let delim = if opts.field_delimiter.is_empty() {
        ","
    } else {
        opts.field_delimiter.as_str()
    };
    let line_delim = if opts.line_delimiter.is_empty() {
        "\n"
    } else {
        opts.line_delimiter.as_str()
    };
    let null_str = opts.null_format.as_deref().unwrap_or("");
    let mut cols: Vec<String> = Vec::new();
    for r in rows {
        for c in &r.columns {
            if !cols.iter().any(|existing| existing == c) {
                cols.push(c.clone());
            }
        }
    }
    if cols.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = String::with_capacity(rows.len() * 64);
    let write_cell = |buf: &mut String, s: &str, is_header: bool| {
        let needs_quote = s.contains(delim)
            || s.contains('"')
            || s.contains('\n')
            || s.contains('\r')
            || s.contains(line_delim)
            || (!is_header && opts.null_format.as_deref() == Some(s))
            || (!is_header && opts.null_format.is_none() && s.is_empty());
        if needs_quote {
            buf.push('"');
            buf.push_str(&s.replace('"', "\"\""));
            buf.push('"');
        } else {
            buf.push_str(s);
        }
    };
    if opts.has_header {
        for (i, c) in cols.iter().enumerate() {
            if i > 0 {
                out.push_str(delim);
            }
            write_cell(&mut out, c, true);
        }
        out.push_str(line_delim);
    }
    for r in rows {
        for (i, col_name) in cols.iter().enumerate() {
            if i > 0 {
                out.push_str(delim);
            }
            match r.get(col_name) {
                None | Some(CellValue::Null) => {
                    out.push_str(null_str);
                }
                Some(v) => {
                    if let Some(s) = v.to_display_string() {
                        write_cell(&mut out, &s, false);
                    } else {
                        out.push_str(null_str);
                    }
                }
            }
        }
        out.push_str(line_delim);
    }
    rustcdc_connector_api::split_util::encode_str_with_encoding(&out, &opts.encoding)
}

pub fn parse_jsonl(data: &[u8]) -> Result<Vec<RowRecord>> {
    parse_jsonl_with_encoding(data, "UTF-8")
}

pub fn parse_jsonl_with_encoding(data: &[u8], encoding: &str) -> Result<Vec<RowRecord>> {
    let decoded = rustcdc_connector_api::split_util::decode_bytes_with_encoding(data, encoding)
        .context("JSONL object charset decoding failed")?;
    let text = decoded.strip_prefix('\u{feff}').unwrap_or(&decoded);
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: JsonValue = serde_json::from_str(trimmed).with_context(|| {
            let preview: String = trimmed.chars().take(120).collect();
            format!("invalid JSONL line: {}", preview)
        })?;
        let Some(obj) = val.as_object() else {
            return Err(anyhow!("JSONL line is not a JSON object"));
        };
        let mut cols = Vec::with_capacity(obj.len());
        let mut vals = Vec::with_capacity(obj.len());
        for (k, v) in obj {
            cols.push(k.clone());
            vals.push(CellValue::from_json_value(v.clone()));
        }
        out.push(RowRecord {
            columns: cols,
            values: vals,
        });
    }
    Ok(out)
}

pub fn encode_jsonl(rows: &[RowRecord]) -> Result<Vec<u8>> {
    encode_jsonl_with_encoding(rows, "UTF-8")
}

pub fn encode_jsonl_with_encoding(rows: &[RowRecord], encoding: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(rows.len() * 128);
    for r in rows {
        let mut obj = Map::with_capacity(r.columns.len());
        for (c, v) in r.columns.iter().zip(r.values.iter()) {
            obj.insert(c.clone(), v.to_json_value());
        }
        serde_json::to_writer(&mut out, &JsonValue::Object(obj))?;
        out.push(b'\n');
    }
    if encoding.trim().is_empty()
        || encoding.eq_ignore_ascii_case("utf-8")
        || encoding.eq_ignore_ascii_case("utf8")
    {
        Ok(out)
    } else {
        let text = String::from_utf8(out)?;
        rustcdc_connector_api::split_util::encode_str_with_encoding(&text, encoding)
    }
}

/// Converts big-endian unsigned integer bytes into base-10 decimal digits (for >16 byte Parquet decimals).
fn big_uint_be_to_decimal_string(bytes: &[u8]) -> String {
    let mut num = bytes.to_vec();
    let mut rev_digits: Vec<u8> = Vec::new();
    loop {
        let mut rem: u16 = 0;
        let mut non_zero = false;
        for b in &mut num {
            let cur = (rem << 8) | (*b as u16);
            let q = cur / 10;
            rem = cur % 10;
            *b = q as u8;
            if q != 0 {
                non_zero = true;
            }
        }
        rev_digits.push(b'0' + (rem as u8));
        if !non_zero {
            break;
        }
    }
    rev_digits.reverse();
    String::from_utf8(rev_digits).unwrap_or_else(|_| "0".to_string())
}

/// Decodes a Parquet big-endian two's complement `Decimal` payload (`d.data()`, `d.scale()`)
/// into a canonical base-10 decimal string (handling negatives, zero, leading fractional zeros, negative scale, and >128-bit decimals).
pub fn decode_parquet_decimal(bytes: &[u8], scale: i32) -> String {
    if bytes.is_empty() {
        return if scale > 0 {
            format!("0.{}", "0".repeat(scale as usize))
        } else {
            "0".to_string()
        };
    }

    let is_neg = (bytes[0] & 0x80) != 0;
    let digits = if bytes.len() <= 16 {
        let fill = if is_neg { 0xFF } else { 0x00 };
        let mut buf = [fill; 16];
        buf[16 - bytes.len()..].copy_from_slice(bytes);
        let signed = i128::from_be_bytes(buf);
        signed.unsigned_abs().to_string()
    } else {
        let mut mag = bytes.to_vec();
        if is_neg {
            let mut carry: u16 = 1;
            for b in mag.iter_mut().rev() {
                let sum = (!*b as u16) + carry;
                *b = (sum & 0xFF) as u8;
                carry = sum >> 8;
            }
        }
        big_uint_be_to_decimal_string(&mag)
    };

    if digits == "0" {
        return if scale > 0 {
            format!("0.{}", "0".repeat(scale as usize))
        } else {
            "0".to_string()
        };
    }

    let sign = if is_neg { "-" } else { "" };
    if scale == 0 {
        format!("{}{}", sign, digits)
    } else if scale < 0 {
        let zeros = scale.unsigned_abs() as usize;
        format!("{}{}{}", sign, digits, "0".repeat(zeros))
    } else {
        let s = scale as usize;
        if digits.len() <= s {
            format!("{}0.{}{}", sign, "0".repeat(s - digits.len()), digits)
        } else {
            let split = digits.len() - s;
            format!("{}{}.{}", sign, &digits[..split], &digits[split..])
        }
    }
}

fn parquet_field_to_cell(field: &Field) -> CellValue {
    match field {
        Field::Null => CellValue::Null,
        Field::Bool(b) => CellValue::Bool(*b),
        Field::Byte(v) => CellValue::Int(*v as i64),
        Field::Short(v) => CellValue::Int(*v as i64),
        Field::Int(v) => CellValue::Int(*v as i64),
        Field::Long(v) => CellValue::Int(*v),
        Field::UByte(v) => CellValue::UInt(*v as u64),
        Field::UShort(v) => CellValue::UInt(*v as u64),
        Field::UInt(v) => CellValue::UInt(*v as u64),
        Field::ULong(v) => CellValue::UInt(*v),
        Field::Float(v) => CellValue::Float(*v as f64),
        Field::Double(v) => CellValue::Float(*v),
        Field::Float16(v) => CellValue::Float(v.to_f64()),
        Field::Decimal(d) => CellValue::Decimal(decode_parquet_decimal(d.data(), d.scale())),
        Field::Str(s) => CellValue::String(s.clone()),
        Field::Bytes(b) => CellValue::Bytes(b.data().to_vec()),
        Field::Date(days) => {
            if let Some(d) = 719_163i32
                .checked_add(*days)
                .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
            {
                CellValue::String(d.format("%Y-%m-%d").to_string())
            } else {
                CellValue::Int(*days as i64)
            }
        }
        Field::TimestampMillis(ms) => {
            if let Some(dt) = chrono::DateTime::from_timestamp_millis(*ms) {
                CellValue::String(dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
            } else {
                CellValue::Int(*ms)
            }
        }
        Field::TimestampMicros(us) => {
            if let Some(dt) = chrono::DateTime::from_timestamp_micros(*us) {
                CellValue::String(dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
            } else {
                CellValue::Int(*us)
            }
        }
        Field::ListInternal(list) => CellValue::Array(
            list.elements()
                .iter()
                .map(parquet_field_to_cell)
                .collect(),
        ),
        Field::MapInternal(map) => {
            let mut out = BTreeMap::new();
            for (k, v) in map.entries() {
                let key_str = parquet_field_to_cell(k)
                    .to_display_string()
                    .unwrap_or_else(|| k.to_string());
                out.insert(key_str, parquet_field_to_cell(v));
            }
            CellValue::Map(out)
        }
        Field::Group(row) => {
            let mut out = BTreeMap::new();
            for (name, val) in row.get_column_iter() {
                out.insert(name.clone(), parquet_field_to_cell(val));
            }
            CellValue::Map(out)
        }
    }
}

fn parse_integer_decimal_i64(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() {
        return Some(v);
    }
    if let Some((int_part, frac_part)) = s.split_once('.') {
        if !frac_part.is_empty() && frac_part.bytes().all(|b| b == b'0') {
            return int_part.parse::<i64>().ok();
        }
    }
    None
}

fn parquet_schema_field_sql_type(field: &Type) -> &'static str {
    let basic = field.get_basic_info();
    let logical = basic.logical_type();
    let converted = basic.converted_type();
    if field.is_group() {
        return match (logical, converted) {
            (Some(LogicalType::List), _) | (_, ConvertedType::LIST) => "array",
            _ => "json",
        };
    }
    match logical {
        Some(LogicalType::Decimal { .. }) => return "decimal",
        Some(LogicalType::Date) => return "date",
        Some(LogicalType::Timestamp { .. }) => return "timestamp",
        Some(LogicalType::Time { .. }) => return "time",
        Some(LogicalType::String) => return "string",
        Some(LogicalType::Json) => return "json",
        Some(LogicalType::Uuid) => return "string",
        Some(LogicalType::Integer { bit_width, .. }) => {
            return if bit_width <= 32 { "int" } else { "bigint" };
        }
        _ => {}
    }
    match converted {
        ConvertedType::DECIMAL => return "decimal",
        ConvertedType::DATE => return "date",
        ConvertedType::TIMESTAMP_MILLIS | ConvertedType::TIMESTAMP_MICROS => return "timestamp",
        ConvertedType::TIME_MILLIS | ConvertedType::TIME_MICROS => return "time",
        ConvertedType::UTF8 | ConvertedType::ENUM => return "string",
        ConvertedType::JSON | ConvertedType::BSON => return "json",
        _ => {}
    }
    match field.get_physical_type() {
        PhysicalType::BOOLEAN => "boolean",
        PhysicalType::INT32 => "int",
        PhysicalType::INT64 => "bigint",
        PhysicalType::FLOAT => "float",
        PhysicalType::DOUBLE => "double",
        PhysicalType::INT96 => "timestamp",
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => "binary",
    }
}

/// Introspects column schemas directly from the Parquet footer `SchemaDescriptor`
/// so empty (0-row) Parquet files still yield complete schemas.
pub fn introspect_parquet_schema(data: Vec<u8>) -> Result<Vec<ColumnSchema>> {
    let reader = SerializedFileReader::new(Bytes::from(data))
        .context("failed to parse Parquet file footer")?;
    let root_fields = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let mut cols = Vec::with_capacity(root_fields.len());
    for field in root_fields {
        let dt = parquet_schema_field_sql_type(field);
        let mut col = ColumnSchema::from_raw_type(field.name(), dt);
        col.nullable = field.get_basic_info().repetition() != Repetition::REQUIRED;
        cols.push(col);
    }
    Ok(cols)
}

/// Reads a pure-Rust Apache Parquet binary buffer into `RowRecord`s.
pub fn parse_parquet(data: Vec<u8>) -> Result<Vec<RowRecord>> {
    let reader = SerializedFileReader::new(Bytes::from(data))
        .context("failed to parse Parquet file footer")?;
    let iter = reader
        .get_row_iter(None)
        .context("failed to iterate Parquet rows")?;
    let mut out = Vec::new();
    for row_res in iter {
        let row = row_res.context("failed reading Parquet row")?;
        let mut cols = Vec::with_capacity(row.len());
        let mut vals = Vec::with_capacity(row.len());
        for (name, field) in row.get_column_iter() {
            cols.push(name.clone());
            vals.push(parquet_field_to_cell(field));
        }
        out.push(RowRecord {
            columns: cols,
            values: vals,
        });
    }
    Ok(out)
}

fn parquet_type_from_column_schema(col: &ColumnSchema) -> (PhysicalType, ConvertedType) {
    let dt = col.data_type.trim().to_ascii_lowercase();
    let raw = col.raw_column_type.trim().to_ascii_lowercase();
    let eff = if !dt.is_empty() { dt.as_str() } else { raw.as_str() };
    match eff {
        "bool" | "boolean" => (PhysicalType::BOOLEAN, ConvertedType::NONE),
        "tinyint" | "int1" | "smallint" | "int2" | "mediumint" | "int3" | "int" | "integer"
        | "int4" | "byte" | "short" => (PhysicalType::INT64, ConvertedType::NONE),
        "bigint" | "int8" | "long" => {
            if col.is_unsigned {
                (PhysicalType::BYTE_ARRAY, ConvertedType::UTF8)
            } else {
                (PhysicalType::INT64, ConvertedType::NONE)
            }
        }
        "float" | "float4" | "real" | "double" | "double precision" | "float8" => {
            (PhysicalType::DOUBLE, ConvertedType::NONE)
        }
        _ => (PhysicalType::BYTE_ARRAY, ConvertedType::UTF8),
    }
}

fn estimate_json_value_bytes(v: &JsonValue) -> usize {
    match v {
        JsonValue::Null => 4,
        JsonValue::Bool(_) => 5,
        JsonValue::Number(_) => 16,
        JsonValue::String(s) => s.len().saturating_add(2),
        JsonValue::Array(items) => items.iter().fold(2usize, |acc, it| {
            acc.saturating_add(estimate_json_value_bytes(it))
                .saturating_add(1)
        }),
        JsonValue::Object(map) => map.iter().fold(2usize, |acc, (k, val)| {
            acc.saturating_add(k.len())
                .saturating_add(estimate_json_value_bytes(val))
                .saturating_add(4)
        }),
    }
}

fn estimate_cell_value_bytes(v: &CellValue) -> usize {
    match v {
        CellValue::Null => 4,
        CellValue::Bool(_) => 5,
        CellValue::Int(_) | CellValue::UInt(_) | CellValue::Float(_) => 16,
        CellValue::Decimal(s) | CellValue::String(s) => s.len().saturating_add(4),
        CellValue::Bytes(b) => b.len().saturating_add(4),
        CellValue::Json(j) => estimate_json_value_bytes(j).saturating_add(4),
        CellValue::Array(items) => items.iter().fold(8usize, |acc, it| {
            acc.saturating_add(estimate_cell_value_bytes(it))
        }),
        CellValue::Map(m) => m.iter().fold(8usize, |acc, (k, val)| {
            acc.saturating_add(k.len())
                .saturating_add(estimate_cell_value_bytes(val))
                .saturating_add(4)
        }),
    }
}

/// Zero-allocation recursive byte size estimate for a `RowRecord`, used by ObjectStore, HDFS,
/// and File rolling buffers so wide/BLOB rows never bypass `max_file_size_mb` and OOM.
pub fn estimate_row_record_bytes(row: &RowRecord) -> usize {
    let payload: usize = row
        .values
        .iter()
        .fold(0usize, |acc, v| acc.saturating_add(estimate_cell_value_bytes(v)));
    payload.max(32)
}

/// Writes `RowRecord`s into a real Snappy-compressed pure-Rust Apache Parquet binary buffer.
/// Merges the union of column names across ALL rows and looks up every cell strictly BY NAME
/// (never by positional index) so reordered or heterogeneous rows never swap columns or drop values.
pub fn encode_parquet(rows: &[RowRecord]) -> Result<Vec<u8>> {
    encode_parquet_with_schema(rows, None)
}

/// Schema-aware Parquet encoder: honors `target_schema` column order and physical/converted types
/// when provided so all-NULL batches produce identical Parquet column types to non-NULL batches.
pub fn encode_parquet_with_schema(
    rows: &[RowRecord],
    target_schema: Option<&TableSchema>,
) -> Result<Vec<u8>> {
    encode_parquet_with_schema_and_compression(rows, target_schema, FileCompression::Snappy)
}

/// Schema-aware Parquet encoder honoring the configured [`FileCompression`] codec.
pub fn encode_parquet_with_schema_and_compression(
    rows: &[RowRecord],
    target_schema: Option<&TableSchema>,
    compression: FileCompression,
) -> Result<Vec<u8>> {
    if rows.is_empty() && target_schema.is_none_or(|ts| ts.columns.is_empty()) {
        return Ok(Vec::new());
    }
    let mut col_names: Vec<String> = Vec::new();
    if let Some(ts) = target_schema {
        for c in &ts.columns {
            if !col_names.iter().any(|existing| existing.eq_ignore_ascii_case(&c.name)) {
                col_names.push(c.name.clone());
            }
        }
    }
    for r in rows {
        for c in &r.columns {
            if !col_names.iter().any(|existing| existing.eq_ignore_ascii_case(c)) {
                col_names.push(c.clone());
            }
        }
    }
    if col_names.is_empty() {
        return Ok(Vec::new());
    }

    let mut fields = Vec::with_capacity(col_names.len());
    let mut col_kinds: Vec<PhysicalType> = Vec::with_capacity(col_names.len());

    for name in &col_names {
        let (pt, ct) = if let Some(col_schema) = target_schema.and_then(|ts| ts.column(name)) {
            parquet_type_from_column_schema(col_schema)
        } else {
            let mut saw_bool = false;
            let mut saw_int = false;
            let mut saw_float = false;
            let mut saw_other = false;
            for r in rows {
                match r.get(name) {
                    None | Some(CellValue::Null) => {}
                    Some(CellValue::Bool(_)) => saw_bool = true,
                    Some(CellValue::Int(_)) => saw_int = true,
                    Some(CellValue::UInt(u)) if *u <= i64::MAX as u64 => saw_int = true,
                    Some(CellValue::Float(_)) => saw_float = true,
                    Some(_) => saw_other = true,
                }
            }
            if saw_other {
                (PhysicalType::BYTE_ARRAY, ConvertedType::UTF8)
            } else if saw_bool && !saw_int && !saw_float {
                (PhysicalType::BOOLEAN, ConvertedType::NONE)
            } else if saw_int && !saw_bool && !saw_float {
                (PhysicalType::INT64, ConvertedType::NONE)
            } else if saw_float && !saw_bool {
                (PhysicalType::DOUBLE, ConvertedType::NONE)
            } else {
                (PhysicalType::BYTE_ARRAY, ConvertedType::UTF8)
            }
        };
        col_kinds.push(pt);
        let field = Type::primitive_type_builder(name, pt)
            .with_repetition(Repetition::OPTIONAL)
            .with_converted_type(ct)
            .build()?;
        fields.push(Arc::new(field));
    }

    let schema = Arc::new(
        Type::group_type_builder("rustcdc_schema")
            .with_fields(fields)
            .build()?,
    );
    let pq_comp = match compression {
        FileCompression::None => ParquetCompression::UNCOMPRESSED,
        FileCompression::Gzip => ParquetCompression::GZIP(GzipLevel::default()),
        FileCompression::Snappy => ParquetCompression::SNAPPY,
        FileCompression::Zstd => {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Parquet 写入暂未启用 ZSTD 压缩特性，请改用 snappy、gzip 或 none"
            ));
        }
    };
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(pq_comp)
            .build(),
    );

    let mut out_buf = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut out_buf, schema, props)?;
    if !rows.is_empty() {
        let mut rg = writer.next_row_group()?;

        for (col_name, pt) in col_names.iter().zip(col_kinds.iter()) {
        let Some(mut col_writer) = rg.next_column()? else {
            break;
        };
        let mut def_levels = Vec::with_capacity(rows.len());
        match (pt, col_writer.untyped()) {
            (PhysicalType::BOOLEAN, ColumnWriter::BoolColumnWriter(w)) => {
                let mut vals = Vec::new();
                for r in rows {
                    match r.get(col_name) {
                        Some(CellValue::Bool(b)) => {
                            def_levels.push(1i16);
                            vals.push(*b);
                        }
                        Some(CellValue::Int(0)) | Some(CellValue::UInt(0)) => {
                            def_levels.push(1i16);
                            vals.push(false);
                        }
                        Some(CellValue::Int(1)) | Some(CellValue::UInt(1)) => {
                            def_levels.push(1i16);
                            vals.push(true);
                        }
                        Some(CellValue::String(s)) if s.eq_ignore_ascii_case("true") || s == "1" => {
                            def_levels.push(1i16);
                            vals.push(true);
                        }
                        Some(CellValue::String(s)) if s.eq_ignore_ascii_case("false") || s == "0" => {
                            def_levels.push(1i16);
                            vals.push(false);
                        }
                        None | Some(CellValue::Null) => def_levels.push(0i16),
                        Some(other) => {
                            return Err(anyhow!(
                                "Parquet column '{}' expected BOOLEAN, got {:?}",
                                col_name,
                                other
                            ));
                        }
                    }
                }
                w.write_batch(&vals, Some(&def_levels), None)?;
            }
            (PhysicalType::INT64, ColumnWriter::Int64ColumnWriter(w)) => {
                let mut vals = Vec::new();
                for r in rows {
                    match r.get(col_name) {
                        Some(CellValue::Int(v)) => {
                            def_levels.push(1i16);
                            vals.push(*v);
                        }
                        Some(CellValue::UInt(u)) if *u <= i64::MAX as u64 => {
                            def_levels.push(1i16);
                            vals.push(*u as i64);
                        }
                        Some(CellValue::Bool(b)) => {
                            // Supports MySQL TINYINT(1) decoded as Bool targeting Parquet INT64
                            def_levels.push(1i16);
                            vals.push(if *b { 1i64 } else { 0i64 });
                        }
                        Some(CellValue::Decimal(s)) => {
                            let parsed = parse_integer_decimal_i64(s).ok_or_else(|| {
                                anyhow!(
                                    "Parquet column '{}' expected INT64, got non-integer Decimal({:?})",
                                    col_name,
                                    s
                                )
                            })?;
                            def_levels.push(1i16);
                            vals.push(parsed);
                        }
                        Some(CellValue::String(s)) => {
                            let parsed = parse_integer_decimal_i64(s).ok_or_else(|| {
                                anyhow!(
                                    "Parquet column '{}' expected INT64, got String({:?})",
                                    col_name,
                                    s
                                )
                            })?;
                            def_levels.push(1i16);
                            vals.push(parsed);
                        }
                        None | Some(CellValue::Null) => def_levels.push(0i16),
                        Some(other) => {
                            return Err(anyhow!(
                                "Parquet column '{}' expected INT64, got {:?}",
                                col_name,
                                other
                            ));
                        }
                    }
                }
                w.write_batch(&vals, Some(&def_levels), None)?;
            }
            (PhysicalType::DOUBLE, ColumnWriter::DoubleColumnWriter(w)) => {
                let mut vals = Vec::new();
                for r in rows {
                    match r.get(col_name) {
                        Some(CellValue::Float(v)) => {
                            def_levels.push(1i16);
                            vals.push(*v);
                        }
                        Some(CellValue::Int(i)) => {
                            def_levels.push(1i16);
                            vals.push(*i as f64);
                        }
                        Some(CellValue::UInt(u)) => {
                            def_levels.push(1i16);
                            vals.push(*u as f64);
                        }
                        Some(CellValue::Decimal(s)) | Some(CellValue::String(s)) => {
                            let parsed = s.trim().parse::<f64>().map_err(|_| {
                                anyhow!(
                                    "Parquet column '{}' expected DOUBLE, got {:?}",
                                    col_name,
                                    s
                                )
                            })?;
                            def_levels.push(1i16);
                            vals.push(parsed);
                        }
                        None | Some(CellValue::Null) => def_levels.push(0i16),
                        Some(other) => {
                            return Err(anyhow!(
                                "Parquet column '{}' expected DOUBLE, got {:?}",
                                col_name,
                                other
                            ));
                        }
                    }
                }
                w.write_batch(&vals, Some(&def_levels), None)?;
            }
            (_, ColumnWriter::ByteArrayColumnWriter(w)) => {
                let mut vals = Vec::new();
                for r in rows {
                    match r.get(col_name).and_then(|v| v.to_display_string()) {
                        Some(s) => {
                            def_levels.push(1i16);
                            vals.push(ByteArray::from(s.as_str()));
                        }
                        None => def_levels.push(0i16),
                    }
                }
                w.write_batch(&vals, Some(&def_levels), None)?;
            }
            _ => {}
        }
        col_writer.close()?;
        }
        rg.close()?;
    }
    writer.close()?;
    Ok(out_buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_parquet_preserves_reordered_and_heterogeneous_columns_by_name() {
        let rows = vec![
            RowRecord {
                columns: vec!["id".into(), "label".into(), "dyn_val".into()],
                values: vec![
                    CellValue::Int(1),
                    CellValue::String("A".into()),
                    CellValue::Int(100),
                ],
            },
            RowRecord {
                // Reordered columns + new column `extra` + heterogeneous string in `dyn_val`
                columns: vec!["label".into(), "extra".into(), "id".into(), "dyn_val".into()],
                values: vec![
                    CellValue::String("B".into()),
                    CellValue::Bool(true),
                    CellValue::Int(2),
                    CellValue::String("non_int".into()),
                ],
            },
        ];

        let pq = encode_parquet(&rows).unwrap();
        let parsed = parse_parquet(pq).unwrap();
        assert_eq!(parsed.len(), 2);

        assert_eq!(parsed[0].get("id"), Some(&CellValue::Int(1)));
        assert_eq!(parsed[0].get("label"), Some(&CellValue::String("A".into())));
        assert_eq!(parsed[0].get("extra"), Some(&CellValue::Null));
        assert_eq!(parsed[0].get("dyn_val"), Some(&CellValue::String("100".into())));

        assert_eq!(parsed[1].get("id"), Some(&CellValue::Int(2)));
        assert_eq!(parsed[1].get("label"), Some(&CellValue::String("B".into())));
        assert_eq!(parsed[1].get("extra"), Some(&CellValue::Bool(true)));
        assert_eq!(parsed[1].get("dyn_val"), Some(&CellValue::String("non_int".into())));
    }

    #[test]
    fn decodes_parquet_decimal_twos_complement_accurately() {
        use parquet::data_type::Decimal;

        // Positive 123.45 (int32 = 12345, scale = 2)
        assert_eq!(decode_parquet_decimal(&12345i32.to_be_bytes(), 2), "123.45");
        // Negative -123.45
        assert_eq!(decode_parquet_decimal(&(-12345i32).to_be_bytes(), 2), "-123.45");
        // Leading zeros after decimal point: -0.0005
        assert_eq!(decode_parquet_decimal(&(-5i16).to_be_bytes(), 4), "-0.0005");
        assert_eq!(decode_parquet_decimal(&5i16.to_be_bytes(), 4), "0.0005");
        // Zero
        assert_eq!(decode_parquet_decimal(&0i32.to_be_bytes(), 2), "0.00");
        assert_eq!(decode_parquet_decimal(&0i32.to_be_bytes(), 0), "0");
        // Negative scale (multiply by 10^3)
        assert_eq!(decode_parquet_decimal(&42i32.to_be_bytes(), -3), "42000");
        // Decimal128 high precision
        let big: i128 = 123_456_789_012_345_678_901_234_567_890;
        assert_eq!(
            decode_parquet_decimal(&big.to_be_bytes(), 6),
            "123456789012345678901234.567890"
        );
        // Through Field::Decimal directly (must NOT return Rust Debug representation!)
        let d = Decimal::from_i32(99950, 10, 2);
        assert_eq!(
            parquet_field_to_cell(&Field::Decimal(d)),
            CellValue::Decimal("999.50".to_string())
        );
    }

    #[test]
    fn jsonl_chinese_error_does_not_panic_and_delimited_aligns_by_column_name() {
        // Long Chinese malformed JSONL line > 120 bytes must NOT panic on UTF-8 char boundary
        let bad_chinese = format!("{{{}}}", "中文数据字段异常内容".repeat(20));
        let err = parse_jsonl(bad_chinese.as_bytes()).unwrap_err();
        assert!(err.to_string().contains("invalid JSONL line"));

        // encode_delimited aligns reordered rows by column name
        let rows = vec![
            RowRecord {
                columns: vec!["id".into(), "name".into()],
                values: vec![CellValue::Int(1), CellValue::String("Alice".into())],
            },
            RowRecord {
                columns: vec!["name".into(), "id".into()],
                values: vec![CellValue::String("Bob".into()), CellValue::Int(2)],
            },
        ];
        let csv = encode_delimited(&rows, ',', true);
        let back = parse_delimited(&csv, b',', true).unwrap();
        assert_eq!(back[1].get("id"), Some(&CellValue::String("2".into())));
        assert_eq!(back[1].get("name"), Some(&CellValue::String("Bob".into())));

        // gzip bomb protection rejects decompressed output exceeding bound
        let big = vec![b'A'; 4096];
        let gz = maybe_gzip(true, big).unwrap();
        assert!(maybe_gunzip_bounded("bomb.csv.gz", gz, 1024).is_err());
    }

    #[test]
    fn encode_parquet_with_schema_keeps_all_null_batch_types_identical() {
        let ts = TableSchema {
            database: "db".into(),
            table: "events".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ColumnSchema::from_raw_type("score", "double"),
                ColumnSchema::from_raw_type("active", "boolean"),
                ColumnSchema::from_raw_type("note", "varchar(64)"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let all_null_rows = vec![RowRecord {
            columns: vec!["id".into(), "score".into(), "active".into(), "note".into()],
            values: vec![CellValue::Null, CellValue::Null, CellValue::Null, CellValue::Null],
        }];
        let pq = encode_parquet_with_schema(&all_null_rows, Some(&ts)).unwrap();
        let reader = SerializedFileReader::new(Bytes::from(pq)).unwrap();
        let cols = reader.metadata().file_metadata().schema_descr().columns();
        assert_eq!(cols.len(), 4);
        assert_eq!(cols[0].physical_type(), PhysicalType::INT64);
        assert_eq!(cols[1].physical_type(), PhysicalType::DOUBLE);
        assert_eq!(cols[2].physical_type(), PhysicalType::BOOLEAN);
        assert_eq!(cols[3].physical_type(), PhysicalType::BYTE_ARRAY);
    }

    #[test]
    fn csv_bom_quoted_headers_unclosed_quote_multiline_truncation_parquet_int64_bool_decimal_and_nested_fields() {
        // EXT-P0-10: UTF-8 BOM before quoted headers parses cleanly without leaving literal quotes
        let bom_csv = "\u{feff}\"id\",\"full,name\"\r\n\"1\",\"Alice, A\"\r\n";
        let rows = parse_delimited(bom_csv.as_bytes(), b',', true).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].columns, vec!["id", "full,name"]);
        assert_eq!(rows[0].get("id"), Some(&CellValue::String("1".into())));
        assert_eq!(rows[0].get("full,name"), Some(&CellValue::String("Alice, A".into())));

        // EXT-P0-10: unclosed quoted field returns explicit Err
        let unclosed = "\"id\",\"bio\"\n\"1\",\"unterminated\nline2";
        assert!(parse_delimited(unclosed.as_bytes(), b',', true).is_err());

        // EXT-P0-10: multiline quoted CSV head-sample truncation stops cleanly at complete record boundary
        let sample = b"\"id\",\"bio\"\n\"1\",\"line1\nline2\"\n\"2\",\"broken\nmid-quote";
        let cut = truncate_delimited_head_sample(sample).unwrap();
        let truncated_rows = parse_delimited(&sample[..cut], b',', true).unwrap();
        assert_eq!(truncated_rows.len(), 1);
        assert_eq!(truncated_rows[0].get("bio"), Some(&CellValue::String("line1\nline2".into())));

        // EXT-P0-10: Parquet INT64 writer accepts Bool (MySQL TINYINT(1)) and integer Decimal
        let ts = TableSchema {
            database: "db".into(),
            table: "flags".into(),
            columns: vec![
                ColumnSchema::from_raw_type("is_vip", "tinyint(1)"),
                ColumnSchema::from_raw_type("qty", "bigint"),
            ],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let mixed_rows = vec![
            RowRecord {
                columns: vec!["is_vip".into(), "qty".into()],
                values: vec![CellValue::Bool(true), CellValue::Decimal("42.00".into())],
            },
            RowRecord {
                columns: vec!["is_vip".into(), "qty".into()],
                values: vec![CellValue::Bool(false), CellValue::Decimal("-7".into())],
            },
        ];
        let pq = encode_parquet_with_schema(&mixed_rows, Some(&ts)).unwrap();
        let parsed = parse_parquet(pq).unwrap();
        assert_eq!(parsed[0].get("is_vip"), Some(&CellValue::Int(1)));
        assert_eq!(parsed[0].get("qty"), Some(&CellValue::Int(42)));
        assert_eq!(parsed[1].get("is_vip"), Some(&CellValue::Int(0)));
        assert_eq!(parsed[1].get("qty"), Some(&CellValue::Int(-7)));

        // Non-integer decimal targeting INT64 still errors explicitly
        let bad_dec = vec![RowRecord {
            columns: vec!["is_vip".into(), "qty".into()],
            values: vec![CellValue::Bool(true), CellValue::Decimal("42.5".into())],
        }];
        assert!(encode_parquet_with_schema(&bad_dec, Some(&ts)).is_err());

        // COS P2: Field::Date checked_add never panics on i32::MAX / i32::MIN
        assert_eq!(
            parquet_field_to_cell(&Field::Date(i32::MAX)),
            CellValue::Int(i32::MAX as i64)
        );
        assert_eq!(
            parquet_field_to_cell(&Field::Date(0)),
            CellValue::String("1970-01-01".into())
        );

        // COS P2: Complex Parquet ListInternal / MapInternal / Group convert to structured CellValues
        let list_schema = Arc::new(
            Type::group_type_builder("tags")
                .with_repetition(Repetition::OPTIONAL)
                .with_converted_type(ConvertedType::LIST)
                .with_fields(vec![Arc::new(
                    Type::group_type_builder("list")
                        .with_repetition(Repetition::REPEATED)
                        .with_fields(vec![Arc::new(
                            Type::primitive_type_builder("element", PhysicalType::INT32)
                                .with_repetition(Repetition::OPTIONAL)
                                .build()
                                .unwrap(),
                        )])
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let map_schema = Arc::new(
            Type::group_type_builder("attrs")
                .with_repetition(Repetition::OPTIONAL)
                .with_converted_type(ConvertedType::MAP)
                .with_fields(vec![Arc::new(
                    Type::group_type_builder("key_value")
                        .with_repetition(Repetition::REPEATED)
                        .with_fields(vec![
                            Arc::new(
                                Type::primitive_type_builder("key", PhysicalType::BYTE_ARRAY)
                                    .with_repetition(Repetition::REQUIRED)
                                    .with_converted_type(ConvertedType::UTF8)
                                    .build()
                                    .unwrap(),
                            ),
                            Arc::new(
                                Type::primitive_type_builder("value", PhysicalType::INT64)
                                    .with_repetition(Repetition::OPTIONAL)
                                    .build()
                                    .unwrap(),
                            ),
                        ])
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let group_schema = Arc::new(
            Type::group_type_builder("meta")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("nested_k", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::OPTIONAL)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let nested_root = Arc::new(
            Type::group_type_builder("nested_schema")
                .with_fields(vec![list_schema, map_schema, group_schema])
                .build()
                .unwrap(),
        );
        let mut nested_buf = Vec::new();
        let mut nw = SerializedFileWriter::new(
            &mut nested_buf,
            nested_root,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let mut nrg = nw.next_row_group().unwrap();
        // Column 0: tags.list.element = [10, 20]
        if let Some(mut cw) = nrg.next_column().unwrap() {
            if let ColumnWriter::Int32ColumnWriter(w) = cw.untyped() {
                w.write_batch(&[10, 20], Some(&[3, 3]), Some(&[0, 1])).unwrap();
            }
            cw.close().unwrap();
        }
        // Column 1: attrs.key_value.key = ["k"]
        if let Some(mut cw) = nrg.next_column().unwrap() {
            if let ColumnWriter::ByteArrayColumnWriter(w) = cw.untyped() {
                w.write_batch(&[ByteArray::from("k")], Some(&[2]), Some(&[0])).unwrap();
            }
            cw.close().unwrap();
        }
        // Column 2: attrs.key_value.value = [9]
        if let Some(mut cw) = nrg.next_column().unwrap() {
            if let ColumnWriter::Int64ColumnWriter(w) = cw.untyped() {
                w.write_batch(&[9], Some(&[3]), Some(&[0])).unwrap();
            }
            cw.close().unwrap();
        }
        // Column 3: meta.nested_k = "v"
        if let Some(mut cw) = nrg.next_column().unwrap() {
            if let ColumnWriter::ByteArrayColumnWriter(w) = cw.untyped() {
                w.write_batch(&[ByteArray::from("v")], Some(&[2]), None).unwrap();
            }
            cw.close().unwrap();
        }
        nrg.close().unwrap();
        nw.close().unwrap();

        let nested_rows = parse_parquet(nested_buf).unwrap();
        assert_eq!(nested_rows.len(), 1);
        assert_eq!(
            nested_rows[0].get("tags"),
            Some(&CellValue::Array(vec![CellValue::Int(10), CellValue::Int(20)]))
        );
        let mut expected_map = BTreeMap::new();
        expected_map.insert("k".to_string(), CellValue::Int(9));
        assert_eq!(nested_rows[0].get("attrs"), Some(&CellValue::Map(expected_map)));
        let mut expected_group = BTreeMap::new();
        expected_group.insert("nested_k".to_string(), CellValue::String("v".into()));
        assert_eq!(nested_rows[0].get("meta"), Some(&CellValue::Map(expected_group)));
    }

    #[test]
    fn os3_os5_os7_os8_multigz_custom_delim_trunc_empty_str_null_roundtrip_and_empty_parquet_schema()
    {
        // OS-5: Multi-member GZIP stream is decompressed completely (not truncated after member 1)
        let mut multi_gz = compress_bytes(FileCompression::Gzip, b"a,b\n1,hello\n".to_vec()).unwrap();
        let member2 = compress_bytes(FileCompression::Gzip, b"2,world\n".to_vec()).unwrap();
        multi_gz.extend_from_slice(&member2);
        let decompressed = decompress_bounded("multi.csv.gz", multi_gz, 65_536).unwrap();
        assert_eq!(decompressed, b"a,b\n1,hello\n2,world\n");

        // OS-3: truncate_delimited_head_sample_with_delim respects custom delimiter `|`
        let pipe_sample = b"id|bio\n1|\"line1\nline2\"\n2|\"broken\nmid";
        let cut = truncate_delimited_head_sample_with_delim(pipe_sample, b'|').unwrap();
        assert_eq!(&pipe_sample[..cut], b"id|bio\n1|\"line1\nline2\"\n");

        // OS-7: Quoted "" stays empty string (not Null), literal \N stays "\N" when null_format=\N,
        // and custom line_delimiter round-trips losslessly even when cell contains line_delimiter
        let rows_no_nf = vec![RowRecord {
            columns: vec!["id".into(), "empty_s".into(), "null_v".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::String(String::new()),
                CellValue::Null,
            ],
        }];
        let opts_default = TextFormatOptions::default();
        let enc = encode_delimited_with_options(&rows_no_nf, &opts_default).unwrap();
        let back = parse_delimited_with_options(&enc, &opts_default).unwrap();
        assert_eq!(back[0].get("empty_s"), Some(&CellValue::String(String::new())));
        assert_eq!(back[0].get("null_v"), Some(&CellValue::Null));

        let rows_custom = vec![
            RowRecord {
                columns: vec!["id".into(), "note".into(), "missing".into()],
                values: vec![
                    CellValue::Int(1),
                    CellValue::String("\\N".into()),
                    CellValue::Null,
                ],
            },
            RowRecord {
                columns: vec!["id".into(), "note".into(), "missing".into()],
                values: vec![
                    CellValue::Int(2),
                    CellValue::String("has||ld".into()),
                    CellValue::String("ok".into()),
                ],
            },
        ];
        let opts_custom = TextFormatOptions {
            encoding: "UTF-8".into(),
            field_delimiter: "|".into(),
            line_delimiter: "||".into(),
            null_format: Some("\\N".into()),
            has_header: true,
        };
        let enc_custom = encode_delimited_with_options(&rows_custom, &opts_custom).unwrap();
        let back_custom = parse_delimited_with_options(&enc_custom, &opts_custom).unwrap();
        assert_eq!(back_custom.len(), 2);
        assert_eq!(
            back_custom[0].get("note"),
            Some(&CellValue::String("\\N".into()))
        );
        assert_eq!(back_custom[0].get("missing"), Some(&CellValue::Null));
        assert_eq!(
            back_custom[1].get("note"),
            Some(&CellValue::String("has||ld".into()))
        );

        // OS-8: Empty (0-row) Parquet file still yields complete schema via SchemaDescriptor
        let empty_schema = Arc::new(
            Type::group_type_builder("empty_root")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("id", PhysicalType::INT64)
                            .with_repetition(Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("name", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_converted_type(ConvertedType::UTF8)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let mut empty_pq = Vec::new();
        let writer = SerializedFileWriter::new(
            &mut empty_pq,
            empty_schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        writer.close().unwrap();

        assert!(parse_parquet(empty_pq.clone()).unwrap().is_empty());
        let cols = introspect_parquet_schema(empty_pq).unwrap();
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "id");
        assert!(!cols[0].nullable);
        assert_eq!(cols[1].name, "name");
        assert!(cols[1].nullable);
    }

    #[test]
    fn parquet_compression_codecs_and_row_byte_estimation_work() {
        let rows = vec![RowRecord {
            columns: vec!["id".into(), "blob".into()],
            values: vec![CellValue::Int(1), CellValue::String("A".repeat(4096))],
        }];
        assert!(estimate_row_record_bytes(&rows[0]) >= 4096);

        for (comp, expected_codec) in [
            (FileCompression::None, ParquetCompression::UNCOMPRESSED),
            (FileCompression::Snappy, ParquetCompression::SNAPPY),
            (FileCompression::Gzip, ParquetCompression::GZIP(GzipLevel::default())),
        ] {
            let bytes = encode_parquet_with_schema_and_compression(&rows, None, comp).unwrap();
            let reader = SerializedFileReader::new(Bytes::from(bytes.clone())).unwrap();
            let codec = reader.metadata().row_group(0).column(0).compression();
            assert_eq!(codec, expected_codec);
            let decoded = parse_parquet(bytes).unwrap();
            assert_eq!(decoded.len(), 1);
            assert_eq!(decoded[0].get("id"), Some(&CellValue::Int(1)));
        }
        // ZSTD returns explicit fail-fast error instead of panicking inside parquet writer
        assert!(encode_parquet_with_schema_and_compression(&rows, None, FileCompression::Zstd).is_err());
    }
}
