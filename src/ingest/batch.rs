//! Batch parsing: JSONL `upsert`/`delete` lines, or OpenSearch `_bulk` NDJSON, into one op type.
//!
//! Input is streamed one line at a time, so memory is bounded by the longest line.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use flate2::read::MultiGzDecoder;
use serde_json::{Map, Value};

use crate::format::schema::{Attr, Doc, MAX_TIMESTAMP_MS};
use crate::{Error, Result};

/// One batch operation (FR4, FR6).
#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    /// Replaces the whole document.
    Upsert(Doc),
    /// Deletes the id; a missing id is not an error.
    Delete { id: String },
}

impl Op {
    pub fn id(&self) -> &str {
        match self {
            Op::Upsert(doc) => &doc.id,
            Op::Delete { id } => id,
        }
    }
}

/// The batch file format, chosen by the first line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// `{"op": "upsert", "id", "title", "body", "url"?, "fields"?}` or `{"op": "delete", "id"}`.
    Jsonl,
    /// OpenSearch `_bulk`: `index`/`create` action + source line, or `delete` action.
    Bulk,
}

/// Default longest line a batch reader accepts (16 MiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 16 << 20;

/// Limits and checks of a batch reader.
#[derive(Clone, Debug)]
pub struct BatchOptions {
    /// Longest line in bytes, without its line ending; a longer line is a batch error.
    pub max_line_bytes: usize,
    /// The target index: a `_bulk` `_index` that differs from it is an error.
    pub index: Option<String>,
}

impl Default for BatchOptions {
    fn default() -> Self {
        BatchOptions {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            index: None,
        }
    }
}

/// An op and the line it starts on (1-based; the action line for `_bulk`).
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub line: u64,
    pub op: Op,
}

/// Streams a batch as `Entry`s and stops at the first bad line, with its number.
pub struct BatchReader<R> {
    input: R,
    format: Format,
    line: u64,
    first: Option<String>,
    done: bool,
    options: BatchOptions,
    timestamp_field: Option<String>,
}

impl BatchReader<Box<dyn BufRead + Send>> {
    /// Opens a batch file; a `.gz` name is read through gzip.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with(path, BatchOptions::default())
    }

    /// Like [`BatchReader::open`], with limits and the target index.
    pub fn open_with(path: &Path, options: BatchOptions) -> Result<Self> {
        let file = File::open(path)?;
        let input: Box<dyn BufRead + Send> = if path.extension().is_some_and(|e| e == "gz") {
            Box::new(BufReader::new(MultiGzDecoder::new(file)))
        } else {
            Box::new(BufReader::new(file))
        };
        BatchReader::new_with(input, options)
    }
}

impl<R: BufRead> BatchReader<R> {
    /// Reads the first line to choose the format (stdin works too).
    pub fn new(input: R) -> Result<Self> {
        Self::new_with(input, BatchOptions::default())
    }

    /// Like [`BatchReader::new`], with limits and the target index.
    pub fn new_with(mut input: R, options: BatchOptions) -> Result<Self> {
        let first = read_line(&mut input, 1, options.max_line_bytes)?;
        let format = match &first {
            Some(line) if is_bulk_action(line) => Format::Bulk,
            _ => Format::Jsonl,
        };
        Ok(BatchReader {
            input,
            format,
            line: 0,
            first,
            done: false,
            options,
            timestamp_field: None,
        })
    }

    pub fn format(&self) -> Format {
        self.format
    }

    /// Sets the index's configured timestamp field name: in JSONL upserts and `_bulk` sources
    /// that top-level key is accepted as an epoch-millisecond integer and lifted out of `fields`.
    pub fn with_timestamp_field(mut self, field: Option<&str>) -> Self {
        self.timestamp_field = field.map(str::to_string);
        self
    }

    /// The timestamp field this reader accepts, if any.
    pub fn timestamp_field(&self) -> Option<&str> {
        self.timestamp_field.as_deref()
    }

    fn next_line(&mut self) -> Result<Option<String>> {
        let line = match self.first.take() {
            Some(l) => Some(l),
            None => read_line(&mut self.input, self.line + 1, self.options.max_line_bytes)?,
        };
        if line.is_some() {
            self.line += 1;
        }
        Ok(line)
    }

    fn next_entry(&mut self) -> Result<Option<Entry>> {
        let Some(text) = self.next_line()? else {
            return Ok(None);
        };
        let line = self.line;
        let fail = |reason: String| Error::Batch { line, reason };
        let value = parse_object(&text).map_err(fail)?;
        let op = match self.format {
            Format::Jsonl => jsonl_op(value, self.timestamp_field.as_deref()).map_err(fail)?,
            Format::Bulk => {
                match bulk_action(value, self.options.index.as_deref()).map_err(fail)? {
                    BulkAction::Delete(id) => Op::Delete { id },
                    BulkAction::Index(id) => {
                        let Some(source) = self.next_line()? else {
                            return Err(Error::Batch {
                                line: line + 1,
                                reason: "missing the source line of the action".into(),
                            });
                        };
                        let source_line = self.line;
                        let fail = |reason: String| Error::Batch {
                            line: source_line,
                            reason,
                        };
                        let source = parse_object(&source).map_err(fail)?;
                        Op::Upsert(
                            bulk_doc(id, source, self.timestamp_field.as_deref()).map_err(fail)?,
                        )
                    }
                }
            }
        };
        Ok(Some(Entry { line, op }))
    }
}

impl<R: BufRead> Iterator for BatchReader<R> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let res = self.next_entry().transpose();
        if !matches!(res, Some(Ok(_))) {
            self.done = true;
        }
        res
    }
}

/// One line without its line ending, or `None` at the end of the input. Reads at most
/// `max + 1` bytes of a line, so a longer line fails without being buffered.
fn read_line<R: BufRead>(input: &mut R, line: u64, max: usize) -> Result<Option<String>> {
    let mut buf = Vec::new();
    let read = input
        .by_ref()
        .take(max as u64 + 1 + 2)
        .read_until(b'\n', &mut buf)?;
    if read == 0 {
        return Ok(None);
    }
    let mut end = buf.len();
    while end > 0 && matches!(buf[end - 1], b'\n' | b'\r') {
        end -= 1;
    }
    if end > max {
        return Err(Error::Batch {
            line,
            reason: format!("line is longer than {max} bytes"),
        });
    }
    buf.truncate(end);
    String::from_utf8(buf).map(Some).map_err(|_| Error::Batch {
        line,
        reason: "line is not valid UTF-8".into(),
    })
}

fn is_bulk_action(line: &str) -> bool {
    match serde_json::from_str::<Value>(line) {
        Ok(Value::Object(m)) => {
            m.len() == 1
                && m.iter().all(|(k, v)| {
                    matches!(k.as_str(), "index" | "create" | "delete" | "update") && v.is_object()
                })
        }
        _ => false,
    }
}

type Reason<T> = std::result::Result<T, String>;

fn parse_object(line: &str) -> Reason<Map<String, Value>> {
    if line.trim().is_empty() {
        return Err("empty line".into());
    }
    match serde_json::from_str::<Value>(line) {
        Ok(Value::Object(m)) => Ok(m),
        Ok(_) => Err("not a JSON object".into()),
        Err(e) => Err(format!("invalid JSON: {e}")),
    }
}

fn jsonl_op(mut m: Map<String, Value>, timestamp_field: Option<&str>) -> Reason<Op> {
    let op = take_string(&mut m, "op")?.ok_or("missing \"op\"")?;
    let id = take_id(&mut m, "id")?;
    match op.as_str() {
        "delete" => {
            no_other_keys(&m)?;
            Ok(Op::Delete { id })
        }
        "upsert" => {
            let title = take_string(&mut m, "title")?.ok_or("missing \"title\"")?;
            let body = take_string(&mut m, "body")?.ok_or("missing \"body\"")?;
            let url = take_string(&mut m, "url")?;
            let timestamp = take_timestamp(&mut m, timestamp_field)?;
            let fields = match m.remove("fields") {
                None => BTreeMap::new(),
                Some(Value::Object(f)) => {
                    let mut fields = BTreeMap::new();
                    for (k, v) in f {
                        reject_nested_timestamp(&k, timestamp_field)?;
                        fields.insert(k.clone(), attr(&k, v)?);
                    }
                    fields
                }
                Some(_) => return Err("\"fields\" must be an object".into()),
            };
            no_other_keys(&m)?;
            Ok(Op::Upsert(Doc {
                id,
                title,
                body,
                url,
                fields,
                timestamp,
            }))
        }
        other => Err(format!(
            "op must be \"upsert\" or \"delete\", not {other:?}"
        )),
    }
}

enum BulkAction {
    Index(String),
    Delete(String),
}

fn bulk_action(m: Map<String, Value>, target: Option<&str>) -> Reason<BulkAction> {
    let mut it = m.into_iter();
    let (Some((action, Value::Object(mut meta))), None) = (it.next(), it.next()) else {
        return Err("a _bulk action line must be one action with an object".into());
    };
    let id = take_id(&mut meta, "_id")?;
    match (meta.remove("_index"), target) {
        (Some(Value::String(i)), Some(t)) if i != t => {
            return Err(format!("\"_index\" is {i:?}, the target index is {t:?}"));
        }
        (Some(Value::String(_)) | None, _) => {}
        (Some(_), _) => return Err("\"_index\" must be a string".into()),
    }
    no_other_keys(&meta)?;
    match action.as_str() {
        "index" | "create" => Ok(BulkAction::Index(id)),
        "delete" => Ok(BulkAction::Delete(id)),
        other => Err(format!("unsupported _bulk action {other:?}")),
    }
}

/// A `_bulk` source: `title`, `body` and `url` are document fields, the configured timestamp
/// key is the timestamp value, and other keys are attributes.
fn bulk_doc(id: String, mut m: Map<String, Value>, timestamp_field: Option<&str>) -> Reason<Doc> {
    let title = take_string(&mut m, "title")?.ok_or("missing \"title\"")?;
    let body = take_string(&mut m, "body")?.ok_or("missing \"body\"")?;
    let url = take_string(&mut m, "url")?;
    let timestamp = take_timestamp(&mut m, timestamp_field)?;
    let fields = m
        .into_iter()
        .map(|(k, v)| {
            if k == "fields"
                && let (Some(ts), Value::Object(nested)) = (timestamp_field, &v)
            {
                for name in nested.keys() {
                    reject_nested_timestamp(name, Some(ts))?;
                }
            }
            Ok((k.clone(), attr(&k, v)?))
        })
        .collect::<Reason<_>>()?;
    Ok(Doc {
        id,
        title,
        body,
        url,
        fields,
        timestamp,
    })
}

/// On a contracted index the configured timestamp key may only appear at the top level; a
/// nested occurrence in `fields` would otherwise impersonate it in `_source` without ever
/// producing a fast-field value.
fn reject_nested_timestamp(key: &str, timestamp_field: Option<&str>) -> Reason<()> {
    if let Some(field) = timestamp_field
        && key == field
    {
        return Err(format!(
            "timestamp field {field:?} must not appear in nested attributes; the top-level key \
             is the only timestamp value on a contracted index"
        ));
    }
    Ok(())
}

/// Takes the configured timestamp field out of `m`: absent is `None`; present must be a JSON
/// integer (epoch milliseconds), non-negative, and small enough whose nanoseconds fit i64
/// (`ms <= MAX_TIMESTAMP_MS`), matching the range parser's bound.
fn take_timestamp(m: &mut Map<String, Value>, field: Option<&str>) -> Reason<Option<i64>> {
    let Some(name) = field else {
        return Ok(None);
    };
    let bad = |what: String| format!("timestamp field {name:?} {what}");
    match m.remove(name) {
        None => Ok(None),
        Some(Value::Number(n)) => {
            if let Some(ms) = n.as_i64() {
                if ms < 0 {
                    Err(bad(format!(
                        "must be a non-negative epoch-millisecond integer, got {ms}"
                    )))
                } else if ms > MAX_TIMESTAMP_MS {
                    Err(bad(format!(
                        "epoch-millisecond integer {ms} is out of range for a Tantivy DateTime: \
                         the greatest representable integer is {MAX_TIMESTAMP_MS}"
                    )))
                } else {
                    Ok(Some(ms))
                }
            } else if n.is_u64() {
                Err(bad(format!(
                    "is out of range for a 64-bit epoch-millisecond integer: {n}"
                )))
            } else {
                Err(bad(format!(
                    "must be an epoch-millisecond integer, got non-integer number {n}"
                )))
            }
        }
        Some(Value::String(s)) => Err(bad(format!(
            "must be an epoch-millisecond integer, got string {s:?}"
        ))),
        Some(Value::Bool(b)) => Err(bad(format!(
            "must be an epoch-millisecond integer, got bool {b}"
        ))),
        Some(other) => Err(bad(format!(
            "must be an epoch-millisecond integer, got {other}"
        ))),
    }
}

fn take_string(m: &mut Map<String, Value>, key: &str) -> Reason<Option<String>> {
    match m.remove(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(format!("{key:?} must be a string")),
    }
}

fn take_id(m: &mut Map<String, Value>, key: &str) -> Reason<String> {
    match take_string(m, key)? {
        Some(id) if !id.is_empty() => Ok(id),
        Some(_) => Err(format!("{key:?} is empty")),
        None => Err(format!("missing {key:?}")),
    }
}

fn no_other_keys(m: &Map<String, Value>) -> Reason<()> {
    match m.keys().next() {
        Some(k) => Err(format!("unknown key {k:?}")),
        None => Ok(()),
    }
}

/// An attribute: a non-empty key without `.` other than `url`, and a flat value.
fn attr(key: &str, v: Value) -> Reason<Attr> {
    if key.is_empty() || key.contains('.') || key == "url" {
        return Err(format!(
            "attribute key {key:?} must be non-empty, without '.', and not \"url\""
        ));
    }
    match v {
        Value::String(s) => Ok(Attr::Str(s)),
        Value::Number(n) => Ok(Attr::Num(n)),
        Value::Bool(b) => Ok(Attr::Bool(b)),
        _ => Err(format!(
            "attribute {key:?} must be a string, number or bool"
        )),
    }
}
