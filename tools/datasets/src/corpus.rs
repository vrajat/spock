//! Corpus converters: luceneutil Wikipedia lines, Rally PMC, and a docs folder.
//!
//! `wiki` and `pmc` write `batches/<name>/load.jsonl.gz` (the first `docs`
//! records) and `tail.jsonl.gz` (the next `tail` records), which `changes`
//! uses for inserts and replacement sentences.

use std::fs;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use globset::{Glob, GlobSetBuilder};
use regex::Regex;
use scraper::{Html, Selector};
use serde_json::{Map, Value, json};
use walkdir::WalkDir;

use crate::batch::{
    BatchWriter, MAX_BODY, MAX_FIELD_VALUE, MAX_TITLE, MAX_URL, cut, open_input, upsert,
};

/// Load and tail writers plus the conversion counts.
pub struct Split {
    load: BatchWriter,
    tail: BatchWriter,
    docs: u64,
    tail_docs: u64,
    seen: u64,
    pub cut_bodies: u64,
}

impl Split {
    pub fn new(root: &Path, name: &str, docs: u64, tail_docs: u64) -> Result<Self> {
        let dir = root.join("batches").join(name);
        Ok(Self {
            load: BatchWriter::create(&dir.join("load.jsonl.gz"))?,
            tail: BatchWriter::create(&dir.join("tail.jsonl.gz"))?,
            docs,
            tail_docs,
            seen: 0,
            cut_bodies: 0,
        })
    }

    pub fn full(&self) -> bool {
        self.seen >= self.docs + self.tail_docs
    }

    /// Writes one record to load or tail; `body` is cut at 1 MiB.
    pub fn push(
        &mut self,
        id: &str,
        mut title: String,
        mut body: String,
        url: Option<String>,
        fields: Map<String, Value>,
    ) -> Result<()> {
        cut(&mut title, MAX_TITLE);
        if cut(&mut body, MAX_BODY) {
            self.cut_bodies += 1;
        }
        let url = url.map(|mut u| {
            cut(&mut u, MAX_URL);
            u
        });
        let line = upsert(id, &title, &body, url.as_deref(), fields);
        let out = if self.seen < self.docs {
            &mut self.load
        } else {
            &mut self.tail
        };
        self.seen += 1;
        out.write(&line)
    }

    pub fn finish(self) -> Result<Value> {
        let (load, lines, rejected) = self.load.finish()?;
        let (tail, tail_lines, tail_rejected) = self.tail.finish()?;
        Ok(json!({
            "load": load, "lines": lines, "rejected": rejected,
            "tail": tail, "tail_lines": tail_lines, "tail_rejected": tail_rejected,
            "cut_bodies": self.cut_bodies,
        }))
    }
}

/// A string field value cut to 256 bytes.
fn field(mut s: String) -> Value {
    cut(&mut s, MAX_FIELD_VALUE);
    Value::String(s)
}

/// luceneutil lines: a header line, then `title \t date \t body [\t label]`.
/// Ids are `w<n>` by record number from 0; malformed lines are counted.
pub fn wiki(input: &Path, root: &Path, name: &str, docs: u64, tail: u64) -> Result<Value> {
    let mut split = Split::new(root, name, docs, tail)?;
    let (mut reader, mut buf, mut n, mut malformed) = (open_input(input)?, Vec::new(), 0u64, 0u64);
    while !split.full() {
        buf.clear();
        if reader.read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        let line = String::from_utf8_lossy(&buf);
        let line = line.trim_end_matches(['\n', '\r']);
        if line.starts_with("FIELDS_HEADER_INDICATOR###") {
            continue;
        }
        let mut cols = line.split('\t');
        let (Some(title), Some(date), Some(body)) = (cols.next(), cols.next(), cols.next()) else {
            malformed += 1;
            continue;
        };
        let url = format!("https://en.wikipedia.org/wiki/{}", title.replace(' ', "_"));
        let mut fields = Map::new();
        fields.insert("date".into(), field(date.to_string()));
        split.push(
            &format!("w{n}"),
            title.to_string(),
            body.trim().to_string(),
            Some(url),
            fields,
        )?;
        n += 1;
    }
    let mut report = split.finish()?;
    report["malformed"] = json!(malformed);
    Ok(report)
}

/// Rally `pmc` JSON lines: id from `accession`, title from `name`.
pub fn pmc(input: &Path, root: &Path, name: &str, docs: u64, tail: u64) -> Result<Value> {
    let mut split = Split::new(root, name, docs, tail)?;
    let mut malformed = 0u64;
    let str_of = |v: &Value, k: &str| v.get(k).and_then(Value::as_str).unwrap_or("").to_string();
    for line in open_input(input)?.lines() {
        if split.full() {
            break;
        }
        let rec: Value = serde_json::from_str(&line?).context("pmc record")?;
        let id = str_of(&rec, "accession");
        if id.is_empty() {
            malformed += 1;
            continue;
        }
        let mut fields = Map::new();
        fields.insert("journal".into(), field(str_of(&rec, "journal")));
        fields.insert("date".into(), field(str_of(&rec, "date")));
        let url = format!("https://www.ncbi.nlm.nih.gov/pmc/articles/{id}/");
        split.push(
            &id,
            str_of(&rec, "name"),
            str_of(&rec, "body"),
            Some(url),
            fields,
        )?;
    }
    let mut report = split.finish()?;
    report["malformed"] = json!(malformed);
    Ok(report)
}

/// Options for `folder`.
pub struct FolderOpts {
    pub dir: PathBuf,
    pub name: String,
    /// `{path}` = relative path without extension; `index` / `_index` name their folder.
    pub id_template: String,
    pub url_template: Option<String>,
    pub strip: Vec<String>,
    pub exclude: Vec<String>,
}

/// Markdown, HTML and text files to one batch, in path order.
pub fn folder(opts: &FolderOpts, root: &Path) -> Result<Value> {
    let strip: Vec<Regex> = opts
        .strip
        .iter()
        .map(|p| Regex::new(p))
        .collect::<Result<_, _>>()?;
    let mut excluded = GlobSetBuilder::new();
    for g in &opts.exclude {
        excluded.add(Glob::new(g)?);
    }
    let excluded = excluded.build()?;
    let mut out =
        BatchWriter::create(&root.join("batches").join(&opts.name).join("load.jsonl.gz"))?;
    let mut skipped = 0u64;
    for entry in WalkDir::new(&opts.dir).sort_by_file_name() {
        let entry = entry?;
        let rel = entry.path().strip_prefix(&opts.dir)?.to_path_buf();
        let ext = rel
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_lowercase();
        if !entry.file_type().is_file() || excluded.is_match(&rel) {
            continue;
        }
        let Some(kind) = Kind::of(&ext) else {
            skipped += 1;
            continue;
        };
        let raw =
            fs::read_to_string(entry.path()).with_context(|| format!("read {}", rel.display()))?;
        let (title, mut body) = kind.split(&raw);
        for re in &strip {
            body = re.replace_all(&body, "").into_owned();
        }
        let path = doc_path(&rel);
        let title = title.unwrap_or_else(|| path.rsplit('/').next().unwrap_or("").to_string());
        let url = opts.url_template.as_ref().map(|t| fill(t, &path));
        let mut line = upsert(
            &fill(&opts.id_template, &path),
            &title,
            body.trim(),
            url.as_deref(),
            Map::new(),
        );
        if kind == Kind::Markdown {
            line["body_format"] = json!("markdown");
        }
        out.write(&line)?;
    }
    let (path, lines, rejected) = out.finish()?;
    Ok(json!({"load": path, "lines": lines, "rejected": rejected, "skipped_files": skipped}))
}

/// Relative path without extension, `/`-separated; `index` / `_index` name
/// their folder, so the root index has the empty path.
fn doc_path(rel: &Path) -> String {
    let no_ext = rel.with_extension("");
    let mut parts: Vec<String> = no_ext
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    if matches!(parts.last().map(String::as_str), Some("index" | "_index")) {
        parts.pop();
    }
    parts.join("/")
}

/// Puts `path` into a template; an empty path also drops the `/` after `{path}`.
fn fill(template: &str, path: &str) -> String {
    if path.is_empty() {
        template.replace("{path}/", "").replace("{path}", "")
    } else {
        template.replace("{path}", path)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Markdown,
    Html,
    Text,
}

impl Kind {
    fn of(ext: &str) -> Option<Kind> {
        match ext {
            "md" | "markdown" => Some(Kind::Markdown),
            "html" | "htm" => Some(Kind::Html),
            "txt" => Some(Kind::Text),
            _ => None,
        }
    }

    /// Title (front matter, first heading or first line) and body.
    fn split(self, raw: &str) -> (Option<String>, String) {
        match self {
            Kind::Markdown => {
                let (front, body) = front_matter(raw);
                let title = front
                    .and_then(|f| {
                        f.lines()
                            .find_map(|l| l.strip_prefix("title:"))
                            .map(unquote)
                    })
                    .or_else(|| {
                        body.lines()
                            .find_map(|l| l.strip_prefix("# "))
                            .map(|t| t.trim().to_string())
                    });
                (title, body.to_string())
            }
            Kind::Html => {
                let html = Html::parse_document(raw);
                let first = |sel: &str| {
                    let sel = Selector::parse(sel).expect("static selector");
                    html.select(&sel)
                        .next()
                        .map(|e| e.text().collect::<String>().trim().to_string())
                };
                let title = first("title")
                    .or_else(|| first("h1"))
                    .filter(|t| !t.is_empty());
                let body = first("body").unwrap_or_default();
                (title, body)
            }
            Kind::Text => {
                let title = raw
                    .lines()
                    .find(|l| !l.trim().is_empty())
                    .map(|l| l.trim().to_string());
                (title, raw.to_string())
            }
        }
    }
}

/// Splits `---` YAML front matter from a Markdown file.
fn front_matter(raw: &str) -> (Option<&str>, &str) {
    let Some(rest) = raw.strip_prefix("---\n") else {
        return (None, raw);
    };
    match rest.find("\n---") {
        Some(end) => {
            let after = &rest[end + 4..];
            (
                Some(&rest[..end]),
                after.strip_prefix('\n').unwrap_or(after),
            )
        }
        None => (None, raw),
    }
}

fn unquote(v: &str) -> String {
    v.trim().trim_matches(['"', '\'']).to_string()
}
