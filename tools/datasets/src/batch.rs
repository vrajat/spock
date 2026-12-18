//! Batch-format lines: building, validating, compressed input and output.

use std::collections::BTreeSet;
use std::env;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::str::from_utf8;

use anyhow::{Context, Result, bail};
use bzip2::read::MultiBzDecoder;
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use serde_json::{Map, Value, json};
use xz2::read::XzDecoder;
use xz2::stream::Stream;

pub const MAX_TITLE: usize = 1024;
pub const MAX_BODY: usize = 1 << 20;
pub const MAX_URL: usize = 2048;
pub const MAX_FIELD_VALUE: usize = 256;
const RESERVED: [&str; 6] = ["id", "title", "body", "body_format", "url", "attrs"];
const UPSERT_KEYS: [&str; 7] = ["op", "id", "title", "body", "body_format", "url", "fields"];

/// `$SPOCK_DATA`; refused when it lies inside this repository.
pub fn data_root() -> Result<PathBuf> {
    let root = env::var_os("SPOCK_DATA").context("SPOCK_DATA is not set")?;
    fs::create_dir_all(&root)?;
    let root = fs::canonicalize(root)?;
    let repo = fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
    if root.starts_with(&repo) {
        bail!("SPOCK_DATA {} is inside the repository", root.display());
    }
    Ok(root)
}

/// Opens a file, decompressing by extension: `.gz`, `.bz2`, `.lzma`, `.xz`.
pub fn open_input(path: &Path) -> Result<Box<dyn BufRead>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let raw = BufReader::with_capacity(1 << 20, file);
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    let read: Box<dyn Read> = match ext {
        "gz" => Box::new(MultiGzDecoder::new(raw)),
        "bz2" => Box::new(MultiBzDecoder::new(raw)),
        "lzma" => Box::new(XzDecoder::new_stream(
            raw,
            Stream::new_lzma_decoder(u64::MAX)?,
        )),
        "xz" => Box::new(XzDecoder::new_multi_decoder(raw)),
        _ => return Ok(Box::new(raw)),
    };
    Ok(Box::new(BufReader::with_capacity(1 << 20, read)))
}

/// Cuts `s` to at most `max` bytes at a character boundary; true if it was cut.
pub fn cut(s: &mut String, max: usize) -> bool {
    if s.len() <= max {
        return false;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    true
}

/// An upsert line; `url` and `fields` are left out when empty.
pub fn upsert(
    id: &str,
    title: &str,
    body: &str,
    url: Option<&str>,
    fields: Map<String, Value>,
) -> Value {
    let mut line = json!({"op": "upsert", "id": id, "title": title, "body": body});
    if let Some(url) = url {
        line["url"] = json!(url);
    }
    if !fields.is_empty() {
        line["fields"] = Value::Object(fields);
    }
    line
}

pub fn delete(id: &str) -> Value {
    json!({"op": "delete", "id": id})
}

/// Batch-format validation of one parsed line; the error is the rule broken.
pub fn check(line: &Value) -> Result<(), String> {
    let Value::Object(obj) = line else {
        return Err("line is not a JSON object".into());
    };
    let op = match obj.get("op") {
        None => return Err("op is required".into()),
        Some(Value::String(s)) if s == "upsert" || s == "delete" => s.as_str(),
        Some(_) => return Err("op must be upsert or delete".into()),
    };
    let id = match obj.get("id") {
        None => return Err("id is required".into()),
        Some(Value::String(s)) => s,
        Some(_) => return Err("id must be a string".into()),
    };
    if id.is_empty() || id.len() > 512 {
        return Err("id must be 1-512 bytes".into());
    }
    if id.chars().any(char::is_control) {
        return Err("id must not contain control characters".into());
    }
    let allowed: &[&str] = if op == "delete" {
        &["op", "id"]
    } else {
        &UPSERT_KEYS
    };
    if obj.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err("unknown keys are rejected".into());
    }
    if op == "delete" {
        return Ok(());
    }
    check_str(obj, "title", MAX_TITLE, "1 KiB")?;
    check_str(obj, "body", MAX_BODY, "1 MiB")?;
    check_str(obj, "url", MAX_URL, "2 KiB")?;
    match obj.get("body_format") {
        None => {}
        Some(Value::String(s)) if s == "text" || s == "markdown" => {}
        Some(_) => return Err("body_format must be text or markdown".into()),
    }
    match obj.get("fields") {
        None => Ok(()),
        Some(Value::Object(fields)) => check_fields(fields),
        Some(_) => Err("fields must be an object".into()),
    }
}

fn check_str(
    obj: &Map<String, Value>,
    key: &str,
    max: usize,
    max_name: &str,
) -> Result<(), String> {
    match obj.get(key) {
        None if key == "title" || key == "body" => Err(format!("{key} is required for upsert")),
        None => Ok(()),
        Some(Value::String(s)) if s.len() > max => Err(format!("{key} must be at most {max_name}")),
        Some(Value::String(_)) => Ok(()),
        Some(_) => Err(format!("{key} must be a string")),
    }
}

fn check_fields(fields: &Map<String, Value>) -> Result<(), String> {
    if fields.len() > 32 {
        return Err("fields must have at most 32 keys".into());
    }
    let key_char = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    for (k, v) in fields {
        if k.is_empty() || k.len() > 64 || !k.chars().all(key_char) {
            return Err("field keys must match [a-z0-9_]{1,64}".into());
        }
        if k.starts_with('_') {
            return Err("field keys starting with _ are reserved".into());
        }
        if RESERVED.contains(&k.as_str()) {
            return Err("field key is reserved".into());
        }
        match v {
            Value::String(s) if s.len() > MAX_FIELD_VALUE => {
                return Err("string field values must be at most 256 bytes".into());
            }
            Value::String(_) | Value::Number(_) | Value::Bool(_) => {}
            _ => return Err("field values must be string, number or boolean".into()),
        }
    }
    Ok(())
}

/// Checks one raw line, as a variant's batch reader would.
pub fn check_raw(bytes: &[u8]) -> Result<(), String> {
    let text = from_utf8(bytes).map_err(|_| "file must be UTF-8")?;
    let value: Value = serde_json::from_str(text).map_err(|_| "line is not valid JSON")?;
    check(&value)
}

/// Writes validated lines to a `.jsonl.gz`; invalid lines are counted, not written.
pub struct BatchWriter {
    out: GzEncoder<BufWriter<File>>,
    path: PathBuf,
    pub lines: u64,
    pub rejected: u64,
}

impl BatchWriter {
    pub fn create(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
        Ok(Self {
            out: GzEncoder::new(
                BufWriter::with_capacity(1 << 20, file),
                Compression::default(),
            ),
            path: path.to_path_buf(),
            lines: 0,
            rejected: 0,
        })
    }

    pub fn write(&mut self, line: &Value) -> Result<()> {
        if let Err(rule) = check(line) {
            self.rejected += 1;
            eprintln!("rejected ({rule}): {}", line["id"]);
            return Ok(());
        }
        serde_json::to_writer(&mut self.out, line)?;
        self.out.write_all(b"\n")?;
        self.lines += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<(PathBuf, u64, u64)> {
        self.out.finish()?.flush()?;
        Ok((self.path, self.lines, self.rejected))
    }
}

/// Calls `f` for each line of a converted batch.
pub fn for_each_line(path: &Path, mut f: impl FnMut(Value) -> Result<()>) -> Result<u64> {
    let mut n = 0;
    for line in open_input(path)?.lines() {
        f(serde_json::from_str(&line?)?)?;
        n += 1;
    }
    Ok(n)
}

/// SplitMix64: a small seeded generator, so outputs depend only on the seed.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// `k` distinct indices from `0..n`, sorted (Floyd's algorithm).
    pub fn sample(&mut self, n: u64, k: u64) -> Vec<u64> {
        let mut chosen = BTreeSet::new();
        for j in n - k.min(n)..n {
            let t = self.below(j + 1);
            if !chosen.insert(t) {
                chosen.insert(j);
            }
        }
        chosen.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tool's validator agrees with the checked-in ingest fixtures.
    #[test]
    fn validator_matches_fixtures() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/ingest");
        let expected: Value =
            serde_json::from_slice(&fs::read(dir.join("invalid/expected.json")).unwrap()).unwrap();
        for (name, want) in expected["files"].as_object().unwrap() {
            let raw = fs::read(dir.join("invalid").join(name)).unwrap();
            let bad = raw
                .split(|b| *b == b'\n')
                .enumerate()
                .find_map(|(i, l)| check_raw(l).err().map(|rule| (i as u64 + 1, rule)))
                .unwrap();
            assert_eq!(bad.0, want["line"].as_u64().unwrap(), "{name}");
            assert_eq!(bad.1, want["rule"].as_str().unwrap(), "{name}");
        }
        for entry in fs::read_dir(dir.join("valid")).unwrap() {
            let raw = fs::read(entry.unwrap().path()).unwrap();
            for l in raw.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
                check_raw(l).unwrap();
            }
        }
        let mut body = "b".repeat(MAX_BODY + 1);
        assert!(check(&upsert("/x/", "t", &body, None, Map::new())).is_err());
        assert!(cut(&mut body, MAX_BODY));
        assert!(check(&upsert("/x/", "t", &body, None, Map::new())).is_ok());
    }

    #[test]
    fn cut_keeps_char_boundary() {
        let mut s = "aé".repeat(3);
        assert!(cut(&mut s, 4));
        assert_eq!(s, "aéa");
    }

    #[test]
    fn sample_is_distinct_and_seeded() {
        let a = Rng::new(7).sample(1000, 50);
        assert_eq!(a.len(), 50);
        assert!(a.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(a, Rng::new(7).sample(1000, 50));
        assert_eq!(Rng::new(1).sample(5, 9), [0, 1, 2, 3, 4]);
    }
}
