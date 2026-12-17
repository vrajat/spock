//! The `--data` layout: batches and query files, and the line-level helpers over them.
//!
//! ```text
//! <data>/batches/<dataset>/{load,change-1,change-10,tail}.jsonl.gz
//! <data>/queries/*.jsonl        lines {"category": "...", "q": "...", "top_k": N}
//! ```

use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use flate2::read::MultiGzDecoder;
use serde::Deserialize;

use crate::{Error, Result};

/// One query of a query file.
#[derive(Clone, Debug, Deserialize)]
pub struct Query {
    #[serde(default)]
    pub category: String,
    pub q: String,
    #[serde(default = "default_top_k")]
    pub top_k: usize,
}

fn default_top_k() -> usize {
    10
}

/// The path of a batch of the dataset: `load`, `change-1`, `change-10` or `tail`.
pub fn batch_path(data: &Path, dataset: &str, name: &str) -> Result<PathBuf> {
    let dir = data.join("batches").join(dataset);
    for ext in ["jsonl.gz", "jsonl"] {
        let p = dir.join(format!("{name}.{ext}"));
        if p.is_file() {
            return Ok(p);
        }
    }
    Err(Error::Invalid(format!(
        "no batch {name}.jsonl.gz in {}",
        dir.display()
    )))
}

/// The query file: `explicit`, else `<data>/queries/<dataset>.jsonl`, else the only `.jsonl`
/// file there.
pub fn query_file(data: &Path, dataset: &str, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(p) = explicit {
        return Ok(p.to_path_buf());
    }
    let dir = data.join("queries");
    let named = dir.join(format!("{dataset}.jsonl"));
    if named.is_file() {
        return Ok(named);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .map_err(|e| Error::Invalid(format!("queries dir {}: {e}", dir.display())))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
        .collect();
    files.sort();
    match files.len() {
        1 => Ok(files.remove(0)),
        0 => Err(Error::Invalid(format!(
            "no .jsonl query file in {}",
            dir.display()
        ))),
        _ => Err(Error::Invalid(format!(
            "several query files in {}; pick one with --queries",
            dir.display()
        ))),
    }
}

/// The queries of a file.
pub fn load_queries(path: &Path) -> Result<Vec<Query>> {
    let mut out = vec![];
    for (i, line) in open_lines(path)?.lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let mut q: Query = serde_json::from_str(&line)
            .map_err(|e| Error::Invalid(format!("{}:{}: {e}", path.display(), i + 1)))?;
        q.top_k = q.top_k.clamp(1, crate::query::search::MAX_K);
        out.push(q);
    }
    if out.is_empty() {
        return Err(Error::Invalid(format!("no queries in {}", path.display())));
    }
    Ok(out)
}

/// Picks `n` queries spread evenly over the file (cycling when `n` exceeds its length).
pub fn spread<T: Clone>(items: &[T], n: usize) -> Vec<T> {
    if items.is_empty() || n == 0 {
        return vec![];
    }
    (0..n)
        .map(|i| {
            if n <= items.len() {
                items[i * items.len() / n].clone()
            } else {
                items[i % items.len()].clone()
            }
        })
        .collect()
}

/// A buffered reader of a plain or gzip file (by its `.gz` extension).
pub fn open_lines(path: &Path) -> Result<Box<dyn BufRead + Send>> {
    let file = File::open(path)?;
    Ok(if path.extension().is_some_and(|e| e == "gz") {
        Box::new(BufReader::new(MultiGzDecoder::new(file)))
    } else {
        Box::new(BufReader::new(file))
    })
}

/// The last non-empty line of a batch file.
pub fn last_line(path: &Path) -> Result<String> {
    let mut last = None;
    for line in open_lines(path)?.lines() {
        let line = line?;
        if !line.trim().is_empty() {
            last = Some(line);
        }
    }
    last.ok_or_else(|| Error::Invalid(format!("{} is empty", path.display())))
}

/// Writes the first `n` lines of `src` to `dest`; returns the lines written.
pub fn head_lines(src: &Path, n: usize, dest: &Path) -> Result<usize> {
    let mut out = BufWriter::new(File::create(dest)?);
    let mut count = 0;
    for line in open_lines(src)?.lines().take(n) {
        writeln!(out, "{}", line?)?;
        count += 1;
    }
    out.flush()?;
    Ok(count)
}

/// Splits `src` into `parts` plain files of consecutive lines, as even as possible, in `dir`.
pub fn split_lines(src: &Path, parts: usize, dir: &Path) -> Result<Vec<PathBuf>> {
    let total = open_lines(src)?.lines().count();
    let parts = parts.max(1);
    let mut paths = vec![];
    let mut lines = open_lines(src)?.lines();
    for p in 0..parts {
        let path = dir.join(format!("split-{parts}-{p}.jsonl"));
        let mut out = BufWriter::new(File::create(&path)?);
        let from = p * total / parts;
        let to = (p + 1) * total / parts;
        for _ in from..to {
            if let Some(line) = lines.next() {
                writeln!(out, "{}", line?)?;
            }
        }
        out.flush()?;
        paths.push(path);
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spread_picks_evenly_and_cycles() {
        let v: Vec<usize> = (0..10).collect();
        assert_eq!(spread(&v, 5), [0, 2, 4, 6, 8]);
        assert_eq!(spread(&v[..3], 5), [0, 1, 2, 0, 1]);
    }
}
