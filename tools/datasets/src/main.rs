//! `spock-data`: converts standard corpora and query sets into spock batch files (the
//! `ingest/batch.rs` format in docs/TRD.md). Everything is written under `$SPOCK_DATA`.

mod batch;
mod changes;
mod corpus;
mod queries;

use std::io::BufRead;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use serde_json::{Value, json};

use crate::batch::{check_raw, data_root, open_input};
use crate::corpus::FolderOpts;

#[derive(Parser)]
#[command(
    name = "spock-data",
    about = "Dataset converters and query translators for spock batch files"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// luceneutil Wikipedia lines (`.lzma`, `.xz`, `.bz2`, `.gz` or plain) to `batches/<name>/`.
    Wiki {
        #[arg(long)]
        lines: PathBuf,
        #[arg(long, default_value_t = 1_000_000)]
        docs: u64,
        /// Records after `docs` kept for change-batch inserts; default 11% of `docs`.
        #[arg(long)]
        tail: Option<u64>,
        #[arg(long, default_value = "w1m")]
        name: String,
    },
    /// Rally `pmc` `documents.json.bz2` to `batches/<name>/`.
    Pmc {
        #[arg(long = "docs-file")]
        input: PathBuf,
        /// The corpus has 574,199 records: by default 564,199 load and 10,000 tail.
        #[arg(long, default_value_t = 564_199)]
        docs: u64,
        #[arg(long, default_value_t = 10_000)]
        tail: u64,
        #[arg(long, default_value = "pmc")]
        name: String,
    },
    /// A folder of Markdown, HTML and text files to `batches/<name>/load.jsonl.gz`.
    Folder {
        dir: PathBuf,
        #[arg(long)]
        name: String,
        /// `{path}` is the file's path without extension.
        #[arg(long, default_value = "/{path}/")]
        id_template: String,
        #[arg(long)]
        url_template: Option<String>,
        /// Regex removed from every body; repeatable.
        #[arg(long)]
        strip: Vec<String>,
        /// Glob of relative paths to leave out; repeatable.
        #[arg(long)]
        exclude: Vec<String>,
    },
    /// Seeded 1% or 10% change batch of a converted corpus.
    Changes {
        #[arg(long)]
        base: String,
        #[arg(long)]
        pct: u64,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// The probe's `fields.batch`; default 2 for 1%, 3 for 10% (the load is 1).
        #[arg(long)]
        batch_id: Option<u64>,
    },
    /// luceneutil `.tasks` file to `queries/lq-<slice>.jsonl`.
    LuceneTasks {
        file: PathBuf,
        #[arg(long)]
        slice: String,
    },
    /// search-benchmark-game `queries.txt` to `queries/sbg.jsonl`.
    SbgQueries { file: PathBuf },
    /// Term-band queries from a converted corpus to `queries/<name>.jsonl`.
    TermBands {
        #[arg(long)]
        corpus: String,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value_t = 100)]
        per_category: usize,
        #[arg(long, default_value = "pq")]
        name: String,
    },
    /// Checks a batch file against the batch format; prints the line count or the first bad line.
    Check { file: PathBuf },
}

fn main() -> Result<()> {
    let report = run(Cli::parse().command)?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

fn run(command: Command) -> Result<Value> {
    if let Command::Check { file } = &command {
        return check(file);
    }
    let root = data_root()?;
    match command {
        Command::Wiki {
            lines,
            docs,
            tail,
            name,
        } => {
            // Enough for both change batches' inserts, with the rest as replacement sentences.
            let tail = tail.unwrap_or(docs * 11 / 100);
            corpus::wiki(&lines, &root, &name, docs, tail)
        }
        Command::Pmc {
            input,
            docs,
            tail,
            name,
        } => corpus::pmc(&input, &root, &name, docs, tail),
        Command::Folder {
            dir,
            name,
            id_template,
            url_template,
            strip,
            exclude,
        } => {
            let opts = FolderOpts {
                dir,
                name,
                id_template,
                url_template,
                strip,
                exclude,
            };
            corpus::folder(&opts, &root)
        }
        Command::Changes {
            base,
            pct,
            seed,
            batch_id,
        } => {
            let batch_id = batch_id.unwrap_or(if pct == 1 { 2 } else { 3 });
            changes::changes(&root, &base, pct, seed, batch_id)
        }
        Command::LuceneTasks { file, slice } => queries::lucene_tasks(&file, &root, &slice),
        Command::SbgQueries { file } => queries::sbg_queries(&file, &root),
        Command::TermBands {
            corpus,
            seed,
            per_category,
            name,
        } => queries::term_bands(&root, &corpus, seed, per_category, &name),
        Command::Check { .. } => unreachable!("handled above"),
    }
}

/// The line count, or the first line that breaks a batch-format rule.
fn check(file: &Path) -> Result<Value> {
    let (mut reader, mut buf, mut line) = (open_input(file)?, Vec::new(), 0u64);
    loop {
        buf.clear();
        if reader.read_until(b'\n', &mut buf)? == 0 {
            return Ok(json!({"file": file, "lines": line, "ok": true}));
        }
        line += 1;
        if buf.last() == Some(&b'\n') {
            buf.pop();
        }
        if let Err(rule) = check_raw(&buf) {
            return Ok(json!({"file": file, "ok": false, "line": line, "rule": rule}));
        }
    }
}
