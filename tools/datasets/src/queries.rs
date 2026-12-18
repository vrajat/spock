//! Query sets in the engine query syntax, scoped to `body`: luceneutil tasks,
//! search-benchmark-game queries, and term bands from a converted corpus.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufWriter, Write};
use std::path::Path;

use anyhow::Result;
use serde_json::{Value, json};

use crate::batch::{Rng, for_each_line, open_input};

const TOP_K: u64 = 10;
/// luceneutil categories the query syntax can express exactly; all others are skipped.
const LQ_KEPT: [&str; 12] = [
    "HighTerm",
    "MedTerm",
    "LowTerm",
    "AndHighHigh",
    "AndHighMed",
    "AndHighLow",
    "OrHighHigh",
    "OrHighMed",
    "OrHighLow",
    "HighPhrase",
    "MedPhrase",
    "LowPhrase",
];

/// `body:t`, quoted when `t` is not one alphanumeric word.
fn term(t: &str) -> String {
    if !t.is_empty() && t.chars().all(char::is_alphanumeric) {
        format!("body:{t}")
    } else {
        phrase(t)
    }
}

fn phrase(p: &str) -> String {
    let clean: String = p.chars().filter(|c| *c != '"' && *c != '\\').collect();
    format!("body:\"{}\"", clean.trim())
}

/// Writes JSONL queries and records their skipped counts under `name` in `queries/skipped.json`.
fn write_set(
    root: &Path,
    name: &str,
    queries: &[Value],
    skipped: &BTreeMap<String, u64>,
) -> Result<Value> {
    let dir = root.join("queries");
    fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{name}.jsonl"));
    let mut out = BufWriter::new(File::create(&path)?);
    for q in queries {
        serde_json::to_writer(&mut out, q)?;
        out.write_all(b"\n")?;
    }
    out.flush()?;
    let skipped_path = dir.join("skipped.json");
    let mut all: BTreeMap<String, Value> = match fs::read(&skipped_path) {
        Ok(raw) => serde_json::from_slice(&raw)?,
        Err(_) => BTreeMap::new(),
    };
    all.insert(name.to_string(), json!(skipped));
    fs::write(&skipped_path, serde_json::to_string_pretty(&all)? + "\n")?;
    Ok(json!({"out": path, "queries": queries.len(), "skipped": skipped}))
}

/// luceneutil `Category: query # comment` lines to `queries/lq-<slice>.jsonl`.
pub fn lucene_tasks(input: &Path, root: &Path, slice: &str) -> Result<Value> {
    let (mut queries, mut skipped) = (Vec::new(), BTreeMap::new());
    for line in open_input(input)?.lines() {
        let line = line?;
        let text = line.split(" #").next().unwrap_or("").trim();
        if text.is_empty() {
            continue;
        }
        let Some((cat, q)) = text.split_once(':') else {
            *skipped.entry("malformed".to_string()).or_insert(0) += 1;
            continue;
        };
        let (cat, q) = (cat.trim(), q.trim());
        if !LQ_KEPT.contains(&cat) {
            *skipped.entry(cat.to_string()).or_insert(0) += 1;
            continue;
        }
        let words = q.split_whitespace().map(|w| w.trim_start_matches('+'));
        let translated = if cat.ends_with("Term") {
            term(q)
        } else if cat.starts_with("And") {
            words
                .map(|w| format!("+{}", term(w)))
                .collect::<Vec<_>>()
                .join(" ")
        } else if cat.starts_with("Or") {
            words.map(term).collect::<Vec<_>>().join(" ")
        } else {
            phrase(q)
        };
        queries.push(json!({"q": translated, "top_k": TOP_K, "category": cat}));
    }
    write_set(root, &format!("lq-{slice}"), &queries, &skipped)
}

/// One search-benchmark-game query: words and `"phrases"`, each optionally `+` or `-`.
fn translate_sbg(q: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut rest = q.trim();
    while !rest.is_empty() {
        let (sign, body) = match rest.as_bytes()[0] {
            b'+' => ("+", &rest[1..]),
            b'-' => ("-", &rest[1..]),
            _ => ("", rest),
        };
        let (clause, tail) = if let Some(inner) = body.strip_prefix('"') {
            let end = inner.find('"')?;
            (phrase(&inner[..end]), &inner[end + 1..])
        } else {
            let end = body.find(char::is_whitespace).unwrap_or(body.len());
            if end == 0 {
                return None;
            }
            (term(&body[..end]), &body[end..])
        };
        out.push(format!("{sign}{clause}"));
        rest = tail.trim_start();
    }
    (!out.is_empty()).then(|| out.join(" "))
}

/// search-benchmark-game `queries.txt` to `queries/sbg.jsonl`, tags kept.
pub fn sbg_queries(input: &Path, root: &Path) -> Result<Value> {
    let (mut queries, mut skipped) = (Vec::new(), BTreeMap::new());
    for line in open_input(input)?.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let rec: Value = serde_json::from_str(&line)?;
        let tags = rec["tags"].clone();
        let category = tags[0].as_str().unwrap_or("untagged").to_string();
        match rec["query"].as_str().and_then(translate_sbg) {
            Some(q) => {
                queries.push(json!({"q": q, "top_k": TOP_K, "category": category, "tags": tags}))
            }
            None => *skipped.entry(category).or_insert(0) += 1,
        }
    }
    write_set(root, "sbg", &queries, &skipped)
}

/// Document-frequency bands as fractions of the corpus: [low, high).
const BANDS: [(&str, f64, f64); 3] = [
    ("High", 0.10, 1.01),
    ("Med", 0.01, 0.05),
    ("Low", 0.001, 0.005),
];
/// Documents sampled for phrase candidates.
const PHRASE_DOCS: u64 = 2000;

/// Words counted for bands: alphabetic, 3-20 characters, lower-cased.
fn words(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| !c.is_alphabetic())
        .filter(|t| (3..=20).contains(&t.chars().count()))
        .map(str::to_lowercase)
}

/// PQ: term, AND, OR and phrase queries from a converted corpus's document frequencies.
pub fn term_bands(
    root: &Path,
    corpus: &str,
    seed: u64,
    per_category: usize,
    name: &str,
) -> Result<Value> {
    let load = root.join("batches").join(corpus).join("load.jsonl.gz");
    let n = for_each_line(&load, |_| Ok(()))?;
    let mut rng = Rng::new(seed);
    let sampled: HashSet<u64> = rng.sample(n, PHRASE_DOCS).into_iter().collect();
    let (mut df, mut pairs, mut i) = (HashMap::<String, u32>::new(), Vec::new(), 0u64);
    for_each_line(&load, |line| {
        let body = line["body"].as_str().unwrap_or("");
        let seen: HashSet<String> = words(body).collect();
        for w in seen {
            *df.entry(w).or_insert(0) += 1;
        }
        if sampled.contains(&i) {
            // Adjacent words with nothing but spaces between them.
            let toks: Vec<&str> = body.split(' ').collect();
            for w in toks.windows(2) {
                if w.iter()
                    .all(|t| (3..=20).contains(&t.len()) && t.chars().all(char::is_alphabetic))
                {
                    pairs.push((w[0].to_lowercase(), w[1].to_lowercase()));
                }
            }
        }
        i += 1;
        Ok(())
    })?;
    let band_of = |w: &str| {
        let f = df.get(w).copied().unwrap_or(0) as f64 / n.max(1) as f64;
        BANDS
            .iter()
            .find(|(_, lo, hi)| f >= *lo && f < *hi)
            .map(|b| b.0)
    };
    let mut terms: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for w in df.keys() {
        if let Some(b) = band_of(w) {
            terms.entry(b).or_default().push(w);
        }
    }
    terms.values_mut().for_each(|v| v.sort_unstable());
    pairs.sort();
    pairs.dedup();
    let mut phrases: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (a, b) in &pairs {
        let rarer = if df.get(a) <= df.get(b) { a } else { b };
        if let Some(band) = band_of(rarer) {
            phrases.entry(band).or_default().push(format!("{a} {b}"));
        }
    }

    let (mut queries, mut skipped) = (Vec::new(), BTreeMap::new());
    let empty = Vec::new();
    let high = terms.get("High").unwrap_or(&empty);
    let pick = |rng: &mut Rng, v: &[&str]| v[rng.below(v.len() as u64) as usize].to_string();
    for (band, _, _) in BANDS {
        let pool = terms.get(band).unwrap_or(&empty);
        let mut add = |cat: String, qs: Vec<String>| {
            if qs.is_empty() {
                skipped.insert(format!("{cat} (empty band)"), per_category as u64);
            }
            for q in qs {
                queries.push(json!({"q": q, "top_k": TOP_K, "category": cat}));
            }
        };
        let k = |len: usize| if len == 0 { 0 } else { per_category };
        let singles = (0..k(pool.len()))
            .map(|_| term(&pick(&mut rng, pool)))
            .collect();
        add(format!("{band}Term"), singles);
        let both = k(pool.len().min(high.len()));
        let ands = (0..both)
            .map(|_| {
                format!(
                    "+{} +{}",
                    term(&pick(&mut rng, high)),
                    term(&pick(&mut rng, pool))
                )
            })
            .collect();
        add(format!("AndHigh{band}"), ands);
        let ors = (0..both)
            .map(|_| {
                format!(
                    "{} {}",
                    term(&pick(&mut rng, high)),
                    term(&pick(&mut rng, pool))
                )
            })
            .collect();
        add(format!("OrHigh{band}"), ors);
        let ph = phrases.get(band).map(Vec::as_slice).unwrap_or(&[]);
        let phrase_qs = (0..k(ph.len()))
            .map(|_| phrase(&ph[rng.below(ph.len() as u64) as usize]))
            .collect();
        add(format!("{band}Phrase"), phrase_qs);
    }
    let mut report = write_set(root, name, &queries, &skipped)?;
    report["corpus_docs"] = json!(n);
    report["band_terms"] = json!(
        terms
            .iter()
            .map(|(b, v)| (b.to_string(), v.len()))
            .collect::<BTreeMap<_, _>>()
    );
    Ok(report)
}
