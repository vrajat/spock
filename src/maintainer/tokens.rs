//! Exact token totals for merged segments.
//!
//! When Tantivy merges segments that have deleted docs, it estimates each field's total token
//! count from quantized fieldnorms, which biases BM25's average field length. A segment's total
//! is exact when it has no deletes, so the live total is the segment's total minus the tokens of
//! its deleted docs; those are counted by running the analyzer over the stored `_source` of each
//! deleted doc (proportional to the deletes, not to the segment). After the merge the 8-byte
//! total that opens each field's section of the `.idx` file is overwritten with the exact sum.
//! Segments that merge without deletes are untouched.

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;

use tantivy::index::SegmentId;
use tantivy::schema::Field;
use tantivy::schema::Value as _;
use tantivy::tokenizer::{MAX_TOKEN_LEN, TextAnalyzer, TokenStream};
use tantivy::{Index, TantivyDocument};
use tantivy_common::{BinarySerializable, VInt};

use crate::format::analysis::AnalyzerConfig;
use crate::format::schema::SpockSchema;
use crate::{Error, Result};

const FOOTER_MAGIC: u32 = 1337;

/// The scored text fields, in a fixed order.
fn fields(s: &SpockSchema) -> [Field; 2] {
    [s.title, s.body]
}

/// Exact live token totals (title, body) of every segment of `index`: the stored total minus the
/// tokens of deleted docs (a segment without deletes keeps its stored total). A segment whose
/// deleted docs have more tokens than its stored total (one merged before totals were exact
/// stores Tantivy's low estimate) has no exact total: `None`.
pub fn live_totals(
    index: &Index,
    analyzers: &AnalyzerConfig,
) -> Result<HashMap<SegmentId, Option<[u64; 2]>>> {
    let s = SpockSchema::with_analyzers(analyzers);
    let field_analyzers = [
        index
            .tokenizers()
            .get(&analyzers.title_tokenizer())
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "analyzer {} is not registered",
                    analyzers.title_tokenizer()
                ))
            })?,
        index
            .tokenizers()
            .get(&analyzers.body_tokenizer())
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "analyzer {} is not registered",
                    analyzers.body_tokenizer()
                ))
            })?,
    ];
    let reader = index
        .reader_builder()
        .reload_policy(tantivy::ReloadPolicy::Manual)
        .try_into()?;
    let searcher = reader.searcher();
    let mut out = HashMap::new();
    for seg in searcher.segment_readers() {
        let mut total = [0u64; 2];
        let mut exact = true;
        for (t, f) in total.iter_mut().zip(fields(&s)) {
            *t = seg.inverted_index(f)?.total_num_tokens();
        }
        if seg.has_deletes() {
            let store = seg.get_store_reader(1)?;
            for doc in 0..seg.max_doc() {
                if !seg.is_deleted(doc) {
                    continue;
                }
                let d: TantivyDocument = store.get(doc)?;
                let src = d
                    .get_first(s.source)
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| Error::Invalid("a stored doc has no _source".into()))?;
                let v: serde_json::Value = serde_json::from_str(src)?;
                for ((t, analyzer), key) in total
                    .iter_mut()
                    .zip(&field_analyzers)
                    .zip(["title", "body"])
                {
                    let text = v.get(key).and_then(|x| x.as_str()).unwrap_or("");
                    match t.checked_sub(count_tokens(analyzer, text)) {
                        Some(v) => *t = v,
                        None => exact = false,
                    }
                }
            }
        }
        out.insert(seg.segment_id(), exact.then_some(total));
    }
    Ok(out)
}

/// The number of tokens Tantivy indexes for `text`.
fn count_tokens(analyzer: &TextAnalyzer, text: &str) -> u64 {
    let mut analyzer = analyzer.clone();
    let mut stream = analyzer.token_stream(text);
    let mut n = 0;
    while stream.advance() {
        if stream.token().text.len() <= MAX_TOKEN_LEN {
            n += 1;
        }
    }
    n
}

/// Sums the totals of `parts` (title, body).
pub fn sum(parts: impl IntoIterator<Item = [u64; 2]>) -> [u64; 2] {
    parts
        .into_iter()
        .fold([0; 2], |a, p| [a[0] + p[0], a[1] + p[1]])
}

/// Overwrites the token totals of the title and body sections of `<segment>.idx` in `dir`,
/// and the checksum in the file's footer.
pub fn patch(
    index: &Index,
    dir: &Path,
    meta: &tantivy::index::SegmentMeta,
    totals: [u64; 2],
) -> Result<()> {
    // `SpockSchema::new()` gives the right field ids whatever analyzers the index configures:
    // the schema fixes the field order, so only the tokenizers differ, and rewriting the
    // token totals needs no tokenizer at all.
    let s = SpockSchema::new();
    let segment = meta.id();
    // What Tantivy reads as the totals now; the bytes we overwrite must be exactly these.
    let old = {
        let r = tantivy::SegmentReader::open(&index.segment(meta.clone()))?;
        [
            r.inverted_index(s.title)?.total_num_tokens(),
            r.inverted_index(s.body)?.total_num_tokens(),
        ]
    };
    let path = dir.join(format!("{}.idx", segment.uuid_string()));
    let mut bytes = std::fs::read(&path)?;
    let bad = |what: &str| Error::Invalid(format!("{}: {what}", path.display()));

    // Tantivy footer: body, JSON, u32 JSON length, u32 magic.
    let n = bytes.len();
    if n < 8 {
        return Err(bad("too short"));
    }
    let json_len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    let magic = u32::from_le_bytes(bytes[n - 4..].try_into().unwrap());
    if magic != FOOTER_MAGIC || json_len + 8 > n {
        return Err(bad("no footer"));
    }
    let body_len = n - 8 - json_len;
    let mut footer: serde_json::Value = serde_json::from_slice(&bytes[body_len..n - 8])?;

    // Composite footer inside the body: VInt count, then (VInt offset delta, field u32, VInt idx).
    let body = &bytes[..body_len];
    if body.len() < 4 {
        return Err(bad("no composite footer"));
    }
    let cf_len = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap()) as usize;
    let cf_start = (body.len() - 4)
        .checked_sub(cf_len)
        .ok_or_else(|| bad("bad composite footer"))?;
    let mut cf = &body[cf_start..body.len() - 4];
    let count = VInt::deserialize(&mut cf)?.0;
    let mut offset = 0u64;
    let mut at: HashMap<u32, u64> = HashMap::new();
    for _ in 0..count {
        offset += VInt::deserialize(&mut cf)?.0;
        let field = u32::deserialize(&mut cf)?;
        let idx = VInt::deserialize(&mut cf)?.0;
        if idx == 0 {
            at.insert(field, offset);
        }
    }
    if !cf.is_empty() {
        return Err(bad("composite footer has trailing bytes"));
    }
    for ((f, total), old_i) in fields(&s).into_iter().zip(totals).zip(old) {
        let Some(&o) = at.get(&f.field_id()) else {
            continue; // the segment has no postings for this field
        };
        let o = o as usize;
        if o + 8 > cf_start {
            return Err(bad("field offset out of range"));
        }
        if u64::from_le_bytes(bytes[o..o + 8].try_into().unwrap()) != old_i {
            return Err(bad("token total is not where Tantivy reads it"));
        }
        bytes[o..o + 8].copy_from_slice(&total.to_le_bytes());
    }
    let crc = crc32fast::hash(&bytes[..body_len]);
    footer["crc"] = crc.into();
    let json = serde_json::to_vec(&footer)?;
    bytes.truncate(body_len);
    bytes.extend_from_slice(&json);
    bytes.extend_from_slice(&(json.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&FOOTER_MAGIC.to_le_bytes());

    let tmp = path.with_extension("idx.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, &path)?;

    let r = tantivy::SegmentReader::open(&index.segment(meta.clone()))?;
    for (f, total) in fields(&s).into_iter().zip(totals) {
        if r.inverted_index(f)?.total_num_tokens() != total {
            return Err(bad("token total after patch is not the exact total"));
        }
    }
    drop(r);
    if !index
        .directory()
        .validate_checksum(Path::new(&format!("{}.idx", segment.uuid_string())))
        .map_err(|e| bad(&format!("cannot validate checksum: {e}")))?
    {
        return Err(bad("checksum mismatch after patch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::doc;

    /// A segment merged before totals were exact stores a total below the tokens of its deleted
    /// docs; `live_totals` reports no exact total for it instead of failing.
    #[test]
    fn underflow_gives_no_exact_total() {
        let s = SpockSchema::new();
        let dir = tempfile::tempdir().unwrap();
        let index = Index::create_in_dir(dir.path(), s.schema.clone()).unwrap();
        let config = AnalyzerConfig::legacy();
        config.register(&index).unwrap();
        let mut w = index
            .writer_with_num_threads::<TantivyDocument>(1, 15_000_000)
            .unwrap();
        for (id, text) in [("a", "one two three four"), ("b", "five six seven eight")] {
            let src = serde_json::json!({"title": text, "body": text}).to_string();
            w.add_document(doc!(s.id => id, s.title => text, s.body => text, s.source => src))
                .unwrap();
        }
        w.commit().unwrap();
        w.delete_term(tantivy::Term::from_field_text(s.id, "a"));
        w.commit().unwrap();
        drop(w);
        let meta = index.searchable_segment_metas().unwrap().remove(0);
        let exact = live_totals(&index, &config).unwrap();
        assert_eq!(exact[&meta.id()], Some([4, 4]));

        patch(&index, dir.path(), &meta, [1, 1]).unwrap();
        let index = Index::open_in_dir(dir.path()).unwrap();
        config.register(&index).unwrap();
        let exact = live_totals(&index, &config).unwrap();
        assert_eq!(exact[&meta.id()], None);
    }
}
