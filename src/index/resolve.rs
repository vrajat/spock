//! Resolve document ids against a pinned set of live snapshot segments.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::try_join_all;
use roaring::RoaringTreemap;
use tantivy::schema::{Field, IndexRecordOption, Term};
use tantivy::{DocSet, Index, ReloadPolicy, Searcher, TERMINATED};
use tokio::runtime::Handle;

use crate::Result;
use crate::format::analysis::AnalyzerConfig;
use crate::format::deletes;
use crate::format::schema::{self, SpockSchema, TimestampConfig};
use crate::format::segment::SegmentHead;
use crate::index::SegmentCache;
use crate::index::cache::BlockCache;
use crate::index::directory::{OpenSegment, SegmentInput, SnapshotDirectory};
use crate::storage::Store;
use crate::table::snapshot::LiveSegment;

const CHUNK: usize = 4_096;

/// Looks up `_id` terms, then warms and reads only their postings, preserving native deletes.
pub async fn resolve_ids(
    searcher: &Searcher,
    id_field: Field,
    store: &crate::storage::Store,
    ids: &[&str],
) -> Result<BTreeMap<String, RoaringTreemap>> {
    let counters = store.counters();
    let opened = crate::storage::spawn_blocking({
        let searcher = searcher.clone();
        move || {
            searcher
                .segment_readers()
                .iter()
                .enumerate()
                .map(|(n, segment)| Ok((n, segment.inverted_index(id_field)?)))
                .collect::<Result<std::collections::HashMap<_, _>>>()
        }
    })
    .await
    .map_err(|e| crate::Error::Io(std::io::Error::other(e)))??;
    let mut found = BTreeMap::new();
    for (n, segment) in searcher.segment_readers().iter().enumerate() {
        let inverted = opened[&n].clone();
        for chunk in ids.chunks(CHUNK) {
            let terms: Vec<_> = chunk
                .iter()
                .map(|id| Term::from_field_text(id_field, id))
                .collect();
            let lookups = terms.iter().map(|term| {
                let inverted = inverted.clone();
                async move {
                    let hit = inverted
                        .terms()
                        .get_async(term.serialized_value_bytes())
                        .await?
                        .is_some();
                    Ok::<_, crate::Error>(hit.then_some(term))
                }
            });
            let hits: Vec<&Term> = counters
                .count_rounds(1, try_join_all(lookups))
                .await?
                .into_iter()
                .flatten()
                .collect();
            if hits.is_empty() {
                continue;
            }
            counters
                .count_rounds(
                    1,
                    try_join_all(hits.iter().map(|term| inverted.warm_postings(term, false))),
                )
                .await?;
            let (searcher, terms): (Searcher, Vec<Term>) = (
                searcher.clone(),
                hits.iter().map(|term| (*term).clone()).collect(),
            );
            let docs = crate::storage::spawn_blocking(move || -> Result<Vec<u64>> {
                let segment = &searcher.segment_readers()[n];
                let inverted = segment.inverted_index(id_field)?;
                let mut docs = vec![];
                for term in &terms {
                    let Some(mut postings) =
                        inverted.read_postings(term, IndexRecordOption::Basic)?
                    else {
                        continue;
                    };
                    while postings.doc() != TERMINATED {
                        if !segment.is_deleted(postings.doc()) {
                            docs.push(u64::from(postings.doc()));
                        }
                        postings.advance();
                    }
                }
                Ok(docs)
            })
            .await
            .map_err(|e| crate::Error::Io(std::io::Error::other(e)))??;
            found
                .entry(segment.segment_id().uuid_string())
                .or_insert_with(RoaringTreemap::new)
                .extend(docs);
        }
    }
    Ok(found)
}

/// Resolves ids against exactly the live segments represented by `builder`.
pub async fn resolve_live_segments(
    store: &Store,
    live: &[LiveSegment],
    cache: &SegmentCache,
    analyzers: &AnalyzerConfig,
    timestamp: &TimestampConfig,
    ids: &[&str],
) -> Result<BTreeMap<String, RoaringTreemap>> {
    if live.is_empty() {
        return Ok(BTreeMap::new());
    }
    let block_cache = BlockCache::new(cache.clone());
    let counters = store.counters();
    let heads = try_join_all(live.iter().map(|segment| {
        let (cache, store) = (block_cache.clone(), store.clone());
        async move {
            let key = store.key_of(&segment.path)?.to_string();
            let url: Arc<str> = Arc::from(segment.path.as_str());
            let size = segment.size;
            let first_read = segment
                .suffix_start
                .map_or(crate::format::segment::DEFAULT_FIRST_READ, |s| {
                    size.saturating_sub(s)
                })
                .min(size);
            let head = SegmentHead::read_via(&key, size, first_read, |range| {
                let (cache, url, key, store) =
                    (cache.clone(), url.clone(), key.clone(), store.clone());
                async move {
                    Ok(bytes::Bytes::copy_from_slice(
                        cache
                            .read(&store, &url, &key, size, range)
                            .await?
                            .as_slice(),
                    ))
                }
            })
            .await?;
            Ok::<_, crate::Error>((url, key, size, head))
        }
    }));
    let deletes_fut = try_join_all(live.iter().map(|segment| {
        let store = store.clone();
        async move {
            match &segment.delete {
                Some(d) => Ok(Some(Arc::new(
                    deletes::read(&store, &d.path, d.offset, d.len, None).await?,
                ))),
                None => Ok(None),
            }
        }
    }));
    let (heads, deletes) = counters
        .count_rounds(1, async { futures::try_join!(heads, deletes_fut) })
        .await?;
    let mut inputs = Vec::with_capacity(live.len());
    for ((url, key, size, head), delete) in heads.into_iter().zip(deletes) {
        inputs.push(SegmentInput {
            segment: Arc::new(OpenSegment {
                url,
                key,
                size,
                head,
            }),
            delete,
        });
    }
    inputs.sort_by(|a, b| a.segment.url.cmp(&b.segment.url));
    let urls: std::collections::HashMap<String, String> = inputs
        .iter()
        .map(|input| {
            (
                input.segment.head.meta.segment_id.clone(),
                input.segment.url.to_string(),
            )
        })
        .collect();
    let fields = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
    for input in &inputs {
        schema::check_schema_json(&input.segment.head.meta.schema, &fields, analyzers)
            .map_err(|e| crate::Error::Invalid(format!("{}: {e}", input.segment.url)))?;
    }
    let store = store.clone();
    let build_store = store.clone();
    let build_fields = fields.clone();
    let analyzers = analyzers.clone();
    let rt = Handle::current();
    let searcher = crate::storage::spawn_blocking(move || -> Result<Searcher> {
        let dir = SnapshotDirectory::new(&build_store, &block_cache, rt, &inputs)?;
        let index = Index::open(dir)?;
        analyzers.register(&index)?;
        schema::check_schema(&index.schema(), &build_fields, &analyzers)?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        Ok(reader.searcher())
    })
    .await
    .map_err(|e| crate::Error::Io(std::io::Error::other(e)))??;
    let mut resolved = BTreeMap::new();
    for (segment, docs) in resolve_ids(&searcher, fields.id, &store, ids).await? {
        let url = urls.get(&segment).ok_or_else(|| {
            crate::Error::Invalid(format!("segment {segment} is not in the live snapshot"))
        })?;
        resolved.insert(url.clone(), docs);
    }
    Ok(resolved)
}
