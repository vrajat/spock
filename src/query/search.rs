//! Search over one snapshot: Tantivy query syntax over `title` and `body`, attribute filters,
//! top `k` by BM25 with statistics over every segment.
//!
//! A query runs as round 1 (term blocks), round 2 (postings), one sync step that reads
//! nothing, then round 3 (stored docs).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use futures::future::try_join_all;
use roaring::RoaringTreemap;
use serde_json::Value;
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{
    AllQuery, BooleanQuery, ConstScoreQuery, Occur, Query, QueryParser, TermQuery,
};
use tantivy::schema::Field;
use tantivy::schema::{IndexRecordOption, Term, Value as _};
use tantivy::{
    DocAddress, DocSet, Index, InvertedIndexReader, Score, Searcher, TERMINATED, TantivyDocument,
};

use crate::format::schema::{Attr, SpockSchema};
use crate::storage::Store;
use crate::{Error, Result};

/// Largest `k` a query may ask for (FR13).
pub const MAX_K: usize = 1_000;

/// An exact match on an attribute. The term has the type of the stored value: a string, an
/// integer (`i64`, or `u64` above `i64::MAX`), a float or a bool.
#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    pub key: String,
    pub value: Attr,
}

/// A search: `q` in Tantivy query syntax (none means every doc), filters ANDed with it, and `k`.
#[derive(Clone, Debug)]
pub struct SearchRequest {
    pub q: Option<String>,
    pub filters: Vec<Filter>,
    pub k: usize,
}

impl Default for SearchRequest {
    fn default() -> Self {
        SearchRequest {
            q: None,
            filters: vec![],
            k: 10,
        }
    }
}

impl SearchRequest {
    /// A request for the top `k` hits of `q`, with no filters.
    pub fn new(q: &str, k: usize) -> SearchRequest {
        SearchRequest {
            q: Some(q.to_string()),
            filters: vec![],
            k,
        }
    }
}

/// One hit: the doc id, its score and the stored document.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    pub id: String,
    pub score: Score,
    pub source: Value,
}

/// The top hits and the exact number of docs that match.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchResult {
    pub total: u64,
    pub hits: Vec<Hit>,
}

/// Wall time of the phases of one search, in milliseconds: query parsing, warming (the block
/// reads of rounds 1 and 2), the sync collect step (scoring) and the stored-doc fetch (round 3).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SearchTimings {
    pub parse_ms: f64,
    pub warm_ms: f64,
    pub collect_ms: f64,
    pub fetch_ms: f64,
}

/// The Tantivy index, searcher and schema of one snapshot with at least one segment.
#[derive(Clone)]
pub struct SnapshotSearcher {
    index: Index,
    searcher: Searcher,
    fields: SpockSchema,
    store: Store,
}

/// The result of the sync step: the match count and the top hits, not yet loaded.
#[derive(Debug)]
pub struct Collected {
    total: u64,
    top: Vec<(Score, DocAddress)>,
}

impl Collected {
    /// The score of the best match, if any.
    pub fn max_score(&self) -> Option<Score> {
        self.top.first().map(|(score, _)| *score)
    }
}

/// A query whose terms are warmed: its synchronous step reads nothing.
pub struct Warmed {
    searcher: SnapshotSearcher,
    query: Arc<dyn Query>,
    k: usize,
}

impl SnapshotSearcher {
    pub fn new(index: Index, searcher: Searcher, fields: SpockSchema, store: Store) -> Self {
        SnapshotSearcher {
            index,
            searcher,
            fields,
            store,
        }
    }

    /// Live docs in the snapshot.
    pub fn num_docs(&self) -> u64 {
        self.searcher.num_docs()
    }

    pub(crate) fn fields(&self) -> &SpockSchema {
        &self.fields
    }

    pub(crate) fn index(&self) -> &Index {
        &self.index
    }

    /// The Tantivy query of a request.
    pub fn query(&self, req: &SearchRequest) -> Result<Box<dyn Query>> {
        if !(1..=MAX_K).contains(&req.k) {
            return Err(Error::Invalid(format!("k must be 1..={MAX_K}: {}", req.k)));
        }
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
        if let Some(q) = req.q.as_deref().filter(|q| !q.trim().is_empty()) {
            let parser =
                QueryParser::for_index(&self.index, vec![self.fields.title, self.fields.body]);
            let parsed = parser
                .parse_query(q)
                .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))?;
            clauses.push((Occur::Must, parsed));
        }
        for f in &req.filters {
            let term = filter_term(&self.fields, f)?;
            let term_query = TermQuery::new(term, IndexRecordOption::Basic);
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(term_query), 0.0)),
            ));
        }
        Ok(match clauses.len() {
            0 => Box::new(AllQuery),
            1 => clauses.pop().expect("one clause").1,
            _ => Box::new(BooleanQuery::new(clauses)),
        })
    }

    /// Rounds 1 and 2: loads the term blocks and postings that `query` needs.
    pub async fn warm(&self, query: Box<dyn Query>, k: usize) -> Result<Warmed> {
        let mut wanted: BTreeMap<Term, bool> = BTreeMap::new();
        query.query_terms(&mut |term, positions| {
            *wanted.entry(term.clone()).or_default() |= positions;
        });
        let terms: Vec<_> = wanted.into_iter().collect();
        let counters = self.store.counters();
        if !terms.is_empty() {
            let fields: BTreeSet<Field> = terms.iter().map(|(t, _)| t.field()).collect();
            let segments = self.searcher.segment_readers().len();
            let mut wanted = vec![];
            for n in 0..segments {
                wanted.extend(fields.iter().map(|f| (n, *f)));
            }
            let opened = self.open_inverted(wanted).await?;
            let mut lookups = vec![];
            for n in 0..segments {
                for (term, positions) in &terms {
                    let inverted = opened[&(n, term.field())].clone();
                    lookups.push(async move {
                        let found = inverted
                            .terms()
                            .get_async(term.serialized_value_bytes())
                            .await?
                            .is_some();
                        Ok::<_, Error>(found.then_some((inverted, term, *positions)))
                    });
                }
            }
            let found: Vec<_> = counters
                .count_rounds(1, try_join_all(lookups))
                .await?
                .into_iter()
                .flatten()
                .collect();
            let postings = found
                .iter()
                .map(|(inv, term, positions)| inv.warm_postings(term, *positions));
            counters.count_rounds(1, try_join_all(postings)).await?;
        }
        Ok(Warmed {
            searcher: self.clone(),
            query: Arc::from(query),
            k,
        })
    }

    /// The live docs with each of `ids`: Tantivy segment id → doc ids. It looks the `_id`
    /// terms up in every segment (round 1), loads their postings (round 2), then reads them.
    pub async fn resolve(&self, ids: &[&str]) -> Result<BTreeMap<String, RoaringTreemap>> {
        const CHUNK: usize = 4_096;
        let counters = self.store.counters();
        let mut found: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        let segments = self.searcher.segment_readers().len();
        let wanted: Vec<_> = (0..segments).map(|n| (n, self.fields.id)).collect();
        let opened = self.open_inverted(wanted).await?;
        for (n, seg) in self.searcher.segment_readers().iter().enumerate() {
            let inverted = opened[&(n, self.fields.id)].clone();
            for chunk in ids.chunks(CHUNK) {
                let terms: Vec<Term> = chunk
                    .iter()
                    .map(|id| Term::from_field_text(self.fields.id, id))
                    .collect();
                let lookups = terms.iter().map(|term| {
                    let inverted = inverted.clone();
                    async move {
                        let hit = inverted
                            .terms()
                            .get_async(term.serialized_value_bytes())
                            .await?
                            .is_some();
                        Ok::<_, Error>(hit.then_some(term))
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
                let postings = hits.iter().map(|t| inverted.warm_postings(t, false));
                counters.count_rounds(1, try_join_all(postings)).await?;
                let docs = self
                    .read_docs(n, hits.iter().map(|t| (*t).clone()).collect())
                    .await?;
                found
                    .entry(seg.segment_id().uuid_string())
                    .or_default()
                    .extend(docs);
            }
        }
        Ok(found)
    }

    /// The inverted index of each (segment, field), opened on a blocking thread: opening reads
    /// the term dictionary's footer synchronously, which may go to the disk tier or fetch.
    async fn open_inverted(
        &self,
        wanted: Vec<(usize, Field)>,
    ) -> Result<HashMap<(usize, Field), Arc<InvertedIndexReader>>> {
        let searcher = self.searcher.clone();
        crate::storage::spawn_blocking(move || {
            wanted
                .into_iter()
                .map(|(n, f)| Ok(((n, f), searcher.segment_readers()[n].inverted_index(f)?)))
                .collect::<Result<HashMap<_, _>>>()
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))?
    }

    /// Doc ids of the live docs of segment `n` that have one of `terms` (postings are warm).
    /// Runs on a blocking thread: reading postings may touch the disk tier.
    async fn read_docs(&self, n: usize, terms: Vec<Term>) -> Result<Vec<u64>> {
        let (searcher, id) = (self.searcher.clone(), self.fields.id);
        crate::storage::spawn_blocking(move || -> Result<Vec<u64>> {
            let seg = &searcher.segment_readers()[n];
            let inverted = seg.inverted_index(id)?;
            let mut docs = vec![];
            for term in &terms {
                let Some(mut postings) = inverted.read_postings(term, IndexRecordOption::Basic)?
                else {
                    continue;
                };
                while postings.doc() != TERMINATED {
                    if !seg.is_deleted(postings.doc()) {
                        docs.push(u64::from(postings.doc()));
                    }
                    postings.advance();
                }
            }
            Ok(docs)
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))?
    }

    /// Runs a whole search: both warm-up rounds, the sync step, then the docs.
    pub async fn search(&self, req: &SearchRequest) -> Result<SearchResult> {
        Ok(self.search_timed(req, true, &|| ()).await?.0)
    }

    /// [`SnapshotSearcher::search`] with the time of each phase. With `count` false only the
    /// top hits are collected, so Tantivy may prune with block-max WAND; the match count is then
    /// unknown and `total` is the number of hits returned (a lower bound). `mark` is called at
    /// the start and after the warm, collect and fetch phases; the four values let a caller
    /// attribute I/O or cache counters to each phase.
    pub async fn search_timed<M>(
        &self,
        req: &SearchRequest,
        count: bool,
        mark: &(dyn Fn() -> M + Sync),
    ) -> Result<(SearchResult, SearchTimings, [M; 4])> {
        let m0 = mark();
        let ms = |t: Instant| t.elapsed().as_secs_f64() * 1000.0;
        let t = Instant::now();
        let query = self.query(req)?;
        let parse_ms = ms(t);
        let t = Instant::now();
        let warmed = self.warm(query, req.k).await?;
        let warm_ms = ms(t);
        let m1 = mark();
        let t = Instant::now();
        let collected = if count {
            warmed.collect().await?
        } else {
            warmed.collect_top().await?
        };
        let collect_ms = ms(t);
        let m2 = mark();
        let t = Instant::now();
        let result = warmed.hits(collected).await?;
        let fetch_ms = ms(t);
        let m3 = mark();
        Ok((
            result,
            SearchTimings {
                parse_ms,
                warm_ms,
                collect_ms,
                fetch_ms,
            },
            [m0, m1, m2, m3],
        ))
    }

    fn hit(&self, score: Score, doc: &TantivyDocument) -> Result<Hit> {
        let text = |f| doc.get_first(f).and_then(|v| v.as_str());
        let bad = |what: &str| Error::Invalid(format!("stored document has no {what}"));
        let id = text(self.fields.id).ok_or_else(|| bad("_id"))?;
        let source = text(self.fields.source).ok_or_else(|| bad("_source"))?;
        Ok(Hit {
            id: id.to_string(),
            score,
            source: serde_json::from_str(source)?,
        })
    }
}

impl Warmed {
    /// The sync step: top `k` and the exact match count. It runs on a blocking thread and
    /// reads only what the warm-up loaded.
    pub async fn collect(&self) -> Result<Collected> {
        let (searcher, query, k) = (self.searcher.searcher.clone(), self.query.clone(), self.k);
        let (total, top) = crate::storage::spawn_blocking(move || {
            searcher.search(&*query, &(Count, TopDocs::with_limit(k).order_by_score()))
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Collected {
            total: total as u64,
            top,
        })
    }

    /// Like [`Warmed::collect`] without the exact count, which lets Tantivy skip blocks whose
    /// best possible score cannot reach the top `k`. `total` is the number of top hits.
    pub async fn collect_top(&self) -> Result<Collected> {
        let (searcher, query, k) = (self.searcher.searcher.clone(), self.query.clone(), self.k);
        let top = crate::storage::spawn_blocking(move || {
            searcher.search(&*query, &TopDocs::with_limit(k).order_by_score())
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Collected {
            total: top.len() as u64,
            top,
        })
    }

    /// Round 3: loads the stored documents of the top hits.
    pub async fn hits(&self, collected: Collected) -> Result<SearchResult> {
        self.hits_page(collected, 0, usize::MAX).await
    }

    /// Round 3 for the `size` hits after the first `from` of the top: only those are loaded.
    pub async fn hits_page(
        &self,
        collected: Collected,
        from: usize,
        size: usize,
    ) -> Result<SearchResult> {
        let s = &self.searcher;
        let fetch = try_join_all(collected.top.iter().skip(from).take(size).map(
            |(score, addr)| async move {
                let doc: TantivyDocument = s.searcher.doc_async(*addr).await?;
                Ok::<_, Error>((*score, doc))
            },
        ));
        let docs = s.store.counters().count_rounds(1, fetch).await?;
        let hits = docs
            .into_iter()
            .map(|(score, doc)| s.hit(score, &doc))
            .collect::<Result<_>>()?;
        Ok(SearchResult {
            total: collected.total,
            hits,
        })
    }
}

/// The term of an attribute filter, typed like the stored value.
pub(crate) fn filter_term(fields: &SpockSchema, f: &Filter) -> Result<Term> {
    if f.key.is_empty() || f.key.contains('.') {
        return Err(Error::Invalid(format!(
            "filter key {:?} must be non-empty and have no '.'",
            f.key
        )));
    }
    let mut term = Term::from_field_json_path(fields.attrs, &f.key, false);
    match &f.value {
        Attr::Str(s) => term.append_type_and_str(s),
        Attr::Bool(b) => term.append_type_and_fast_value(*b),
        Attr::Num(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => term.append_type_and_fast_value(i),
            (_, Some(u), _) => term.append_type_and_fast_value(u),
            (_, _, Some(x)) => term.append_type_and_fast_value(x),
            _ => return Err(Error::Invalid(format!("filter {}: bad number", f.key))),
        },
    }
    Ok(term)
}
