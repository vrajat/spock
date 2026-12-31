//! Tie-aware sort ordering for Grafana Raw Data's two-entry sort:
//! `[{<timestamp>: {order}}, {_doc: {order}}]`.
//!
//! OpenSearch breaks equal timestamps by the requested `_doc` direction, including for a
//! tie group that crosses the `from + size` cutoff. Tantivy's `TopDocs` sorts by the date
//! fast field alone and always breaks equal keys by ascending `DocAddress`, independently of
//! `Order`, so it cannot produce descending `_doc` ties or select the right subset of a large
//! tie group. This module supplies a collector whose full sort key is the timestamp followed
//! by Spock's pinned-view composite `_doc` ordinal, in the requested direction:
//!
//! * missing timestamps sort after present timestamps in **both** asc and desc, then follow
//!   the requested `_doc` direction among themselves;
//! * present timestamps order ascending or descending as requested, with equal timestamps
//!   broken by the composite ordinal in the requested `_doc` direction;
//! * the key is evaluated per segment and merged at the top-k stage, so tie groups larger
//!   than the limit still choose the correct prefix.
//!
//! The composite ordinal mirrors a Lucene shard's `docBase + localDocId`: segments are
//! visited in the view searcher's segment order and `docBase` is the sum of preceding
//! segments' `max_doc` (not live `num_docs`, so deleting a document does not renumber another
//! document in the same view). It is meaningful only within one pinned snapshot/view and can
//! change after refresh, merge, segment reordering, or a new snapshot. It is an internal
//! tie-breaker, not `_id` and not stable document identity.

use std::cmp::Ordering;

use tantivy::collector::sort_key::Comparator;
use tantivy::collector::{Collector, SegmentCollector, TopNComputer};
use tantivy::columnar::Column;
use tantivy::{DateTime, DocAddress, DocId, Order, Score, Searcher, SegmentOrdinal, SegmentReader};

/// One document's Raw Data sort key: its timestamp in epoch milliseconds (or `None` when the
/// document has no timestamp) and its pinned-view composite `_doc` ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimestampDocKey {
    /// Timestamp fast-field value in epoch milliseconds, or `None` when absent.
    pub timestamp_millis: Option<i64>,
    /// Spock's composite `_doc` ordinal within the pinned view (see
    /// [`ordinal_bases_from_max_docs`] and [`composite_doc_ordinal`]).
    pub doc_ordinal: u64,
}

/// Primary timestamp order and secondary `_doc` ordinal order for a Raw Data sort.
///
/// The accepted request shape pairs equal directions (`asc`/`asc` or `desc`/`desc`); request
/// validation belongs to the parser/wiring layer. The comparator applies each direction
/// independently, so the collector itself also handles mixed directions without special
/// cases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimestampDocOrder {
    /// Direction of the primary timestamp key.
    pub timestamp: Order,
    /// Direction of the secondary `_doc` ordinal tie-breaker.
    pub doc: Order,
}

impl TimestampDocOrder {
    /// Builds an order with independent timestamp and `_doc` directions.
    pub const fn new(timestamp: Order, doc: Order) -> Self {
        TimestampDocOrder { timestamp, doc }
    }

    /// The paired direction Raw Data sends: both timestamp and `_doc` use `order`.
    pub const fn paired(order: Order) -> Self {
        TimestampDocOrder {
            timestamp: order,
            doc: order,
        }
    }
}

impl Default for TimestampDocOrder {
    /// Grafana Raw Data's default: both timestamp and `_doc` descending.
    fn default() -> Self {
        TimestampDocOrder::paired(Order::Desc)
    }
}

/// Reorients a natural comparison so `Ordering::Greater` means "ranks first" under `order`.
///
/// Tantivy's [`Comparator`] convention is that `Greater` is the better (top-k) side; the
/// collector reverses it for output ordering. Thus ascending order reverses the natural
/// comparison and descending order keeps it.
fn ranks_first(cmp: Ordering, order: Order) -> Ordering {
    match order {
        Order::Asc => cmp.reverse(),
        Order::Desc => cmp,
    }
}

impl Comparator<TimestampDocKey> for TimestampDocOrder {
    fn compare(&self, lhs: &TimestampDocKey, rhs: &TimestampDocKey) -> Ordering {
        let by_timestamp = match (lhs.timestamp_millis, rhs.timestamp_millis) {
            (Some(a), Some(b)) => ranks_first(a.cmp(&b), self.timestamp),
            // Missing timestamps sort last in both directions.
            (Some(_), None) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            (None, None) => Ordering::Equal,
        };
        by_timestamp.then_with(|| ranks_first(lhs.doc_ordinal.cmp(&rhs.doc_ordinal), self.doc))
    }
}

/// Computes the ordinal base of each segment in view order from each segment's `max_doc`.
///
/// `bases[i]` is `sum(max_doc of segments 0..i)`. The sum uses `max_doc`, the highest local
/// doc id ever attributed plus one, rather than the live `num_docs`, matching Lucene's
/// `docBase + localDocId`: deleting a document leaves the ordinals of the segment's other
/// documents unchanged.
pub fn ordinal_bases_from_max_docs(max_docs: impl IntoIterator<Item = u32>) -> Vec<u64> {
    let mut bases = Vec::new();
    let mut base = 0u64;
    for max_doc in max_docs {
        bases.push(base);
        base += u64::from(max_doc);
    }
    bases
}

/// The composite `_doc` ordinal bases of `searcher`'s pinned view.
///
/// Segments are ordered as `searcher.segment_readers()`, which is the view's segment URL
/// order. The returned index is the `segment_ord` of every `DocAddress` from this view.
pub fn segment_ordinal_bases(searcher: &Searcher) -> Vec<u64> {
    ordinal_bases_from_max_docs(
        searcher
            .segment_readers()
            .iter()
            .map(SegmentReader::max_doc),
    )
}

/// Maps a `DocAddress` in one pinned view to Spock's composite `_doc` ordinal:
/// `bases[segment_ord] + doc_id`.
///
/// The ordinal is meaningful only within the single pinned view/snapshot that produced
/// `bases` and `addr`. It can change after refresh, merge, segment reordering, or a new
/// snapshot, so it must not be used as stable document identity.
///
/// `bases` must be this view's [`segment_ordinal_bases`] (or
/// [`ordinal_bases_from_max_docs`] of the same segment order), and `addr` must come from the
/// same view.
pub fn composite_doc_ordinal(bases: &[u64], addr: DocAddress) -> u64 {
    let base = bases
        .get(addr.segment_ord as usize)
        .copied()
        .expect("DocAddress segment_ord must index the view's ordinal bases");
    base + u64::from(addr.doc_id)
}

/// Top-`limit` collector ordered by [`TimestampDocKey`] under a [`TimestampDocOrder`].
///
/// Each segment keeps its own top `limit` and `merge_fruits` builds the global top `limit`
/// from the per-segment fruits. The key is complete before the cutoff is applied: equal
/// timestamps carry their composite ordinal in the requested `_doc` direction, and missing
/// timestamps sort last in both directions. A tie group larger than `limit` therefore keeps
/// the exact prefix and never relies on sorting a returned page afterwards.
///
/// `limit` is the full result window (`from + size`), not the page size. `limit == 0`
/// collects nothing; `limit == usize::MAX` retains every match (the unlimited convention used
/// when all collected hits are paged afterwards). Finite limits are intended to be bounded by
/// the caller's result-window cap, like Tantivy's `TopDocs::with_limit`.
///
/// The full key is unique for every document: `doc_ordinal = base + doc_id` is unique across
/// the view. Tantivy's `TopNComputer` therefore never sees an equal key, so its implicit
/// ascending-`DocAddress` tie-break does not affect the result and neither segment nor merge
/// push order can change the selected set.
pub struct TimestampDocCollector {
    field: String,
    order: TimestampDocOrder,
    limit: usize,
    bases: Vec<u64>,
}

impl TimestampDocCollector {
    /// Builds a collector over `field` for `searcher`'s pinned view. `limit` is the full
    /// `from + size` window.
    pub fn new(
        searcher: &Searcher,
        field: impl Into<String>,
        order: TimestampDocOrder,
        limit: usize,
    ) -> Self {
        Self::with_ordinal_bases(field, order, limit, segment_ordinal_bases(searcher))
    }

    /// Builds a collector with explicit ordinal bases, e.g. bases computed once for a view and
    /// reused across searches or stored for response mapping.
    pub fn with_ordinal_bases(
        field: impl Into<String>,
        order: TimestampDocOrder,
        limit: usize,
        bases: Vec<u64>,
    ) -> Self {
        TimestampDocCollector {
            field: field.into(),
            order,
            limit,
            bases,
        }
    }
}

/// Per-segment child of [`TimestampDocCollector`].
pub struct TimestampDocSegmentCollector {
    column: Column<DateTime>,
    segment_ord: SegmentOrdinal,
    base: u64,
    state: SegmentState,
}

enum SegmentState {
    Empty,
    Finite(TopNComputer<TimestampDocKey, DocId, TimestampDocOrder>),
    All(Vec<(TimestampDocKey, DocId)>),
}

impl Collector for TimestampDocCollector {
    type Fruit = Vec<(TimestampDocKey, DocAddress)>;
    type Child = TimestampDocSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let column = segment.fast_fields().date(&self.field)?;
        let base = self
            .bases
            .get(segment_local_id as usize)
            .copied()
            .ok_or_else(|| {
                tantivy::TantivyError::InvalidArgument(format!(
                    "no composite ordinal base for segment ordinal {segment_local_id}; \
                     the ordinal bases must come from the same view searcher"
                ))
            })?;
        let state = if self.limit == 0 {
            SegmentState::Empty
        } else if self.limit == usize::MAX {
            SegmentState::All(Vec::new())
        } else {
            SegmentState::Finite(TopNComputer::new_with_comparator(self.limit, self.order))
        };
        Ok(TimestampDocSegmentCollector {
            column,
            segment_ord: segment_local_id,
            base,
            state,
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        if self.limit == 0 {
            return Ok(Vec::new());
        }
        if self.limit == usize::MAX {
            let mut all: Vec<(TimestampDocKey, DocAddress)> =
                segment_fruits.into_iter().flatten().collect();
            all.sort_unstable_by(|lhs, rhs| self.order.compare(&lhs.0, &rhs.0).reverse());
            return Ok(all);
        }
        let mut top = TopNComputer::new_with_comparator(self.limit, self.order);
        for (key, addr) in segment_fruits.into_iter().flatten() {
            top.push(key, addr);
        }
        Ok(top
            .into_sorted_vec()
            .into_iter()
            .map(|doc| (doc.sort_key, doc.doc))
            .collect())
    }
}

impl SegmentCollector for TimestampDocSegmentCollector {
    type Fruit = Vec<(TimestampDocKey, DocAddress)>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        if matches!(self.state, SegmentState::Empty) {
            return;
        }
        let key = TimestampDocKey {
            timestamp_millis: self.column.first(doc).map(DateTime::into_timestamp_millis),
            doc_ordinal: self.base + u64::from(doc),
        };
        match &mut self.state {
            SegmentState::Empty => {}
            SegmentState::Finite(top) => top.push(key, doc),
            SegmentState::All(all) => all.push((key, doc)),
        }
    }

    fn harvest(self) -> Self::Fruit {
        let segment_ord = self.segment_ord;
        let to_hit =
            |(key, doc): (TimestampDocKey, DocId)| (key, DocAddress::new(segment_ord, doc));
        match self.state {
            SegmentState::Empty => Vec::new(),
            SegmentState::Finite(top) => top
                .into_vec()
                .into_iter()
                .map(|doc| to_hit((doc.sort_key, doc.doc)))
                .collect(),
            SegmentState::All(all) => all.into_iter().map(to_hit).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::collector::DocSetCollector;
    use tantivy::doc;
    use tantivy::indexer::NoMergePolicy;
    use tantivy::query::AllQuery;
    use tantivy::schema::{
        DateOptions, DateTimePrecision, Field, STORED, STRING, Schema, Value as _,
    };
    use tantivy::{Index, TantivyDocument, Term};

    fn schema() -> (Schema, Field, Field) {
        let mut builder = Schema::builder();
        let id = builder.add_text_field("id", STRING | STORED);
        let ts = builder.add_date_field(
            "ts",
            DateOptions::default()
                .set_fast()
                .set_precision(DateTimePrecision::Milliseconds),
        );
        (builder.build(), id, ts)
    }

    fn make_index(docs: &[(&str, Option<i64>)]) -> (Index, Field, Field) {
        let (schema, id_field, ts_field) = schema();
        let index = Index::create_in_ram(schema);
        let mut writer = index
            .writer_with_num_threads::<TantivyDocument>(1, 15_000_000)
            .unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for (id, ts) in docs {
            match ts {
                Some(ms) => {
                    writer
                        .add_document(doc!(
                        id_field => *id,
                        ts_field => DateTime::from_timestamp_millis(*ms),
                        ))
                        .unwrap();
                }
                None => {
                    writer
                        .add_document(doc!(
                        id_field => *id,
                        ))
                        .unwrap();
                }
            }
        }
        writer.commit().unwrap();
        (index, id_field, ts_field)
    }

    fn id_of(searcher: &Searcher, id_field: Field, addr: DocAddress) -> String {
        let stored: TantivyDocument = searcher.doc(addr).unwrap();
        stored
            .get_first(id_field)
            .and_then(|v| v.as_str())
            .unwrap()
            .to_string()
    }

    /// Runs the collector and maps hits to `(id, timestamp_millis, doc_ordinal, address)`.
    fn run_sort(
        searcher: &Searcher,
        id_field: Field,
        order: TimestampDocOrder,
        limit: usize,
    ) -> Vec<(String, Option<i64>, u64, DocAddress)> {
        let collector = TimestampDocCollector::new(searcher, "ts", order, limit);
        let hits = searcher.search(&AllQuery, &collector).unwrap();
        hits.into_iter()
            .map(|(key, addr)| {
                (
                    id_of(searcher, id_field, addr),
                    key.timestamp_millis,
                    key.doc_ordinal,
                    addr,
                )
            })
            .collect()
    }

    fn page(
        hits: &[(String, Option<i64>, u64, DocAddress)],
        from: usize,
        size: usize,
    ) -> Vec<(String, Option<i64>, u64)> {
        hits.iter()
            .skip(from)
            .take(size)
            .map(|(id, ts, ord, _)| (id.clone(), *ts, *ord))
            .collect()
    }

    #[test]
    fn unique_timestamps_order_asc_and_desc() {
        let (index, id_field, _ts) =
            make_index(&[("a", Some(1_000)), ("b", Some(3_000)), ("c", Some(2_000))]);
        let searcher = index.reader().unwrap().searcher();

        let asc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Asc),
            10,
        );
        assert_eq!(
            page(&asc, 0, 10),
            vec![
                ("a".to_string(), Some(1_000), 0),
                ("c".to_string(), Some(2_000), 2),
                ("b".to_string(), Some(3_000), 1),
            ]
        );

        let desc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            10,
        );
        assert_eq!(
            page(&desc, 0, 10),
            vec![
                ("b".to_string(), Some(3_000), 1),
                ("c".to_string(), Some(2_000), 2),
                ("a".to_string(), Some(1_000), 0),
            ]
        );
    }

    #[test]
    fn equal_timestamp_ties_follow_requested_doc_order() {
        // The captured seed corpus: a three-way tie (doc ids 1, 3, 5) and a two-way tie
        // (doc ids 4, 6), interleaved with unique timestamps.
        let docs = [
            ("at-start", Some(1_797_768_000_000)),
            ("tie-first", Some(1_797_768_060_000)),
            ("unique-mid", Some(1_797_768_090_000)),
            ("tie-second", Some(1_797_768_060_000)),
            ("pair-alpha", Some(1_797_768_120_000)),
            ("tie-third", Some(1_797_768_060_000)),
            ("pair-beta", Some(1_797_768_120_000)),
            ("at-end", Some(1_797_768_179_999)),
        ];
        let (index, id_field, _ts) = make_index(&docs);
        let searcher = index.reader().unwrap().searcher();

        let desc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            20,
        );
        let desc_ids: Vec<_> = page(&desc, 0, 20)
            .into_iter()
            .map(|(id, ts, ord)| (id, ts.unwrap(), ord))
            .collect();
        assert_eq!(
            desc_ids,
            vec![
                ("at-end".to_string(), 1_797_768_179_999, 7),
                ("pair-beta".to_string(), 1_797_768_120_000, 6),
                ("pair-alpha".to_string(), 1_797_768_120_000, 4),
                ("unique-mid".to_string(), 1_797_768_090_000, 2),
                ("tie-third".to_string(), 1_797_768_060_000, 5),
                ("tie-second".to_string(), 1_797_768_060_000, 3),
                ("tie-first".to_string(), 1_797_768_060_000, 1),
                ("at-start".to_string(), 1_797_768_000_000, 0),
            ]
        );

        let asc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Asc),
            20,
        );
        let asc_ids: Vec<_> = page(&asc, 0, 20)
            .into_iter()
            .map(|(id, ts, ord)| (id, ts.unwrap(), ord))
            .collect();
        assert_eq!(
            asc_ids,
            vec![
                ("at-start".to_string(), 1_797_768_000_000, 0),
                ("tie-first".to_string(), 1_797_768_060_000, 1),
                ("tie-second".to_string(), 1_797_768_060_000, 3),
                ("tie-third".to_string(), 1_797_768_060_000, 5),
                ("unique-mid".to_string(), 1_797_768_090_000, 2),
                ("pair-alpha".to_string(), 1_797_768_120_000, 4),
                ("pair-beta".to_string(), 1_797_768_120_000, 6),
                ("at-end".to_string(), 1_797_768_179_999, 7),
            ]
        );
    }

    #[test]
    fn missing_timestamps_sort_last_in_both_directions() {
        let (index, id_field, _ts) = make_index(&[
            ("m0", None),
            ("p1", Some(10)),
            ("m1", None),
            ("p2", Some(20)),
            ("m2", None),
        ]);
        let searcher = index.reader().unwrap().searcher();

        // Present timestamps ascend first; missing docs follow and their tie uses `_doc` asc.
        let asc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Asc),
            10,
        );
        assert_eq!(
            page(&asc, 0, 10),
            vec![
                ("p1".to_string(), Some(10), 1),
                ("p2".to_string(), Some(20), 3),
                ("m0".to_string(), None, 0),
                ("m1".to_string(), None, 2),
                ("m2".to_string(), None, 4),
            ]
        );

        // Present timestamps descend first; missing docs still last, tied by `_doc` desc.
        let desc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            10,
        );
        assert_eq!(
            page(&desc, 0, 10),
            vec![
                ("p2".to_string(), Some(20), 3),
                ("p1".to_string(), Some(10), 1),
                ("m2".to_string(), None, 4),
                ("m1".to_string(), None, 2),
                ("m0".to_string(), None, 0),
            ]
        );
    }

    #[test]
    fn tie_group_spanning_top_k_cutoff_is_selected_at_collection() {
        // All seven docs share one timestamp, so the entire result is one tie group ordered
        // solely by the `_doc` direction. The collector's limit is the window `from + size`;
        // slicing afterwards must land exactly on the requested page.
        let docs: Vec<(String, Option<i64>)> =
            (0..7).map(|i| (format!("g{i}"), Some(5_000))).collect();
        let doc_refs: Vec<(&str, Option<i64>)> =
            docs.iter().map(|(id, ts)| (id.as_str(), *ts)).collect();
        let (index, id_field, _ts) = make_index(&doc_refs);
        let searcher = index.reader().unwrap().searcher();

        // desc/desc full order is g6, g5, ..., g0 (ordinals 6..0).
        let desc_all = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            10,
        );
        let desc_from = 2;
        let desc_size = 3;
        let desc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            desc_from + desc_size,
        );
        assert_eq!(desc.len(), desc_from + desc_size);
        assert_eq!(
            page(&desc, desc_from, desc_size),
            vec![
                ("g4".to_string(), Some(5_000), 4),
                ("g3".to_string(), Some(5_000), 3),
                ("g2".to_string(), Some(5_000), 2),
            ]
        );
        assert_eq!(
            page(&desc_all, desc_from, desc_size),
            page(&desc, desc_from, desc_size)
        );

        // asc/asc full order is g0, g1, ..., g6 (ordinals 0..6).
        let asc_from = 1;
        let asc_size = 4;
        let asc = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Asc),
            asc_from + asc_size,
        );
        assert_eq!(
            page(&asc, asc_from, asc_size),
            vec![
                ("g1".to_string(), Some(5_000), 1),
                ("g2".to_string(), Some(5_000), 2),
                ("g3".to_string(), Some(5_000), 3),
                ("g4".to_string(), Some(5_000), 4),
            ]
        );
    }

    #[test]
    fn zero_and_unlimited_limits_behave_like_existing_conventions() {
        let (index, id_field, _ts) =
            make_index(&[("a", Some(2_000)), ("b", Some(1_000)), ("c", Some(2_000))]);
        let searcher = index.reader().unwrap().searcher();

        // `limit == 0` (size 0 window) collects no hits.
        assert!(
            run_sort(
                &searcher,
                id_field,
                TimestampDocOrder::paired(Order::Desc),
                0
            )
            .is_empty()
        );

        // `limit == usize::MAX` (unlimited page) retains every match in sorted order.
        let all = run_sort(
            &searcher,
            id_field,
            TimestampDocOrder::paired(Order::Desc),
            usize::MAX,
        );
        assert_eq!(
            page(&all, 0, usize::MAX),
            vec![
                ("c".to_string(), Some(2_000), 2),
                ("a".to_string(), Some(2_000), 0),
                ("b".to_string(), Some(1_000), 1),
            ]
        );
    }

    #[test]
    fn composite_ordinal_mapping_uses_max_doc_prefix_sums() {
        let bases = ordinal_bases_from_max_docs([3, 5, 2]);
        assert_eq!(bases, vec![0, 3, 8]);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(0, 0)), 0);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(0, 2)), 2);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(1, 0)), 3);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(1, 4)), 7);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(2, 0)), 8);
        assert_eq!(composite_doc_ordinal(&bases, DocAddress::new(2, 1)), 9);
        assert!(ordinal_bases_from_max_docs([]).is_empty());
    }

    #[test]
    fn multi_segment_ties_use_composite_ordinals_and_cutoffs() {
        // Three segments with different max_doc values: first 3 docs, one deleted (so
        // max_doc stays 3 while num_docs is 2), then 2 docs, then 1 doc. All share one
        // timestamp so the result order is purely the composite ordinal order.
        let (schema, id_field, ts_field) = schema();
        let index = Index::create_in_ram(schema);
        let mut writer = index
            .writer_with_num_threads::<TantivyDocument>(1, 15_000_000)
            .unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        let ts = DateTime::from_timestamp_millis(5_000);
        for id in ["s0-0", "s0-1", "s0-2"] {
            writer
                .add_document(doc!(id_field => id, ts_field => ts))
                .unwrap();
        }
        writer.commit().unwrap();
        writer.delete_term(Term::from_field_text(id_field, "s0-1"));
        writer.commit().unwrap();
        for id in ["s1-0", "s1-1"] {
            writer
                .add_document(doc!(id_field => id, ts_field => ts))
                .unwrap();
        }
        writer.commit().unwrap();
        writer
            .add_document(doc!(id_field => "s2-0", ts_field => ts))
            .unwrap();
        writer.commit().unwrap();

        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        assert_eq!(
            searcher.segment_readers().len(),
            3,
            "expected three segments"
        );

        let mut max_docs: Vec<u32> = searcher
            .segment_readers()
            .iter()
            .map(|seg| seg.max_doc())
            .collect();
        max_docs.sort_unstable();
        assert_eq!(max_docs, vec![1, 2, 3], "varying max_doc across segments");
        assert_eq!(
            searcher
                .segment_readers()
                .iter()
                .map(|s| s.num_docs())
                .sum::<u32>(),
            5,
            "one of six indexed docs is deleted"
        );

        let bases = segment_ordinal_bases(&searcher);
        let all_addrs: Vec<DocAddress> = searcher
            .search(&AllQuery, &DocSetCollector)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(all_addrs.len(), 5);

        // Compute every live doc's composite ordinal and its local doc id. The deleted slot
        // must not renumber either the remaining docs in its segment or later segments.
        let mut live: Vec<(String, u64, DocAddress)> = all_addrs
            .iter()
            .map(|addr| {
                let ordinal = composite_doc_ordinal(&bases, *addr);
                let base = bases[addr.segment_ord as usize];
                assert_eq!(ordinal, base + u64::from(addr.doc_id));
                (id_of(&searcher, id_field, *addr), ordinal, *addr)
            })
            .collect();
        live.sort_by_key(|(_, ordinal, _)| *ordinal);
        // The ordinals are a subset of 0..6 with exactly one hole: the deleted doc id 1 in
        // the max_doc=3 segment (after segment URL ordering, its base may be 0, 2 or 5, so
        // check that exactly six slots exist across segments and one is absent).
        assert_eq!(live.len(), 5);
        let total_max_doc: u32 = searcher.segment_readers().iter().map(|s| s.max_doc()).sum();
        assert_eq!(total_max_doc, 6);
        let mut seen = [false; 6];
        for (_, ordinal, _) in &live {
            let idx = *ordinal as usize;
            assert!(idx < seen.len());
            assert!(!seen[idx], "ordinals are unique");
            seen[idx] = true;
        }
        assert_eq!(seen.iter().filter(|seen| !**seen).count(), 1);

        for order in [Order::Asc, Order::Desc] {
            let sort_order = TimestampDocOrder::paired(order);
            let limit = 3;
            let hits = run_sort(&searcher, id_field, sort_order, limit);
            assert_eq!(hits.len(), limit);

            let mut expected = live.clone();
            if order == Order::Asc {
                expected.sort_by_key(|(_, ordinal, _)| *ordinal);
            } else {
                expected.sort_by_key(|(_, ordinal, _)| std::cmp::Reverse(*ordinal));
            }
            let expected: Vec<(String, u64)> = expected
                .into_iter()
                .take(limit)
                .map(|(id, ordinal, _)| (id, ordinal))
                .collect();
            let actual: Vec<(String, u64)> = hits
                .into_iter()
                .map(|(id, _, ordinal, _)| (id, ordinal))
                .collect();
            assert_eq!(actual, expected, "order {order:?}");
            assert!(
                hits_are_sorted(&searcher, id_field, sort_order),
                "collector output must be sorted for {order:?}"
            );
        }
    }

    /// Re-runs the unlimited sort and checks it matches a direct comparator sort of all hits.
    fn hits_are_sorted(searcher: &Searcher, id_field: Field, order: TimestampDocOrder) -> bool {
        let hits = run_sort(searcher, id_field, order, usize::MAX);
        hits.windows(2).all(|pair| {
            let lhs = TimestampDocKey {
                timestamp_millis: pair[0].1,
                doc_ordinal: pair[0].2,
            };
            let rhs = TimestampDocKey {
                timestamp_millis: pair[1].1,
                doc_ordinal: pair[1].2,
            };
            order.compare(&lhs, &rhs) == Ordering::Greater
        })
    }
}
