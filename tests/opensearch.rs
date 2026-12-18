//! P2.2: the OpenSearch query DSL: every clause, bool combinations, filter scoring, paging,
//! exact totals, the `_source` round trip, the error shape and `query --dsl`.

mod common;

use std::collections::BTreeMap;
use std::io::Write as _;

use common::cli::{Cli, exit_code, fixture, stderr};
use common::{Fixture, QUERIES, Reference, assert_same_ranking, batch, write_segment};
use serde_json::{Value, json};
use spock::format::schema::Doc;
use spock::query::opensearch::{CountResponse, OsError, Request, Response};
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counts, Kind};
use spock::table::snapshot::SnapshotBuilder;
use tempfile::TempDir;

fn req(v: Value) -> Request {
    Request::parse(&v).unwrap()
}

async fn open(f: &Fixture) -> Reader {
    Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap()
}

async fn run(r: &Reader, v: Value) -> Response {
    r.search_dsl(&req(v)).await.unwrap()
}

fn ids(r: &Response) -> Vec<String> {
    r.hits.hits.iter().map(|h| h.id.clone()).collect()
}

fn scored(r: &Response) -> Vec<(String, f32)> {
    r.hits
        .hits
        .iter()
        .map(|h| (h.id.clone(), h.score))
        .collect()
}

fn score_map(r: &Response) -> BTreeMap<String, f32> {
    scored(r).into_iter().collect()
}

/// Every id that matches `v`, in rank order.
async fn all_ids(r: &Reader, query: Value) -> Vec<String> {
    ids(&run(r, json!({"query": query, "size": 1000})).await)
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

fn parse_err(v: Value) -> OsError {
    Request::parse(&v).unwrap_err()
}

// ---------------------------------------------------------------------------------------
// Parity with the query parser

/// A DSL `match` or `match_phrase` ranks like the same query through `QueryParser`.
#[tokio::test(flavor = "multi_thread")]
async fn match_and_phrase_equal_the_query_parser() {
    let f = Fixture::build(&[400, 300, 250], None).await;
    let reference = Reference::new(&f.all_docs(), &Default::default());
    let r = open(&f).await;
    let cases = [
        (
            json!({"match": {"body": "w3 w7"}}),
            "body:(w3 w7)".to_string(),
        ),
        (
            json!({"match": {"body": {"query": "w3 w7 w11", "operator": "or"}}}),
            "body:(w3 w7 w11)".to_string(),
        ),
        (
            json!({"match": {"body": {"query": "w3 w7", "operator": "and"}}}),
            "body:(+w3 +w7)".to_string(),
        ),
        (json!({"match": {"title": "w4"}}), "title:w4".to_string()),
        (
            json!({"match": {"title": "W2 w5"}}),
            "title:(w2 w5)".to_string(),
        ),
        (
            json!({"match": {"body": "w7 w7 w7"}}),
            "body:(w7 w7 w7)".to_string(),
        ),
        (
            json!({"match_phrase": {"body": "w1 w2"}}),
            "body:\"w1 w2\"".to_string(),
        ),
        (
            json!({"match_phrase": {"title": "w3 w4 w5"}}),
            "title:\"w3 w4 w5\"".to_string(),
        ),
        (
            json!({"match": {"body": "nothingmatchesthis"}}),
            "body:nothingmatchesthis".to_string(),
        ),
    ];
    for (dsl, q) in cases {
        let got = run(&r, json!({"query": dsl, "size": 10})).await;
        let (full, total) = reference.search(&q, 1000);
        assert_eq!(got.hits.total.value as usize, total, "{q}: total");
        assert_same_ranking(&scored(&got), &full, 10, &q);
    }
    // The parser's own corpus of queries over both fields, as a bool of two matches.
    assert!(QUERIES.len() > 5);
    let both = run(
        &r,
        json!({"query": {"bool": {"should": [
            {"match": {"title": "w4"}}, {"match": {"body": "w4"}}]}}}),
    )
    .await;
    let (full, total) = reference.search("w4", 1000);
    assert_eq!(both.hits.total.value as usize, total);
    assert_same_ranking(&scored(&both), &full, 10, "title or body");
}

// ---------------------------------------------------------------------------------------
// Clauses

#[tokio::test(flavor = "multi_thread")]
async fn match_all_term_and_id() {
    let f = Fixture::build(&[40, 30], None).await;
    let r = open(&f).await;

    let all = run(&r, json!({"query": {"match_all": {}}, "size": 5})).await;
    assert_eq!(all.hits.total.value, 70);
    assert_eq!(all.hits.total.relation, "eq");
    assert!(all.hits.hits.iter().all(|h| h.score == 1.0));
    // No query is match_all.
    assert_eq!(run(&r, json!({})).await.hits.total.value, 70);

    // group = g{i % 5}: 8 per five-way split of 40 and 6 of 30 -> 14.
    let group = all_ids(&r, json!({"term": {"attrs.group": "g1"}})).await;
    assert_eq!(group.len(), 14);
    let long = all_ids(&r, json!({"term": {"attrs.group": {"value": "g1"}}})).await;
    assert_eq!(sorted(long), sorted(group));
    // Numbers, floats and bools are matched as the attrs field stores them.
    assert_eq!(
        sorted(all_ids(&r, json!({"term": {"attrs.n": 5}})).await),
        ["s0-5", "s1-5"]
    );
    assert_eq!(
        sorted(all_ids(&r, json!({"term": {"attrs.price": 5.5}})).await),
        ["s0-5", "s1-5"]
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"attrs.flag": true}}))
            .await
            .len(),
        35
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"attrs.flag": false}}))
            .await
            .len(),
        35
    );
    assert_eq!(
        sorted(
            all_ids(
                &r,
                json!({"term": {"attrs.url": "https://example.org/s1/3"}})
            )
            .await
        ),
        ["s1-3"]
    );
    assert!(
        all_ids(&r, json!({"term": {"attrs.group": "nope"}}))
            .await
            .is_empty()
    );
    assert!(
        all_ids(&r, json!({"term": {"attrs.missing": 1}}))
            .await
            .is_empty()
    );
    // A string "5" is not the number 5.
    assert!(
        all_ids(&r, json!({"term": {"attrs.n": "5"}}))
            .await
            .is_empty()
    );

    assert_eq!(
        all_ids(&r, json!({"term": {"_id": "s1-7"}})).await,
        ["s1-7"]
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"_id": {"value": "s0-0"}}})).await,
        ["s0-0"]
    );
    assert!(
        all_ids(&r, json!({"term": {"_id": "s9-9"}}))
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bool_combinations() {
    let f = Fixture::build(&[200, 100], None).await;
    let r = open(&f).await;
    let w3 = sorted(all_ids(&r, json!({"match": {"body": "w3"}})).await);
    let w7 = sorted(all_ids(&r, json!({"match": {"body": "w7"}})).await);
    let g1 = sorted(all_ids(&r, json!({"term": {"attrs.group": "g1"}})).await);
    assert!(!w3.is_empty() && !w7.is_empty() && !g1.is_empty());
    let inter = |a: &[String], b: &[String]| -> Vec<String> {
        a.iter().filter(|x| b.contains(x)).cloned().collect()
    };
    let minus = |a: &[String], b: &[String]| -> Vec<String> {
        a.iter().filter(|x| !b.contains(x)).cloned().collect()
    };
    let union = |a: &[String], b: &[String]| -> Vec<String> {
        sorted(
            a.iter()
                .chain(b)
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
        )
    };
    let m3 = json!({"match": {"body": "w3"}});
    let m7 = json!({"match": {"body": "w7"}});
    let g = json!({"term": {"attrs.group": "g1"}});

    let must = all_ids(&r, json!({"bool": {"must": [m3, m7]}})).await;
    assert_eq!(sorted(must), inter(&w3, &w7));
    // A single object, not an array.
    let one = all_ids(&r, json!({"bool": {"must": m3}})).await;
    assert_eq!(sorted(one), w3);
    let should = all_ids(&r, json!({"bool": {"should": [m3, m7]}})).await;
    assert_eq!(sorted(should), union(&w3, &w7));
    let not = all_ids(&r, json!({"bool": {"must": m3, "must_not": m7}})).await;
    assert_eq!(sorted(not), minus(&w3, &w7));
    let filtered = all_ids(&r, json!({"bool": {"must": m3, "filter": g}})).await;
    assert_eq!(sorted(filtered), inter(&w3, &g1));
    // `should` is optional next to `must`: it only changes scores.
    let opt = all_ids(&r, json!({"bool": {"must": m3, "should": m7}})).await;
    assert_eq!(sorted(opt), w3);
    // Only `must_not` matches everything else; an empty bool matches all.
    let rest = all_ids(&r, json!({"bool": {"must_not": g}})).await;
    assert_eq!(rest.len(), 300 - g1.len());
    // ... with score 0, as OpenSearch scores it.
    let rest_resp = run(
        &r,
        json!({"query": {"bool": {"must_not": g}}, "size": 1000}),
    )
    .await;
    assert!(rest_resp.hits.hits.iter().all(|h| h.score == 0.0));
    assert_eq!(rest_resp.hits.max_score, Some(0.0));
    // size 0 gives a null max_score.
    let none = run(&r, json!({"query": {"match_all": {}}, "size": 0})).await;
    assert_eq!(none.hits.max_score, None);
    assert_eq!(none.hits.total.value, 300);
    assert_eq!(all_ids(&r, json!({"bool": {}})).await.len(), 300);
    // Nesting, and an _id term as a clause.
    let nested = all_ids(
        &r,
        json!({"bool": {
            "must": [{"bool": {"should": [m3, m7]}}],
            "filter": [g, {"bool": {"must_not": {"term": {"attrs.flag": true}}}}],
        }}),
    )
    .await;
    let flagged = sorted(all_ids(&r, json!({"term": {"attrs.flag": true}})).await);
    let want = minus(&inter(&union(&w3, &w7), &g1), &flagged);
    assert_eq!(sorted(nested), want);
    let by_id = all_ids(
        &r,
        json!({"bool": {"should": [{"term": {"_id": "s0-1"}}, {"term": {"_id": "s1-2"}}]}}),
    )
    .await;
    assert_eq!(sorted(by_id), ["s0-1", "s1-2"]);
    // A phrase inside a bool.
    let phrase = all_ids(
        &r,
        json!({"bool": {"must": {"match_phrase": {"body": "w1 w2"}}}}),
    )
    .await;
    assert_eq!(
        sorted(phrase),
        sorted(all_ids(&r, json!({"match_phrase": {"body": "w1 w2"}})).await)
    );
    // minimum_should_match at its default is accepted.
    let msm = all_ids(
        &r,
        json!({"bool": {"should": [m3, m7], "minimum_should_match": 1}}),
    )
    .await;
    assert_eq!(sorted(msm), union(&w3, &w7));
}

/// A `filter` clause narrows the matches and never changes a score.
#[tokio::test(flavor = "multi_thread")]
async fn filter_does_not_change_scores() {
    let f = Fixture::build(&[300, 200], None).await;
    let r = open(&f).await;
    let plain = run(
        &r,
        json!({"query": {"match": {"body": "w3 w7"}}, "size": 1000}),
    )
    .await;
    let filtered = run(
        &r,
        json!({"query": {"bool": {
            "must": {"match": {"body": "w3 w7"}},
            "filter": [{"term": {"attrs.group": "g2"}}, {"term": {"attrs.flag": true}}],
        }}, "size": 1000}),
    )
    .await;
    let base = score_map(&plain);
    assert!(!filtered.hits.hits.is_empty());
    assert!(filtered.hits.total.value < plain.hits.total.value);
    for (id, score) in scored(&filtered) {
        let want = base[&id];
        assert!(
            (score - want).abs() <= 1e-5 * want.max(1.0),
            "{id}: {score} vs {want}"
        );
    }
    // Filters alone score 0.
    let only = run(
        &r,
        json!({"query": {"bool": {"filter": {"term": {"attrs.group": "g2"}}}}, "size": 3}),
    )
    .await;
    assert_eq!(only.hits.total.value, 100);
    assert!(only.hits.hits.iter().all(|h| h.score == 0.0));
    assert_eq!(only.hits.max_score, Some(0.0));
    // A filter that matches nothing leaves nothing.
    let none = run(
        &r,
        json!({"query": {"bool": {"must": {"match_all": {}},
            "filter": {"term": {"attrs.group": "none"}}}}}),
    )
    .await;
    assert_eq!(none.hits.total.value, 0);
    assert_eq!(none.hits.max_score, None);
    assert!(none.hits.hits.is_empty());
}

// ---------------------------------------------------------------------------------------
// Paging and totals

#[tokio::test(flavor = "multi_thread")]
async fn from_and_size_page_through_the_ranking() {
    let f = Fixture::build(&[300, 200], None).await;
    let r = open(&f).await;
    let q = json!({"match": {"body": "w3 w7 w11"}});
    let full = run(&r, json!({"query": q, "size": 1000})).await;
    let total = full.hits.total.value as usize;
    assert!(total > 60, "{total}");
    assert_eq!(full.hits.hits.len(), total);
    assert_eq!(full.hits.max_score, Some(full.hits.hits[0].score));

    // Default size 10; pages are windows of the full ranking, and the total never changes.
    let first = run(&r, json!({"query": q})).await;
    assert_eq!(first.hits.hits.len(), 10);
    for (from, size) in [(0, 10), (10, 10), (20, 7), (55, 20), (total - 3, 10)] {
        let page = run(&r, json!({"query": q, "from": from, "size": size})).await;
        assert_eq!(page.hits.total.value as usize, total, "from {from}");
        // max_score is the best score of the whole ranking, not of the page.
        assert_eq!(page.hits.max_score, full.hits.max_score);
        let want = &full.hits.hits[from..(from + size).min(total)];
        assert_eq!(page.hits.hits.len(), want.len(), "from {from} size {size}");
        for (got, want) in page.hits.hits.iter().zip(want) {
            assert_eq!(got.score, want.score);
        }
    }
    // Past the end: no hits, same total.
    let past = run(&r, json!({"query": q, "from": 900, "size": 10})).await;
    assert!(past.hits.hits.is_empty());
    assert_eq!(past.hits.total.value as usize, total);
    // size 0 only counts; the total is exact whatever the page.
    let count = run(&r, json!({"query": q, "size": 0})).await;
    assert!(count.hits.hits.is_empty());
    assert_eq!(count.hits.total.value as usize, total);
    assert_eq!(count.hits.total.relation, "eq");
    let c: CountResponse = count.to_count();
    assert_eq!(c.count as usize, total);
    assert_eq!(
        serde_json::to_value(&c).unwrap(),
        json!({"count": total, "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0}})
    );
}

/// The count is exact when the top `from + size` is full and when it is not, and with deletes.
#[tokio::test(flavor = "multi_thread")]
async fn totals_are_exact_with_deletes() {
    let f = Fixture::build(&[300, 200], Some(3)).await;
    let r = open(&f).await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    for (word, size) in [("w3", 5), ("w3", 1000), ("w19", 1), ("w250", 10)] {
        let got = run(
            &r,
            json!({"query": {"match": {"body": word}}, "size": size}),
        )
        .await;
        let (_, total) = reference.search(&format!("body:{word}"), 1);
        assert_eq!(got.hits.total.value as usize, total, "{word} size {size}");
    }
    let live = run(&r, json!({"size": 0})).await;
    assert_eq!(live.hits.total.value as usize, f.live_docs().len());
}

// ---------------------------------------------------------------------------------------
// Response shape and `_source`

#[tokio::test(flavor = "multi_thread")]
async fn response_has_the_opensearch_shape() {
    let f = Fixture::build(&[20], None).await;
    let r = open(&f).await;
    let resp = run(
        &r,
        json!({"query": {"term": {"_id": "s0-3"}}, "_source": true}),
    )
    .await;
    let v = serde_json::to_value(&resp).unwrap();
    assert!(v["took"].is_u64());
    assert_eq!(v["timed_out"], false);
    assert_eq!(
        v["_shards"],
        json!({"total": 1, "successful": 1, "skipped": 0, "failed": 0})
    );
    assert_eq!(v["hits"]["total"], json!({"value": 1, "relation": "eq"}));
    let hit = &v["hits"]["hits"][0];
    assert_eq!(hit["_index"], "idx");
    assert_eq!(hit["_id"], "s0-3");
    assert!(hit["_score"].is_number());
    assert_eq!(hit["_source"]["url"], "https://example.org/s0/3");
    assert_eq!(hit["_source"]["group"], "g3");
    assert_eq!(hit["_source"]["n"], 3);
    assert_eq!(hit["_source"]["flag"], false);
    assert!(hit["_source"].get("id").is_none() && hit["_source"].get("fields").is_none());
    assert_eq!(v["hits"]["max_score"], hit["_score"]);
    // It reads back.
    assert_eq!(serde_json::from_value::<Response>(v).unwrap(), resp);

    // `_source: false` leaves it out; an empty result has a null max_score.
    let lean = run(
        &r,
        json!({"query": {"term": {"_id": "s0-3"}}, "_source": false}),
    )
    .await;
    assert!(
        serde_json::to_value(&lean).unwrap()["hits"]["hits"][0]
            .get("_source")
            .is_none()
    );
    let empty =
        serde_json::to_value(run(&r, json!({"query": {"term": {"_id": "x"}}})).await).unwrap();
    assert_eq!(empty["hits"]["max_score"], Value::Null);
    assert_eq!(empty["hits"]["hits"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_index_answers_with_no_hits() {
    let f = Fixture::build(&[], None).await;
    let r = open(&f).await;
    let resp = run(&r, json!({"query": {"match": {"body": "x"}}})).await;
    assert_eq!(resp.hits.total.value, 0);
    assert!(resp.hits.hits.is_empty());
}

/// A search's `_source` is `_bulk` input: loading the hits into another index gives the same
/// documents.
#[tokio::test(flavor = "multi_thread")]
async fn source_round_trips_through_bulk() {
    use spock::catalog::Root;
    use spock::writer::{Writer, WriterConfig};
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let ns = root.namespace("ns").unwrap();
    let config = || WriterConfig {
        heap_mib: 46,
        ..WriterConfig::default()
    };
    let docs = ns.index("docs").unwrap();
    Writer::create_index(&docs).await.unwrap();
    Writer::new(&docs, config())
        .load(&fixture("load.bulk.ndjson"), 1)
        .await
        .unwrap();
    let a = Reader::open(&docs, ReaderConfig::default()).await.unwrap();
    let resp = a
        .search_dsl(&req(json!({"query": {"match_all": {}}, "size": 100})))
        .await
        .unwrap();
    assert_eq!(resp.hits.total.value, 5);
    let d1 = resp.hits.hits.iter().find(|h| h.id == "d1").unwrap();
    assert_eq!(d1.index, "docs");
    assert_eq!(
        d1.source.as_ref().unwrap(),
        &json!({"title": "Apache Iceberg",
            "body": "Iceberg is a table format for large analytic datasets.",
            "url": "https://example.org/iceberg", "lang": "en", "year": 2017, "stub": false})
    );

    let mut bulk = String::new();
    for h in &resp.hits.hits {
        bulk += &json!({"index": {"_id": h.id}}).to_string();
        bulk += "\n";
        bulk += &h.source.as_ref().unwrap().to_string();
        bulk += "\n";
    }
    let copy = ns.index("copy").unwrap();
    Writer::create_index(&copy).await.unwrap();
    Writer::new(&copy, config())
        .load_reader(std::io::Cursor::new(bulk.into_bytes()), 1)
        .await
        .unwrap();
    let b = Reader::open(&copy, ReaderConfig::default()).await.unwrap();
    let again = b
        .search_dsl(&req(json!({"query": {"match_all": {}}, "size": 100})))
        .await
        .unwrap();
    let sources = |r: &Response| -> BTreeMap<String, Value> {
        r.hits
            .hits
            .iter()
            .map(|h| (h.id.clone(), h.source.clone().unwrap()))
            .collect()
    };
    assert_eq!(sources(&again), sources(&resp));
    assert_eq!(again.hits.hits[0].index, "copy");
}

// ---------------------------------------------------------------------------------------
// Errors

#[test]
fn every_parsing_exception_path() {
    let bad: Vec<(&str, Value)> = vec![
        (
            "unknown clause",
            json!({"query": {"range": {"n": {"gt": 1}}}}),
        ),
        (
            "unknown clause 2",
            json!({"query": {"fuzzy": {"title": "x"}}}),
        ),
        (
            "unknown top-level key",
            json!({"query": {"match_all": {}}, "sort": []}),
        ),
        ("aggs", json!({"aggs": {}})),
        ("track_total_hits", json!({"track_total_hits": true})),
        ("body not an object", json!([1])),
        ("query not an object", json!({"query": "title:x"})),
        ("empty clause", json!({"query": {}})),
        (
            "two clauses",
            json!({"query": {"match_all": {}, "term": {"_id": "a"}}}),
        ),
        (
            "match_all with args",
            json!({"query": {"match_all": {"boost": 2}}}),
        ),
        (
            "match unsupported field",
            json!({"query": {"match": {"url": "x"}}}),
        ),
        (
            "match attrs field",
            json!({"query": {"match": {"attrs.group": "x"}}}),
        ),
        (
            "match_phrase unsupported field",
            json!({"query": {"match_phrase": {"_id": "x"}}}),
        ),
        (
            "match two fields",
            json!({"query": {"match": {"title": "a", "body": "b"}}}),
        ),
        ("match number", json!({"query": {"match": {"title": 5}}})),
        (
            "match no query",
            json!({"query": {"match": {"title": {"operator": "or"}}}}),
        ),
        (
            "match query not string",
            json!({"query": {"match": {"title": {"query": 5}}}}),
        ),
        (
            "match bad operator",
            json!({"query": {"match": {"title": {"query": "a", "operator": "xor"}}}}),
        ),
        (
            "match boost",
            json!({"query": {"match": {"title": {"query": "a", "boost": 2}}}}),
        ),
        (
            "match fuzziness",
            json!({"query": {"match": {"title": {"query": "a", "fuzziness": "AUTO"}}}}),
        ),
        (
            "match_phrase operator",
            json!({"query": {"match_phrase": {"title": {"query": "a b", "operator": "and"}}}}),
        ),
        (
            "match_phrase slop",
            json!({"query": {"match_phrase": {"title": {"query": "a b", "slop": 1}}}}),
        ),
        ("term on title", json!({"query": {"term": {"title": "x"}}})),
        (
            "term without attrs prefix",
            json!({"query": {"term": {"group": "g1"}}}),
        ),
        (
            "term empty attr",
            json!({"query": {"term": {"attrs.": "x"}}}),
        ),
        (
            "term dotted attr",
            json!({"query": {"term": {"attrs.a.b": "x"}}}),
        ),
        ("term null", json!({"query": {"term": {"attrs.a": null}}})),
        ("term array", json!({"query": {"term": {"attrs.a": [1]}}})),
        (
            "term object value",
            json!({"query": {"term": {"attrs.a": {"value": {"x": 1}}}}}),
        ),
        (
            "term extra key",
            json!({"query": {"term": {"attrs.a": {"value": 1, "boost": 2}}}}),
        ),
        ("term _id number", json!({"query": {"term": {"_id": 5}}})),
        (
            "term two fields",
            json!({"query": {"term": {"attrs.a": 1, "attrs.b": 2}}}),
        ),
        (
            "bool unknown key",
            json!({"query": {"bool": {"must": [], "boost": 1}}}),
        ),
        ("bool not an object", json!({"query": {"bool": []}})),
        ("bool must scalar", json!({"query": {"bool": {"must": 5}}})),
        (
            "bool inner unknown",
            json!({"query": {"bool": {"filter": [{"exists": {"field": "a"}}]}}}),
        ),
        (
            "msm 2",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": 2}}}),
        ),
        (
            "msm percent",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": "50%"}}}),
        ),
        (
            "msm 0 with only should",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": 0}}}),
        ),
        (
            "msm 1 next to must",
            json!({"query": {"bool": {"must": {"match_all": {}}, "should": [{"match_all": {}}], "minimum_should_match": 1}}}),
        ),
        ("from string", json!({"from": "1"})),
        ("size float", json!({"size": 1.5})),
        ("size null", json!({"size": null})),
        ("_source list", json!({"_source": ["title"]})),
        ("_source string", json!({"_source": "title"})),
    ];
    for (what, body) in bad {
        let e = parse_err(body);
        assert_eq!(e.kind, "parsing_exception", "{what}: {e}");
        assert_eq!(e.status, 400, "{what}");
        assert!(!e.reason.is_empty(), "{what}");
    }
    // Not JSON.
    let e = Request::from_slice(b"{\"query\": ").unwrap_err();
    assert_eq!(e.kind, "parsing_exception");
}

#[test]
fn bad_values_are_illegal_arguments() {
    for body in [
        json!({"size": -1}),
        json!({"from": -5}),
        json!({"from": 995, "size": 10}),
        json!({"size": 1001}),
        json!({"from": u64::MAX, "size": 10}),
    ] {
        let e = parse_err(body.clone());
        assert_eq!(e.kind, "illegal_argument_exception", "{body}");
        assert_eq!(e.status, 400);
    }
    // The limit itself is fine.
    Request::parse(&json!({"from": 990, "size": 10})).unwrap();
}

#[test]
fn errors_have_the_opensearch_shape() {
    let e = parse_err(json!({"query": {"range": {}}}));
    let v = serde_json::to_value(&e).unwrap();
    assert_eq!(v["status"], 400);
    assert_eq!(v["error"]["type"], "parsing_exception");
    assert_eq!(v["error"]["reason"], e.reason);
    assert_eq!(
        v["error"]["root_cause"],
        json!([{"type": "parsing_exception", "reason": e.reason}])
    );
    assert_eq!(v, e.to_json());
    assert!(e.to_string().starts_with("parsing_exception: "));

    use spock::Error;
    let mapped = |e: Error| OsError::from(e);
    assert_eq!(mapped(Error::Invalid("x".into())).status, 400);
    assert_eq!(mapped(Error::NotFound("x".into())).status, 404);
    assert_eq!(mapped(Error::Conflict).status, 409);
    assert_eq!(mapped(Error::Unsupported("x".into())).status, 501);
    let io = mapped(Error::Io(std::io::Error::other("x")));
    assert_eq!((io.status, io.kind.as_str()), (500, "exception"));
}

#[test]
fn count_bodies() {
    use spock::query::opensearch::Clause;
    assert_eq!(Request::parse_count(&json!({})).unwrap(), Clause::MatchAll);
    assert!(matches!(
        Request::parse_count(&json!({"query": {"term": {"_id": "a"}}})).unwrap(),
        Clause::TermId(_)
    ));
    assert_eq!(
        Request::parse_count(&json!({"query": {"match_all": {}}, "size": 1}))
            .unwrap_err()
            .kind,
        "parsing_exception"
    );
}

// ---------------------------------------------------------------------------------------
// Rounds

/// Docs with all different words, so term lookups read blocks the hotcache does not cover.
fn wide_docs(n: usize) -> Vec<Doc> {
    (0..n)
        .map(|i| {
            let words: Vec<_> = (0..20).map(|j| format!("u{}", 20 * i + j)).collect();
            Doc {
                id: format!("x-{i}"),
                title: words[..3].join(" "),
                body: words.join(" "),
                url: None,
                fields: [(
                    "g".to_string(),
                    spock::format::schema::Attr::Str(format!("g{}", i % 3)),
                )]
                .into(),
            }
        })
        .collect()
}

fn counts(f: &Fixture) -> Counts {
    f.index.store().counters().snapshot()
}

/// A DSL query, phrase included, warms every term and position in two rounds, so the sync step
/// makes no request, and the page's docs take one more round.
#[tokio::test(flavor = "multi_thread")]
async fn a_dsl_query_reads_nothing_in_the_sync_step() {
    let mut f = Fixture::build(&[], None).await;
    for n in 0..2 {
        let seg = write_segment(&f.index, wide_docs(4_000)).await;
        SnapshotBuilder::new(&f.catalog, &f.index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n + 1))
            .await
            .unwrap();
        f.segs.push(seg);
    }
    let r = open(&f).await;
    let view = r.view();
    let s = view.searcher().unwrap();
    let request = req(json!({"query": {"bool": {
        "must": [
            {"match_phrase": {"body": "u79980 u79981 u79982"}},
            {"match": {"title": {"query": "u79980 u100", "operator": "or"}}},
        ],
        "should": {"match": {"body": "u50000"}},
        "must_not": {"term": {"_id": "nope"}},
        "filter": {"term": {"attrs.g": "g0"}},
    }}, "size": 5}));

    let before = counts(&f);
    let warmed = s
        .warm(request.query.translate(s).unwrap(), 5)
        .await
        .unwrap();
    let warm = counts(&f).since(&before);
    assert_eq!(warm.rounds(), 2, "{warm:?}");
    assert!(warm.requests(Kind::RangeGet) > 0);

    let before_sync = counts(&f);
    let collected = warmed.collect().await.unwrap();
    let sync = counts(&f).since(&before_sync);
    assert_eq!(sync.total_requests(), 0, "the sync step read: {sync:?}");
    assert_eq!(sync.rounds(), 0);
    let result = warmed.hits_page(collected, 0, 5).await.unwrap();
    assert!(result.total >= 1, "{result:?}");

    // End to end on a cold reader: at most three rounds, and a repeat reads nothing.
    let cold = open(&f).await;
    let (resp, c) = cold.search_dsl_with_counts(&request).await.unwrap();
    assert!(!resp.hits.hits.is_empty());
    assert!((2..=3).contains(&c.rounds()), "{c:?}");
    let (again, c) = cold.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(c.total_requests(), 0, "{c:?}");
}

// ---------------------------------------------------------------------------------------
// CLI

fn dsl_file(dir: &TempDir, name: &str, body: &str) -> String {
    let path = dir.path().join(name);
    std::fs::File::create(&path)
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    path.to_str().unwrap().to_string()
}

#[test]
fn query_dsl_on_the_cli() {
    let cli = Cli::new();
    cli.ok("docs", &["create"]);
    cli.load("docs", &fixture("load.bulk.ndjson"), 1);
    let tmp = TempDir::new().unwrap();

    let file = dsl_file(
        &tmp,
        "q.json",
        r#"{"query": {"bool": {"must": {"match": {"body": "search"}},
            "filter": {"term": {"attrs.lang": "en"}}}}, "size": 5}"#,
    );
    let out = cli.ok("docs", &["query", "--dsl", &file]);
    let resp: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(resp["hits"]["total"], json!({"value": 1, "relation": "eq"}));
    assert_eq!(resp["hits"]["hits"][0]["_id"], "d2");
    assert_eq!(resp["hits"]["hits"][0]["_index"], "docs");
    assert_eq!(resp["hits"]["hits"][0]["_source"]["title"], "Tantivy");
    assert_eq!(resp["hits"]["hits"][0]["_source"]["year"], 2016);
    assert_eq!(resp["_shards"]["total"], 1);
    // The same with --json, and on a snapshot.
    let json_out = cli.json("docs", &["query", "--dsl", &file]);
    assert_eq!(json_out["hits"]["hits"][0]["_id"], "d2");
    let snap = cli.json("docs", &["info"])["current_snapshot"].to_string();
    let at = cli.ok("docs", &["query", "--dsl", &file, "--snapshot", &snap]);
    assert_eq!(
        serde_json::from_str::<Value>(&at).unwrap()["hits"]["total"]["value"],
        1
    );

    // Same documents as the query syntax finds.
    let all = dsl_file(
        &tmp,
        "all.json",
        r#"{"query": {"match": {"body": "iceberg"}}}"#,
    );
    let resp: Value = serde_json::from_str(&cli.ok("docs", &["query", "--dsl", &all])).unwrap();
    assert_eq!(
        resp["hits"]["hits"][0]["_id"],
        cli.hits("docs", &["iceberg"])[0]
    );

    // Stdin.
    let mut child = std::process::Command::new(common::cli::BIN)
        .args([
            "--root",
            &cli.root_url(),
            "--namespace",
            "ns",
            "--index",
            "docs",
        ])
        .args(["query", "--dsl", "-"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"query": {"term": {"_id": "d5"}}, "_source": false}"#)
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let resp: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(resp["hits"]["hits"][0]["_id"], "d5");
    assert!(resp["hits"]["hits"][0].get("_source").is_none());
}

#[test]
fn query_dsl_exit_codes() {
    let cli = Cli::new();
    cli.ok("docs", &["create"]);
    let tmp = TempDir::new().unwrap();
    let unknown = dsl_file(&tmp, "u.json", r#"{"query": {"range": {"n": {"gt": 1}}}}"#);
    let out = cli.output("docs", &["query", "--dsl", &unknown]);
    assert_eq!(exit_code(&out), 2);
    assert!(
        stderr(&out).contains("parsing_exception"),
        "{}",
        stderr(&out)
    );
    let not_json = dsl_file(&tmp, "n.json", "{");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &not_json])),
        2
    );
    let big = dsl_file(&tmp, "b.json", r#"{"size": 5000}"#);
    assert_eq!(exit_code(&cli.output("docs", &["query", "--dsl", &big])), 2);

    // Exclusive with the positional query, --filter and --k; one of them is required.
    let ok = dsl_file(&tmp, "ok.json", "{}");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "x", "--dsl", &ok])),
        2
    );
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &ok, "--filter", "a=1"])),
        2
    );
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &ok, "--k", "3"])),
        2
    );
    assert_eq!(exit_code(&cli.output("docs", &["query"])), 2);
    // A missing file is an ordinary error.
    let missing = tmp.path().join("missing.json");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", missing.to_str().unwrap()])),
        1
    );
    // An empty index answers.
    let resp: Value = serde_json::from_str(&cli.ok("docs", &["query", "--dsl", &ok])).unwrap();
    assert_eq!(resp["hits"]["total"]["value"], 0);
}
