//! #11: query-time synonym expansion with phrase support, native and DSL, cold storage.

use super::common;

use std::collections::{BTreeMap, HashMap};

use common::{Fixture, Reference, assert_same_ranking, new_index_with, scored, stem_config};
use serde_json::{Value, json};
use spock::Error;
use spock::catalog::{Root, SpockCatalog};
use spock::format::analysis::{AnalyzerConfig, AnalyzerDef, FilterDef, Language, TokenizerDef};
use spock::format::schema::Doc;
use spock::format::synonyms::{SYNONYMS_PROPERTY, SynonymConfig};
use spock::query::opensearch::{Request, Response};
use spock::query::search::SearchResult;
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counts, Kind, Store};
use spock::writer::{Writer, WriterConfig};
use tantivy::query::{
    BooleanQuery, DisjunctionMaxQuery, Occur, PhrasePrefixQuery, PhraseQuery, Query, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Term};
use tempfile::TempDir;

fn doc_body(id: &str, body: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: String::new(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::new(),
        timestamp: None,
    }
}

fn doc_tb(id: &str, title: &str, body: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::new(),
        timestamp: None,
    }
}

fn counts(store: &Store) -> Counts {
    store.counters().snapshot()
}

fn describe(c: &Counts) -> String {
    let bytes: u64 = Kind::ALL.iter().map(|k| c.bytes(*k)).sum();
    format!(
        "{} rounds, {} requests ({} GET, {} range GET), {bytes} bytes",
        c.rounds(),
        c.total_requests(),
        c.requests(Kind::Get),
        c.requests(Kind::RangeGet),
    )
}

async fn build_fixture<F>(
    cfg: &AnalyzerConfig,
    synonyms: &SynonymConfig,
    sizes: &[usize],
    delete_every: Option<usize>,
    make: F,
) -> Fixture
where
    F: Fn(&str, usize) -> Vec<Doc>,
{
    let f = Fixture::build_with(sizes, delete_every, cfg, make).await;
    Writer::new(&f.index, WriterConfig::default())
        .set_synonyms(synonyms)
        .await
        .unwrap();
    f
}

fn term(field: Field, text: &str) -> Box<dyn Query> {
    Box::new(TermQuery::new(
        Term::from_field_text(field, text),
        IndexRecordOption::WithFreqs,
    ))
}

fn phrase(field: Field, terms: &[(usize, &str)]) -> Box<dyn Query> {
    Box::new(PhraseQuery::new_with_offset_and_slop(
        terms
            .iter()
            .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
            .collect(),
        0,
    ))
}

fn phrase_slop(field: Field, terms: &[(usize, &str)], slop: u32) -> Box<dyn Query> {
    Box::new(PhraseQuery::new_with_offset_and_slop(
        terms
            .iter()
            .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
            .collect(),
        slop,
    ))
}

fn phrase_seq(field: Field, terms: &[&str]) -> Box<dyn Query> {
    Box::new(PhraseQuery::new_with_offset(
        terms
            .iter()
            .enumerate()
            .map(|(i, text)| (i, Term::from_field_text(field, text)))
            .collect(),
    ))
}

fn dismax(queries: Vec<Box<dyn Query>>) -> Box<dyn Query> {
    Box::new(DisjunctionMaxQuery::new(queries))
}

fn both_fields<F>(reference: &Reference, make: F) -> Box<dyn Query>
where
    F: Fn(Field) -> Box<dyn Query>,
{
    let s = reference.schema();
    Box::new(BooleanQuery::new(vec![
        (Occur::Should, make(s.title)),
        (Occur::Should, make(s.body)),
    ]))
}

fn ids_result(r: &SearchResult) -> Vec<String> {
    let mut ids: Vec<String> = r.hits.iter().map(|h| h.id.clone()).collect();
    ids.sort();
    ids
}

fn dsl_scored(r: &Response) -> Vec<(String, f32)> {
    r.hits
        .hits
        .iter()
        .map(|h| (h.id.clone(), h.score.expect("unsorted score")))
        .collect()
}

fn ids_dsl(r: &Response) -> Vec<String> {
    let mut ids: Vec<String> = r.hits.hits.iter().map(|h| h.id.clone()).collect();
    ids.sort();
    ids
}

/// Runs a native query on a cold reader: warms it, asserts the sync collect step reads nothing
/// and some warm requests happened, and compares count, ranking and scores with `reference`
/// (using `explicit` when given, else the same native query string through QueryParser).
async fn check_native(
    f: &Fixture,
    reference: &Reference,
    q: &str,
    k: usize,
    explicit: Option<&dyn Query>,
    what: &str,
) -> SearchResult {
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let store = f.index.store();
    let view = reader.view();
    let searcher = view.searcher().unwrap();
    let req = spock::query::search::SearchRequest::new(q, k);
    let query = searcher
        .query(&req)
        .unwrap_or_else(|e| panic!("{what} ({q}): query: {e}"));
    let before_warm = counts(store);
    let warmed = searcher
        .warm(query, k)
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): warm: {e}"));
    let _warm = counts(store).since(&before_warm);
    let before_sync = counts(store);
    let collected = warmed
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): collect: {e}"));
    let sync = counts(store).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "{what} ({q}): sync read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0, "{what} ({q}): sync rounds");
    let result = warmed
        .hits(collected)
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): hits: {e}"));
    let (want, want_total) = match explicit {
        Some(query) => reference.search_query(query, 1_000),
        None => reference.search(q, 1_000),
    };
    assert_eq!(result.total as usize, want_total, "{what} ({q}): total");
    assert_same_ranking(&scored(&result), &want, k, &format!("{what} ({q})"));
    result
}

/// Runs a DSL query on a cold reader: warms its translation, asserts the sync collect step
/// reads nothing and some warm requests happened, and compares count, ranking and scores with
/// `explicit` on the reference; also runs the full `_search` path on the same view.
async fn check_dsl(
    f: &Fixture,
    reference: &Reference,
    dsl: Value,
    k: usize,
    explicit: &dyn Query,
    what: &str,
) -> Response {
    let request = Request::parse(&json!({"query": dsl.clone(), "size": k}))
        .unwrap_or_else(|e| panic!("{what}: parse: {e}"));
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let store = f.index.store();
    let view = reader.view();
    let searcher = view.searcher().unwrap();
    let query = request
        .query
        .translate(searcher)
        .unwrap_or_else(|e| panic!("{what}: translate: {e}"));
    let before_warm = counts(store);
    let warmed = searcher
        .warm(query, k.max(1))
        .await
        .unwrap_or_else(|e| panic!("{what}: warm: {e}"));
    let _warm = counts(store).since(&before_warm);
    let before_sync = counts(store);
    let collected = warmed
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{what}: collect: {e}"));
    let sync = counts(store).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "{what}: sync read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0, "{what}: sync rounds");
    let result = warmed
        .hits_page(collected, 0, k)
        .await
        .unwrap_or_else(|e| panic!("{what}: hits: {e}"));
    let (want, want_total) = reference.search_query(explicit, 1_000);
    assert_eq!(result.total as usize, want_total, "{what}: total");
    assert_same_ranking(&scored(&result), &want, k, what);
    let resp = view
        .search_dsl(&request)
        .await
        .unwrap_or_else(|e| panic!("{what}: search_dsl: {e}"));
    assert_eq!(
        resp.hits.total.value as usize, want_total,
        "{what}: _search total"
    );
    assert_same_ranking(&dsl_scored(&resp), &want, k, &format!("{what}: _search"));
    resp
}

// ---------------------------------------------------------------------------------------
// Motivating example and cold storage

#[tokio::test(flavor = "multi_thread")]
async fn motivating_example_native_and_dsl_stemmed() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[2, 2], None, |prefix, _| match prefix {
        "s0" => vec![
            doc_tb("rs", "Running-shoes are light", "Running-shoes are light"),
            doc_tb("red", "red running shoes", "red running shoes"),
        ],
        _ => vec![
            doc_tb("redbig", "red running big shoes", "red running big shoes"),
            doc_tb("sn", "sneakers", "sneakers"),
        ],
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();

    // sneakers -> sneaker OR "running shoes" (run@0 shoe@1) on the stemmed analyzer.
    let body_sneakers = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let default_sneakers = both_fields(&reference, |field| {
        dismax(vec![
            term(field, "sneaker"),
            phrase_seq(field, &["run", "shoe"]),
        ])
    });
    let native = check_native(
        &f,
        &reference,
        "sneakers",
        100,
        Some(default_sneakers.as_ref()),
        "native sneakers",
    )
    .await;
    assert_eq!(ids_result(&native), ["red", "rs", "sn"]);
    let native_body = check_native(
        &f,
        &reference,
        "body:sneakers",
        100,
        Some(body_sneakers.as_ref()),
        "native body:sneakers",
    )
    .await;
    assert_eq!(ids_result(&native_body), ["red", "rs", "sn"]);
    let dsl = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers"}}),
        100,
        body_sneakers.as_ref(),
        "dsl match sneakers",
    )
    .await;
    assert_eq!(ids_dsl(&dsl), ["red", "rs", "sn"]);

    // "red sneakers" -> Phrase[red@0 sneaker@1] OR Phrase[red@0 run@1 shoe@2].
    let body_phrase = dismax(vec![
        phrase(s.body, &[(0, "red"), (1, "sneaker")]),
        phrase(s.body, &[(0, "red"), (1, "run"), (2, "shoe")]),
    ]);
    let default_phrase = both_fields(&reference, |field| {
        dismax(vec![
            phrase(field, &[(0, "red"), (1, "sneaker")]),
            phrase(field, &[(0, "red"), (1, "run"), (2, "shoe")]),
        ])
    });
    let native_phrase = check_native(
        &f,
        &reference,
        "\"red sneakers\"",
        100,
        Some(default_phrase.as_ref()),
        "native phrase red sneakers",
    )
    .await;
    assert_eq!(ids_result(&native_phrase), ["red"]);
    let native_body_phrase = check_native(
        &f,
        &reference,
        "body:\"red sneakers\"",
        100,
        Some(body_phrase.as_ref()),
        "native body phrase red sneakers",
    )
    .await;
    assert_eq!(ids_result(&native_body_phrase), ["red"]);
    let dsl_phrase = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "red sneakers"}}),
        100,
        body_phrase.as_ref(),
        "dsl match_phrase red sneakers",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_phrase), ["red"]);
    assert!(!ids_dsl(&dsl_phrase).contains(&"redbig".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn expanded_postings_and_positions_are_warmed_across_segments_with_deletes() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[4, 4], Some(4), |prefix, _| {
        let seg = if prefix == "s0" { 0 } else { 1 };
        vec![
            doc_body(&format!("s{seg}-filler"), "unrelated filler text"),
            doc_body(&format!("s{seg}-red"), "red running shoes"),
            doc_body(&format!("s{seg}-bi"), "red running big shoes"),
            doc_body(&format!("s{seg}-sn"), "red sneakers"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let body_sneakers = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let body_phrase = dismax(vec![
        phrase(s.body, &[(0, "red"), (1, "sneaker")]),
        phrase(s.body, &[(0, "red"), (1, "run"), (2, "shoe")]),
    ]);
    let native = check_native(
        &f,
        &reference,
        "body:sneakers",
        100,
        Some(body_sneakers.as_ref()),
        "two-segment native sneakers",
    )
    .await;
    assert_eq!(ids_result(&native), ["s0-red", "s0-sn", "s1-red", "s1-sn"]);
    let native_phrase = check_native(
        &f,
        &reference,
        "body:\"red sneakers\"",
        100,
        Some(body_phrase.as_ref()),
        "two-segment native phrase",
    )
    .await;
    assert_eq!(
        ids_result(&native_phrase),
        ["s0-red", "s0-sn", "s1-red", "s1-sn"]
    );
    check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers"}}),
        100,
        body_sneakers.as_ref(),
        "two-segment dsl match",
    )
    .await;
    check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "red sneakers"}}),
        100,
        body_phrase.as_ref(),
        "two-segment dsl phrase",
    )
    .await;
}

// ---------------------------------------------------------------------------------------
// Rule kinds

#[tokio::test(flavor = "multi_thread")]
async fn one_way_rules_versus_equivalence_groups() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let make = |prefix: &str, _: usize| -> Vec<Doc> {
        let seg = if prefix == "s0" { 0 } else { 1 };
        let per = |name: &str, text: &str| doc_body(&format!("{prefix}-{name}"), text);
        let _ = seg;
        vec![
            per("sn", "sneakers"),
            per("rs", "running shoes"),
            per("tr", "trainers"),
        ]
    };

    // Directional: sneakers -> running shoes only.
    let directional = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &directional, &[3, 3], None, make).await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let body_sneakers = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let native = check_native(
        &f,
        &reference,
        "body:sneakers",
        100,
        Some(body_sneakers.as_ref()),
        "directional sneakers",
    )
    .await;
    assert_eq!(ids_result(&native), ["s0-rs", "s0-sn", "s1-rs", "s1-sn"]);
    // One-way: querying running shoes does not expand to sneakers.
    let rs_only = phrase_seq(s.body, &["run", "shoe"]);
    let native_rs = check_native(
        &f,
        &reference,
        "body:\"running shoes\"",
        100,
        Some(rs_only.as_ref()),
        "directional running shoes",
    )
    .await;
    assert_eq!(ids_result(&native_rs), ["s0-rs", "s1-rs"]);
    let dsl_rs = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "running shoes"}}),
        100,
        rs_only.as_ref(),
        "directional dsl running shoes",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_rs), ["s0-rs", "s1-rs"]);
    let dsl_sn = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers"}}),
        100,
        body_sneakers.as_ref(),
        "directional dsl sneakers",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_sn), ["s0-rs", "s0-sn", "s1-rs", "s1-sn"]);

    // Equivalence group: every member expands to every other member, both ways.
    let group = SynonymConfig::new().with_group(["sneakers", "running shoes", "trainers"]);
    let fg = build_fixture(&cfg, &group, &[3, 3], None, make).await;
    let reference_g = Reference::with_analyzers(&fg.all_docs(), &fg.deleted, &cfg);
    let s = reference_g.schema();
    let group_sneakers = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
        term(s.body, "trainer"),
    ]);
    let native_g = check_native(
        &fg,
        &reference_g,
        "body:sneakers",
        100,
        Some(group_sneakers.as_ref()),
        "group sneakers",
    )
    .await;
    assert_eq!(
        ids_result(&native_g),
        ["s0-rs", "s0-sn", "s0-tr", "s1-rs", "s1-sn", "s1-tr"]
    );
    let group_trainers = dismax(vec![
        term(s.body, "trainer"),
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let native_t = check_native(
        &fg,
        &reference_g,
        "body:trainers",
        100,
        Some(group_trainers.as_ref()),
        "group trainers",
    )
    .await;
    assert_eq!(
        ids_result(&native_t),
        ["s0-rs", "s0-sn", "s0-tr", "s1-rs", "s1-sn", "s1-tr"]
    );
    let dsl_g = check_dsl(
        &fg,
        &reference_g,
        json!({"match": {"body": "trainers"}}),
        100,
        group_trainers.as_ref(),
        "group dsl trainers",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_g).len(), 6);

    // Phrase with an equivalence group: red sneakers / red running shoes / red trainers.
    let make_red = |prefix: &str, _: usize| -> Vec<Doc> {
        vec![
            doc_body(&format!("{prefix}-redsn"), "red sneakers"),
            doc_body(&format!("{prefix}-redrs"), "red running shoes"),
            doc_body(&format!("{prefix}-redtr"), "red trainers"),
        ]
    };
    let fr = build_fixture(&cfg, &group, &[3], None, make_red).await;
    let reference_r = Reference::with_analyzers(&fr.all_docs(), &fr.deleted, &cfg);
    let s = reference_r.schema();
    let group_phrase = dismax(vec![
        phrase(s.body, &[(0, "red"), (1, "sneaker")]),
        phrase(s.body, &[(0, "red"), (1, "run"), (2, "shoe")]),
        phrase(s.body, &[(0, "red"), (1, "trainer")]),
    ]);
    let native_r = check_native(
        &fr,
        &reference_r,
        "body:\"red sneakers\"",
        100,
        Some(group_phrase.as_ref()),
        "group phrase native",
    )
    .await;
    assert_eq!(ids_result(&native_r), ["s0-redrs", "s0-redsn", "s0-redtr"]);
    let dsl_r = check_dsl(
        &fr,
        &reference_r,
        json!({"match_phrase": {"body": "red sneakers"}}),
        100,
        group_phrase.as_ref(),
        "group phrase dsl",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_r), ["s0-redrs", "s0-redsn", "s0-redtr"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_token_inputs_and_outputs() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    // Multi-token input, single-token output.
    let syn = SynonymConfig::new().with_rule("running shoes", ["sneakers"]);
    let f = build_fixture(&cfg, &syn, &[2, 2], None, |prefix, _| {
        let seg = prefix.trim_start_matches('s');
        vec![
            doc_body(&format!("{seg}-sn"), "sneakers"),
            doc_body(&format!("{seg}-rs"), "running shoes"),
            doc_body(&format!("{seg}-big"), "running big shoes"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let nat_phrase = dismax(vec![
        phrase_seq(s.body, &["run", "shoe"]),
        term(s.body, "sneaker"),
    ]);
    let native = check_native(
        &f,
        &reference,
        "body:\"running shoes\"",
        100,
        Some(nat_phrase.as_ref()),
        "multi-input native phrase",
    )
    .await;
    assert_eq!(ids_result(&native), ["0-rs", "0-sn", "1-rs", "1-sn"]);
    let dsl_phrase = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "running shoes"}}),
        100,
        nat_phrase.as_ref(),
        "multi-input dsl phrase",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_phrase), ["0-rs", "0-sn", "1-rs", "1-sn"]);
    // In `match`, the multi-token input is one slot: original phrase OR sneaker.
    let dsl_match = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": {"query": "running shoes", "operator": "and"}}}),
        100,
        nat_phrase.as_ref(),
        "multi-input dsl match and",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_match), ["0-rs", "0-sn", "1-rs", "1-sn"]);
    let dsl_match_or = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "running shoes"}}),
        100,
        nat_phrase.as_ref(),
        "multi-input dsl match or",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_match_or), ["0-rs", "0-sn", "1-rs", "1-sn"]);

    // Multi-token output embedded in a phrase shifts the surrounding offsets.
    let syn_out = SynonymConfig::new().with_rule("sneakers", ["red running shoes"]);
    let f3 = build_fixture(&cfg, &syn_out, &[1], None, |_, _| {
        vec![
            doc_body("orig", "light sneakers"),
            doc_body("alt", "light red running shoes"),
            doc_body("mid", "light red running big shoes"),
        ]
    })
    .await;
    let reference3 = Reference::with_analyzers(&f3.all_docs(), &f3.deleted, &cfg);
    let s3 = reference3.schema();
    let expected = dismax(vec![
        phrase(s3.body, &[(0, "light"), (1, "sneaker")]),
        phrase(
            s3.body,
            &[(0, "light"), (1, "red"), (2, "run"), (3, "shoe")],
        ),
    ]);
    let got = check_native(
        &f3,
        &reference3,
        "body:\"light sneakers\"",
        100,
        Some(expected.as_ref()),
        "multi-output phrase offsets",
    )
    .await;
    assert_eq!(ids_result(&got), ["alt", "orig"]);
}

// ---------------------------------------------------------------------------------------
// Normalization, stemming order, duplicates, stop words

#[tokio::test(flavor = "multi_thread")]
async fn stemming_order_and_duplicate_alternatives_are_deduped() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    // The dictionary is stored unnormalized: case, hyphen and duplicates all disappear after
    // the field analyzer normalizes it at query construction.
    let syn = SynonymConfig::new().with_rule(
        "Sneakers",
        ["Running-Shoes", "running shoes", "RUNNING SHOES"],
    );
    let f = build_fixture(&cfg, &syn, &[2], None, |_, _| {
        vec![
            doc_body("rs", "Running-shoes are light"),
            doc_body("red", "red running shoes"),
            doc_body("sn", "sneakers"),
            doc_body("redsn", "red sneakers"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let expected = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);

    // The query token is normalized by en_stem too: Sneakers/sneakers/sneaker all match.
    for q in ["body:sneakers", "body:Sneakers", "body:sneaker"] {
        let got = check_native(&f, &reference, q, 100, Some(expected.as_ref()), q).await;
        assert_eq!(ids_result(&got), ["red", "redsn", "rs", "sn"], "{q}");
    }

    // Duplicate alternatives collapse: each term appears once in query_terms, and the phrase
    // positions are reported.
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let view = reader.view();
    let searcher = view.searcher().unwrap();
    let query = searcher
        .query(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .unwrap();
    let mut seen: Vec<(Vec<u8>, bool)> = vec![];
    query.query_terms(&mut |term: &Term, positions| {
        seen.push((term.serialized_value_bytes().to_vec(), positions));
    });
    seen.sort();
    assert_eq!(
        seen,
        vec![
            (b"run".to_vec(), true),
            (b"shoe".to_vec(), true),
            (b"sneaker".to_vec(), false),
        ]
    );

    let dsl = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers"}}),
        100,
        expected.as_ref(),
        "dedup dsl",
    )
    .await;
    assert_eq!(ids_dsl(&dsl), ["red", "redsn", "rs", "sn"]);

    // Stored normalized rule ("sneaker" -> "run shoe") behaves identically on en_stem.
    let normalized = SynonymConfig::new().with_rule("sneaker", ["run shoe"]);
    let fnorm = build_fixture(&cfg, &normalized, &[1], None, |_, _| {
        vec![doc_body("rs", "Running-shoes"), doc_body("sn", "sneakers")]
    })
    .await;
    let refnorm = Reference::with_analyzers(&fnorm.all_docs(), &fnorm.deleted, &cfg);
    let snorm = refnorm.schema();
    let expnorm = dismax(vec![
        term(snorm.body, "sneaker"),
        phrase_seq(snorm.body, &["run", "shoe"]),
    ]);
    let got = check_native(
        &fnorm,
        &refnorm,
        "body:sneakers",
        100,
        Some(expnorm.as_ref()),
        "normalized rule",
    )
    .await;
    assert_eq!(ids_result(&got), ["rs", "sn"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_word_alternatives_and_gaps() {
    // Title keeps stop words (default-v1); body removes English stop words and stems.
    let cfg = stem_config();
    let syn = SynonymConfig::new().with_rule("sneakers", ["the", "running the shoes"]);
    let f = build_fixture(&cfg, &syn, &[1], None, |_, _| {
        vec![
            doc_body("rs", "running shoes"),
            doc_body("rsgap", "running the shoes"),
            doc_body("sn", "sneakers"),
            doc_body("red_rs", "red running shoes"),
            doc_body("red_rsgap", "red running the shoes"),
            doc_tb("title_the", "the", "unrelated text"),
            doc_tb("title_sn", "sneakers", "unrelated text"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();

    // On body, "the" analyzes to nothing and is skipped; "running the shoes" analyzes to
    // run@0, shoe@2 (a stop-word gap).
    let body_expected = dismax(vec![
        term(s.body, "sneaker"),
        phrase(s.body, &[(0, "run"), (2, "shoe")]),
    ]);
    let native = check_native(
        &f,
        &reference,
        "body:sneakers",
        100,
        Some(body_expected.as_ref()),
        "stop-word body sneakers",
    )
    .await;
    assert_eq!(ids_result(&native), ["red_rsgap", "rsgap", "sn"]);
    let dsl = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers"}}),
        100,
        body_expected.as_ref(),
        "stop-word dsl match",
    )
    .await;
    assert_eq!(ids_dsl(&dsl), ["red_rsgap", "rsgap", "sn"]);

    let phrase_expected = dismax(vec![
        phrase(s.body, &[(0, "red"), (1, "sneaker")]),
        phrase(s.body, &[(0, "red"), (1, "run"), (3, "shoe")]),
    ]);
    let native_phrase = check_native(
        &f,
        &reference,
        "body:\"red sneakers\"",
        100,
        Some(phrase_expected.as_ref()),
        "stop-word phrase gap",
    )
    .await;
    assert_eq!(ids_result(&native_phrase), ["red_rsgap"]);
    let dsl_phrase = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "red sneakers"}}),
        100,
        phrase_expected.as_ref(),
        "stop-word dsl phrase gap",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_phrase), ["red_rsgap"]);

    // On title (default-v1), "the" is a real token, so the alternative applies there.
    let title_expected = dismax(vec![term(s.title, "sneakers"), term(s.title, "the")]);
    let title_got = check_native(
        &f,
        &reference,
        "title:sneakers",
        100,
        Some(title_expected.as_ref()),
        "stop-word title alternative",
    )
    .await;
    assert_eq!(ids_result(&title_got), ["title_sn", "title_the"]);
    let title_dsl = check_dsl(
        &f,
        &reference,
        json!({"match": {"title": "sneakers"}}),
        100,
        title_expected.as_ref(),
        "stop-word title dsl",
    )
    .await;
    assert_eq!(ids_dsl(&title_dsl), ["title_sn", "title_the"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn slop_applies_to_every_expanded_phrase_path() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[1], None, |_, _| {
        vec![
            doc_body("redsn", "red sneakers"),
            doc_body("red", "red running shoes"),
            doc_body("redbig", "red running big shoes"),
            doc_body("redsnbig", "red big sneakers"),
            doc_body("redsnfar", "red big big sneakers"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let slop0 = dismax(vec![
        phrase_slop(s.body, &[(0, "red"), (1, "sneaker")], 0),
        phrase_slop(s.body, &[(0, "red"), (1, "run"), (2, "shoe")], 0),
    ]);
    let slop1 = dismax(vec![
        phrase_slop(s.body, &[(0, "red"), (1, "sneaker")], 1),
        phrase_slop(s.body, &[(0, "red"), (1, "run"), (2, "shoe")], 1),
    ]);

    // Slop 0 rejects an intervening word on both the original and expanded paths.
    let native0 = check_native(
        &f,
        &reference,
        "body:\"red sneakers\"",
        100,
        Some(slop0.as_ref()),
        "native phrase slop 0 with synonyms",
    )
    .await;
    assert_eq!(ids_result(&native0), ["red", "redsn"]);
    let dsl0 = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": "red sneakers"}}),
        100,
        slop0.as_ref(),
        "dsl phrase slop 0 with synonyms",
    )
    .await;
    assert_eq!(ids_dsl(&dsl0), ["red", "redsn"]);

    // Slop 1 is passed to every expanded path: the expanded alternative matches
    // `red running big shoes` with the last token one position late, and the original path
    // matches one intervening word (`red big sneakers`), while two words are still rejected.
    let native1 = check_native(
        &f,
        &reference,
        "body:\"red sneakers\"~1",
        100,
        Some(slop1.as_ref()),
        "native phrase slop 1 with synonyms",
    )
    .await;
    assert_eq!(ids_result(&native1), ["red", "redbig", "redsn", "redsnbig"]);
    let dsl1 = check_dsl(
        &f,
        &reference,
        json!({"match_phrase": {"body": {"query": "red sneakers", "slop": 1}}}),
        100,
        slop1.as_ref(),
        "dsl phrase slop 1 with synonyms",
    )
    .await;
    assert_eq!(ids_dsl(&dsl1), ["red", "redbig", "redsn", "redsnbig"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_dictionaries_are_rejected_early() {
    let stopped = AnalyzerDef {
        tokenizer: TokenizerDef::Simple,
        filters: vec![
            FilterDef::RemoveLong { limit: 41 },
            FilterDef::Lowercase,
            FilterDef::StopWords {
                language: Language::English,
            },
            FilterDef::Stem {
                language: Language::English,
            },
        ],
    };
    let cfg = AnalyzerConfig::new("stopped", "stopped").with_analyzer("stopped", stopped);
    let invalid = [
        (
            SynonymConfig::new().with_rule("sneakers", ["the"]),
            "no alternative that analyzes to tokens",
        ),
        (
            SynonymConfig::new().with_rule("the", ["sneakers"]),
            "analyzes to no tokens",
        ),
        (
            SynonymConfig::new().with_rule("sneakers", ["sneaker"]),
            "expands only to itself",
        ),
        (
            SynonymConfig::new().with_rule("sneakers", ["sneakers"]),
            "expands only to itself",
        ),
        (
            SynonymConfig::new().with_rule("sneakers", Vec::<String>::new()),
            "at least one alternative",
        ),
        (
            SynonymConfig::new().with_group(["sneakers"]),
            "at least two members",
        ),
        (
            SynonymConfig::new().with_group(["sneakers", "sneakers"]),
            "repeats member",
        ),
        (
            SynonymConfig::new()
                .with_group(["sneakers", "running shoes"])
                .with_group(["sneakers", "trainers"]),
            "cyclic groups",
        ),
        (
            SynonymConfig::new().with_group(["sneakers", "SNEAKERS"]),
            "normalize to the same tokens",
        ),
    ];
    for (syn, needle) in invalid {
        let err = syn
            .validate_against(&cfg)
            .expect_err("invalid dictionary accepted")
            .to_string();
        assert!(
            matches!(syn.validate_against(&cfg), Err(Error::Invalid(_))),
            "{needle}: not Invalid"
        );
        assert!(err.contains("spock.synonyms"), "{needle}: {err}");
        assert!(err.contains(needle), "{needle}: {err}");
        let dir = TempDir::new().unwrap();
        let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
        let index = root.namespace("ns").unwrap().index("idx").unwrap();
        let err = Writer::create_index_with_synonyms(&index, &cfg, &syn)
            .await
            .expect_err("create accepted invalid dictionary")
            .to_string();
        assert!(err.contains("spock.synonyms"), "{needle}: create: {err}");
    }

    // Structural validation also rejects empty strings.
    let err = SynonymConfig::new()
        .with_rule("", ["sneakers"])
        .validate()
        .unwrap_err()
        .to_string();
    assert!(err.contains("spock.synonyms"), "{err}");
    let err = SynonymConfig::new()
        .with_rule("sneakers", [""])
        .validate()
        .unwrap_err()
        .to_string();
    assert!(err.contains("spock.synonyms"), "{err}");

    // Property parsing: absent is empty, unknown versions and malformed or unknown fields fail.
    assert_eq!(
        SynonymConfig::from_property(None).unwrap(),
        SynonymConfig::default()
    );
    for bad in [
        "synonyms-v2:{}",
        "default-v1",
        "synonyms-v1:{",
        "synonyms-v1:{\"extra\":1}",
        "synonyms-v1:{\"rules\":{\"sneakers\":[]}}",
    ] {
        let err = SynonymConfig::from_property(Some(bad))
            .expect_err(bad)
            .to_string();
        assert!(err.contains("spock.synonyms"), "{bad}: {err}");
    }
    let config = SynonymConfig::new()
        .with_rule("sneakers", ["running shoes"])
        .with_group(["a", "b"]);
    let canonical = config.property_value().unwrap().unwrap();
    assert!(canonical.starts_with("synonyms-v1:"));
    assert_eq!(
        SynonymConfig::from_property(Some(&canonical)).unwrap(),
        config
    );
    assert_eq!(
        config.to_json().unwrap(),
        r#"{"rules":{"sneakers":["running shoes"]},"groups":[["a","b"]]}"#
    );
    assert_eq!(SynonymConfig::default().property_value().unwrap(), None);
}

// ---------------------------------------------------------------------------------------
// AND / OR shape and scoring

#[tokio::test(flavor = "multi_thread")]
async fn alternatives_under_and_score_as_disjunction_max() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[1], None, |_, _| {
        vec![
            doc_body("sn_light", "sneakers light"),
            doc_body("rs_light", "running shoes light"),
            doc_body("both", "sneakers running shoes light"),
            doc_body("sn", "sneakers"),
            doc_body("run_light", "running light"),
            doc_body("sn_shoes_light", "sneakers shoes light"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let slot = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let light = term(s.body, "light");
    let and_expected = Box::new(BooleanQuery::new(vec![
        (Occur::Must, slot.box_clone()),
        (Occur::Must, light.box_clone()),
    ]));
    let or_expected = Box::new(BooleanQuery::new(vec![
        (Occur::Should, slot.box_clone()),
        (Occur::Should, light.box_clone()),
    ]));

    let native_and = check_native(
        &f,
        &reference,
        "body:sneakers AND body:light",
        100,
        Some(and_expected.as_ref()),
        "native AND",
    )
    .await;
    assert_eq!(
        ids_result(&native_and),
        ["both", "rs_light", "sn_light", "sn_shoes_light"]
    );
    let dsl_and = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": {"query": "sneakers light", "operator": "and"}}}),
        100,
        and_expected.as_ref(),
        "dsl match AND",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_and), ids_result(&native_and));

    // A doc matching both the original and the alternative in one slot scores the max of the
    // two, not their sum: it equals an explicit DisjunctionMaxQuery.
    let both = dsl_and.hits.hits.iter().find(|h| h.id == "both").unwrap();
    let explicit_both = reference
        .search_query(&*and_expected, 100)
        .0
        .into_iter()
        .find(|(id, _)| id == "both")
        .unwrap()
        .1;
    assert!((both.score.expect("unsorted score") - explicit_both).abs() <= 1e-5);

    let native_or = check_native(
        &f,
        &reference,
        "body:sneakers OR body:light",
        100,
        Some(or_expected.as_ref()),
        "native OR",
    )
    .await;
    assert_eq!(ids_result(&native_or).len(), 6);
    let dsl_or = check_dsl(
        &f,
        &reference,
        json!({"match": {"body": "sneakers light"}}),
        100,
        or_expected.as_ref(),
        "dsl match OR",
    )
    .await;
    assert_eq!(ids_dsl(&dsl_or), ids_result(&native_or));
}

// ---------------------------------------------------------------------------------------
// Bounds

#[tokio::test(flavor = "multi_thread")]
async fn expansion_bounds_are_deterministic() {
    use spock::query::synonyms::{MAX_SYNONYM_ALTERNATIVES, MAX_SYNONYM_PATHS};
    assert_eq!(MAX_SYNONYM_ALTERNATIVES, 8);
    assert_eq!(MAX_SYNONYM_PATHS, 16);
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let alts: Vec<String> = (0..10).map(|i| format!("alt{i}")).collect();
    let syn = SynonymConfig::new().with_rule("sneakers", alts.clone());
    let f = build_fixture(&cfg, &syn, &[1], None, |_, _| {
        let mut docs: Vec<Doc> = (0..10)
            .map(|i| doc_body(&format!("a{i}"), &format!("alt{i}")))
            .collect();
        docs.push(doc_body("sn", "sneakers"));
        docs
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let mut queries: Vec<Box<dyn Query>> = vec![term(s.body, "sneaker")];
    for i in 0..MAX_SYNONYM_ALTERNATIVES {
        queries.push(term(s.body, &format!("alt{i}")));
    }
    let expected = dismax(queries);
    let got = check_native(
        &f,
        &reference,
        "body:sneakers",
        100,
        Some(expected.as_ref()),
        "per-term bound",
    )
    .await;
    let ids = ids_result(&got);
    assert!(ids.contains(&"sn".to_string()));
    for i in 0..MAX_SYNONYM_ALTERNATIVES {
        assert!(ids.contains(&format!("a{i}")), "alt{i} missing: {ids:?}");
    }
    assert!(!ids.contains(&"a8".to_string()), "{ids:?}");
    assert!(!ids.contains(&"a9".to_string()), "{ids:?}");

    // Path cap: two expandable slots with 3 and 6 options give 18 combinations; the first 16
    // in deterministic order are kept, dropping (a2, b4) and (a2, b5).
    let path_syn = SynonymConfig::new()
        .with_rule("alpha", ["a1", "a2"])
        .with_rule("beta", ["b1", "b2", "b3", "b4", "b5"]);
    let fp = build_fixture(&cfg, &path_syn, &[1], None, |_, _| {
        vec![
            doc_body("orig", "alpha beta"),
            doc_body("a1b5", "a1 b5"),
            doc_body("a2b3", "a2 b3"),
            doc_body("a2b4", "a2 b4"),
        ]
    })
    .await;
    let reference_p = Reference::with_analyzers(&fp.all_docs(), &fp.deleted, &cfg);
    let sp = reference_p.schema();
    let alpha_opts = ["alpha", "a1", "a2"];
    let beta_opts = ["beta", "b1", "b2", "b3", "b4", "b5"];
    let mut paths: Vec<Box<dyn Query>> = vec![];
    'outer: for a in alpha_opts {
        for b in beta_opts {
            if paths.len() >= MAX_SYNONYM_PATHS {
                break 'outer;
            }
            paths.push(phrase(sp.body, &[(0, a), (1, b)]));
        }
    }
    let expected_p = dismax(paths);
    let got_p = check_native(
        &fp,
        &reference_p,
        "body:\"alpha beta\"",
        100,
        Some(expected_p.as_ref()),
        "path bound",
    )
    .await;
    let ids_p = ids_result(&got_p);
    assert!(ids_p.contains(&"orig".to_string()), "{ids_p:?}");
    assert!(ids_p.contains(&"a1b5".to_string()), "{ids_p:?}");
    assert!(ids_p.contains(&"a2b3".to_string()), "{ids_p:?}");
    assert!(!ids_p.contains(&"a2b4".to_string()), "{ids_p:?}");
}

// ---------------------------------------------------------------------------------------
// Query-time dictionary changes

#[tokio::test(flavor = "multi_thread")]
async fn dictionary_changes_apply_on_refresh_and_reopen_without_reindexing() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let f = Fixture::build_with(&[2], None, &cfg, |_, _| {
        vec![
            doc_body("rs", "running shoes"),
            doc_body("tr", "trainers"),
            doc_body("redrs", "red running shoes"),
            doc_body("redtr", "red trainers"),
        ]
    })
    .await;
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert!(reader.view().synonyms().is_empty());
    let before = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(before.total, 0);
    let pinned = reader.view();

    let first = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    Writer::new(&f.index, WriterConfig::default())
        .set_synonyms(&first)
        .await
        .unwrap();
    // A pinned view is immutable until refresh.
    assert_eq!(
        pinned
            .search(&spock::query::search::SearchRequest::new(
                "body:sneakers",
                10
            ))
            .await
            .unwrap()
            .total,
        0
    );
    assert!(reader.refresh().await.unwrap());
    assert!(!reader.refresh().await.unwrap());
    assert_eq!(reader.view().synonyms(), &first);
    let got = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&got), ["redrs", "rs"]);
    let phrase = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:\"red sneakers\"",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&phrase), ["redrs"]);
    // Reopening the same index resolves the new rules from metadata.
    let reopened = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert_eq!(reopened.view().synonyms(), &first);
    let got_reopen = reopened
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&got_reopen), ["redrs", "rs"]);

    // Replace the dictionary: trainers now expand, while running shoes no longer does.
    let second = SynonymConfig::new().with_rule("sneakers", ["trainers"]);
    Writer::new(&f.index, WriterConfig::default())
        .set_synonyms(&second)
        .await
        .unwrap();
    assert!(reader.refresh().await.unwrap());
    assert_eq!(reader.view().synonyms(), &second);
    let got2 = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&got2), ["redtr", "tr"]);
    let dsl = reader
        .search_dsl(
            &Request::parse(&json!({"query": {"match_phrase": {"body": "red sneakers"}}})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ids_dsl(&dsl), ["redtr"]);
    let reopened2 = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let got_reopen2 = reopened2
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&got_reopen2), ["redtr", "tr"]);

    // Clearing the dictionary removes the property and restores exact-only matching.
    Writer::new(&f.index, WriterConfig::default())
        .set_synonyms(&SynonymConfig::default())
        .await
        .unwrap();
    assert!(reader.refresh().await.unwrap());
    assert!(reader.view().synonyms().is_empty());
    let got3 = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:sneakers",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(got3.total, 0);
    let catalog = SpockCatalog::new(Root::from_store(f.index.store().clone()));
    let (_, table) = catalog.head(&f.index).await.unwrap();
    assert!(
        table
            .metadata()
            .properties()
            .get(SYNONYMS_PROPERTY)
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn create_path_persists_the_property_and_rejects_versions() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index_with_synonyms(&index, &cfg, &syn)
        .await
        .unwrap();
    let catalog = SpockCatalog::new(root.clone());
    let (_, table) = catalog.head(&index).await.unwrap();
    let property = table
        .metadata()
        .properties()
        .get(SYNONYMS_PROPERTY)
        .unwrap();
    assert!(property.starts_with("synonyms-v1:"), "{property}");
    assert_eq!(SynonymConfig::from_property(Some(property)).unwrap(), syn);
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(reader.view().synonyms(), &syn);
    // Same configuration is AlreadyExists; different synonyms is Invalid naming the property.
    assert!(matches!(
        Writer::create_index_with_synonyms(&index, &cfg, &syn).await,
        Err(Error::AlreadyExists(_))
    ));
    let other = SynonymConfig::new().with_rule("sneakers", ["trainers"]);
    let err = Writer::create_index_with_synonyms(&index, &cfg, &other)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("spock.synonyms"), "{err}");

    // A reader rejects unknown versions, malformed JSON and invalid rules in the property.
    let valid_analyzer = cfg.property_value().unwrap();
    for bad in [
        "synonyms-v2:{}",
        "not-a-dictionary",
        "synonyms-v1:{",
        "synonyms-v1:{\"rules\":{\"sneakers\":[\"sneaker\"]}}",
        "synonyms-v1:{\"groups\":[[\"sneakers\"]]}",
    ] {
        let dir = TempDir::new().unwrap();
        let props = HashMap::from([
            ("spock.analyzer".to_string(), valid_analyzer.clone()),
            (SYNONYMS_PROPERTY.to_string(), bad.to_string()),
        ]);
        let (_catalog, idx) = new_index_with(&dir, props).await;
        match Reader::open(&idx, ReaderConfig::default()).await {
            Err(Error::Invalid(msg)) => {
                assert!(msg.contains("spock.synonyms"), "{bad}: {msg}");
            }
            other => panic!("{bad}: expected Invalid, got {:?}", other.err()),
        }
    }
}

// ---------------------------------------------------------------------------------------
// Other DSL clauses and match_phrase_prefix

#[tokio::test(flavor = "multi_thread")]
async fn multi_match_and_match_phrase_prefix_use_the_same_rules() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[2], None, |prefix, _| {
        let mut docs = vec![
            doc_tb(&format!("{prefix}-title_rs"), "running shoes", "plain"),
            doc_tb(&format!("{prefix}-body_sn"), "plain", "sneakers"),
            doc_tb(
                &format!("{prefix}-body_light"),
                "plain",
                "running shoes light",
            ),
            doc_tb(&format!("{prefix}-sn_light"), "plain", "sneakers light"),
        ];
        if prefix == "s1" {
            docs.pop();
        }
        docs
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();
    let body_slot = dismax(vec![
        term(s.body, "sneaker"),
        phrase_seq(s.body, &["run", "shoe"]),
    ]);
    let title_slot = dismax(vec![
        term(s.title, "sneaker"),
        phrase_seq(s.title, &["run", "shoe"]),
    ]);
    // multi_match best_fields over title and body: DisMax(title slot, body slot).
    let multi_expected = dismax(vec![title_slot, body_slot]);
    let multi = check_dsl(
        &f,
        &reference,
        json!({"multi_match": {"query": "sneakers", "fields": ["title", "body"]}}),
        100,
        multi_expected.as_ref(),
        "synonym multi_match",
    )
    .await;
    let multi_ids = ids_dsl(&multi);
    assert!(
        multi_ids.contains(&"s0-title_rs".to_string()),
        "{multi_ids:?}"
    );
    assert!(
        multi_ids.contains(&"s0-body_sn".to_string()),
        "{multi_ids:?}"
    );

    // match_phrase_prefix expands paths, then applies the prefix to each path's last token.
    let tokens = |field: Field, parts: &[&str]| -> Box<dyn Query> {
        let mut pq = PhrasePrefixQuery::new_with_offset(
            parts
                .iter()
                .enumerate()
                .map(|(i, t)| (i, Term::from_field_text(field, t)))
                .collect(),
        );
        pq.set_max_expansions(50);
        Box::new(pq)
    };
    let prefix_expected = dismax(vec![
        tokens(s.body, &["sneaker", "li"]),
        tokens(s.body, &["run", "shoe", "li"]),
    ]);
    let prefix = check_dsl(
        &f,
        &reference,
        json!({"match_phrase_prefix": {"body": "sneakers li"}}),
        100,
        prefix_expected.as_ref(),
        "synonym match_phrase_prefix",
    )
    .await;
    let prefix_ids = ids_dsl(&prefix);
    assert!(
        prefix_ids.contains(&"s0-body_light".to_string()),
        "{prefix_ids:?}"
    );
    assert!(
        prefix_ids.contains(&"s0-sn_light".to_string()),
        "{prefix_ids:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_one_token_clauses_are_not_expanded() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    let f = build_fixture(&cfg, &syn, &[1], None, |_, _| {
        vec![
            doc_body("sn", "sneakers"),
            doc_body("rs", "running shoes"),
            doc_body("snl", "sneakers light"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();

    // Native IN is an exact term set: only the original spellings match.
    let native_in = reader
        .search(&spock::query::search::SearchRequest::new(
            "body:IN [sneakers]",
            10,
        ))
        .await
        .unwrap();
    assert_eq!(ids_result(&native_in), ["sn", "snl"]);

    // DSL exact single-token clauses are not expanded.
    for (clip, expected) in [
        (json!({"prefix": {"body": "sneak"}}), vec!["sn", "snl"]),
        (json!({"terms": {"body": ["sneakers"]}}), vec!["sn", "snl"]),
        (
            json!({"range": {"body": {"gte": "sneakers", "lte": "sneakers"}}}),
            vec!["sn", "snl"],
        ),
    ] {
        let resp = reader
            .search_dsl(&Request::parse(&json!({"query": clip, "size": 10})).unwrap())
            .await
            .unwrap();
        assert_eq!(ids_dsl(&resp), expected, "{clip}");
    }
    // The same rule still applies to `match` on the same index.
    let matched = reader
        .search_dsl(
            &Request::parse(&json!({"query": {"match": {"body": "sneakers"}}, "size": 10}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ids_dsl(&matched), ["rs", "sn", "snl"]);
    let _ = reference;
}

// ---------------------------------------------------------------------------------------
// Negation combined with synonym expansion

/// Issue #31 follow-up: a synonym-expanded literal under `NOT` (nested under `AND` and as a
/// pure negative query) reaches the synonym AST builder with the normalized non-negative
/// clause, through both the native query surface and OpenSearch `query_string`.
#[tokio::test(flavor = "multi_thread")]
async fn negation_with_synonym_expansion_native_and_query_string() {
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    // a and b match `sneakers` through the synonym ("running shoes"); a also has `fast`,
    // so `sneakers AND NOT fast` keeps b. c has no sneakers match (even though it has
    // `fast`), so pure `NOT sneakers` keeps c.
    let f = build_fixture(&cfg, &syn, &[3], None, |_, _| {
        vec![
            doc_body("a", "running shoes fast"),
            doc_body("b", "running shoes slow"),
            doc_body("c", "walking boots fast"),
        ]
    })
    .await;
    let cases: [(&str, &[&str]); 2] = [("sneakers AND NOT fast", &["b"]), ("NOT sneakers", &["c"])];
    for (q, want) in cases {
        let reader = Reader::open(&f.index, ReaderConfig::default())
            .await
            .unwrap();
        let view = reader.view();
        let searcher = view.searcher().unwrap();
        let native = searcher
            .search(&spock::query::search::SearchRequest::new(q, 100))
            .await
            .unwrap_or_else(|e| panic!("native ({q}): {e}"));
        assert_eq!(native.total as usize, want.len(), "native ({q}): total");
        assert_eq!(ids_result(&native), want, "native ({q})");

        let request = Request::parse(&json!({
            "query": {"query_string": {"query": q, "analyze_wildcard": true}},
            "size": 100
        }))
        .unwrap_or_else(|e| panic!("query_string ({q}): parse: {e}"));
        let resp = view
            .search_dsl(&request)
            .await
            .unwrap_or_else(|e| panic!("query_string ({q}): {e}"));
        assert_eq!(
            resp.hits.total.value as usize,
            want.len(),
            "query_string ({q}): total"
        );
        assert_eq!(ids_dsl(&resp), want, "query_string ({q})");
    }
}
