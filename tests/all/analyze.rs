//! Analysis inspection (#14): field-resolved and override pipelines, token metadata, and errors.

use super::common;

use common::{new_index, new_index_analyzers};
use spock::Error;
use spock::format::analysis::{
    AnalysisReport, AnalysisSource, AnalysisStage, AnalyzerConfig, AnalyzerDef, FilterDef,
    Language, TokenInfo, TokenizerDef,
};
use spock::maintainer::inspect_index;
use tantivy::tokenizer::{
    AsciiFoldingFilter, LowerCaser, RemoveLongFilter, SimpleTokenizer, Stemmer, StopWordFilter,
    TextAnalyzer, TokenizerManager,
};
use tempfile::TempDir;

fn tokens_of(analyzer: &mut TextAnalyzer, input: &str) -> Vec<TokenInfo> {
    let mut out = vec![];
    analyzer.token_stream(input).process(&mut |t| {
        out.push(TokenInfo {
            text: t.text.clone(),
            offset_from: t.offset_from,
            offset_to: t.offset_to,
            position: t.position,
            position_length: t.position_length,
        });
    });
    out
}

fn texts(report: &AnalysisReport) -> Vec<&str> {
    report.tokens.iter().map(|t| t.text.as_str()).collect()
}

fn custom_config() -> AnalyzerConfig {
    AnalyzerConfig::new("default-v1", "folded")
        .with_analyzer(
            "folded",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![FilterDef::Lowercase, FilterDef::AsciiFolding],
            },
        )
        .with_analyzer(
            "stopped",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![
                    FilterDef::Lowercase,
                    FilterDef::StopWordsList {
                        words: vec!["the".into(), "and".into()],
                    },
                    FilterDef::Stem {
                        language: Language::English,
                    },
                ],
            },
        )
}

/// Presets match Tantivy's own registered pipelines token for token, including byte offsets,
/// positions and lengths. The legacy profile keeps a 40-byte token while `default` drops it.
#[tokio::test(flavor = "multi_thread")]
async fn preset_analysis_matches_tantivy_and_respects_the_length_boundary() {
    let long40 = "a".repeat(40);
    let long41 = "b".repeat(41);
    let input = format!("Running-shoes, Café naïve! THE quick-brown fox {long40} {long41}");
    let manager = TokenizerManager::default();
    let dir = TempDir::new().unwrap();
    let (_catalog, index) = new_index(&dir).await;

    for preset in ["default", "raw", "whitespace", "en_stem"] {
        let report = inspect_index(&index, None, Some(preset), &input)
            .await
            .unwrap();
        assert_eq!(report.field, None);
        assert_eq!(report.analyzer, preset);
        assert_eq!(report.tokenizer, format!("spock:{preset}"));
        assert_eq!(report.source, AnalysisSource::Override);
        assert_eq!(report.stage, AnalysisStage::IndexAndQuery);
        let mut theirs = manager.get(preset).unwrap();
        assert_eq!(
            report.tokens,
            tokens_of(&mut theirs, &input),
            "preset {preset} differs from Tantivy"
        );
    }

    let title = inspect_index(&index, Some("title"), None, &input)
        .await
        .unwrap();
    let mut legacy = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(41))
        .filter(LowerCaser)
        .build();
    assert_eq!(title.field.as_deref(), Some("title"));
    assert_eq!(title.analyzer, "default-v1");
    assert_eq!(title.tokenizer, "spock_default");
    assert_eq!(title.source, AnalysisSource::Index);
    assert_eq!(title.stage, AnalysisStage::IndexAndQuery);
    assert_eq!(title.tokens, tokens_of(&mut legacy, &input));
    let terms = texts(&title);
    assert!(terms.contains(&"running"));
    assert!(terms.contains(&"shoes"));
    assert!(terms.contains(&"café"));
    assert!(terms.contains(&long40.as_str()));
    assert!(!terms.contains(&long41.as_str()));
    assert_eq!(
        title.tokens[0],
        TokenInfo {
            text: "running".into(),
            offset_from: 0,
            offset_to: 7,
            position: 0,
            position_length: 1,
        }
    );

    let default = inspect_index(&index, None, Some("default"), &input)
        .await
        .unwrap();
    assert!(!default.tokens.iter().any(|t| t.text == long40));
    assert_eq!(
        default.tokens,
        tokens_of(&mut manager.get("default").unwrap(), &input)
    );
}

/// An empty index resolves each field's persisted analyzer from its metadata without reading
/// any segments; `Running-shoes` yields different terms on a legacy title and a stemmed body.
#[tokio::test(flavor = "multi_thread")]
async fn field_analysis_resolves_per_field_pipelines_on_an_empty_index() {
    let dir = TempDir::new().unwrap();
    let config = AnalyzerConfig::new("default-v1", "en_stem");
    let (_catalog, index) = new_index_analyzers(&dir, &config).await;

    let title = inspect_index(&index, Some("title"), None, "Running-shoes")
        .await
        .unwrap();
    let body = inspect_index(&index, Some("body"), None, "Running-shoes")
        .await
        .unwrap();

    assert_eq!(title.field.as_deref(), Some("title"));
    assert_eq!(title.analyzer, "default-v1");
    assert_eq!(title.tokenizer, "spock_default");
    assert_eq!(title.source, AnalysisSource::Index);
    assert_eq!(texts(&title), ["running", "shoes"]);
    assert_eq!(
        title.tokens,
        vec![
            TokenInfo {
                text: "running".into(),
                offset_from: 0,
                offset_to: 7,
                position: 0,
                position_length: 1,
            },
            TokenInfo {
                text: "shoes".into(),
                offset_from: 8,
                offset_to: 13,
                position: 1,
                position_length: 1,
            },
        ]
    );

    assert_eq!(body.field.as_deref(), Some("body"));
    assert_eq!(body.analyzer, "en_stem");
    assert_eq!(body.tokenizer, "spock:en_stem");
    assert_eq!(body.source, AnalysisSource::Index);
    assert_eq!(texts(&body), ["run", "shoe"]);
    assert_eq!(
        body.tokens,
        vec![
            TokenInfo {
                text: "run".into(),
                offset_from: 0,
                offset_to: 7,
                position: 0,
                position_length: 1,
            },
            TokenInfo {
                text: "shoe".into(),
                offset_from: 8,
                offset_to: 13,
                position: 1,
                position_length: 1,
            },
        ]
    );

    let mut en_stem = TokenizerManager::default().get("en_stem").unwrap();
    assert_eq!(
        body.tokens,
        tokens_of(&mut en_stem, "Running-shoes"),
        "body terms must match Tantivy's en_stem pipeline"
    );
    assert_eq!(
        config.inspect(Some("body"), None, "Running-shoes").unwrap(),
        body
    );
}

/// Custom pipelines fold non-ASCII text, leave position gaps for removed stop words, and match
/// the equivalent Tantivy pipeline built filter by filter.
#[tokio::test(flavor = "multi_thread")]
async fn custom_pipelines_fold_accents_and_preserve_stop_word_gaps() {
    let dir = TempDir::new().unwrap();
    let config = custom_config();
    let (_catalog, index) = new_index_analyzers(&dir, &config).await;

    let folded = inspect_index(&index, Some("body"), None, "Café naïve, crème brûlée!")
        .await
        .unwrap();
    assert_eq!(folded.analyzer, "folded");
    assert_eq!(folded.tokenizer, "spock:folded");
    assert_eq!(folded.source, AnalysisSource::Index);
    assert_eq!(texts(&folded), ["cafe", "naive", "creme", "brulee"]);
    assert_eq!(
        folded.tokens[0],
        TokenInfo {
            text: "cafe".into(),
            offset_from: 0,
            offset_to: 5,
            position: 0,
            position_length: 1,
        }
    );
    let mut reference = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(AsciiFoldingFilter)
        .build();
    assert_eq!(
        folded.tokens,
        tokens_of(&mut reference, "Café naïve, crème brûlée!")
    );

    let stopped = inspect_index(&index, None, Some("stopped"), "The quick and brown fox")
        .await
        .unwrap();
    assert_eq!(stopped.field, None);
    assert_eq!(stopped.analyzer, "stopped");
    assert_eq!(stopped.tokenizer, "spock:stopped");
    assert_eq!(stopped.source, AnalysisSource::Override);
    assert_eq!(texts(&stopped), ["quick", "brown", "fox"]);
    assert_eq!(
        stopped
            .tokens
            .iter()
            .map(|t| (t.position, t.position_length))
            .collect::<Vec<_>>(),
        [(1, 1), (3, 1), (4, 1)],
        "removed stop words leave gaps in positions"
    );
    assert_eq!(
        stopped.tokens[0],
        TokenInfo {
            text: "quick".into(),
            offset_from: 4,
            offset_to: 9,
            position: 1,
            position_length: 1,
        }
    );
    let mut reference = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(StopWordFilter::remove(vec!["the".into(), "and".into()]))
        .filter(Stemmer::new(tantivy::tokenizer::Language::English))
        .build();
    assert_eq!(
        stopped.tokens,
        tokens_of(&mut reference, "The quick and brown fox")
    );
}

/// Input with no tokens produces an empty token list; unknown fields and analyzers fail with
/// clear errors naming what is valid.
#[tokio::test(flavor = "multi_thread")]
async fn zero_tokens_and_clear_errors() {
    let dir = TempDir::new().unwrap();
    let config = custom_config();
    let (_catalog, index) = new_index_analyzers(&dir, &config).await;

    for input in ["", "!!! ... ---", "   "] {
        let report = inspect_index(&index, Some("title"), None, input)
            .await
            .unwrap();
        assert!(report.tokens.is_empty(), "{input:?}: {:?}", report.tokens);
    }
    assert!(
        config
            .inspect(None, Some("stopped"), "The and the")
            .unwrap()
            .tokens
            .is_empty()
    );

    let unknown_field = inspect_index(&index, Some("url"), None, "x")
        .await
        .unwrap_err();
    assert!(
        matches!(&unknown_field, Error::Invalid(m)
            if m.contains("unknown field") && m.contains("title") && m.contains("body")),
        "{unknown_field}"
    );

    let unknown_analyzer = inspect_index(&index, None, Some("bogus"), "x")
        .await
        .unwrap_err();
    assert!(
        matches!(&unknown_analyzer, Error::Invalid(m)
            if m.contains("unknown analyzer")
                && m.contains("bogus")
                && m.contains("en_stem")
                && m.contains("folded")),
        "{unknown_analyzer}"
    );

    let both = inspect_index(&index, Some("title"), Some("default-v1"), "x")
        .await
        .unwrap_err();
    assert!(
        matches!(&both, Error::Invalid(m) if m.contains("exactly one")),
        "{both}"
    );
    let neither = inspect_index(&index, None, None, "x").await.unwrap_err();
    assert!(
        matches!(&neither, Error::Invalid(m) if m.contains("exactly one")),
        "{neither}"
    );

    assert_eq!(
        config.analyzer_names(),
        [
            "default-v1",
            "default",
            "raw",
            "whitespace",
            "en_stem",
            "folded",
            "stopped"
        ]
    );
}
