//! Durable analyzer configuration for the `title` and `body` text fields.
//!
//! An index records its analysis in the Iceberg table property `spock.analyzer`:
//!
//! - `default-v1` is the legacy profile: `SimpleTokenizer`, `RemoveLongFilter::limit(41)` (tokens
//!   up to 40 bytes inclusive) and `LowerCaser`, on both fields under the tokenizer name
//!   `spock_default`. Existing indexes keep this exact value and behaviour.
//! - `analyzers-v1:<json>` is a versioned [`AnalyzerConfig`]: an analyzer name per text field
//!   plus named custom pipelines. The JSON is canonical (a `BTreeMap` for the definitions), so
//!   the same configuration always encodes to the same bytes.
//!
//! Built-in analyzer names, available without a definition: `default-v1` (the legacy profile),
//! and Tantivy's registered `default`, `raw`, `whitespace` and `en_stem`. `default` and `en_stem`
//! use Tantivy's `RemoveLongFilter::limit(40)`, which drops a 40-byte token; `default-v1` keeps
//! it. Custom pipelines are an ordered tokenizer and filter list built from Tantivy's components:
//! simple, whitespace, raw, regex and n-gram tokenizers; lowercasing, length filtering, ASCII
//! folding, stop-word removal (a language list or explicit words), language stemming, alphanumeric
//! filtering and compound splitting.
//!
//! Feature gates: the `stem` filter and the `en_stem` preset need Tantivy's `stemmer` feature,
//! and language stop-word lists need Tantivy's `stopwords` feature. This crate depends on Tantivy
//! with its default features enabled (including both); with them disabled those components are
//! unavailable. The `stop_words` language filter rejects languages Tantivy has no list for.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use tantivy::Index;
use tantivy::tokenizer::{
    AlphaNumOnlyFilter, AsciiFoldingFilter, Language as TantivyLanguage, LowerCaser,
    NgramTokenizer, RawTokenizer, RegexTokenizer, RemoveLongFilter, SimpleTokenizer,
    SplitCompoundWords, Stemmer, StopWordFilter, TextAnalyzer, TextAnalyzerBuilder,
    WhitespaceTokenizer,
};

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::format::schema::{ANALYZER, ANALYZER_PROPERTY, ANALYZER_VERSION, MAX_TOKEN_BYTES};
use crate::{Error, Result};

/// Prefix of a versioned analyzer configuration in the `spock.analyzer` property.
pub const CONFIG_PREFIX: &str = "analyzers-v1:";

/// Names of the built-in analyzers available for text fields.
pub const PRESET_NAMES: &[&str] = &["default-v1", "default", "raw", "whitespace", "en_stem"];

/// Languages supported by the stemming filter and the language stop-word lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    Arabic,
    Danish,
    Dutch,
    English,
    Finnish,
    French,
    German,
    Greek,
    Hungarian,
    Italian,
    Norwegian,
    Portuguese,
    Romanian,
    Russian,
    Spanish,
    Swedish,
    Tamil,
    Turkish,
}

impl Language {
    fn tantivy(self) -> TantivyLanguage {
        match self {
            Language::Arabic => TantivyLanguage::Arabic,
            Language::Danish => TantivyLanguage::Danish,
            Language::Dutch => TantivyLanguage::Dutch,
            Language::English => TantivyLanguage::English,
            Language::Finnish => TantivyLanguage::Finnish,
            Language::French => TantivyLanguage::French,
            Language::German => TantivyLanguage::German,
            Language::Greek => TantivyLanguage::Greek,
            Language::Hungarian => TantivyLanguage::Hungarian,
            Language::Italian => TantivyLanguage::Italian,
            Language::Norwegian => TantivyLanguage::Norwegian,
            Language::Portuguese => TantivyLanguage::Portuguese,
            Language::Romanian => TantivyLanguage::Romanian,
            Language::Russian => TantivyLanguage::Russian,
            Language::Spanish => TantivyLanguage::Spanish,
            Language::Swedish => TantivyLanguage::Swedish,
            Language::Tamil => TantivyLanguage::Tamil,
            Language::Turkish => TantivyLanguage::Turkish,
        }
    }
}

impl fmt::Display for Language {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = serde_json::to_value(self)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_else(|| format!("{self:?}").to_lowercase());
        f.write_str(&name)
    }
}

/// The tokenizer stage of a pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum TokenizerDef {
    /// Splits on whitespace and punctuation (`SimpleTokenizer`).
    Simple,
    /// Splits on ASCII whitespace only (`WhitespaceTokenizer`).
    Whitespace,
    /// Emits the whole value as one token (`RawTokenizer`).
    Raw,
    /// Emits each match of `pattern` (`RegexTokenizer`); an empty match ends the stream.
    Regex { pattern: String },
    /// Emits sliding character n-grams (`NgramTokenizer`), optionally only prefixes.
    Ngram {
        min_gram: usize,
        max_gram: usize,
        #[serde(default)]
        prefix_only: bool,
    },
}

/// One ordered filter stage of a pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum FilterDef {
    /// Lowercases token text (`LowerCaser`).
    Lowercase,
    /// Drops tokens whose UTF-8 length is `limit` bytes or more (`RemoveLongFilter::limit`).
    RemoveLong { limit: usize },
    /// Folds non-ASCII characters to their ASCII equivalents (`AsciiFoldingFilter`).
    AsciiFolding,
    /// Removes tokens in Tantivy's stop-word list for `language`.
    StopWords { language: Language },
    /// Removes the listed exact tokens (`StopWordFilter::remove`).
    StopWordsList { words: Vec<String> },
    /// Stems tokens with the language's algorithm (`Stemmer`).
    Stem { language: Language },
    /// Drops tokens containing characters outside ASCII alphanumerics (`AlphaNumOnlyFilter`).
    AlphaNumOnly,
    /// Splits words that decompose fully into the given dictionary (`SplitCompoundWords`).
    SplitCompoundWords { dictionary: Vec<String> },
}

/// A named analyzer pipeline: one tokenizer followed by ordered filters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyzerDef {
    pub tokenizer: TokenizerDef,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<FilterDef>,
}

/// The definition of a built-in analyzer, or `None` for an unknown name.
pub fn preset(name: &str) -> Option<AnalyzerDef> {
    let def = match name {
        "default-v1" => AnalyzerDef {
            tokenizer: TokenizerDef::Simple,
            filters: vec![
                FilterDef::RemoveLong {
                    limit: MAX_TOKEN_BYTES + 1,
                },
                FilterDef::Lowercase,
            ],
        },
        "default" => AnalyzerDef {
            tokenizer: TokenizerDef::Simple,
            filters: vec![
                FilterDef::RemoveLong {
                    limit: MAX_TOKEN_BYTES,
                },
                FilterDef::Lowercase,
            ],
        },
        "raw" => AnalyzerDef {
            tokenizer: TokenizerDef::Raw,
            filters: vec![],
        },
        "whitespace" => AnalyzerDef {
            tokenizer: TokenizerDef::Whitespace,
            filters: vec![],
        },
        "en_stem" => AnalyzerDef {
            tokenizer: TokenizerDef::Simple,
            filters: vec![
                FilterDef::RemoveLong {
                    limit: MAX_TOKEN_BYTES,
                },
                FilterDef::Lowercase,
                FilterDef::Stem {
                    language: Language::English,
                },
            ],
        },
        _ => return None,
    };
    Some(def)
}

/// A complete, deterministic analyzer configuration for the two text fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyzerConfig {
    /// Custom analyzer definitions; built-in presets are implicit.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub analyzers: BTreeMap<String, AnalyzerDef>,
    /// Analyzer assigned to `title`.
    pub title: String,
    /// Analyzer assigned to `body`.
    pub body: String,
}

impl Default for AnalyzerConfig {
    fn default() -> Self {
        Self::legacy()
    }
}

impl AnalyzerConfig {
    /// The legacy configuration: both fields use `default-v1`, encoded as `default-v1`.
    pub fn legacy() -> AnalyzerConfig {
        AnalyzerConfig {
            analyzers: BTreeMap::new(),
            title: ANALYZER_VERSION.to_string(),
            body: ANALYZER_VERSION.to_string(),
        }
    }

    /// Selects analyzer names for `title` and `body`; call [`AnalyzerConfig::validate`] (or pass
    /// the config to create/open) to reject unknown names and invalid settings early.
    pub fn new(title: impl Into<String>, body: impl Into<String>) -> AnalyzerConfig {
        AnalyzerConfig {
            analyzers: BTreeMap::new(),
            title: title.into(),
            body: body.into(),
        }
    }

    /// Adds or replaces a custom analyzer definition.
    #[must_use]
    pub fn with_analyzer(mut self, name: impl Into<String>, def: AnalyzerDef) -> AnalyzerConfig {
        self.analyzers.insert(name.into(), def);
        self
    }

    /// Whether this configuration is exactly the legacy `default-v1` profile.
    pub fn is_legacy(&self) -> bool {
        self.analyzers.is_empty() && self.title == ANALYZER_VERSION && self.body == ANALYZER_VERSION
    }

    /// The Tantivy tokenizer name for an analyzer name. The legacy profile keeps `spock_default`
    /// so old segments stay byte-compatible; all other analyzers are `spock:<name>`.
    pub fn tokenizer_name(&self, analyzer: &str) -> String {
        if analyzer == ANALYZER_VERSION {
            ANALYZER.to_string()
        } else {
            format!("spock:{analyzer}")
        }
    }

    /// The tokenizer name the `title` field records in its Tantivy schema.
    pub fn title_tokenizer(&self) -> String {
        self.tokenizer_name(&self.title)
    }

    /// The tokenizer name the `body` field records in its Tantivy schema.
    pub fn body_tokenizer(&self) -> String {
        self.tokenizer_name(&self.body)
    }

    fn check(&self) -> std::result::Result<(), String> {
        for (name, def) in &self.analyzers {
            if !valid_name(name) {
                return Err(format!(
                    "analyzer name {name:?} must be 1..=64 characters of [a-z0-9_-]"
                ));
            }
            if preset(name).is_some() {
                return Err(format!(
                    "custom analyzer {name:?} shadows a built-in analyzer name"
                ));
            }
            check_def(name, def)?;
        }
        for (field, name) in [("title", &self.title), ("body", &self.body)] {
            if preset(name).is_none() && !self.analyzers.contains_key(name) {
                return Err(format!(
                    "unknown analyzer {name:?} for {field}; known: {}",
                    self.known_names()
                ));
            }
        }
        Ok(())
    }

    /// Lists the known analyzer names for error messages.
    fn known_names(&self) -> String {
        let mut names: Vec<&str> = PRESET_NAMES.to_vec();
        names.extend(self.analyzers.keys().map(String::as_str));
        names.join(", ")
    }

    /// Rejects unknown analyzer names, invalid tokens, regexes, n-grams, stop-word languages and
    /// compound dictionaries before anything is written or opened.
    pub fn validate(&self) -> Result<()> {
        self.check().map_err(Error::Invalid)
    }

    /// Parses a configuration JSON object (the payload of `analyzers-v1:...`) and validates it.
    pub fn from_json(json: &str) -> Result<AnalyzerConfig> {
        let config: AnalyzerConfig = serde_json::from_str(json)
            .map_err(|e| Error::Invalid(format!("analyzer config: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// The canonical JSON object for this configuration.
    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        Ok(serde_json::to_string(self)?)
    }

    /// The value to persist in the `spock.analyzer` table property.
    pub fn property_value(&self) -> Result<String> {
        self.validate()?;
        if self.is_legacy() {
            Ok(ANALYZER_VERSION.to_string())
        } else {
            Ok(format!("{CONFIG_PREFIX}{}", serde_json::to_string(self)?))
        }
    }

    /// Parses and validates the `spock.analyzer` table property. Every error is `Invalid` naming
    /// the property, so an unknown version is rejected as the legacy reader rejected `default-v2`.
    pub fn from_property(value: Option<&str>) -> Result<AnalyzerConfig> {
        let err = |why: String| Error::Invalid(format!("{ANALYZER_PROPERTY}: {why}"));
        let Some(value) = value else {
            return Err(err(format!(
                "missing; expected {ANALYZER_VERSION:?} or {CONFIG_PREFIX}<json>"
            )));
        };
        if value == ANALYZER_VERSION {
            return Ok(AnalyzerConfig::legacy());
        }
        let Some(json) = value.strip_prefix(CONFIG_PREFIX) else {
            return Err(err(format!(
                "{value:?} is not a known analyzer configuration (expected {ANALYZER_VERSION:?} or {CONFIG_PREFIX}<json>)"
            )));
        };
        let config: AnalyzerConfig =
            serde_json::from_str(json).map_err(|e| err(format!("invalid configuration: {e}")))?;
        config.check().map_err(err)?;
        Ok(config)
    }

    /// Builds the analyzer named `name` from the built-ins or the custom definitions.
    pub fn analyzer(&self, name: &str) -> Result<TextAnalyzer> {
        self.check().map_err(Error::Invalid)?;
        if name == ANALYZER_VERSION {
            // Keep the legacy pipeline statically built, bit-exact with existing segments.
            return Ok(crate::format::schema::analyzer());
        }
        let def = preset(name)
            .or_else(|| self.analyzers.get(name).cloned())
            .ok_or_else(|| Error::Invalid(format!("unknown analyzer {name:?}")))?;
        build_def(&def)
    }

    /// Registers every configured analyzer under the tokenizer name each field's schema records.
    /// Every index open or build calls this before any parse, write or token count.
    pub fn register(&self, index: &Index) -> Result<()> {
        self.validate()?;
        let mut names: BTreeSet<&str> = self.analyzers.keys().map(String::as_str).collect();
        names.insert(&self.title);
        names.insert(&self.body);
        for name in names {
            let analyzer = self.analyzer(name)?;
            index
                .tokenizers()
                .register(&self.tokenizer_name(name), analyzer);
        }
        Ok(())
    }

    /// Every analyzer name this configuration can resolve: the presets and all custom
    /// definitions.
    pub fn analyzer_names(&self) -> Vec<String> {
        let mut names: Vec<String> = PRESET_NAMES.iter().map(|n| (*n).to_string()).collect();
        names.extend(self.analyzers.keys().cloned());
        names
    }

    /// The analyzer name assigned to `field`, which must be `title` or `body`.
    pub fn field_analyzer(&self, field: &str) -> Result<&str> {
        match field {
            "title" => Ok(&self.title),
            "body" => Ok(&self.body),
            other => Err(Error::Invalid(format!(
                "unknown field {other:?}; valid fields: title, body"
            ))),
        }
    }

    /// Runs `input` through the named analyzer and returns its tokens with UTF-8 byte offsets
    /// and positions. The analyzer is built by [`AnalyzerConfig::analyzer`], the same pipeline
    /// that indexing and query construction use.
    pub fn analyze(&self, analyzer: &str, input: &str) -> Result<Vec<TokenInfo>> {
        self.validate()?;
        if preset(analyzer).is_none() && !self.analyzers.contains_key(analyzer) {
            return Err(Error::Invalid(format!(
                "unknown analyzer {analyzer:?}; known: {}",
                self.known_names()
            )));
        }
        let mut analyzer = self.analyzer(analyzer)?;
        let mut tokens = Vec::new();
        analyzer.token_stream(input).process(&mut |token| {
            tokens.push(TokenInfo {
                text: token.text.clone(),
                offset_from: token.offset_from,
                offset_to: token.offset_to,
                position: token.position,
                position_length: token.position_length,
            });
        });
        Ok(tokens)
    }

    /// Resolves either `field`'s configured analyzer or an explicit `analyzer` override (exactly
    /// one must be given) and analyzes `input`. The report records what was resolved: field,
    /// analyzer and tokenizer names, where the pipeline came from, and which stages use it.
    pub fn inspect(
        &self,
        field: Option<&str>,
        analyzer: Option<&str>,
        input: &str,
    ) -> Result<AnalysisReport> {
        self.validate()?;
        let (field, name, source) = match (field, analyzer) {
            (Some(field), None) => (
                Some(field.to_string()),
                self.field_analyzer(field)?.to_string(),
                AnalysisSource::Index,
            ),
            (None, Some(analyzer)) => (None, analyzer.to_string(), AnalysisSource::Override),
            _ => {
                return Err(Error::Invalid(
                    "specify exactly one of field or analyzer".to_string(),
                ));
            }
        };
        let tokens = self.analyze(&name, input)?;
        Ok(AnalysisReport {
            field,
            tokenizer: self.tokenizer_name(&name),
            analyzer: name,
            source,
            stage: AnalysisStage::IndexAndQuery,
            tokens,
        })
    }
}

/// One token produced by an analyzer: its text, UTF-8 byte offsets into the input, and
/// position metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TokenInfo {
    pub text: String,
    /// Byte offset of the first byte of the token in the input.
    pub offset_from: usize,
    /// Byte offset one past the last byte of the token in the input.
    pub offset_to: usize,
    pub position: usize,
    pub position_length: usize,
}

/// Where the analyzer pipeline used for an inspection came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AnalysisSource {
    /// The field's analyzer from the index's `spock.analyzer` configuration.
    Index,
    /// An explicitly requested analyzer override.
    Override,
}

/// The analysis stage or stages a resolved pipeline applies to. The persisted per-field
/// analyzer drives both indexing and query construction today, so they are reported together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AnalysisStage {
    /// The same pipeline serves index-time and query-time analysis.
    IndexAndQuery,
}

/// The resolved analyzer, its provenance, and the tokens it produced for an input.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AnalysisReport {
    /// The field whose configured analyzer was used; `None` for an explicit analyzer override.
    pub field: Option<String>,
    /// The analyzer name resolved.
    pub analyzer: String,
    /// The Tantivy tokenizer name the analyzer is registered under.
    pub tokenizer: String,
    /// Whether the analyzer came from the index configuration or an explicit override.
    pub source: AnalysisSource,
    /// Which analysis stages use this pipeline.
    pub stage: AnalysisStage,
    /// The tokens produced, in stream order.
    pub tokens: Vec<TokenInfo>,
}

/// Reads an index's persisted [`AnalyzerConfig`] from its table metadata without opening any
/// segments, so an empty index still resolves its analysis.
pub async fn index_config(index: &IndexRef) -> Result<AnalyzerConfig> {
    let store = index.store();
    let catalog = SpockCatalog::new(Root::from_store(store.clone()));
    let (_, table) = catalog.head(index).await?;
    let md = table.metadata();
    AnalyzerConfig::from_property(md.properties().get(ANALYZER_PROPERTY).map(String::as_str))
        .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
            other => other,
        })
}

/// Resolves the analyzer for `field` or an explicit `analyzer` override from an index's
/// persisted configuration and analyzes `input` with it. Only the index metadata is read, so
/// an empty index works.
pub async fn inspect_index(
    index: &IndexRef,
    field: Option<&str>,
    analyzer: Option<&str>,
    input: &str,
) -> Result<AnalysisReport> {
    index_config(index).await?.inspect(field, analyzer, input)
}

fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

fn check_def(name: &str, def: &AnalyzerDef) -> std::result::Result<(), String> {
    match &def.tokenizer {
        TokenizerDef::Simple | TokenizerDef::Whitespace | TokenizerDef::Raw => {}
        TokenizerDef::Regex { pattern } => RegexTokenizer::new(pattern)
            .map(|_| ())
            .map_err(|e| format!("analyzer {name:?}: regex tokenizer {pattern:?}: {e}"))?,
        TokenizerDef::Ngram {
            min_gram,
            max_gram,
            prefix_only,
        } => NgramTokenizer::new(*min_gram, *max_gram, *prefix_only)
            .map(|_| ())
            .map_err(|e| {
                format!("analyzer {name:?}: n-gram tokenizer ({min_gram}, {max_gram}): {e}")
            })?,
    }
    for (i, filter) in def.filters.iter().enumerate() {
        match filter {
            FilterDef::Lowercase | FilterDef::AsciiFolding | FilterDef::AlphaNumOnly => {}
            FilterDef::RemoveLong { limit } => {
                if *limit == 0 {
                    return Err(format!(
                        "analyzer {name:?}: filter {i} remove_long needs limit >= 1"
                    ));
                }
            }
            FilterDef::StopWords { language } => {
                if StopWordFilter::new(language.tantivy()).is_none() {
                    return Err(format!(
                        "analyzer {name:?}: filter {i} has no stop-word list for {language}"
                    ));
                }
            }
            FilterDef::StopWordsList { words } => {
                if words.is_empty() || words.iter().any(String::is_empty) {
                    return Err(format!(
                        "analyzer {name:?}: filter {i} stop_words_list needs non-empty words"
                    ));
                }
            }
            FilterDef::Stem { .. } => {}
            FilterDef::SplitCompoundWords { dictionary } => {
                if dictionary.is_empty() || dictionary.iter().any(String::is_empty) {
                    return Err(format!(
                        "analyzer {name:?}: filter {i} split_compound_words needs a non-empty dictionary"
                    ));
                }
                SplitCompoundWords::from_dictionary(dictionary).map_err(|e| {
                    format!("analyzer {name:?}: filter {i} split_compound_words: {e}")
                })?;
            }
        }
    }
    Ok(())
}

fn build_def(def: &AnalyzerDef) -> Result<TextAnalyzer> {
    let builder = match &def.tokenizer {
        TokenizerDef::Simple => TextAnalyzer::builder(SimpleTokenizer::default()).dynamic(),
        TokenizerDef::Whitespace => TextAnalyzer::builder(WhitespaceTokenizer::default()).dynamic(),
        TokenizerDef::Raw => TextAnalyzer::builder(RawTokenizer::default()).dynamic(),
        TokenizerDef::Regex { pattern } => TextAnalyzer::builder(
            RegexTokenizer::new(pattern)
                .map_err(|e| Error::Invalid(format!("regex tokenizer {pattern:?}: {e}")))?,
        )
        .dynamic(),
        TokenizerDef::Ngram {
            min_gram,
            max_gram,
            prefix_only,
        } => TextAnalyzer::builder(
            NgramTokenizer::new(*min_gram, *max_gram, *prefix_only).map_err(|e| {
                Error::Invalid(format!("n-gram tokenizer ({min_gram}, {max_gram}): {e}"))
            })?,
        )
        .dynamic(),
    };
    let mut builder: TextAnalyzerBuilder = builder;
    for filter in &def.filters {
        builder = match filter {
            FilterDef::Lowercase => builder.filter_dynamic(LowerCaser),
            FilterDef::RemoveLong { limit } => {
                builder.filter_dynamic(RemoveLongFilter::limit(*limit))
            }
            FilterDef::AsciiFolding => builder.filter_dynamic(AsciiFoldingFilter),
            FilterDef::StopWords { language } => {
                let filter = StopWordFilter::new(language.tantivy())
                    .ok_or_else(|| Error::Invalid(format!("no stop-word list for {language}")))?;
                builder.filter_dynamic(filter)
            }
            FilterDef::StopWordsList { words } => {
                builder.filter_dynamic(StopWordFilter::remove(words.clone()))
            }
            FilterDef::Stem { language } => {
                builder.filter_dynamic(Stemmer::new(language.tantivy()))
            }
            FilterDef::AlphaNumOnly => builder.filter_dynamic(AlphaNumOnlyFilter),
            FilterDef::SplitCompoundWords { dictionary } => {
                let filter = SplitCompoundWords::from_dictionary(dictionary.clone())
                    .map_err(|e| Error::Invalid(format!("split_compound_words: {e}")))?;
                builder.filter_dynamic(filter)
            }
        };
    }
    Ok(builder.build())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(analyzer: &mut TextAnalyzer, text: &str) -> Vec<String> {
        let mut out = vec![];
        analyzer
            .token_stream(text)
            .process(&mut |tok| out.push(tok.text.clone()));
        out
    }

    fn config(analyzer: &str) -> AnalyzerConfig {
        let c = AnalyzerConfig::new(analyzer, analyzer);
        c.validate().unwrap();
        c
    }

    #[test]
    fn presets_match_tantivy_and_legacy_keeps_40_byte_tokens() {
        let long40 = "a".repeat(40);
        let long41 = "b".repeat(41);
        let text = format!("Running-shoes THE cafe {long40} {long41}");
        let manager = tantivy::tokenizer::TokenizerManager::default();
        for name in ["default", "raw", "whitespace", "en_stem"] {
            let mut ours = config(name).analyzer(name).unwrap();
            let mut theirs = manager.get(name).unwrap();
            assert_eq!(
                tokens(&mut ours, &text),
                tokens(&mut theirs, &text),
                "preset {name} differs from Tantivy"
            );
        }
        let mut legacy = config("default-v1").analyzer("default-v1").unwrap();
        let legacy_tokens = tokens(&mut legacy, &text);
        assert!(legacy_tokens.contains(&long40), "{legacy_tokens:?}");
        assert!(!legacy_tokens.contains(&long41));
        let mut default = config("default").analyzer("default").unwrap();
        let default_tokens = tokens(&mut default, &text);
        assert!(!default_tokens.contains(&long40), "{default_tokens:?}");
        assert!(legacy_tokens.contains(&"running".to_string()));
    }

    #[test]
    fn custom_components_run_in_order() {
        let def = |tokenizer, filters| AnalyzerDef { tokenizer, filters };
        let build = |name: &str, def: AnalyzerDef| {
            let c = AnalyzerConfig::new("default-v1", name).with_analyzer(name, def);
            c.validate().unwrap();
            c.analyzer(name).unwrap()
        };

        let mut simple = build(
            "simple",
            def(
                TokenizerDef::Simple,
                vec![FilterDef::Lowercase, FilterDef::RemoveLong { limit: 4 }],
            ),
        );
        assert_eq!(tokens(&mut simple, "A bb CCC dddd"), ["a", "bb", "ccc"]);

        let mut regex = build(
            "re",
            def(
                TokenizerDef::Regex {
                    pattern: "[a-z]+".into(),
                },
                vec![FilterDef::Lowercase],
            ),
        );
        assert_eq!(tokens(&mut regex, "a1bc2d"), ["a", "bc", "d"]);

        let mut ngram = build(
            "ng",
            def(
                TokenizerDef::Ngram {
                    min_gram: 2,
                    max_gram: 3,
                    prefix_only: false,
                },
                vec![FilterDef::Lowercase],
            ),
        );
        assert_eq!(tokens(&mut ngram, "He"), ["he"]);
        assert_eq!(
            tokens(&mut ngram, "hello"),
            ["he", "hel", "el", "ell", "ll", "llo", "lo"]
        );

        let mut fold = build(
            "fold",
            def(
                TokenizerDef::Simple,
                vec![FilterDef::Lowercase, FilterDef::AsciiFolding],
            ),
        );
        assert_eq!(tokens(&mut fold, "Café"), ["cafe"]);

        let mut stop = build(
            "stop",
            def(
                TokenizerDef::Simple,
                vec![
                    FilterDef::Lowercase,
                    FilterDef::StopWords {
                        language: Language::English,
                    },
                    FilterDef::Stem {
                        language: Language::English,
                    },
                ],
            ),
        );
        assert_eq!(
            tokens(&mut stop, "The Running shoes are running"),
            ["run", "shoe", "run"]
        );

        let mut listed = build(
            "listed",
            def(
                TokenizerDef::Simple,
                vec![
                    FilterDef::Lowercase,
                    FilterDef::StopWordsList {
                        words: vec!["foo".into(), "bar".into()],
                    },
                ],
            ),
        );
        assert_eq!(tokens(&mut listed, "foo Baz bar"), ["baz"]);

        let mut alnum = build(
            "alnum",
            def(TokenizerDef::Whitespace, vec![FilterDef::AlphaNumOnly]),
        );
        assert_eq!(tokens(&mut alnum, "hello there 💣"), ["hello", "there"]);

        let mut compound = build(
            "compound",
            def(
                TokenizerDef::Simple,
                vec![FilterDef::SplitCompoundWords {
                    dictionary: vec!["dampf".into(), "schiff".into(), "fahrt".into()],
                }],
            ),
        );
        assert_eq!(
            tokens(&mut compound, "dampfschifffahrt"),
            ["dampf", "schiff", "fahrt"]
        );
    }

    #[test]
    fn validation_rejects_bad_configurations_early() {
        let bad = |c: AnalyzerConfig| {
            let err = c.validate().unwrap_err();
            assert!(matches!(err, Error::Invalid(_)), "{err}");
        };
        bad(AnalyzerConfig::new("nope", "default-v1"));
        bad(AnalyzerConfig::new("default-v1", "nope"));
        bad(AnalyzerConfig::legacy().with_analyzer(
            "default",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![],
            },
        ));
        bad(AnalyzerConfig::legacy().with_analyzer(
            "Bad Name",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![],
            },
        ));
        bad(AnalyzerConfig::legacy().with_analyzer(
            "re",
            AnalyzerDef {
                tokenizer: TokenizerDef::Regex {
                    pattern: "(".into(),
                },
                filters: vec![],
            },
        ));
        bad(AnalyzerConfig::legacy().with_analyzer(
            "ng",
            AnalyzerDef {
                tokenizer: TokenizerDef::Ngram {
                    min_gram: 3,
                    max_gram: 2,
                    prefix_only: false,
                },
                filters: vec![],
            },
        ));
        bad(AnalyzerConfig::new("default-v1", "x").with_analyzer(
            "x",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![FilterDef::StopWords {
                    language: Language::Arabic,
                }],
            },
        ));
        bad(AnalyzerConfig::new("default-v1", "y").with_analyzer(
            "y",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![FilterDef::RemoveLong { limit: 0 }],
            },
        ));
        bad(AnalyzerConfig::new("default-v1", "z").with_analyzer(
            "z",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![FilterDef::SplitCompoundWords { dictionary: vec![] }],
            },
        ));
    }

    #[test]
    fn property_encoding_is_versioned_and_canonical() {
        let legacy = AnalyzerConfig::legacy();
        assert_eq!(legacy.property_value().unwrap(), "default-v1");
        assert_eq!(
            AnalyzerConfig::from_property(Some("default-v1")).unwrap(),
            legacy
        );

        let custom = AnalyzerConfig::new("default-v1", "english").with_analyzer(
            "english",
            AnalyzerDef {
                tokenizer: TokenizerDef::Simple,
                filters: vec![
                    FilterDef::Lowercase,
                    FilterDef::Stem {
                        language: Language::English,
                    },
                ],
            },
        );
        let value = custom.property_value().unwrap();
        assert!(value.starts_with("analyzers-v1:"), "{value}");
        assert_eq!(AnalyzerConfig::from_property(Some(&value)).unwrap(), custom);
        assert_eq!(value, custom.property_value().unwrap());

        for bad in [
            None,
            Some("default-v2"),
            Some("analyzers-v2:{}"),
            Some("analyzers-v1:{not json"),
            Some("analyzers-v1:{\"title\":\"missing\",\"body\":\"default-v1\"}"),
        ] {
            let err = AnalyzerConfig::from_property(bad).unwrap_err();
            assert!(
                matches!(&err, Error::Invalid(m) if m.contains("spock.analyzer")),
                "{bad:?}: {err}"
            );
        }
        let json = custom.to_json().unwrap();
        assert_eq!(AnalyzerConfig::from_json(&json).unwrap(), custom);
    }
}
