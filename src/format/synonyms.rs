//! Durable query-time synonym dictionaries.
//!
//! An index records its dictionary in the Iceberg table property `spock.synonyms`:
//!
//! - The property absent means no dictionary (existing indexes keep their behaviour).
//! - `synonyms-v1:<json>` is a versioned [`SynonymConfig`]: directional `rules` (a phrase maps
//!   to a list of alternative phrases) and symmetric `groups` (every member expands to every
//!   other member). The JSON is canonical: `rules` is a `BTreeMap`, so the same dictionary
//!   always encodes to the same bytes.
//!
//! Rules are stored as text and normalized at query construction by the field's own analyzer,
//! so the match side and alternatives use the same tokenization, lowercasing, stop-word
//! removal and stemming as the indexed postings. Analysis is never applied at index time:
//! existing segments and postings are unchanged; changing the dictionary changes query
//! behaviour without reindexing.
//!
//! Validation rejects unknown versions, malformed or unknown JSON, empty phrases, empty rules
//! and groups, groups with fewer than two members or repeated members, a member in more than
//! one group, a rule or group that analyzes to no tokens under every index analyzer, a rule
//! that only expands to itself, and group members that normalize to the same tokens under an
//! index analyzer. Errors are `Error::Invalid` naming `spock.synonyms`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::format::analysis::AnalyzerConfig;
use crate::{Error, Result};

/// Prefix of a versioned synonym dictionary in the `spock.synonyms` property.
pub const SYNONYMS_PREFIX: &str = "synonyms-v1:";
/// Table property that records the query-time synonym dictionary.
pub const SYNONYMS_PROPERTY: &str = "spock.synonyms";

/// A query-time synonym dictionary: directional phrase rules and symmetric equivalence groups.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SynonymConfig {
    /// Directional mappings: the analyzed input phrase maps to each listed alternative phrase.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rules: BTreeMap<String, Vec<String>>,
    /// Equivalence groups: every member expands to every other member of the group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<Vec<String>>,
}

impl SynonymConfig {
    /// An empty dictionary (the default for an index without `spock.synonyms`).
    pub fn new() -> SynonymConfig {
        SynonymConfig::default()
    }

    /// Adds a directional rule `from` -> each phrase in `to`.
    #[must_use]
    pub fn with_rule<I, S>(mut self, from: impl Into<String>, to: I) -> SynonymConfig
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.rules
            .insert(from.into(), to.into_iter().map(Into::into).collect());
        self
    }

    /// Adds an equivalence group.
    #[must_use]
    pub fn with_group<I, S>(mut self, members: I) -> SynonymConfig
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.groups
            .push(members.into_iter().map(Into::into).collect());
        self
    }

    /// Whether the dictionary has no rules and no groups.
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty() && self.groups.is_empty()
    }

    fn check_structural(&self) -> std::result::Result<(), String> {
        for (from, alternatives) in &self.rules {
            if from.trim().is_empty() {
                return Err("a rule match phrase must not be empty".to_string());
            }
            if alternatives.is_empty() {
                return Err(format!(
                    "rule {from:?} needs at least one alternative phrase"
                ));
            }
            for alt in alternatives {
                if alt.trim().is_empty() {
                    return Err(format!("rule {from:?} has an empty alternative phrase"));
                }
            }
        }
        let mut seen_members: BTreeSet<&str> = BTreeSet::new();
        for (i, group) in self.groups.iter().enumerate() {
            if group.len() < 2 {
                return Err(format!(
                    "group {} needs at least two members (a single member is self-referencing)",
                    i + 1
                ));
            }
            let mut local: BTreeSet<&str> = BTreeSet::new();
            for member in group {
                if member.trim().is_empty() {
                    return Err(format!("group {} has an empty member", i + 1));
                }
                if !local.insert(member.as_str()) {
                    return Err(format!(
                        "group {} repeats member {member:?} (self-referencing)",
                        i + 1
                    ));
                }
                if !seen_members.insert(member.as_str()) {
                    return Err(format!(
                        "group {} repeats member {member:?} from another group (cyclic groups)",
                        i + 1
                    ));
                }
            }
        }
        Ok(())
    }

    fn prop_err(why: impl fmt::Display) -> Error {
        Error::Invalid(format!("{SYNONYMS_PROPERTY}: {why}"))
    }

    /// Rejects empty phrases and rules and invalid groups before anything is written or opened.
    pub fn validate(&self) -> Result<()> {
        self.check_structural().map_err(Self::prop_err)
    }

    /// Validates the dictionary against the index's field analyzers.
    ///
    /// Each rule's match phrase and at least one alternative must analyze to tokens under at
    /// least one of the `title`/`body` analyzers, and a rule must have an alternative that
    /// differs from its match side after analysis. A group member must analyze to tokens under
    /// at least one field analyzer, and two members of a group must not normalize to the same
    /// token sequence under an index analyzer.
    pub fn validate_against(&self, analyzers: &AnalyzerConfig) -> Result<()> {
        self.validate()?;
        analyzers.validate()?;
        let names = [analyzers.title.as_str(), analyzers.body.as_str()];
        let analyze = |name: &str, phrase: &str| -> Result<Vec<String>> {
            Ok(analyzers
                .analyze(name, phrase)?
                .into_iter()
                .map(|t| t.text)
                .collect())
        };
        for (from, alternatives) in &self.rules {
            let mut match_any = false;
            let mut alt_any = false;
            let mut useful = false;
            for name in names {
                let from_tokens = analyze(name, from)?;
                if !from_tokens.is_empty() {
                    match_any = true;
                }
                for alt in alternatives {
                    let alt_tokens = analyze(name, alt)?;
                    if !alt_tokens.is_empty() {
                        alt_any = true;
                        if alt_tokens != from_tokens {
                            useful = true;
                        }
                    }
                }
            }
            if !match_any {
                return Err(Self::prop_err(format!(
                    "rule {from:?} analyzes to no tokens under the index analyzers"
                )));
            }
            if !alt_any {
                return Err(Self::prop_err(format!(
                    "rule {from:?} has no alternative that analyzes to tokens under the index analyzers"
                )));
            }
            if !useful {
                return Err(Self::prop_err(format!(
                    "rule {from:?} expands only to itself after analysis"
                )));
            }
        }
        for (i, group) in self.groups.iter().enumerate() {
            let mut any_tokens = false;
            for name in names {
                let mut normalized: Vec<(&str, Vec<String>)> = vec![];
                for member in group {
                    let tokens = analyze(name, member)?;
                    if !tokens.is_empty() {
                        any_tokens = true;
                    }
                    normalized.push((member.as_str(), tokens));
                }
                for a in 0..normalized.len() {
                    if normalized[a].1.is_empty() {
                        continue;
                    }
                    for b in a + 1..normalized.len() {
                        if normalized[b].1.is_empty() {
                            continue;
                        }
                        if normalized[a].1 == normalized[b].1 {
                            return Err(Self::prop_err(format!(
                                "group {} members {:?} and {:?} normalize to the same tokens under analyzer {name:?}",
                                i + 1,
                                normalized[a].0,
                                normalized[b].0
                            )));
                        }
                    }
                }
            }
            if !any_tokens {
                return Err(Self::prop_err(format!(
                    "group {} analyzes to no tokens under the index analyzers",
                    i + 1
                )));
            }
        }
        Ok(())
    }

    /// Parses a dictionary JSON object (the payload of `synonyms-v1:...`) and validates it.
    pub fn from_json(json: &str) -> Result<SynonymConfig> {
        let config: SynonymConfig = serde_json::from_str(json)
            .map_err(|e| Self::prop_err(format!("invalid configuration: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// The canonical JSON object for this dictionary.
    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        Ok(serde_json::to_string(self)?)
    }

    /// The value to persist in the `spock.synonyms` table property; `None` for an empty
    /// dictionary (the property is omitted).
    pub fn property_value(&self) -> Result<Option<String>> {
        self.validate()?;
        if self.is_empty() {
            Ok(None)
        } else {
            Ok(Some(format!(
                "{SYNONYMS_PREFIX}{}",
                serde_json::to_string(self)?
            )))
        }
    }

    /// Parses and validates the `spock.synonyms` table property. An absent property is the
    /// empty dictionary; every error is `Invalid` naming `spock.synonyms`, so an unknown
    /// version is rejected like an unknown `spock.analyzer` version.
    pub fn from_property(value: Option<&str>) -> Result<SynonymConfig> {
        let Some(value) = value else {
            return Ok(SynonymConfig::default());
        };
        let Some(json) = value.strip_prefix(SYNONYMS_PREFIX) else {
            return Err(Self::prop_err(format!(
                "{value:?} is not a known synonym dictionary (expected {SYNONYMS_PREFIX}<json>)"
            )));
        };
        let config: SynonymConfig = serde_json::from_str(json)
            .map_err(|e| Self::prop_err(format!("invalid configuration: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// Analyzes `phrase` with the analyzer of `field` (`title` or `body`) in `analyzers`.
    /// Used by tests and callers that want to preview normalization.
    pub fn normalize(
        &self,
        analyzers: &AnalyzerConfig,
        field: &str,
        phrase: &str,
    ) -> Result<Vec<String>> {
        let name = analyzers.field_analyzer(field)?;
        Ok(analyzers
            .analyze(name, phrase)?
            .into_iter()
            .map(|t| t.text)
            .collect())
    }
}
