//! Query-time synonym expansion over a field's analyzed token sequence.
//!
//! The dictionary ([`crate::format::synonyms::SynonymConfig`]) is normalized per text field
//! at query construction with that field's analyzer, so the match side and alternatives use the
//! same tokenization, stop-word handling and stemming as the indexed postings. Expansion only
//! adds terms to the query; index-time analysis and existing segments are untouched.
//!
//! Directional rules and equivalence groups are resolved by scanning the analyzed query
//! tokens left to right and taking the longest matching rule at each position. A matched span
//! is replaced by one alternative path at a time; alternatives are not re-expanded (one pass),
//! which makes rules deterministic and non-cyclic.
//!
//! Two bounded query shapes are built:
//! - A phrase (native text literal, DSL `match_phrase`/`match_phrase_prefix`) becomes the
//!   union of paths: the original phrase and every path with one matched span replaced by an
//!   alternative. Each path is a `PhraseQuery` (or a `TermQuery` for one token) with the
//!   analyzer's relative offsets preserved, so an expanded phrase still rejects an intervening
//!   word and a stop-word gap stays a gap. Different paths are combined with
//!   `DisjunctionMaxQuery` (tie-breaker 0): a document scores the best matching path, never the
//!   sum of several paths.
//! - A `match` (DSL `match`/`multi_match`) expands slot by slot. Each token or multi-token
//!   matched span is a slot; the slot's query is the disjunction (`DisjunctionMaxQuery`) of its
//!   original path and alternatives (a multi-token path is a `PhraseQuery`). Slots are `Should`
//!   for `operator: or` and `Must` for `operator: and`, so under AND every slot stays required
//!   while its alternatives stay optional within the slot. Within a slot the best alternative
//!   scores; across slots a matching `BooleanQuery` sums the slot scores.
//!
//! Expansion is bounded: at most [`MAX_SYNONYM_ALTERNATIVES`] alternative paths per matched
//! span and at most [`MAX_SYNONYM_PATHS`] paths per field literal/phrase. Alternatives are
//! deduplicated against the original path and each other, and excess alternatives or paths are
//! dropped deterministically in rule declaration order (directional rules in `BTreeMap` key
//! order, then groups in listed order, alternatives in listed order).

use std::collections::BTreeMap;

use tantivy::Index;
use tantivy::query::{
    BooleanQuery, DisjunctionMaxQuery, EmptyQuery, Occur, PhraseQuery, Query, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Term};

use crate::Result;
use crate::format::synonyms::SynonymConfig;

/// Maximum distinct alternative paths retained for one matched term/span.
pub const MAX_SYNONYM_ALTERNATIVES: usize = 8;
/// Maximum paths (the original plus alternatives) generated for one phrase/literal.
pub const MAX_SYNONYM_PATHS: usize = 16;

/// The analyzed tokens of `text` under `field`'s registered analyzer: `(position, text)`.
pub(crate) fn analyzed_tokens(
    index: &Index,
    field: Field,
    text: &str,
) -> Result<Vec<(usize, String)>> {
    let mut analyzer = index.tokenizer_for_field(field)?;
    let mut tokens = Vec::new();
    analyzer.token_stream(text).process(&mut |tok| {
        tokens.push((tok.position, tok.text.clone()));
    });
    Ok(tokens)
}

/// One slot of a analyzed query sequence: its original token path and its alternatives, all
/// with positions relative to the start of the slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SlotGroup {
    pub original: Vec<(usize, String)>,
    pub alternatives: Vec<Vec<(usize, String)>>,
}

/// Normalized rules for one field.
#[derive(Clone, Debug, Default)]
struct FieldSynonyms {
    rules: BTreeMap<Vec<String>, Vec<Vec<(usize, String)>>>,
    max_match_len: usize,
}

/// The compiled query-time dictionary for the two text fields.
#[derive(Clone, Debug)]
pub(crate) struct ResolvedSynonyms {
    title_field: Field,
    body_field: Field,
    title: FieldSynonyms,
    body: FieldSynonyms,
}

impl Default for ResolvedSynonyms {
    fn default() -> ResolvedSynonyms {
        ResolvedSynonyms {
            title_field: Field::from_field_id(u32::MAX),
            body_field: Field::from_field_id(u32::MAX),
            title: FieldSynonyms::default(),
            body: FieldSynonyms::default(),
        }
    }
}

impl ResolvedSynonyms {
    /// Compiles `config` for `title` and `body` using `analyze(field, phrase)` to normalize
    /// every rule phrase with the field's analyzer.
    pub(crate) fn compile<F>(
        config: &SynonymConfig,
        title_field: Field,
        body_field: Field,
        mut analyze: F,
    ) -> Result<ResolvedSynonyms>
    where
        F: FnMut(Field, &str) -> Result<Vec<(usize, String)>>,
    {
        let title = compile_field(config, title_field, &mut analyze)?;
        let body = compile_field(config, body_field, &mut analyze)?;
        Ok(ResolvedSynonyms {
            title_field,
            body_field,
            title,
            body,
        })
    }

    /// An empty dictionary that expands nothing.
    pub(crate) fn empty() -> ResolvedSynonyms {
        ResolvedSynonyms::default()
    }

    fn field(&self, field: Field) -> Option<&FieldSynonyms> {
        if field == self.title_field {
            Some(&self.title)
        } else if field == self.body_field {
            Some(&self.body)
        } else {
            None
        }
    }

    /// Whether any rule applies to `tokens` on `field`.
    pub(crate) fn matches(&self, field: Field, tokens: &[(usize, String)]) -> bool {
        let Some(rules) = self.field(field) else {
            return false;
        };
        rules
            .expand_slots(tokens)
            .iter()
            .any(|g| !g.alternatives.is_empty())
    }

    /// Expands `tokens` of `field` into phrase paths with absolute positions. The first path
    /// is always the original token sequence; when no rule applies the result is just that
    /// one path.
    pub(crate) fn expand_paths(
        &self,
        field: Field,
        tokens: &[(usize, String)],
    ) -> Vec<Vec<(usize, String)>> {
        if tokens.is_empty() {
            return vec![];
        }
        let Some(rules) = self.field(field) else {
            return vec![tokens.to_vec()];
        };
        let groups = rules.expand_slots(tokens);
        if !groups.iter().any(|g| !g.alternatives.is_empty()) {
            return vec![tokens.to_vec()];
        }
        let mut paths: Vec<Vec<(usize, String)>> = vec![vec![]];
        let mut shifts: Vec<isize> = vec![0];
        let mut idx = 0usize;
        for group in &groups {
            let orig_tokens = &tokens[idx..idx + group.original.len()];
            let orig_first = orig_tokens[0].0 as isize;
            let orig_last_rel = group
                .original
                .last()
                .expect("slot has at least one token")
                .0 as isize;
            let mut options: Vec<&[(usize, String)]> = Vec::new();
            options.push(&group.original);
            for alt in &group.alternatives {
                options.push(alt);
            }
            let mut new_paths = Vec::new();
            let mut new_shifts = Vec::new();
            'options: for (path, shift) in paths.iter().zip(shifts.iter()) {
                for option in &options {
                    if new_paths.len() >= MAX_SYNONYM_PATHS {
                        break 'options;
                    }
                    let base = orig_first + shift;
                    let mut out = path.clone();
                    for (rel, text) in option.iter() {
                        let pos = base + *rel as isize;
                        let pos = usize::try_from(pos).expect("expanded position is non-negative");
                        out.push((pos, text.clone()));
                    }
                    let option_last_rel =
                        option.last().expect("path has at least one token").0 as isize;
                    new_shifts.push(shift + (option_last_rel - orig_last_rel));
                    new_paths.push(out);
                }
            }
            paths = new_paths;
            shifts = new_shifts;
            idx += group.original.len();
        }
        if paths.is_empty() {
            vec![tokens.to_vec()]
        } else {
            paths
        }
    }

    /// Builds a DSL `match` query for `tokens` of `field`. `None` when `tokens` is empty.
    pub(crate) fn build_match_query(
        &self,
        field: Field,
        tokens: &[(usize, String)],
        and: bool,
    ) -> Option<Box<dyn Query>> {
        if tokens.is_empty() {
            return None;
        }
        let groups = match self.field(field) {
            Some(rules) => rules.expand_slots(tokens),
            None => tokens
                .iter()
                .map(|(_, text)| SlotGroup {
                    original: vec![(0, text.clone())],
                    alternatives: vec![],
                })
                .collect(),
        };
        // Repeated identical slots count once, matching the unexpanded match behavior.
        let mut unique: Vec<SlotGroup> = Vec::new();
        for group in groups {
            if !unique.contains(&group) {
                unique.push(group);
            }
        }
        let mut slot_queries: Vec<Box<dyn Query>> = Vec::new();
        for group in &unique {
            let mut alternatives: Vec<Box<dyn Query>> = Vec::new();
            alternatives.push(relative_path_query(field, &group.original));
            for alt in &group.alternatives {
                alternatives.push(relative_path_query(field, alt));
            }
            let q: Box<dyn Query> = if alternatives.len() == 1 {
                alternatives.pop().expect("one alternative")
            } else {
                Box::new(DisjunctionMaxQuery::new(alternatives))
            };
            slot_queries.push(q);
        }
        if slot_queries.len() == 1 {
            return slot_queries.pop();
        }
        let occur = if and { Occur::Must } else { Occur::Should };
        Some(Box::new(BooleanQuery::new(
            slot_queries.into_iter().map(|q| (occur, q)).collect(),
        )))
    }
}

impl FieldSynonyms {
    fn expand_slots(&self, tokens: &[(usize, String)]) -> Vec<SlotGroup> {
        if tokens.is_empty() {
            return vec![];
        }
        if self.rules.is_empty() {
            return tokens
                .iter()
                .map(|(_, text)| SlotGroup {
                    original: vec![(0, text.clone())],
                    alternatives: vec![],
                })
                .collect();
        }
        let texts: Vec<String> = tokens.iter().map(|(_, t)| t.clone()).collect();
        let mut groups = Vec::new();
        let mut i = 0usize;
        while i < texts.len() {
            let max_len = self.max_match_len.min(texts.len() - i);
            let mut chosen_len: Option<usize> = None;
            for len in (1..=max_len).rev() {
                if self.rules.contains_key(&texts[i..i + len]) {
                    chosen_len = Some(len);
                    break;
                }
            }
            if let Some(len) = chosen_len {
                let alts = &self.rules[&texts[i..i + len]];
                let base = tokens[i].0;
                let original: Vec<(usize, String)> = tokens[i..i + len]
                    .iter()
                    .map(|(pos, text)| (*pos - base, text.clone()))
                    .collect();
                let mut alternatives: Vec<Vec<(usize, String)>> = Vec::new();
                for alt in alts {
                    if alternatives.len() >= MAX_SYNONYM_ALTERNATIVES {
                        break;
                    }
                    if alt == &original || alternatives.contains(alt) {
                        continue;
                    }
                    alternatives.push(alt.clone());
                }
                groups.push(SlotGroup {
                    original,
                    alternatives,
                });
                i += len;
            } else {
                groups.push(SlotGroup {
                    original: vec![(0, texts[i].clone())],
                    alternatives: vec![],
                });
                i += 1;
            }
        }
        groups
    }
}

fn relative_positions(mut tokens: Vec<(usize, String)>) -> Vec<(usize, String)> {
    if let Some((first, _)) = tokens.first() {
        let base = *first;
        for (pos, _) in &mut tokens {
            *pos -= base;
        }
    }
    tokens
}

fn compile_field<F>(config: &SynonymConfig, field: Field, analyze: &mut F) -> Result<FieldSynonyms>
where
    F: FnMut(Field, &str) -> Result<Vec<(usize, String)>>,
{
    let mut rules: BTreeMap<Vec<String>, Vec<Vec<(usize, String)>>> = BTreeMap::new();
    let mut add = |match_tokens: Vec<String>, alt: Vec<(usize, String)>| {
        if match_tokens.is_empty() || alt.is_empty() {
            return;
        }
        let entry = rules.entry(match_tokens).or_default();
        if !entry.contains(&alt) {
            entry.push(alt);
        }
    };
    for (from, alternatives) in &config.rules {
        let from_tokens = analyze(field, from)?;
        if from_tokens.is_empty() {
            continue;
        }
        let match_tokens: Vec<String> = from_tokens.iter().map(|(_, t)| t.clone()).collect();
        for alt in alternatives {
            let alt_tokens = analyze(field, alt)?;
            if alt_tokens.is_empty() {
                continue;
            }
            add(match_tokens.clone(), relative_positions(alt_tokens));
        }
    }
    for group in &config.groups {
        let mut analyzed: Vec<Vec<(usize, String)>> = Vec::new();
        for member in group {
            analyzed.push(analyze(field, member)?);
        }
        for i in 0..group.len() {
            if analyzed[i].is_empty() {
                continue;
            }
            let match_tokens: Vec<String> = analyzed[i].iter().map(|(_, t)| t.clone()).collect();
            for (j, tokens) in analyzed.iter().enumerate() {
                if i == j || tokens.is_empty() {
                    continue;
                }
                add(match_tokens.clone(), relative_positions(tokens.clone()));
            }
        }
    }
    let max_match_len = rules.keys().map(Vec::len).max().unwrap_or(0);
    Ok(FieldSynonyms {
        rules,
        max_match_len,
    })
}

fn relative_path_query(field: Field, path: &[(usize, String)]) -> Box<dyn Query> {
    if path.len() == 1 {
        return Box::new(TermQuery::new(
            Term::from_field_text(field, &path[0].1),
            IndexRecordOption::WithFreqs,
        ));
    }
    let terms: Vec<(usize, Term)> = path
        .iter()
        .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
        .collect();
    Box::new(PhraseQuery::new_with_offset(terms))
}

/// Builds the disjunction of phrase paths: each path is a `PhraseQuery` (or `TermQuery` for
/// one token) and multiple paths are a `DisjunctionMaxQuery` with tie-breaker 0.
pub(crate) fn build_phrase_union(
    field: Field,
    paths: &[Vec<(usize, String)>],
    slop: u32,
) -> Box<dyn Query> {
    let mut queries: Vec<Box<dyn Query>> = Vec::new();
    let mut seen: Vec<&Vec<(usize, String)>> = Vec::new();
    for path in paths {
        if path.is_empty() || seen.contains(&path) {
            continue;
        }
        seen.push(path);
        if path.len() == 1 {
            queries.push(Box::new(TermQuery::new(
                Term::from_field_text(field, &path[0].1),
                IndexRecordOption::WithFreqs,
            )));
        } else {
            let terms: Vec<(usize, Term)> = path
                .iter()
                .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
                .collect();
            queries.push(Box::new(PhraseQuery::new_with_offset_and_slop(terms, slop)));
        }
    }
    match queries.len() {
        0 => Box::new(EmptyQuery),
        1 => queries.pop().expect("one query"),
        _ => Box::new(DisjunctionMaxQuery::new(queries)),
    }
}
