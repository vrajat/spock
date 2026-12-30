# Text analysis progress

Entries are newest first. Each heading names the date, the kind of entry, and the commit it describes as `branch@sha`, with `+ uncommitted` when it covers changes not yet committed. Reviews cite the commit they reviewed. When a later entry overturns an earlier one, mark the earlier one `Superseded by <heading>` instead of editing its findings.

Acceptance criteria are canonical on the child issues (#15, #14, #12, #13, #11); the interface contract and ownership table live in [DESIGN.md](DESIGN.md).

## 2026-12-30 #11 merged as 562b38c: all five children done

The defect round landed at `3e74ad7` — the slop-with-synonyms tests natively (`body:"red sneakers"~1`) and via DSL (`match_phrase` slop), against explicit `DisjunctionMaxQuery(PhraseQuery(red@0, sneaker@1), PhraseQuery(red@0, run@1, shoe@2))` references at slop 0 and 1, asserting the intervening-word match arrives only through the expanded path; the composition documented in `docs/QUERY-SYNTAX.md` and the TRD; `parse_filter`'s doc comment restored; the create-on-existing precedence documented in the TRD and the website page. The manager verified the delta (5 files, +98/−8, all owned) and the `synonyms` suite 14/14 on the new head. Squash-merged as `562b38c`; issue #11 auto-closed.

**All five children of #10 are merged and closed:** #15 → `639cf8a` (PR #17), #12 → `46230d0` (PR #16), #14 → `f3fa14a` (PR #19), #13 → `a8cd64a` (PR #20), #11 → `562b38c` (PR #21). Each merge carries an independent lead review on its thread with the full `make check` re-run; every review's accepted nits were fixed either in-PR (defect rounds) or in post-merge polish commits (`4b1f83d`, `b1995a0`).

Running: the final integrated `make check` over main@562b38c, detached against session-server restarts. Written with this entry, uncommitted: `docs/CAPABILITIES.md`, the consolidated Tantivy 0.27 capability matrix the parent's done-when requires (analyzers, native syntax and parser settings, DSL mappings, synonyms, each with behavior and explicit errors). Next: on a green gate, commit the matrix and records, push, post the final acceptance summary on #10 with evidence per done-when item, close the parent, and retire the five wave worktrees.

Superseded by "#10 closed — project complete": the gate passed (`MAKE_CHECK_EXIT=0`, log `/tmp/opencode/final-gate.log`) and the closing sequence ran to completion.

## 2026-12-30 #10 closed — project complete

The final integrated `make check` over main@562b38c passed (`/tmp/opencode/final-gate.log`). The consolidated capability matrix is committed as `docs/CAPABILITIES.md`; the final acceptance summary with per-done-when evidence is posted on #10 and the parent is closed. All five children merged with independent lead reviews; every accepted review nit was fixed either in a defect round or a post-merge polish commit; the motivating case (`run` matching indexed `Running-shoes` through native syntax, the DSL, and a configured synonym, with `spock analyze` explaining the token streams) is pinned by tests in all three surfaces.

Evidence map for the parent's done-when: the matrix — `docs/CAPABILITIES.md`; selection/inspection/persistence — #15 (`639cf8a`, old-binary `default-v1` bit-exactness under `/tmp/opencode/review-pr17/`, regenerable with `parity.sh`) and #14 (`f3fa14a`); reference comparisons with cold coverage — each child's parity suites against `tests/common/mod.rs`'s in-memory `Reference` plus the cold `sync == 0` assertions in `tests/{query_parser,opensearch,synonyms}.rs`; one-way and multi-word synonym behavior on both entry points against explicit Tantivy query trees — #11 (`562b38c`, review threads on PR #21).

Open for the maintainer, recorded here and on the parent's closing comment: real S3/MinIO measurements of the new warm paths (tests use the repo's standard `file://` + zero-read proxy), `search_timed` without `ParserOptions`, per-field synonym scoping, an HTTP write path for dictionary updates, and the pre-existing issue #18 cache-test flake.



## 2026-12-30 #11 under review: PR #21 clean at 9989e2f, one coverage gap in fix

The #11 builder (resumed once after a silent mid-task exhaustion, same pattern as #15/#12) delivered PR #21 at head `9989e2ff61b54e0f866a440e20e9d214810cdec8` (base `788f8ce`, 16 files, 3029 insertions): `spock.synonyms` = absent or `synonyms-v1:<json>` with directional rules and symmetric groups, validation to `Invalid` naming the property, per-field query-time normalization through the field's analyzer, `Writer::set_synonyms` rewriting only metadata, DisMax tie-breaker-0 scoring for same-position alternatives and phrase path unions, bounds 8 alternatives/span and 16 paths/literal with deterministic truncation, and expansion for native, `match`, `match_phrase`, `match_phrase_prefix`, `multi_match` with per-path warmed prefix ranges.

Lead review (session `ses_d3bd59656ffexXrQhEdt2cIJFr`): **no Critical**; `make check` re-run EXIT:0 and the targeted suites green (13/13, 23/23, 5/5, 15/15); the motivating example reproduced through a fresh CLI index; hand-corrupted property values rejected with today's `Invalid`-shaped error. The hard probes held: without a dictionary the native path uses the parser's query bit-for-bit (#12's contracts intact), and with one the spock-built leaves were compared line-by-line against tantivy 0.27's converter; every synonym behavior carries the cold sync-zero assertion including multi-token phrase alternatives across two segments with deletes; `set_synonyms` commits only metadata + root CAS; bounds, scoring parity (rank-by-rank, 1e-5, max-not-sum asserted), stop-word gaps, stemming order and dedup all pinned. Review posted as [PR #21 comment 597](https://git.alum.rkvv.in/RKVV/spock/pulls/21#issuecomment-597) (own id recorded).

Findings sent back to the builder as a narrow defect round: **Major (coverage, not a code defect)** — slop with synonyms is supported but untested and the composition undocumented (each expanded path keeps the requested slop; add the `"red sneakers"~1` matches-intervening-word test natively and via DSL with an explicit reference construction, plus doc sentences); **nits** — a misplaced doc comment on `read_text`, and one doc sentence for the intended create-on-existing precedence (`Invalid` naming `set_synonyms`, mirroring analyzer immutability). Unverified by review: `^boost` with an expanding literal, the HTTP surface beyond the shared translate path, concurrent `set_synonyms` races, real S3/MinIO.

Next: verify the fix on its new head, then squash-merge PR #21 and close #11; then the parent's remaining deliverables — the consolidated Tantivy capability matrix across #15/#12/#13, and the final acceptance pass against #10's done-when.


## 2026-12-30 #13 merged as a8cd64a: PR #20 reviewed clean; wave-2 polish applied

Lead review (session `ses_d3c10da71ffea8QJkQGvbxNzyv`) of head `ae0f2d2`: **no Critical, no Major**. `make check` green in one shot (the issue-#18 flake did not occur); `opensearch` 22/22, `query_parser` 5/5 (#12's tests untouched), `cold` 15/15. The probes that matter all held: every new mapping is warm-or-rejected per `check_cold_dsl` on genuinely cold readers with multi-segment fixtures (including a 1000-doc two-segment case whose random terms span dictionary blocks); `match_phrase_prefix`'s warm limit exactly follows the configured `max_expansions` (cap-2 test end-to-end); the additive `search.rs` helpers reuse #12's `SpockQuery` warm plan with the composition hazard checked (one wrap, one shared ranges vec); scoring verified against Tantivy 0.27, Lucene 9's `BooleanWeight`, and the ES msm docs, with score parity against both the reference and the equivalent native request; the standalone-`fuzzy` unknown-query fixture contract preserved. Review posted as [PR #20 comment 570](https://git.alum.rkvv.in/RKVV/spock/pulls/20#issuecomment-570) (own id recorded); squash-merged as `a8cd64a`; issue #13 auto-closed.

Eight nits from that review plus three from PR #19's are resolved in a manager polish pass on main (uncommitted with this entry): direct tests for the `analyzer`-override 400 on `match` and `multi_match`; `multi_match` `zero_terms_query` (a single 41-byte token yields zero tokens on both fields — title by the legacy boundary, body by the english pipeline's identical length filter); all-unbounded `range` → `EmptyQuery` with native `title:[* TO *]` parity; negative-integer msm (`-1` of 3 → 2); the `should`+`must_not`-only default msm of 1; `literal_warm` now calls `prefix_bounds` instead of duplicating it; the `term_set_query` comment states the real rationale (score parity — warming is identical either way); the website page records `tie_breaker`'s enforced 0..=1 range and the deliberate `match_phrase_prefix`/analyzer-override deviations from OpenSearch; the TRD analyze example carries address flags and records the intended `spock.format` asymmetry of the metadata-only analyze path. Consciously accepted, not changed: `AnalyzerConfig::analyze`'s redundant triple validation (harmless on a report API); over-warm exclusion is by code structure only; semantics verified against Lucene 9/ES docs/Tantivy source rather than a live OpenSearch.

Running: integrated `make check` over main with the polish (`/tmp/opencode/integrated-check-wave2.log`). Next: commit the polish and records, push, then wave 3 — #11 (query-time synonyms), the last child, building on #13's DSL surface and #12's execution support.


## 2026-12-30 #14 merged as f3fa14a: PR #19 reviewed clean

Lead review (session `ses_d3c2747ffffeXEqZZBwic7c4S0`) of head `b529ba73`: **no Critical, no Major**. `make check` green (the first attempt hit only the documented issue-#18 cache-test flake, which passes in isolation; this PR touches no cache code); the TRD example reproduced verbatim through a rebuilt binary on a create-only index (`title` → `running`/`shoes` under `default-v1`, `body` → `run`/`shoe` under `en_stem`, override reporting `field: null`, `source: "override"`). The metadata-only path mirrors `maintainer::info` (two GETs, no segment opened) and rejects a corrupted `spock.analyzer` with the reader's byte-identical `Invalid` error; inspection builds its pipeline through the same `AnalyzerConfig::analyzer` construction that `register` uses, so the token output is the indexing/query pipeline by construction; the parity tests compare against Tantivy's own registered tokenizers with position semantics checked against the vendored source. Review posted as [PR #19 comment 554](https://git.alum.rkvv.in/RKVV/spock/pulls/19#issuecomment-554) (own id recorded); squash-merged as `f3fa14a`; issue #14 auto-closed via the PR body's closing keyword.

Three nits accepted for a post-merge touch-up (non-blocking): `AnalyzerConfig::analyze` validates up to three times per report; `index_config` does not check `spock.format` as the reader does (record the asymmetry in the TRD if intended); the TRD's one-line override example omits the address flags the full commands carry. Unverified: `s3://` roots for `analyze` (same metadata read as `info`, no storage code changed); no automated test pins a `position_length > 1` case (no current configuration produces one; a CLI probe confirmed the report surfaces Tantivy's own values).

Running: the #13 DSL engineer (`ses_d3c3f7217ffehB1gvkOmFI8AAr`, worktree `dsl`, base `e958f2c`) is still building; its PR gets the second review slot, then merges (file sets disjoint; possible trivial `docs/TASKS.md` EOF append-order resolution at its squash-merge). The PR-19 watcher is retiring as its PR closed. After #13: #11 (synonyms, wave 3), the consolidated capability matrix, and the parent's final acceptance.


## 2026-12-30 wave 1 verified, records consolidated: main@46230d0 + uncommitted

The integrated `make check` on merged main passed (`MAKE_CHECK_EXIT=0`, log `/tmp/opencode/integrated-check-2.log`; the first attempt was killed by a harness shell reset two minutes in and re-ran clean). Wave 1 is complete: #15 merged as `639cf8a` (PR #17), #12 merged as `46230d0` (PR #16), both issues closed with evidence.

The two accepted nits from PR #16's follow-up review are applied on main (uncommitted with this entry): the JSON-phrase rejection row in `docs/QUERY-SYNTAX.md` now states the real mechanism for today's `raw`-tokenizer schema — previously-working exact multi-word lookups now error, with `--filter`/DSL `term` as the exact path — the adjacent set/range wildcard policy is documented, and the `literal_warm` code comment matches. `cargo fmt --all --check` and `tests/query_parser` re-ran green after the edits.

Coordination, reconciled: the sibling manager session (the maintainer's `ses_d6192453...`, "How search engines merge results") recovered #15 after the ~00:25 session-server restart killed my engineer mid-flight, PR'd and lead-reviewed it (PR #17 comment 510), fixed four nits itself at `ca581da`, and then — per its handoff entry below and its stand-down comment 535 on PR #17 — handed the remaining flow to this session and retired its watcher cleanly. Its old-binary `default-v1` bit-exactness reproduction (kept under `/tmp/opencode/review-pr17/`, regenerable with `parity.sh`) stands as #15's evidence, and it filed the flaky cache-test race observed during the overlapping verification runs as issue #18. This session is now the sole coordinator; wave 2 (#14, #13) launches next in the `analysis-inspect` and `dsl` worktrees at `46230d0`.


## 2026-12-30 wave 1 merged and handed to the sibling session, main@46230d0

The sibling manager session (work order comment 493 on parent #10; its PR #16 watcher session `ses_d3d030583ffeJGd3Uwc16Kptv0`) executed the merge plan in dependency order: PR #17 squash-merged as `639cf8a` (issue #15 auto-closed), then PR #16 squash-merged as `46230d0` (issue #12 auto-closed). Per its comment 512, that session had completed #12's own review at head `905ba1a` with a green `make check`, no Critical or Major findings, and two doc nits accepted for a post-merge touch-up. Its remaining plan — one integrated `make check` on merged main, the two doc nits, then wave 2 (#14, #13) against the merged interface — is claimed by that session; this session stood down on PR #17 comment 535 and its PR #17 watcher retired cleanly with no pending records (own ids 510 and 535 recorded in its state directory).

This session's wave-1 contributions, for the record: restart recovery of both interrupted tasks; #15 completed through a fresh engineer at `9b01e3f` plus the manager's four review-nit fixes at `ca581da` (`make check` green at both heads); PR #17's push and body; the lead review posted as comment 510 (merge-ready, no Critical or Major, with the old-binary `default-v1` bit-exactness reproduction under `/tmp/opencode/review-pr17/`, regenerable with `parity.sh`); the corroborating audit of #12's content; and [issue #18](https://git.alum.rkvv.in/RKVV/spock/issues/18) for the flaky cache test observed during the overlapping verification runs.

Next (sibling session, per comment 512): the integrated check, the two doc nits, and the wave-2 launches — #14 needs #15's merged analyzers, #13 additionally needs #12's execution support, #11 follows #13. This session stays out of the project's flow unless the work order reassigns it.

## 2026-12-30 lead review and follow-ups, feat/analyzer-config@ca581da

The lead reviewed PR #17 at `9b01e3f` in a fresh context and found it merge-ready with no Critical or Major findings. Its verification: `make check` green; the targeted analyzer suites green; a manual CLI spot-check of the analyzer surface; and an independent old-binary comparison stronger than the engineer's — a `default-v1` index with three segments and deletes, nine queries pre-merge, `merge`, nine post-merge queries and a `--snapshot` view_at, all byte-identical between binaries, with the old binary reading the index the new one wrote and merged. It also confirmed the registration guarantee at every open/build site, default-v1 bit-exactness, the `Invalid`-shaped version rejection, immutability and cross-analyzer compatibility on reader and merge paths, and per-field merge token accounting.

Five nits, four addressed by the manager directly at `ca581da` (same agit ref, PR #17 updated, `make check` green there): `analyzer_flags_config_and_reporting` in `tests/cli.rs` covering the create flags, config file and stdin, load/info reporting, stem matching and the validation/immutability errors; a pre-append `view_at` loop in `configured_analyzers_match_tantivy_across_open_refresh_and_append` (against the all-docs reference, whose BM25 statistics still count deleted documents); `tests/reader.rs` importing the common `PROSE_QUERIES`; and a comment pinning why `tokens::patch` may use the analyzer-independent `SpockSchema::new()`. The fifth nit — evidence granularity — is resolved by the review's own reproduction, kept under `/tmp/opencode/review-pr17/` with `parity.sh` to regenerate it. The verdict and follow-ups are posted as PR #17 comment 510 (own-id recorded).

Next: the maintainer merges PR #17; PR #16 stays with the pre-restart session unless reassigned; wave 2 (#14, #13) launches against the merged interface.

## 2026-12-30 wave 1 has both PRs open, feat/analyzer-config@9b01e3f, feat/query-parser@314cc57

#15 is committed and PR'd. The engineer (session `ses_d3cd78e72ffeOR4zWiGQigp2gC`) finished the inherited diff at `9b01e3f`: versioned `AnalyzerConfig` in `spock.analyzer` with `default-v1` bit-exact, per-field analyzer propagation through writer/reader/segment/merge, compatibility checks against mixed postings, and CLI create/load/info reporting. Its verification: `make check` green (41 suites), a manual `en_stem`/`run` CLI check over `Running-shoes`, and a nine-query old-binary comparison on a `default-v1` index with identical hits and scores. The manager opened PR #17 through `refs/for/main/analyzer-config` (full body via `fj pr edit`), baselined and started its watcher from `/tmp/opencode/spock-text-analysis/pr-17-watch/` for this session.

#12 was discovered already PR'd. The pre-restart manager session (`ses_d3d030583ffeJGd3Uwc16Kptv0`) is active again and pushed the finished query-parser work as `314cc57` through its agit ref, opening PR #16 with the capability inventory and a green verification record (fmt, both cargo test profiles, three clippy variants); its watcher runs from `/tmp/opencode/spock-text-analysis/pr-16-watch/`. This manager had audited the identical working-tree content before discovering the PR — `ParserOptions`/`FuzzySetting` and the `SpockQuery` AST warm plan, `warm_postings_range` expansions honoring the 50-term cap, unsupported-query rejections before any store read, and the 620-line `tests/query_parser.rs` matching `docs/QUERY-SYNTAX.md` — so the audit corroborates the PR's claims. This manager stands down on #12's PR flow to keep one manager per thread.

A `make check` in the query-parser worktree failed once in `tests/cache.rs` `a_directory_reopens_after_a_cache_is_dropped_without_close` ("cache directory … is in use by another cache") during the overlapping runs, and passed in 0.18 s in isolation — a drop-vs-reopen lock race under load, unrelated to either PR. Filed as [issue #18](https://git.alum.rkvv.in/RKVV/spock/issues/18).

Next: a lead review of PR #17's head `9b01e3f` is in flight; PR #16's review belongs to the pre-restart session unless reassigned; integration and wave 2 start after both merge.

## 2026-12-30 restart recovery, feat/analyzer-config@f30971e + uncommitted, feat/query-parser@f30971e + uncommitted

The session server restarted mid-round and killed both wave-1 engineer sessions; resuming their ids fails ("not a child of the current session"). The uncommitted work survived intact in both worktrees: #15 holds its full ownership set (18 modified files plus the new `src/format/analysis.rs`, ~1044 insertions), and #12 holds the `src/query/search.rs` implementation (+481), the CLI `Query` handler, `docs/QUERY-SYNTAX.md` and a 620-line `tests/query_parser.rs`, with `tests/cold.rs` untouched and nothing committed. No PRs are open and no watchers run. Recovery: #15 continues with a fresh engineer (session `ses_d3cd78e72ffeOR4zWiGQigp2gC`, `deepseek-v4.1-flash` per the role table) assessing and finishing the inherited diff — its round one was interrupted, not exhausted; #12 is at its two-round limit, so the manager takes over the bounded remainder directly (cold-path tests, `make check`, commit) instead of launching a third round.

Next: the manager finishes #12 in the query-parser worktree; the #15 engineer verifies and commits; the manager then opens both agit PRs, baselines watchers, and orders lead reviews.

## 2026-12-29 plan and wave 1 launch: main@f30971e

Clean tree on `main@f30971e`, in sync with `origin/main`; no open PRs or comments on the child issues. Two worktrees created at the same commit: `analyzer-config` and `query-parser` under `/home/builder/.local/share/opencode/worktree/202db0/`.

Numbered tasks. Each is one engineer with exclusive files; the command that proves it is `make check` from the worktree root plus the task's targeted checks:

1. **#15 Persist configurable Tantivy analyzers** — owns `src/format/{schema,analysis,segment}.rs`, `src/writer.rs`, `src/reader.rs`, `src/maintainer/*`, CLI `Create`/`Load` regions, `tests/{writer,reader,segment,merge,snapshot}.rs`, `tests/common/mod.rs` analyzer wiring, TRD/PRD/TASKS analysis sections. Verify: `make check`, plus a manual CLI run (create with a per-field stemmer, load `Running-shoes`, match `run`) and a default-v1 unchanged check.
2. **#12 Query parser capabilities on cold storage** — owns `src/query/search.rs`, CLI `Query` region, `tests/cold.rs`, new `tests/query_parser.rs`, `tests/common/mod.rs` append-only, TRD query section and a new native-syntax doc. Verify: `make check`, plus cold-path assertions (sync step zero requests) on every supported query family.
3. **#14 Token inspection** (wave 2, blocked on 1 merging) — owns the analysis inspect API, a new CLI `analyze` command, its tests and docs. Verify: `make check`.
4. **#13 DSL extension** (wave 2, blocked on 1 and 2 merging) — owns `src/query/opensearch.rs`, `tests/opensearch.rs`, DSL docs. Verify: `make check`.
5. **#11 Synonyms** (wave 3, blocked on 4) — owns a new synonym module, its wiring in `src/query/{search,opensearch}.rs`, its tests and docs. Verify: `make check`.

Integration (manager, not delegated): merge #15 first; re-verify #12 against the integrated result; run the combined `make check`; launch wave 2 against the merged interface; assemble the consolidated Tantivy capability matrix for the parent's done-when; final acceptance against parent #10.

Next: launch engineers for tasks 1 and 2 in parallel worktrees; open PRs via `refs/for/main/analyzer-config` and `refs/for/main/query-parser`; baseline `ops/pr-watch.sh` for each; lead-review both heads.

Running now: task 1 (#15) is engineer session `ses_d3cfe11e2ffepASQhblblnOFN6` on branch `feat/analyzer-config` in the `analyzer-config` worktree; task 2 (#12) is engineer session `ses_d3cfe11e0ffeFAxnXfsT5l2iA5` on branch `feat/query-parser` in the `query-parser` worktree. Both briefs pin the interface contract above and require `make check` plus targeted checks before they push their agit PR and report.

2026-12-29 addendum: the #12 engineer ended round one without committing — the worktree held ~540 lines of uncommitted implementation (`ParserOptions`, warming ranges, phrase-prefix expansions) plus an untracked 572-line `tests/query_parser.rs`, with `tests/cold.rs` and the syntax doc not yet written. Resumed with a narrow follow-up (finish cold tests and doc, `make check`, commit, push the PR, report). Round-one exhaustion, not a failure; the round count for #12 is now two of the allowed rounds.

## 2026-12-30 #12 ready for review: feat/query-parser@314cc57, PR #16

The #12 builder finished and pushed [PR #16](https://git.alum.rkvv.in/RKVV/spock/pulls/16) (head `314cc5776a033c2a2a48211e9e88071a8f8a42f2`, base main@f30971e, single commit). `make check` passed per the builder, plus all five `tests/query_parser.rs` tests: cold parity for every supported family with sync zero-request assertions, a two-segment phrase-prefix fixture with deletes, broad-expansion caps (120-term prefix, `body:[a TO z]`), parser-options and CLI tests. No `tests/cold.rs`/`tests/common/mod.rs` changes.

Capability inventory as built: warmed and supported — field scoping, Boolean defaults/operators/groups, boosts, exact phrases and slop, phrase prefixes (≤50 expansions per segment), term sets `IN`, text ranges, match-all, attribute filters. Exposed but rejected at execution with `Error::Unsupported` — regex, field fuzziness, `field:*` existence, JSON attrs ranges. Documented in the new `docs/QUERY-SYNTAX.md` and PR body.

Accepted deviation: parser options are exposed as `SnapshotSearcher::query_with`/`search_with` rather than new `SearchRequest` fields, because `SearchRequest` is constructed as an exhaustive struct literal in `tests/reader.rs` and existing call sites must keep compiling.

Running: watcher for PR #16 (baselined 0/0, state under `/tmp/opencode/spock-text-analysis/pr-16-watch/`); lead review `ses_d3c920bc8ffeUpHHZ6FcZliHyW` on head `314cc57` re-running `make check`. The #15 builder is still in its final verification round. Next: post the lead's findings to PR #16 once the head still matches, send any defects back to the #12 engineer (round two already used — a further round would be a manager decision to escalate or take over), and merge in order #15 → #12.

Superseded by "Lead review of PR #16": the head had not moved when the review posted, so no escalation was needed; the only defect is narrow and went back to the owning engineer as a normal defect round.

## 2026-12-30 lead review of PR #16: clean on 314cc577, one Major

Lead `ses_d3c920bc8ffeUpHHZ6FcZliHyW` verified head `314cc577` (still `refs/pull/16/head`): `make check` EXIT=0 re-run, `tests/query_parser` 5 passed and `tests/cold` 15 passed, and the central claims were checked against the vendored Tantivy 0.27 source — the 50-expansion cap matches `PhrasePrefixQuery`'s hard-coded default, warm/execution term encodings match byte-for-byte, `[* TO *]` trims to `EmptyQuery`, and single-token `w1*` is a parser error. Every supported family flows through `check_cold` with the sync zero-request assertion and reference parity; the phrase fixture is two real segments with deletes biting in both; cross-PR contract respected. No Criticals.

Findings (posted to the thread as [issuecomment-506](https://git.alum.rkvv.in/RKVV/spock/pulls/16#issuecomment-506), id recorded in the watcher's `own-comment-ids`):
- **Major** — `literal_warm`'s `JsonObject` arm lets a 2+-token literal on a JSON field (`attrs.group:"running sh"*`) fall through unwarned and unrejected; it surfaces late at collect as a raw `SchemaError` after wasted warm reads instead of a clear `Error::Unsupported`. Missing from both `docs/QUERY-SYNTAX.md` tables.
- **Nits** — the doc misstates the single-word wildcard mechanism (`run*` parses as a prefix, then the parser rejects it); dead defensive arms in the AST walk treated inconsistently; `search_timed` has no `ParserOptions` variant (recorded as a follow-up, not required).

Verdict: satisfies #12 as written; safe to land alongside #15 (routine docs rebase only). Unverified: real S3/MinIO behavior; post-merge BM25 for the new families.

Running: the #12 engineer (same session) is fixing the Major plus the first two nits on `feat/query-parser` and will re-push the same agit ref; follow-up review targets the new SHA. The #15 builder is still finishing its final verification. Next: verify the #12 fix on its new head, then merge in order #15 → #12 (or #16 first if #15 stays slow and its own review is clean — the lead judged them order-independent), then launch wave 2 against the merged interface.

Superseded by "#12 fix landed": the fix came back promptly; both PRs remain order-independent.

2026-12-30 #12 fix round landed: feat/query-parser@905ba1a

Superseded by "Wave 1 merged into main": the follow-up review came back clean and the PR merged; the doc-nit wording below is handled as a post-merge touch-up, and the review's question about the unquoted-wildcard sentence resolved in the engineer's favor.

The #12 engineer pushed the defect fix to PR #16; new head `905ba1a4780ef84e108796af3e59dedd69a2dcd5`. `make check` EXIT:0 and `cargo test --test query_parser --test cold` green per the engineer. The fix rejects JSON phrase/phrase-prefix literals in `literal_warm` before any warm read, inspects the AST even when `parse_query` fails so the JSON case returns `Unsupported`, adds its own `Error::Invalid` for unquoted trailing-`*` wildcards, makes the defensive arms consistent, extends `field_tokens` to JSON tokenizers, and pins all of it with tests and two `docs/QUERY-SYNTAX.md` rows.

The follow-up lead review on `905ba1a` (same lead session, targeted at the new SHA) verified the fix, re-ran `make check` (EXIT=0), and settled the open questions: (A) the engineer's doc sentence was right and the lead's first-review mechanism claim was wrong — `ESCAPE_IN_WORD` does not include `*`, so unquoted `run*` keeps the star in the phrase, the analyzer drops it, and it silently matched `run`; spock's new rejection makes it `Error::Invalid`. The lead also corrected its original Major's mechanism: on the current schema the quoted multi-word attr phrase built a *working exact term*, so the real defect was a silent no-match trap plus a confusing parse error — the fail-closed fix was right. (B) the AST-inspection-on-parse-failure path does not mask unrelated parse errors. Verdict: merge-ready, two accepted doc nits (JSON-rejection rationale wording for the current `raw`-tokenizer schema, and the undocumented `IN`-set wildcard policy) queued as a post-merge touch-up.

## 2026-12-30 wave 1 merged into main: #15 as 639cf8a, #12 as 46230d0

Both wave-1 PRs are squash-merged; issues #15 and #12 are closed with review evidence on their threads. An integrated `make check` on merged main is the remaining gate for wave 2.

The #15 half took an unplanned path: my engineer session went idle at 00:35 without reporting (its commit `9b01e3f` was in the worktree but unpushed). The maintainer's own long-lived session ("How search engines merge results", `ses_d6192453cffepB0VubkVcdIHnY`) adopted the orphaned work: opened PR #17 at 01:49, baselined and started its watcher, ran an independent lead review of `9b01e3f` (comment 510: merge-ready, `make check` green, CLI spot checks, and an old-binary comparison proving `default-v1` bit-exactness across append/merge/snapshot — the review's own reproduction supersedes the missing manual run), fixed four nits itself at `ca581da` (CLI surface test in `tests/cli.rs`, configured `view_at` pinning, shared `PROSE_QUERIES`, a `tokens::patch` comment), and pushed. I identified the session from the opencode session database, verified the PR head, posted a merge-plan comment ([issuecomment-512](https://git.alum.rkvv.in/RKVV/spock/pulls/17#issuecomment-512)) that its watcher delivered, then executed: squash-merged PR #17 → `639cf8a`, squash-merged PR #16 (no conflicts; base auto-updated) → `46230d0`, local main fast-forwarded, closed #12 manually with the evidence (the squash commit carried no closing keyword; comment 528).

Running: integrated `make check` on merged main (log `/tmp/opencode/integrated-check.log`). Queued next: the two accepted doc nits from #16's follow-up review; commit the project records; then wave 2 (#14, #13) in fresh worktrees at `46230d0`. My PR-16 and PR-17 watchers retired themselves as their PRs closed; replies on the closed threads need manual checks. Correction: the PR-17 manager-side watcher's retirement notice failed to deliver (exit 1) — harmless, the drain had completed and the PR is closed; the PR-16 watcher retired cleanly. The first integrated `make check` attempt was killed by a harness shell reset ~2 minutes in (no results); re-running as `/tmp/opencode/integrated-check-2.log`.






