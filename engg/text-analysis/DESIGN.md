# Text analysis and query parity

Index `Running-shoes` in `body`. Spock's analyzer emits `running` and `shoes`, so a query for `run` has no stemmed term to match, and a synonym like `sneakers` → `running shoes` cannot work at all. The fix is per-field configurable analysis: an English-stemmed field matches `run` through native syntax and the DSL, and query-time synonym expansion preserves phrase semantics.

The problem statements, scope, and acceptance criteria are canonical on the forge; this file records the cross-PR interface decisions and the coordination setup:

- [Parent #10: Reach Tantivy parity for text analysis and query building](https://git.alum.rkvv.in/RKVV/spock/issues/10) — work order, cross-PR decisions, blockers.
- [#15 Persist configurable Tantivy analyzers per text field](https://git.alum.rkvv.in/RKVV/spock/issues/15)
- [#14 Expose field analysis and token inspection](https://git.alum.rkvv.in/RKVV/spock/issues/14)
- [#12 Support Tantivy query parser capabilities on cold object storage](https://git.alum.rkvv.in/RKVV/spock/issues/12)
- [#13 Extend OpenSearch DSL query building over Tantivy](https://git.alum.rkvv.in/RKVV/spock/issues/13)
- [#11 Add query-time synonym expansion with phrase support](https://git.alum.rkvv.in/RKVV/spock/issues/11)

Repository-wide architecture stays in [docs/TRD.md](../../docs/TRD.md); this project changes the analyzer, query and DSL layers described there.

## Dependency structure and waves

The dependency graph comes from the parent issue: analyzer configuration (#15) is the foundation; native query execution (#12) is independent of it and can run in parallel; token inspection (#14) and DSL work (#13) need #15's resolved analyzers; synonyms (#11) need #13's DSL surface and #12's execution support.

| Wave | Issues | Base |
|---|---|---|
| 1 (parallel worktrees) | #15, #12 | main@f30971e |
| 2 | #14, #13 | #15 merged (and #12 merged for #13) |
| 3 | #11 | #13 merged |

A dependent PR names the upstream commit it builds on, verifies against the integrated result before merge, and merges after its dependencies.

## The cross-PR interface contract

Wave 1 builds #15 and #12 against this contract; wave 2 builds against the merged #15. It pins only what crosses a PR boundary — each builder owns the implementation choices inside its files.

1. **Registration guarantee.** Every site that opens or builds a Tantivy index — reader open, refresh and `view_at` (`src/reader.rs` `Shared::open` / `build_searcher`), segment build (`src/format/segment.rs` `build_segment`, `record_hotcache`), merge (`src/maintainer/merge.rs` `merge_dir`), bench parity, and the test harness — registers every analyzer the schema references, under the exact tokenizer name each field's `TextFieldIndexing` records, before any parse, write, or token count. No site assumes a single global analyzer anymore.
2. **`SnapshotSearcher` shape.** `SnapshotSearcher::new(index, searcher, fields, store)` keeps its constructor and fields. `QueryParser::for_index` and the DSL's `analyze()` keep resolving analyzers through the index's registered tokenizers, so parser and DSL work compose with any registered pipeline.
3. **Legacy stays bit-exact.** `spock.analyzer=default-v1` keeps its exact pipeline — SimpleTokenizer, `RemoveLongFilter::limit(41)`, which keeps tokens up to 40 bytes inclusive, then LowerCaser — and its scores; a `default-v1` snapshot opens, refreshes and merges exactly as before. New analyzer configuration is versioned, validated early at create and at open, and recorded so a reader that does not know the version rejects the index with today's `Invalid` property error instead of misreading it.
4. **Index-time analysis is immutable per index.** Changing index-time analysis requires creating a new index; an in-place change is rejected. No snapshot can combine postings from two analyzers.
5. **Merge token accounting follows the field.** `maintainer::tokens` recounts deleted documents with each field's build-time analyzer, resolved from the persisted configuration, not the global `spock_default` handle.

## File ownership, wave 1

Separate worktrees, disjoint ownership; the manager integrates and resolves anything shared.

| Region | #15 analyzer persistence | #12 query parser |
|---|---|---|
| Core | `src/format/schema.rs`, `src/format/analysis.rs` (new), `src/format/segment.rs`, `src/writer.rs`, `src/reader.rs`, `src/maintainer/*` | `src/query/search.rs` |
| CLI (`src/bin/spock.rs`) | `Create`/`Load` variants and handlers | `Query` variant and handler |
| Tests | `tests/{writer,reader,segment,merge,snapshot}.rs`, `tests/common/mod.rs` (`new_index*`, `Reference` analyzer wiring) | `tests/cold.rs`, new `tests/query_parser.rs`, `tests/common/mod.rs` append-only |
| Docs | TRD/PRD/TASKS schema, properties and analysis sections | TRD query-semantics section, new native-syntax capability doc |

The consolidated Tantivy capability matrix (a parent-issue deliverable spanning analyzers, native syntax and the DSL) is assembled by the manager at integration from each child's documented section, so no two wave-1 PRs share a doc file.

## Coordination

Each child issue gets its own PR through the agit flow (`git push origin HEAD:refs/for/main/<topic>` with `title=`/`description=` push options, full body via `fj pr edit`). The PR description records the child issue, any dependency PR and base commit, the acceptance criteria, and the verification commands. Reviews use the repository's read-only lead role on the reviewed head; up to two PRs review at once, one review in flight per PR, follow-up reviews target the new head. Once a PR is open the manager baselines and starts `ops/pr-watch.sh` for it, so maintainer comments and reviews wake the manager session; the watcher state lives under `/tmp/opencode/spock-text-analysis/pr-<n>-watch/`.

Merge order: dependencies first; each dependent re-verifies against the integrated result before merge.

## Validation

- `make check` from the worktree root is the per-PR gate: `cargo fmt --all --check`, the full `cargo test`, and `cargo clippy --all-targets` with no features, `server`, and `bench`.
- The search contract is enforced by tests, not runtime: cold tests assert the sync step makes zero requests (`tests/cold.rs`), and any new execution path must either be warmed before sync collection or return a clear unsupported-query error.
- Parity is measured against an in-memory Tantivy reference built with the same schema and analyzer (`tests/common/mod.rs` `Reference`), for token streams, matches, counts and scores (1e-5 tolerance), including cold object-storage runs so a warm cache cannot mask missing query I/O, and two-segment fixtures for phrase-prefix expansion.
