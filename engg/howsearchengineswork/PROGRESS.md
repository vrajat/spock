# How Search Engines Work progress

The learning site lives in [howsearchengineswork/](../../howsearchengineswork/). This directory tracks the work on it: reviews, the topic plan, and handoff notes. Nothing here is published, since the site builds only from `howsearchengineswork/docs/`.

Entries are newest first, headed with the date, the kind of entry, and the `branch@sha` they describe.

## 2026-12-21 concise idea-led lesson, learn-deletes@1089ac0

Condensed the [deletion lesson](../../howsearchengineswork/docs/deletes.md) from 841 to 504 Markdown words after preview feedback. It now has two idea-led sections: **Deletes and Updates in Tantivy** and **Deletes and Updates in Spock**. The Spock section owns the Iceberg material and explains how snapshots manage segments and their Tantivy `.del` delete vectors. Tables and bullets now carry the multi-segment update, layer responsibilities, visibility, statistics and maintenance ideas; the existing diagram carries the single-segment query. Updated the BM25 cross-link for the new heading. `make learn-build` and `git diff --check` passed; Chromium verified the two headings and no page-level horizontal overflow at 1280px and 390px. The same LAN preview serves the revision.

## 2026-12-21 Tantivy-native DV lesson, learn-deletes@e687b63

Restructured the [deletion lesson](../../howsearchengineswork/docs/deletes.md) at reviewer direction: one Tantivy segment and its `.del` companion come first, then multiple segments and Iceberg as the container, and finally Spock as the implementation example. The lesson now assumes Iceberg stores the Tantivy `.del` payload directly, with one Tantivy serializer on both write and read. The [diagram](../../howsearchengineswork/scripts/deletion-vector.py) now shows alive bits `[1, 0]` and a single-segment query. [DESIGN.md](DESIGN.md) explicitly distinguishes this assumed direction from the current Roaring-based implementation; the page does not claim that current code already persists `.del` as the DV.

`make learn-build` and `git diff --check` passed. Checked 211 local HTML references across seven pages and verified the section order and no horizontal overflow in Chromium at 1280px and 390px. The LAN preview at `192.168.0.128:8002/deletes/` serves the revision.

## 2026-12-21 storage-layer clarification, learn-deletes@aebd39a

Clarified the [lesson opening](../../howsearchengineswork/docs/deletes.md) after a preview question: Iceberg DVs live outside Tantivy segments, and Spock translates them into Tantivy alive sets when opening a snapshot. Tantivy does not read or understand Iceberg metadata. `make learn-build` and `git diff --check` passed; the same LAN preview serves the clarification.

## 2026-12-21 generic lesson framing, learn-deletes@58d450c

Reframed the [deletion lesson](../../howsearchengineswork/docs/deletes.md) after preview feedback. The opening and core explanation now describe immutable segments, deletion vectors, visibility and merging generically; Spock appears only as a concrete implementation example for Iceberg position mapping, DV unions, Tantivy alive sets, statistics, commits and maintenance. Added the generic-first rule to [DESIGN.md](DESIGN.md). `make learn-build` and `git diff --check` passed. The LAN preview at `192.168.0.128:8002/deletes/` serves the revision.

## 2026-12-21 lead review follow-up, learn-deletes@df2e074

The independent lead review found no blocking issues. The [lesson](../../howsearchengineswork/docs/deletes.md) now qualifies old-snapshot readability by file retention, specifies that B′ still matches the follow-up query, and describes Spock's one-or-zero replacement segment after merge. DV positions and unions, alive sets, BM25 statistics, commit atomicity, maintenance roles, links and diagram all passed technical review. `make learn-build` and `git diff --check` passed again. The same LAN preview at `192.168.0.128:8002/deletes/` serves the follow-up; user review remains the next step.

## 2026-12-21 deletion-vector lesson, learn-deletes@a470cec

Chose the review's first candidate topic, deletes in immutable segments. The new [lesson](../../howsearchengineswork/docs/deletes.md) covers immutable files, delete versus upsert, segment-local DV positions, DV unions, query-time alive sets, snapshot visibility, BM25 statistics, and the distinct roles of merge, expire and gc. Added a reproducible [diagram](../../howsearchengineswork/scripts/deletion-vector.py), navigation and cross-links. `make learn-serve` now accepts `LEARN_HOST` as well as `LEARN_PORT`; [DESIGN.md](DESIGN.md) records the lesson's scope and acceptance criteria.

`make learn-build` passed with no issues. A rendered-site check passed 215 local link, asset and anchor references across seven HTML pages; the four Spock documentation links returned HTTP 200. Chromium desktop (1280px) and mobile (390px) checks passed with no horizontal overflow, and `git diff --check` passed. No benchmark or Rust test was run because this change is documentation and diagram generation only.

The LAN preview is running at `192.168.0.128:8002/deletes/`, started with `make learn-serve LEARN_HOST=0.0.0.0 LEARN_PORT=8002`. Port 8001 was already occupied, so the existing service was left untouched. The next actionable step is review of the new lesson; the following backlog candidate is merging and what it buys back.

## 2026-12-21 approved for merge, learn-site@31b70b9

The LAN preview review is complete. The approved lessons and the review follow-up are ready to squash into `main`. Before merging, `origin/main` and `rkvv/main` were both at `744cb27`. The next lesson candidate is deletes in immutable segments.

## 2026-12-21 review follow-up, learn-site@94f98b0

Removed “Object storage requests” from [How a query runs](../../howsearchengineswork/docs/query-execution.md) for this review. Request rounds and the cold and warm query comparison remain candidates for the object-storage lesson. `make learn-build` passed without warnings. The LAN preview at `192.168.0.128:8001` serves the revised query lesson.

## 2026-12-21 site revisions, learn-site@b7b3b91

This entry accompanies the lesson and build changes on top of `b7b3b91`. [DESIGN.md](DESIGN.md) records the page plan. The home page now introduces the shared example and points to the lessons for the postings walkthrough and language filter. The segment, query execution and BM25 lessons connect the example to snapshots, field norms, `_source` and Spock’s measured S3 reads. The [segment layout generator](../../howsearchengineswork/scripts/segment-layout.py) redraws the figure with every footer reference and the one-GET suffix. Regenerate it with `python howsearchengineswork/scripts/segment-layout.py` using Pillow and DejaVu Sans.

`make learn-build` passed without Zensical warnings after installing the build dependency. `make learn-serve` started the preview at `127.0.0.1:8001`. Checked 157 rendered link and asset references across five pages against the generated learning and Spock sites, loaded the segment page in Chromium, reviewed the figure at full and 340-pixel widths, and ran `git diff --check`. The request counts cite the existing W1M S3 run. This work did not rerun the benchmark.

The next lesson in the backlog is deletes in immutable segments. No running service is required to resume the work.

## 2026-12-21 lead review, main@744cb27

Reviewed the site as on `main`. Tracked on branch `learn-site`. No site edits yet.

The site builds clean with `uv run --offline --no-project --with zensical zensical build` from `howsearchengineswork/`. The lead recomputed the BM25 examples and they hold. The phrase and analyzer examples match `src/query/opensearch.rs` and `src/format/schema.rs`.

### Improvements, in priority order

1. Say what Spock fetches for a hit: `_source` from the doc store. `title` and `body` are indexed but not stored (`src/format/schema.rs`). Affects `segments.md` and `query-execution.md`.
2. Define a snapshot where `bm25.md` first uses the word, and link to it.
3. Explain the hotcache in `segments.md`: one suffix GET returns footer, meta and hotcache, so opening a segment costs one request. Fix `assets/segment-layout.png`, whose footer arrows point only to `.idx` and `.store`.
4. Add request rounds (5 to open, 3 per query) and the measured cold cost (about 17 GETs, 0.5 MiB; zero when warm) to `query-execution.md`.
5. Trim `index.md`: it introduces Puffin, segments and the cache before explaining them, and repeats the postings walk-through in `inverted-indexes.md`.
6. Back "Why keep multiple segments?" with the measured GETs per cold query: 16.9, 22.8, 40.1, 68.9 for 1, 2, 5, 10 segments (`website/docs/cost.md`).
7. Smaller: one sentence on one-byte fieldnorm encoding in `bm25.md`; segment-local doc IDs in one figure; follow up the `lang = 'en'` filter; link to the rendered Spock site instead of GitHub blobs; add build and serve targets and align `zensical.toml` with `website/`.

### Candidate topics, in priority order

1. Deletes in immutable segments (deletion vectors).
2. Merging, and what it buys back.
3. Snapshots and commits on object storage.
4. Searching on object storage: request rounds, cold and warm, RAM, SSD and S3 cache tiers. Label the SSD cache as an experiment until its W1M run lands.
5. Analyzers and why the analyzer version is a table property.
6. Postings compression and block-max WAND.

Not yet: vector or hybrid search and relevance evaluation, since Spock has nothing to illustrate them.
