# How Search Engines Work progress

The learning site lives in [howsearchengineswork/](../../howsearchengineswork/). This directory tracks the work on it: reviews, the topic plan, and handoff notes. Nothing here is published, since the site builds only from `howsearchengineswork/docs/`.

Entries are newest first, headed with the date, the kind of entry, and the `branch@sha` they describe.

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
