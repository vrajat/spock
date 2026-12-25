# How Search Engines Work progress

The learning site lives in [howsearchengineswork/](../../howsearchengineswork/). This directory tracks the work on it: reviews, the topic plan, and handoff notes. Nothing here is published, since the site builds only from `howsearchengineswork/docs/`.

Entries are newest first, headed with the date, the kind of entry, and the `branch@sha` they describe.

## 2026-12-25 writers lesson under value review, learn-writers@c1bd27b + uncommitted

The author questions the page’s premise: the target reader is experienced with SQL databases and ingestion, a blow-by-blow mechanism account teaches them nothing they don’t already recognize (staging, queue, atomic swap), and the opstamp-ordering callout is noise at contract level ("an update replaces the old document" already covers it for that reader). The comparison offered is [turbopuffer’s ingestion doc](https://turbopuffer.com/docs/ingestion) — what it offers is the ingestion-vs-indexing split: ingestion is a synchronous, client-driven WAL append on object storage, durable and queryable on return, while indexing is async and turbopuffer-driven, with backpressure (429s past a 2 GB lag), a disable knob, and an eventual-vs-strong consistency choice that falls out of the split. Spock has no equivalent split: the batch builds the real segment synchronously and the snapshot commit makes it durable and searchable in the same moment — no WAL, no async indexer, no lag, no consistency knob. The manager’s honest take agrees with the author: the write path’s story is one sentence, and the machinery around it is pattern-matching for this reader. Outcomes on the table: drop the page (what a commit publishes already lives in the metadata lesson, which opens with this batch; the .del and merge decisions belong to the deletes and merging lessons; Spock’s product write contract is the public site’s writes page), or keep a short contrast piece on the one interesting fact — nothing is async, and the simplicity is paid for in requests rather than consistency knobs. The author wants outside ideas first, so the branch is committed and pushed to origin in its current state; no further rework until direction arrives.

## 2026-12-24 writers lesson Spock section reframed as the variation, learn-writers@c1bd27b + uncommitted

User critique: the Spock section read like a design doc — an inventory of implementation facts — when the goal is to explain a variation in search engine implementation, with both the difference and the why carrying the lesson. The manager reframed the section around what changes and why: the index sits on shared object storage with short-lived writers, so the publish point must be one all writers can see, and the Iceberg snapshot replaces the local `meta.json` swap; the automatic merge policy is off because a merge rewrites bytes, nearly free on local disk and billed per request on object storage (with a new link to merging.md, which owns the merge decision); the resolve step exists because the delete must name where the old document lives now; one Puffin object because a reader opens a segment with one suffix GET; the Overwrite publishes the new segment and the delete together; and the `If-Match` pointer update now carries its why — if another writer committed first, Spock resolves against the new snapshot and retries (the approved metadata lesson's phrasing; the lead verified the rebase anchor). Design-doc facts that teach nothing about the variation were dropped: one thread and the budget split, the two-pass streaming with validation and last-op-wins, the batch-id monotonicity rule, and the Puffin blob/footer inventory (segments.md owns it, linked). 800 → 857 words (the whys earn their words). The [DESIGN.md](DESIGN.md) length note is updated. The user's earlier one-line trim (drop the "either the new file stands or the old one does" gloss on atomically) is part of this uncommitted state.

## 2026-12-24 writers lesson Tantivy section redesigned around the figure, learn-writers@c1bd27b + uncommitted

The user stepped back from line edits to the section's design: both "Writing in Tantivy" paragraphs explain mechanism the existing figure already animates (its frames are buffer → flush + queue → commit → read, labeled with the arena, the queued delete and the unreferenced files), and "Deletes do not touch segments" re-established the deletes lesson's premise. The section's message is two things — the opstamp ordering that makes an update safe, and the commit as the publish point — so the manager restructured [write-execution.md](../../howsearchengineswork/docs/write-execution.md) to carry only that: the opstamp rules (stamped-before, delete-affects-only-earlier-documents, with the payoff "reaches old B and never B′"), a two-sentence walkthrough naming what the figure shows, and the commit paragraph (keeping the lead-verified order: deletes applied, inventory moved, atomic `meta.json` replace). Cut by design: the worker-thread and budget-split detail, the flush-margin quote, the segment-cursor mechanics, the `delete_term` API name, and the pre-commit bullet list — the intro's three-places sentence, the walkthrough and the figure's frames carry the same states. 988 → 810 words, just past the family max (729). The [DESIGN.md](DESIGN.md) length note is updated. If the author wants a second dedicated animation for the queue and the opstamp rule, that is a new figure task, not prose.

## 2026-12-24 writers lesson tightened, learn-writers@c1bd27b + uncommitted

The user chose "tighten only": cut the sentence fat, keep every fact, note the length in [DESIGN.md](DESIGN.md). The honest result was smaller than the ~150 words estimated when the choice was offered: the voice pass had already taken the fat the lead's trim guidance pointed at, so 30 words of true tightening remained (intro roadmap compressed, "The batch is small, so" dropped, "into that queue" became "into it", "in the same batch" dropped, the metadata hand-off appositive cut since the lesson links metadata.md in its opening, alt trimmed, two-pass tightened, W1M conditions merged into one sentence, the close tightened). The lesson stands at 988 words with every verified fact on the page; the remaining gap to the family range (418–729) is content, not fat, and cutting further means dropping facts (the batch-id rule, the resolve step, a cost row, the small/large merge split). The length note is in DESIGN.md. Next: the user reads [the page](../../howsearchengineswork/docs/write-execution.md) and the GIF on the 8005 preview; the commit decision for the branch's uncommitted set (lesson, figure, nav, cross-link, the deletes.md union-wording fix, records) follows.

## 2026-12-24 writers lesson voice pass and lead review, learn-writers@c1bd27b + uncommitted

User review of the draft opening named three defects, each with a fix, and asked for the same patterns swept across the page. All three applied: "one atomic swap" did not say what is swapped (now "an atomic swap of a metadata file"); "Everything before that swap is invisible to readers" did not start with its subject (now "Readers use the metadata file to find segment files. Files written by the writer are not visible to a reader until the metadata file naming the new files is swapped in."); the opstamp-ordering sentence was roundabout (now "In an update operation, a delete is stamped before the add."). The sweep found the same patterns elsewhere: sentences start with their subject, "The opstamps keep the update safe" and "changed this much and no more" became plain statements, "Our batch" and "— ours —" became "the batch" and "like this one" (no family lesson uses first person for the running example), six of seven em-dash appositions became separate sentences (the approved lessons use none outside quotations), the W1M conditions moved into their own sentence, and the alt text came down to family length. Facts unchanged; wording only.

The lead review of the pre-revoice draft (learn-writers@c1bd27b + uncommitted) verified every Tantivy and Spock anchor, determinism, nav and cross-link, figure markup and the measured costs, and settled the API question: `delete_term` is public and the right one to name (it delegates to the doc-hidden `delete_query`). Three defects beyond the known length, each confirmed against the code and applied directly: the Overwrite sentence unioned old B into S1's current alive set, backwards — `src/table/snapshot.rs:161-165` unions the current deleted set (`to_roaring`, `src/format/deletes.rs:41-46`) and `encode` clears those bits — now "writes one replacement `.del` blob for S1 with old B's bit cleared"; the commit moved the inventory before advancing the delete cursors, but `schedule_commit` purges deletes first (vendored `segment_updater.rs:467-481`) — clauses swapped; and "merge policy off, so the batch produces exactly one segment" overstated the policy, since a large batch flushes several segments that Spock merges down in `MERGE_FANIN` rounds (`src/format/segment.rs:225-245`) — now "so Spock decides when segments merge" plus the small/large split. The approved [deletes.md](../../howsearchengineswork/docs/deletes.md) carried the same backwards union wording and is aligned to "current deleted set"; the engineer's anchor description carried it too, so any later engineer brief for this lesson carries the corrected anchor. After the pass the lesson is 1018 words against the family range 418–729; the trim decision is with the user. Nobody has watched the GIF: engineer, lead and manager verified its geometry only. The page serves on the 8005 preview.

## 2026-12-24 writers lesson plan, learn-writers@c1bd27b

Picked up main at c1bd27b: the learn-metadata merge (17d58bf), the author's rewrite of the metadata lesson as Metadata for large search indexes (59fb808), and the proceedings re-theme (73e97f7, c1bd27b) with paper.py figures and the new AGENTS.md writing style, theme and records rules. The pre-theme preview on port 8003 is stopped; the preview follows the new convention on port 8005 (`make learn-serve LEARN_HOST=0.0.0.0 LEARN_PORT=8005`), serving learn-writers. The merging voice revision, the merge-policy figure and the earlier review records are parked on local `wip-merging-voice@4c70077`, unreviewed; none of it is in main.

Next topic: writers and ingestion, the lesson the merging review pointed to. One engineer task; its files do not overlap anything in flight.

1. **Lesson.** Owns `docs/write-execution.md` (new), `zensical.toml` (nav, Index storage after Metadata for large search indexes), one cross-link line in `docs/metadata.md`, and `scripts/write-execution.py` + `docs/assets/write-execution.gif|.png` registered in `scripts/render-figures.py`. Writes "How a write runs" per the DESIGN.md scope above: the Tantivy writer (arena per worker, flush at the budget, opstamps, the delete queue, the commit's full-replacement `.del`, inventory swap and atomic `meta.json` replace) and Spock's write path (short-lived writer per batch, one Puffin object, the Iceberg snapshot that publishes it, the measured batch cost), carrying the batch that adds C and updates B. Style and figures: the AGENTS.md Writing style and Learning site theme sections. Acceptance: family length, every claim anchored, deterministic regeneration through `render-figures.py`. Verify: `wc -w`, `render-figures.py` twice with the mise Python 3.15 comparing hashes and leaving every other asset unchanged, `grep` the nav and cross-link, `git diff --check`; no `make learn-build` (the manager builds after integration).

## 2026-12-24 laptop readability preview, main@73e97f7 + uncommitted

Committed the approved preview baseline locally as `73e97f7`. The follow-up in [paper.css](../../howsearchengineswork/docs/stylesheets/paper.css) uses an 18 px body and tighter heading spacing at laptop widths. The paper color now extends behind the sidebars in both palettes. A lighter rule, small corner radius, and subtle highlight soften the article edge. The mobile layout keeps the baseline styles.

`make learn-build UV='uv --offline'` and `git diff --check` passed. Compared the home and metadata lessons in Chromium at 1024, 1280, and 1366 px, plus 390 px as a mobile control. At 1366 × 768, the home page's example heading moves from 587 px to 474 px from the top while the first line still fits 83 characters. All eight lessons passed the responsive, search, navigation, print, and reduced-motion checks. Before and after screenshots are in `/tmp/spock-paper-compare-*.png`. The live [preview](http://192.168.0.128:8005/) serves the follow-up for review.

## 2026-12-24 research paper theme implementation, main@17d58bf + uncommitted

The learning site now uses self-hosted Computer Modern-derived fonts, a ruled masthead, numbered sections, and compact tables. [paper.css](../../howsearchengineswork/docs/stylesheets/paper.css) also styles dark mode and print. Eleven numbered captions accompany the existing diagrams. [paper.py](../../howsearchengineswork/scripts/paper.py) supplies the figure palette and type. [render-figures.py](../../howsearchengineswork/scripts/render-figures.py) rebuilds all 20 assets, including five recovered animation generators. [AGENTS.md](../../AGENTS.md#learning-site-theme-and-figures) records how to maintain the theme.

The independent review of `main@17d58bf + uncommitted` passed a strict offline Zensical build and found two styling issues. The follow-up corrected the dark link color and gave print output a light palette. The final `make learn-build UV='uv --offline'` and `git diff --check` passed. Two isolated regeneration runs with Pillow 12.3.0 reproduced all 20 assets byte-for-byte. GIF dimensions, frame count, timing, and loop behavior match `17d58bf`. Checked 306 local references, 11 captions, and seven reduced-motion alternatives. Chromium verified all eight lessons at 1440, 390, and 320 px, including light and dark themes, navigation, search, reduced motion, and print colors. The local checks and screenshots are in `/tmp/spock-check-paper.*`, `/tmp/spock-check-print.cjs`, and `/tmp/spock-paper-*.png`.

The live preview is at `http://192.168.0.128:8005/`, started with `UV_CACHE_DIR=/tmp/spock-uv-cache make learn-serve UV='uv --offline' LEARN_HOST=0.0.0.0 LEARN_PORT=8005`. The next step is review of the preview. Browser checks were run in Chromium on Linux.

## 2026-12-24 research paper theme plan, main@17d58bf + uncommitted

1. **Site theme.** Owns `howsearchengineswork/zensical.toml` and `howsearchengineswork/docs/stylesheets/` (and `docs/assets/fonts/` if needed). Deliver a responsive computer science proceedings style with LaTeX-like serif typography, a ruled masthead, readable tables and code, and native search and navigation. Verify with `make learn-build UV='uv --offline'` and inspect the home and metadata pages in desktop and mobile browsers.
2. **Figure generation.** Owns `howsearchengineswork/scripts/` and the existing PNG/GIF files in `howsearchengineswork/docs/assets/`. Ship reproducible paper-style figures and animations. Preserve diagrams' data, motion, and still equivalents. Verify by running the regeneration entry point twice and checking the output hashes and GIF/still pairs.
3. **Captions and contributor guidance.** Owns `AGENTS.md` and the learning site's figure-bearing Markdown pages. Add semantic numbered captions, preserve the lesson text and reduced-motion sources, and document typography, figure generation, and preview commands. Verify with `git diff --check` and rendered HTML checks.

The manager integrates and checks all eight pages, starts an independent live preview, and records the handoff.

## 2026-12-24 approved lesson, learn-metadata@59fb808

The author approved [Metadata for large search indexes](../../howsearchengineswork/docs/metadata.md). The merge into `main` preserves `origin/main` at `ffc9a08` and `rkvv/main` at `93733fe`. It updates learning-site links to the public site’s reorganized read, write, and storage layout pages. `make learn-build docs-build UV='uv --offline'` passed, and all six distinct links from the built learning site to the built public site resolved, including their anchors.

## 2026-12-24 Iceberg and Spock sections, learn-metadata@b3f1d07

Retitled the [lesson](../../howsearchengineswork/docs/metadata.md) **Metadata for large search indexes** and updated the navigation and segments link. The Iceberg section introduces snapshots, manifests, independent commits, and file pruning. The Spock section uses the same example to explain snapshot commits and the current reader path. `make learn-build UV='uv --offline'` and `git diff --check` passed. HTTP checks confirmed the new title, section order, diagram, and segments link on the port 8004 preview.

## 2026-12-24 Iceberg as the metadata layer, learn-metadata@b3f1d07

Reframed the [Iceberg section](../../howsearchengineswork/docs/metadata.md) around a storage system that uses Iceberg to manage Tantivy segments. The diagram now shows how manifest bounds let the system open just S2 from the same S1/S2 example. The site build and `git diff --check` passed, and HTTP checks verified the revised section and diagram on port 8004.

## 2026-12-24 Iceberg comparison, learn-metadata@b3f1d07

The [lesson’s comparison](../../howsearchengineswork/docs/metadata.md) focuses on independent writers and pruning before opening data files. The pruning diagram now uses the same December 19–31 range as the Tantivy example. Verified Tantivy 0.27’s segment metadata fields and writer lock. The learning-site build and `git diff --check` passed, and the port 8004 preview serves the updated section and diagram.

## 2026-12-24 reader filtering example, learn-metadata@b3f1d07

Split reload and filtering in the [metadata lesson](../../howsearchengineswork/docs/metadata.md). The reader animation now narrows the date range to show Tantivy ruling out S1 from its fast-field bounds after the segment reader is open. Checked the behavior against Tantivy 0.27’s `open_segment_readers`, `search_with_executor`, and `search_on_u64_ff`. The build and `git diff --check` passed. HTTP checks confirmed both headings and the updated GIF and still on the port 8004 preview.

## 2026-12-24 metadata visuals, learn-metadata@b3f1d07

The [metadata lesson](../../howsearchengineswork/docs/metadata.md) now starts with Tantivy. Two animations follow the same events through a commit, a reload, and a date query. A short Iceberg comparison and a static diagram show how file bounds can rule out a file before opening it. [metadata-files.py](../../howsearchengineswork/scripts/metadata-files.py) regenerates the GIFs and PNGs with Pillow and DejaVu Sans.

`make learn-build UV='uv --offline'` and `git diff --check` passed. Chromium verified the animations at 1280px and 390px, the static fallbacks at 390px with reduced motion, and no page-level horizontal overflow. Local edits are ready for review at `http://192.168.0.128:8004/metadata/`.

## 2026-12-24 metadata lesson revision, learn-metadata@b3f1d07

Local edits revise the [writing guide](../../AGENTS.md#writing-style) around how an explanation develops from a workload, observation, or design choice. The [metadata lesson](../../howsearchengineswork/docs/metadata.md) follows one event dataset through scan planning, an append, and a merge. The snapshot table replaces the original animation and shows which files each version keeps. The navigation and [segments lesson](../../howsearchengineswork/docs/segments.md) use the new title.

`make learn-build UV='uv --offline'` and `git diff --check` passed. The dev server rebuilt the final edit, and HTTP checks verified the lesson headings and links between the metadata, segments, and merging pages. The preview is at `http://192.168.0.128:8004/metadata/`, started with `make learn-serve UV='uv --offline' LEARN_HOST=192.168.0.128 LEARN_PORT=8004`. The next step is author review.

## 2026-12-22 merge lesson complete, learn-merge@14cfae8

Built the [merging lesson](../../howsearchengineswork/docs/merging.md) at 583 `wc -w` words, in family with deletes (598) and segments (614). Its two idea-led sections: **Merging in Tantivy** continues the deletes corpus (S1 with A alive and C deleted, S2 with old B deleted, S3 with B′) into one live-only segment M with renumbered IDs and no delete file, then prices the trade — measured cold GETs 16.9/22.8/40.1/68.9 at 1/2/5/10 segments, every input byte rewritten, M cold for a warm reader until the cache covers it, old files until expire. **Merging in Spock** covers the manual `spock merge`, the pick policy (all live segments at two or more, a tenth-deleted threshold for one, reclaim when all deleted), MERGE_FANIN rounds with Tantivy's own policy off, the atomic Replace with stale retries and orphan cleanup, the exact token-total patch, and the measured merge cost (1,210 requests, $0.0011; storage 2.08 GB before expire, 1.00 GB after). The [diagram](../../howsearchengineswork/scripts/merge-segments.py) regenerates the pinned example deterministically; navigation adds the lesson after deletes, with cross-links from [segments](../../howsearchengineswork/docs/segments.md), [deletes](../../howsearchengineswork/docs/deletes.md) and [bm25](../../howsearchengineswork/docs/bm25.md).

Delegation per the plan below: three parallel engineers (lesson, diagram, navigation) and a lead review that found no blocking or major defects. Manager follow-ups: the postings bullet claims only C's unique terms `local` and `disks` leave the dictionary (`object` survives via B′, which carries old B's body), "Amazon S3" avoids colliding with segment S3, the stale-merge sentence is conditional, the warm-reader price reads "pays cold reads again until its cache covers M" per the review, and the statistics sentence links both BM25 and deletes as [DESIGN.md](DESIGN.md) requires.

Verification: `make learn-build` clean; a rendered-link check found 232 internal and 74 anchor references across 8 pages with 0 failures; Chromium at 1280×800 and 390×844 shows both headings, the nav entry, the image and no horizontal overflow; the cost-page links return 200 with the anchor present; `git diff --check` clean. No benchmark or Rust test was run: documentation and diagram only, citing the existing W1M S3 run.

The preview is running at `192.168.0.128:8003/merging/` (`python3 -m http.server 8003 -d howsearchengineswork/site`; port 8001 stays with the pre-existing service). Next: user review of the lesson, then squash into `main` and sync remotes. The following backlog candidate is snapshots and commits on object storage.

## 2026-12-22 merge lesson plan, learn-merge@93733fe

Next backlog topic: merging, and what it buys back. Branch `learn-merge` was cut from `main` at 93733fe. Facts for the lesson: merging is a manual maintainer operation in [src/maintainer/merge.rs](../../src/maintainer/merge.rs) that picks live segments (all of them when there are two or more; a lone segment only past a 10% deleted ratio; an all-deleted pick reclaims), downloads each with its native `.del`, runs a Tantivy merge that drops deleted docs and renumbers IDs, uploads one segment and commits an atomic Replace snapshot with stale retries. Measured anchors from [cost.md](../../website/docs/cost.md): cold queries averaged 16.9/22.8/40.1/68.9 GETs at 1/2/5/10 segments; the W1M merge cost 1,210 requests ($0.0011, 125 PUT + 1,085 GET); storage was 2.08 GB before `expire` and 1.00 GB after.

Plan as three parallel engineer tasks; the file sets do not overlap, so all three launch at once. None runs `make learn-build`, because concurrent builds would race on the shared `site/` output; the manager builds after integration.

1. **Lesson.** Owns `howsearchengineswork/docs/merging.md`. Writes the "Merging segments" lesson: a generic `## Merging in Tantivy` section continuing the deletes corpus (S1 with A alive and C deleted, S2 with old B deleted, S3 with B′) into one live-only segment M (0: A, 1: B′, no `.del`), what merging buys back (one segment reader instead of many with the measured GETs, deleted bytes reclaimed, BM25 statistics corrected) and its price (write-path rewrite, a new cold object for a warm reader, old files retained until expire), then `## Merging in Spock` (the manual command, pick policy, MERGE_FANIN rounds with Tantivy's own policy off, atomic Replace with stale retries, the exact token-total patch, measured costs). Acceptance: at most about 550 words, two idea-led sections with Spock only in the last, every claim checked against `src/maintainer/merge.rs`, `src/table/snapshot.rs`, `src/maintainer/tokens.rs`, `src/bin/spock.rs` and Tantivy 0.27's merger. Verify: `wc -w howsearchengineswork/docs/merging.md` and `git diff --check`.
2. **Diagram.** Owns `howsearchengineswork/scripts/merge-segments.py` and `howsearchengineswork/docs/assets/merging.png`. Draws the pinned example in the style of `scripts/deletion-vector.py`, 800×600, labels at least 17 px so mobile stays legible. Acceptance: `python3 howsearchengineswork/scripts/merge-segments.py` regenerates the PNG and changes nothing else. Verify: rerun the script and `git status --short`.
3. **Navigation and cross-links.** Owns `howsearchengineswork/zensical.toml`, `docs/segments.md`, `docs/deletes.md`, `docs/bm25.md`. Adds "Merging segments" to the Index storage nav after the deletes lesson; links `segments.md` "Later, a merge…", `deletes.md` "until merge" and the "**Merge:**" bullet, and `bm25.md` "until a merge drops them" to `merging.md`. Acceptance: every new link targets `merging.md`, no other wording changes, `git diff --check` clean. Verify: `grep -n "merging.md" howsearchengineswork/zensical.toml howsearchengineswork/docs/*.md`.

Shared contract for tasks 1 and 2: image path `assets/merging.png`; alt text "Segments S1, S2 and S3 merge into one live-only segment. S1 keeps A at local ID 0 and hides C at local ID 1 with alive bits 1 and 0. S2 hides old B with alive bit 0. S3 holds B′ at local ID 0. The merged segment holds live documents only, A at local ID 0 and B′ at 1, with no delete file."; merged IDs 0: A, 1: B′. After all three report, the manager runs `make learn-build`, checks rendered links, serves the preview, reviews the pages in Chromium at desktop and mobile widths, commits, and hands the diff to a lead review.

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
