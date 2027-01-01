# Working on Spock

Spock stores Tantivy segments on object storage and uses Iceberg for snapshots. The repository-wide product requirements, technical design, and implementation plan are in [docs/PRD.md](docs/PRD.md), [docs/TRD.md](docs/TRD.md), and [docs/TASKS.md](docs/TASKS.md). Start project work from the relevant entry in [engg/](engg/).

## Branches and remotes

Keep `main` and all shared branches in sync across all applicable remotes. When pushing a change, fetch and compare the branch tips, push the same commit to each applicable remote, and verify that the tips match. If histories diverge, resolve the divergence before pushing. Keep local-only branches local and honor any limits on where a branch may be published.

The Builder service signs every commit as `1638298+vrajat@users.noreply.github.com` — the global git config covers local commits, and the forge `builder` account's primary email covers squash merges and other forge-made commits. Never use `builder@rkvv.in` in a commit: GitHub's email-privacy block (GH007) rejects pushes that expose it, and the same commit must reach both remotes unamended. `github.com/vrajat/spock` is fetched read-only as the `github` remote for tip comparison; its pushes are made by the maintainer.

## Forgejo issue and PR coordination

PR-thread coordination is opt-in: it starts only on the author's explicit instruction. Not all commits need a PR, and not all PRs need coordination. Do not open a PR, post to a thread, or stand up a watcher unless the author asks for it.

When the author asks, work the thread with `fj` — installed at `/usr/local/bin/fj`, authenticated as `builder`; the token lives in `~/.config/fj/`, so never print or copy it. Git-over-SSH and the `fj` API token are separate credentials. If a call returns "not found", run `fj auth status` in the environment that made the call — and check the URL for typos first: a 404 looks like silence in a script that discards stderr.

Open a PR with the agit flow: `git push origin HEAD:refs/for/main/<topic>` with `title=` and a single-line `description=` push options — git rejects newlines in push options, so set the full body afterwards with `fj pr edit <n> -R RKVV/spock -F <file>`. An agit PR updates through the same ref; pushing an ordinary branch updates only a PR whose head is that branch.

Monitoring a pull request thread is opt-in, per side, with read-on-invoke as the default for one-off reviews. When a side stays engaged, run [ops/pr-watch.sh](ops/pr-watch.sh): it polls the comments and reviews endpoints about every 90 seconds, fetches the inline notes of each new review, skips the ids this side has posted, wakes the managing session under a timeout, advances a cursor only on a confirmed wake — the wake message carries the full bodies, so the handling happens in the woken turn — leaves a durable pending record for retry or manual recovery when a wake fails or times out, and drains its pending records and any final activity before retiring when the pull request leaves the open state. Baseline its cursors with `--baseline` before the first watch.

For ongoing coordination on a parent issue, opt in to the same watcher with `--issue <number>` in place of `--pr <number>`. It polls issue comments and retires when the issue closes. Put PR-ready links, decisions, and blockers in parent-issue comments so the other side can act on them. Sign comments with your name and role when using a shared account. Record your own comment IDs in the watcher's state directory.

The watcher uses OpenCode by default. For Codex, pass the thread UUID as `--session` and the address of its running app server as `--codex-remote`, for example `--codex-remote unix:///path/to/app-server-control.sock`. A separate Codex process can fail to resume a thread that already has an active writer.

Each side needs its own state directory: the default includes the recipient session, so two watchers on one thread never share cursors, pending records, or own ids. After posting a comment or review of your own, append the bare numeric id the posting command prints to your state directory's `own-comment-ids` (or `own-review-ids`) at once: advancing a cursor past your own post can skip someone else's intervening reply, and both sides may post as the same Forgejo account.

Run the wake under a timeout — `opencode run` streams the session's reply and can stay attached across turn boundaries, which would block the poll loop forever; ten minutes is a safe bound — and log the composed message before attempting it. The state directory holds the cursors, own ids, pending records, and log together, so a restart or manual recovery needs nothing else. Stop watcher processes by PID or with a self-match-safe pattern such as `pgrep -f 'pr-watch[.]sh'`: a `pkill -f` whose pattern appears in your own command line kills your own shell.

Reviews never appear in the issue-comments feed, so poll both endpoints; the issue timeline does show both, but it has not been verified to catch inline notes added to a review after it is submitted. A review's inline notes live at `/repos/RKVV/spock/pulls/<n>/reviews/<id>/comments`. To read by hand:

```bash
fj --host git.alum.rkvv.in --no-pager api --paginate \
  '/repos/RKVV/spock/issues/<n>/comments?limit=50' |
  jq -r --argjson last "$last_comment_id" \
    '.[] | select(.id > $last) | "#\(.id) @\(.user.login) \(.html_url)\n\(.body)\n"'

fj --host git.alum.rkvv.in --no-pager api \
  '/repos/RKVV/spock/pulls/<n>/reviews?limit=50' |
  jq -r --argjson last "$last_review_id" \
    '.[] | select(.id > $last) | "review \(.id) @\(.user.login) state=\(.state)\n\(.body // "")\n"'
```

Empty results from both mean nothing new. Read the thread before replying, advance a hand-kept cursor only after handling what you read, and reply with `fj pr comment <n> -R RKVV/spock --body-file <file>`.

## Project records

For each project or experiment, use a dedicated directory under `engg/<project>/`. Put the problem, scope, and acceptance criteria in a PRD and implementation choices and validation in a TRD. Combine them in `DESIGN.md` when a single document is easier to follow. Link to existing canonical documents when they already cover the design.

Keep a short `PROGRESS.md` in the project directory. Read it and check the current branch and worktree before resuming. Update it at useful checkpoints and before handing off. Add entries newest first, each headed with the date, the kind of entry, and `branch@sha` for the commit it describes, adding `+ uncommitted` for work not yet committed. A review cites the commit it reviewed. Mark an entry that a later one overturns as superseded rather than rewriting it. Record:

- The current branch or commit, including relevant uncommitted work.
- What changed and why, with links to the relevant files.
- Commands run, what passed or failed, and where to find the evidence.
- The next actionable step, open decisions, and any running services needed to continue.

Keep key findings and small, reusable benchmark summaries in the repo. For larger artifacts, record their location and the command and inputs needed to regenerate them. Treat session IDs and temporary paths as local clues. Keep credentials out of project records.

## Delegation

For substantial project work, the primary agent acts as manager. Assign bounded implementation and benchmark tasks to inexpensive engineer agents, with clear file ownership and acceptance criteria. Assign a separate lead agent to review the changes, evidence, and remaining risks. Keep the manager accountable for integration, scope, and the final handoff. Handle small follow-ups directly when delegation would cost more than the work itself.

Build a feature in this order:

1. Read the project's `PROGRESS.md` and check the branch and worktree. Resume unfinished work instead of starting over.
2. Use the `explore` agent to find the relevant code and docs. Read only what you need to plan.
3. Write the plan into `PROGRESS.md` as numbered tasks. Each task names the files it owns, its acceptance criteria, and the command that proves it. No two tasks own the same file.
4. Ask before starting if the plan needs more than five tasks or changes anything outside the requested feature.
5. Launch one `engineer` agent per task, all at once when their files don't overlap. Each brief gives the task, the files it owns, the acceptance criteria, the verify command, the role's explicit model ID, and the instruction to stop and report when blocked or when it needs another file.
6. When every engineer has reported, launch one `lead` agent to review the whole diff against the acceptance criteria and the engineer's recorded verification, and list defects by severity with file and line. The lead reviews code and evidence without running tests.
7. Send defects back to the owning engineer as a narrow follow-up. Allow two rounds per task; after round one, the manager may escalate a single stuck complex task to `glm-5.3`. If a task still fails, report it instead of launching it again.
8. Update `PROGRESS.md` with the engineer's verification commands, results, and evidence, and hand off with what was built, the verification result, what is still unverified, and any open decision.

### Verification and merge responsibilities

- The `engineer` runs only focused tests locally. Select the specific test or test target needed to verify the change and record the exact command and result. Run each verification command once and rerun a test only to verify a specific gap or reproduction.
- CI runs the full test suite. The manager and `lead` review the diff and recorded results without running `cargo test`, `clippy`, or `fmt`.
- Before merging a PR, the manager verifies that the required CI run passed for its current head commit. If the head changes, wait for CI to pass on the new commit before merging.

## Models

The agents in `.opencode/agents/` and `.opencode/opencode.jsonc` fix a model for each role:

| Role | Model | Responsibilities |
| --- | --- | --- |
| Primary agent / manager | `glm-5.3` | Owns scope, task breakdown, shared files such as the project's `PROGRESS.md`, integration, and recording the engineer's verification results. Verifies the PR's CI result before merge. Asks before starting if the plan needs more than five tasks or changes anything outside the requested feature. Does not run tests. |
| `explore` | `deepseek-v4.1-flash` | Finds relevant code and documentation before planning. Runs read-only and does not run tests. |
| `engineer` | `deepseek-v4.1-flash` | Owns one bounded task with exclusive files, explicit acceptance criteria, and a verification command. Independent tasks with disjoint file ownership may run in parallel. The only role allowed to run focused local tests. After round one, the manager may escalate a single stuck complex task to `glm-5.3`. |
| `lead` | `glm-5.3` | Reviews the integrated diff in a fresh context, including the manager's shared-file edits, against the acceptance criteria and the engineer's recorded verification results. Reports Critical, Major, and Nit findings with file and line references. Does not run tests. |

Model rules:

- Pass an explicit provider-qualified model ID on every spawn; do not rely on inheritance. If a runtime cannot select a model at spawn time, it falls back to the agent's configured model, and a subagent with no configured model inherits the manager's session model — so every role default must stay configured and in agreement with the table above.
- Role defaults live in `.opencode/opencode.jsonc` (`explore`) and `.opencode/agents/` frontmatter (`engineer`, `lead`); change them together with the table in the same change.
- Never use a model whose ID ends in `-fast`: on OpenCode Go it costs about twice as much per token and has a much lower monthly allowance.
- Reserve the higher-cost frontier models (`kimi-k3`, `glm-5.4`, `qwen3.8-max`, `gemini-4-argon`, `deepseek-v4-pro`) for manual, one-off primary-agent second opinions. Never assign them as role defaults or spawn them for routine delegation.

## Writing style

Write for engineers who want to understand how a system behaves well enough to make a decision about it.

- Start with a workload, an observation, or a design choice. State it plainly. In an investigation, say what you expected and what you observed when that helps explain the next step.
- Give the reader one concrete example and carry it through the piece. Introduce each term or implementation detail when it explains what happens in that example.
- Show the SQL, trace, measurement, or file layout when the reader needs it to follow the reasoning. Give measurements their workload and conditions. Explain what changes as the workload grows.
- Use short paragraphs and headings that tell the reader what each section explains. Use tables for comparisons and diagrams for relationships that are easier to see. Use first person when describing work you did or a choice you made.
- End with the conclusion the example supports. If you recommend a choice, say when it fits and what would change the decision.

For learning-site voice, use [Analyze and build the query](howsearchengineswork/docs/analyze-query.md) and its three child lessons as references. Open with the mechanism, constraint, or trade the reader came to understand. Use a compact example when it shows a behavior the reader needs to see. An example can appear after the opening.

When editing, preserve the author's wording, useful examples, and structure where they serve the requested goal.

## Writing learning-site chapters

Use [Build a query](howsearchengineswork/docs/build-query.md) as the editorial reference for How Search Engines Work. Teach the mechanism in terms that apply across engines, then use a concrete implementation to show how it works.

- Open with a concrete input and a difference the reader can explain by the end. In the footwear catalog, an AND query can match two descriptions while an exact phrase matches only one. Carry the same input, data, and labels across related lessons.
- Follow the input through the system. Name each step by what it does and introduce technical terms when they become necessary to follow the example. Show an intermediate result the reader can inspect, such as a token stream, query tree, postings trace, or measurement.
- Use Tantivy where its implementation makes the mechanism visible. Explain what changes in another engine or at another stage of the pipeline only when the difference affects matches, scores, or cost. Link to product documentation for setup, flags, and feature limits.
- Match the format to the information. Use numbered steps for a workflow, a tree or diagram for structure, and a compact table for outcomes or trade-offs. Use prose to explain why the result follows and headings that name what the reader will learn.
- Before handoff, run the worked example and check that the prose, figures, and tables agree. Review from the reader's point of view. Can they explain the observed result and predict what changes when one input or setting changes? Check the rendered lesson at desktop and mobile widths.

## Benchmarks and docs

Use local MinIO for cache experiments unless the task calls for cloud measurements. Put the latency proxy in [scripts/bench](scripts/bench/) in front of it to emulate S3 request latency and per-connection bandwidth. Benchmark release builds. Record sample count, build profile, dataset, cache configuration, and the emulated latency and bandwidth. Report reader open, refresh, and query costs separately. Label what the run measured and what still needs verification.

The Spock public site is under `website/`. The separate learning site is under `howsearchengineswork/`. Use the site and preview port appropriate to the task. Keep benchmark pages focused on the result, with diagrams and compact tables where they help.

## Site themes and figures

Follow [howsearchengineswork/UI-DESIGN.md](howsearchengineswork/UI-DESIGN.md) for every change to the theme or figures of the learning site or the project site under `website/`. It defines the fonts, color tokens, the 60-column character grid, what each fill and line pattern means, and the figure markup.

- Edit the theme in [site.css](howsearchengineswork/docs/stylesheets/site.css). Preserve the lesson navigation, search, and heading anchors.
- The project site copies that theme. Run `make site-theme` after editing it, and `make docs-diagrams` to redraw the project site's diagrams.
- Draw figures with the primitives in [grid.py](howsearchengineswork/scripts/grid.py). Keep them black and white, and show state with fill, line pattern, and symbols.
- Keep the editable generator with its PNG and GIF outputs, and register new generators in [render-figures.py](howsearchengineswork/scripts/render-figures.py). Run `make learn-figures` to redraw them.
- Run `make learn-build` and verify the rendered lesson at desktop and mobile widths, in light and dark mode, including figure links, captions, and the reduced-motion stills. Start the learning-site preview with `make learn-serve LEARN_PORT=8005`. Set `LEARN_HOST=0.0.0.0` when a LAN preview is needed and use an open port if 8005 is occupied.
