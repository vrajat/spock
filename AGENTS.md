# Working on Spock

Spock stores Tantivy segments on object storage and uses Iceberg for snapshots. The repository-wide product requirements, technical design, and implementation plan are in [docs/PRD.md](docs/PRD.md), [docs/TRD.md](docs/TRD.md), and [docs/TASKS.md](docs/TASKS.md). Start project work from the relevant entry in [engg/](engg/).

## Branches and remotes

Keep `main` and all shared branches in sync across all applicable remotes. When pushing a change, fetch and compare the branch tips, push the same commit to each applicable remote, and verify that the tips match. If histories diverge, resolve the divergence before pushing. Keep local-only branches local and honor any limits on where a branch may be published.

The Builder service signs every commit as `1638298+vrajat@users.noreply.github.com` — the global git config covers local commits, and the forge `builder` account's primary email covers squash merges and other forge-made commits. Never use `builder@rkvv.in` in a commit: GitHub's email-privacy block (GH007) rejects pushes that expose it, and the same commit must reach both remotes unamended. `github.com/vrajat/spock` is fetched read-only as the `github` remote for tip comparison; its pushes are made by the maintainer.

## Project records

For each project or experiment, use a dedicated directory under `engg/<project>/`. Put the problem, scope, and acceptance criteria in a PRD and implementation choices and validation in a TRD. Combine them in `DESIGN.md` when a single document is easier to follow. Link to existing canonical documents when they already cover the design.

Keep a short `PROGRESS.md` in the project directory. Read it and check the current branch and worktree before resuming. Update it at useful checkpoints and before handing off. Record:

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
5. Launch one `engineer` agent per task, all at once when their files don't overlap. Each brief gives the task, the files it owns, the acceptance criteria, the verify command, and the instruction to stop and report when blocked or when it needs another file.
6. When every engineer has reported, launch one `lead` agent to review the whole diff against the acceptance criteria, re-run the verify commands, and list defects by severity with file and line.
7. Send defects back to the owning engineer as a narrow follow-up. Allow two rounds per task. If a task still fails, report it instead of launching it again.
8. Run the full verification once, update `PROGRESS.md`, and hand off with what was built, the verification result, what is still unverified, and any open decision.

## Models

The agents in `.opencode/agents/` fix a model for each role. `explore` runs on a small, cheap model, and `engineer` and `lead` run on the default model set in `.opencode/opencode.jsonc`. A subagent without a configured model inherits the manager's model, so give every new agent a model. Never use a model whose ID ends in `-fast`: on OpenCode Go it costs about twice as much per token and has a much lower monthly allowance.

## Writing style

All prose in this repo — lessons, website pages, project records, and agent replies — is written in Rajat's voice: pragmatic, structured, engineering-focused, and example-driven. It should read like an engineer explaining a concept to themselves and other experienced engineers.

Prefer:

- Concrete problem statements. Open with a plain, present-tense sentence about what the subject does: "A search engine retrieves documents from a collection and returns the best matches first." The subject is the concept, never a scene. No "One commit lands on an Iceberg table", no "Imagine", no question hooks.
- Short paragraphs. Short sentences.
- Bullets and tables. Use tables for comparisons, once, not repeated across sections.
- Small, realistic examples tied to the subject: the A/B/C corpus on the learning site, measured requests and dollars on the website, real code from `src/`.
- Explicit mental models, and a practical rule at the end of a section.

Avoid:

- Broad motivational framing and clever prose.
- Leading with jargon. Introduce a term only after the reader has seen the problem it solves, and translate it in plain language.
- Long abstract explanations before examples.
- Covering every edge case in one piece. Keep each piece narrowly scoped.

Headings describe the reader's next question, not a difficulty level ("Deep Dive", "Advanced Concepts"), and a heading must make sense before its section is read. Titles name the concept in the site's vocabulary; no lesson title names a product. "Where the three levels went" is wrong because the heading cannot say what the levels are; "Three levels in Iceberg, one file in Tantivy" is right.

When improving an existing piece, preserve its flow and core content unless explicitly asked to restructure: add bridge paragraphs, define jargon before relying on it, improve headings, tighten summaries, keep correct examples intact. Do not rewrite a piece into a different article unless asked.

## Benchmarks and docs

Use local MinIO for cache experiments unless the task calls for cloud measurements. Record sample count, build profile, dataset, cache configuration, and simulated latency. Report reader open, refresh, and query costs separately. Label what the run measured and what still needs verification.

The Spock public site is under `website/`. The separate learning site is under `howsearchengineswork/`. Use the site and preview port appropriate to the task. Keep benchmark pages focused on the result, with diagrams and compact tables where they help.
