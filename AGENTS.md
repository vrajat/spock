# Working on Spock

Spock stores Tantivy segments on object storage and uses Iceberg for snapshots. The repository-wide product requirements, technical design, and implementation plan are in [docs/PRD.md](docs/PRD.md), [docs/TRD.md](docs/TRD.md), and [docs/TASKS.md](docs/TASKS.md). Start project work from the relevant entry in [engg/](engg/).

## Branches and remotes

Keep `main` and all shared branches in sync across all applicable remotes. When pushing a change, fetch and compare the branch tips, push the same commit to each applicable remote, and verify that the tips match. If histories diverge, resolve the divergence before pushing. Keep local-only branches local and honor any limits on where a branch may be published.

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

## Benchmarks and docs

Use local MinIO for cache experiments unless the task calls for cloud measurements. Record sample count, build profile, dataset, cache configuration, and simulated latency. Report reader open, refresh, and query costs separately. Label what the run measured and what still needs verification.

The Spock public site is under `website/`. The separate learning site is under `howsearchengineswork/`. Use the site and preview port appropriate to the task. Keep benchmark pages focused on the result, with diagrams and compact tables where they help.
