# Working on Spock

Spock stores Tantivy segments on object storage and uses Iceberg for snapshots. The repository-wide product requirements, technical design, and implementation plan are in [docs/PRD.md](docs/PRD.md), [docs/TRD.md](docs/TRD.md), and [docs/TASKS.md](docs/TASKS.md). Start project work from the relevant entry in [engg/](engg/README.md).

## Project records

For each project or experiment, use a dedicated directory under `engg/<project>/`. Put the problem, scope, and acceptance criteria in a PRD and implementation choices and validation in a TRD. Combine them in `DESIGN.md` when a single document is easier to follow. Link to existing canonical documents when they already cover the design.

Keep a short `PROGRESS.md` in the project directory. Read it and check the current branch and worktree before resuming. Update it at useful checkpoints and before handing off. Add entries newest first, each headed with the date, the kind of entry, and `branch@sha` for the commit it describes, adding `+ uncommitted` for work not yet committed. A review cites the commit it reviewed. Mark an entry that a later one overturns as superseded rather than rewriting it. Record:

- The current branch or commit, including relevant uncommitted work.
- What changed and why, with links to the relevant files.
- Commands run, what passed or failed, and where to find the evidence.
- The next actionable step, open decisions, and any running services needed to continue.

Keep key findings and small, reusable benchmark summaries in the repo. For larger artifacts, record their location and the command and inputs needed to regenerate them. Treat session IDs and temporary paths as local clues. Keep credentials out of project records.

## Roles

For substantial project work, the primary agent is the manager. Handle small follow-ups directly when delegation would cost more than the work itself.

- **Manager.** Owns scope, the design in `engg/<project>/`, the task breakdown, integration, `PROGRESS.md`, and the handoff to the user. Decides what runs, and accepts or rejects work. Does not write most of the code.
- **Engineers.** Inexpensive agents for bounded implementation and benchmark tasks. Each brief names the files the engineer owns, the acceptance criteria, and the commands that must pass. Engineers that run at the same time own disjoint files. They report what changed, what they ran, and what they could not verify.
- **Lead.** A separate agent that wrote none of the change. Reviews the architecture against the project design and [docs/TRD.md](docs/TRD.md), the code, the benchmark method and evidence, and the engineering docs (`DESIGN.md`, `PROGRESS.md`, public pages) for claims the evidence does not support. Reports findings ranked by severity. The manager decides, and routes fixes back to engineers.

Work in this order: design, implementation, lead review, fixes, benchmarks, lead review of results and docs, then the manager updates `PROGRESS.md` and hands off.

## Benchmarks and docs

Use local MinIO for cache experiments unless the task calls for cloud measurements. Put the latency proxy in [scripts/bench](scripts/bench/) in front of it to emulate S3 request latency and per-connection bandwidth. Benchmark release builds. Record sample count, build profile, dataset, cache configuration, and the emulated latency and bandwidth. Report reader open, refresh, and query costs separately. Label what the run measured and what still needs verification.

The Spock public site is under `website/`. The separate learning site is under `howsearchengineswork/`. Use the site and preview port appropriate to the task. Keep benchmark pages focused on the result, with diagrams and compact tables where they help.
