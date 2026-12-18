# spock-data

Converts the standard corpora and query sets into spock batch files (the `ingest/batch.rs` format in `docs/TRD.md`, JSONL). It is its own Cargo package and does not depend on the engine. It writes only under `$SPOCK_DATA`, and refuses a path inside this repository. `scripts/bench/box-run.sh` builds it on the bench box and runs it from `scripts/bench/datasets.tsv`.

```sh
cargo build --release --manifest-path tools/datasets/Cargo.toml
export SPOCK_DATA=~/personal/spock-data
```

## Downloads

The tool does not fetch anything. Keep the corpora compressed; the converters stream from the compressed files.

| File | Size | Command (run in `$SPOCK_DATA/downloads`) |
|---|---|---|
| luceneutil Wikipedia lines (the file luceneutil's `initial_setup.py -download` fetches) | 6,299,260,005 bytes lzma | `curl -L -C - -O https://pub-6de3254d7180436684278e0ec33ada22.r2.dev/enwiki-20120502-lines-1k-fixed-utf8-with-random-label.txt.lzma` |
| Rally `pmc` `documents.json.bz2` (`pmc/track.json`: 574,199 docs, 23.3 GB uncompressed) | 5,931,724,449 bytes bz2 | `curl -L -C - -o pmc-documents.json.bz2 https://rally-tracks.elastic.co/pmc/documents.json.bz2` |
| luceneutil tasks | < 1 MB | `curl -LO https://raw.githubusercontent.com/mikemccand/luceneutil/main/tasks/wikimedium.1M.nostopwords.tasks` (and `wikimedium.10M.nostopwords.tasks`) |
| search-benchmark-game queries | 83 KB | `curl -L -o sbg-queries.txt https://raw.githubusercontent.com/quickwit-oss/search-benchmark-game/master/queries.txt` |
| K8S docs (`content/en/docs`) | shallow clone | `git clone --depth 1 https://github.com/kubernetes/website`, then `folder website/content/en/docs --name k8s` |

## Commands

| Command | Output under `$SPOCK_DATA` |
|---|---|
| `wiki --lines <file> [--docs 1000000] [--tail n] [--name w1m]` | `batches/<name>/load.jsonl.gz` (id `w<n>`, title, body, `fields.date`, Wikipedia URL) and `tail.jsonl.gz` (the next records, for inserts; default 11% of `--docs`) |
| `pmc --docs-file <documents.json.bz2> [--docs 564199] [--tail 10000]` | `batches/pmc/load.jsonl.gz` (id = accession, title = `name`, `fields.journal`, `fields.date`; bodies over 1 MiB cut at a character boundary and counted) and `tail.jsonl.gz` |
| `folder <dir> --name k8s [--id-template /{path}/] [--url-template ...] [--strip <regex>]... [--exclude <glob>]...` | `batches/<name>/load.jsonl.gz`; a root `index` / `_index` gets id `/`; Markdown keeps `body_format: "markdown"` |
| `changes --base <corpus> --pct 1\|10 [--seed 1] [--batch-id n]` | `batches/<corpus>/change-<pct>.jsonl.gz`: 80% updates (about 10% of sentences replaced from tail sentences), 10% deletes, 10% inserts from the tail (the 10% batch after the 1% batch's; with the same seed it also leaves out the ids the 1% batch deleted), then the `__probe__` line with `fields.batch` (default 2 for 1%, 3 for 10%) |
| `lucene-tasks <file.tasks> --slice w1m` | `queries/lq-<slice>.jsonl` with `category`; other categories counted in `queries/skipped.json` |
| `sbg-queries <queries.txt>` | `queries/sbg.jsonl` with `category` (first tag) and `tags` |
| `term-bands --corpus pmc [--seed 1] [--per-category 100] [--name pq]` | `queries/<name>.jsonl`: `HighTerm`, `MedTerm`, `LowTerm`, `AndHigh*`, `OrHigh*`, `*Phrase` |
| `check <batch>` | Prints the line count, or the first line that breaks the batch format and the rule it breaks |

- Every command prints a JSON report. Converters validate each line and count rejected lines instead of writing them.
- **Query translation:** each query is scoped to `body`. Required terms become `+body:t`, negated terms `-body:t`, phrases `body:"a b"`. A term that is not one alphanumeric word is quoted.
- **Kept luceneutil categories:** `High/Med/LowTerm`, `AndHigh*`, `OrHigh*` and `High/Med/LowPhrase`. Every other category is skipped and counted.
- **Term bands:** a band is a range of document frequency over the converted corpus: High ≥ 10%, Med 1–5%, Low 0.1–0.5%. The counts use alphabetic words of 3–20 characters in `body`. Phrases are adjacent word pairs from 2,000 seeded documents, banded by the rarer word.
- **Seeds:** the same seed and inputs give byte-identical files.
- **Test samples:** `samples/` holds small inputs written for the tests in each source's format. `samples/NOTICE.md` lists each sample's source, licence, and what was copied from the source versus written for the tests.
