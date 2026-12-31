# Terms aggregation MinIO/latency-proxy benchmark (#41 task 2)

Date: 2026-12-31. Branch `terms-aggregation` at `ec5507d + uncommitted` before this task's
commit. New files owned by this task: [`tests/terms_bench.rs`](../../tests/terms_bench.rs)
and this document. `src/query/terms.rs` is unchanged: the provisional cap was measured and
retained at **8 MiB** (see [Postings-range cap](#postings-range-cap)).

The benchmark exercises the production warmed attribute terms path on local MinIO through
the delay/bandwidth proxy for the three required workloads: the captured seven-document
panel corpus (terms-only and nested service-breakdown), a dense low-cardinality attribute
(30,000 documents, 5 values), and near-cap cardinality (30,000 documents, 10,000 distinct
values across three segments). Every cold synchronous collection and every warm repeat
(prepare, collect, and the additive `search_response` wrapper used by HTTP `_search`/
`_msearch`) made zero store requests and zero rounds.

## Setup

- **Build/profile:** release (`cargo test --release --offline --locked --test terms_bench`);
  JSON output records `"profile": "release"`.
- **Object store:** MinIO container `spock-bench-minio` (`minio/minio:latest`, Docker mode
  because no native `minio` binary is installed on this host), bucket `spock-bench`, on
  `127.0.0.1:19000`.
- **Proxy:** `target/bench-tools/delay-proxy` built from [delay-proxy.go](../../scripts/bench/delay-proxy.go),
  listening `127.0.0.1:19035` and forwarding to `http://127.0.0.1:19000`:
  `-p50 30ms -p99 150ms -mbps 40 -aggregate-mbps 200 -conn-delay 15ms` (default
  `-seed 1`). The proxy adds a lognormal first-byte delay per request, caps each response
  stream at 40 MiB/s and all streams together at 200 MiB/s, and adds 15 ms to the first
  request of each new client connection. It forwards Range headers and SigV4 untouched.
- **Stack calibration** (`/home/rajat/.local/state/spock-terms-bench/stack.json`, written by
  [minio-up.sh](../../scripts/bench/minio-up.sh)): 50 small ranged GETs on one kept-alive
  connection gave direct MinIO p50 **0.47 ms** (first 1.37 ms) and proxied p50 **40.36 ms**
  (first 31.34 ms).
- **State/logs:** `/home/rajat/.local/state/spock-terms-bench/`; scratch `TMPDIR` was
  `/home/rajat/.local/state/spock-terms-bench/tmp`. The test clears its own unique
  `s3://spock-bench/terms-bench/terms-bench-<uuid>/` prefix at the end.
- **Clean shutdown:** the proxy received SIGINT after the run and printed
  `connections=13 requests=737 response_bytes=6138469 sampled_delay_ms p50=30.5 p90=71.4 p99=145.8 max=300.4`
  (saved as `proxy.log`). MinIO logs were saved as `minio.log`; the container
  `spock-bench-minio` and volume `spock-bench-minio-data` were removed. No MinIO, proxy, or
  spock processes remain.

## Datasets

All indexes are created with `spock.timestamp-field = @timestamp`; every document carries
one string attribute `container` and a timestamp in the captured three-minute window
(`1797768000000..1797768179999`) unless noted below. Each index has three appended segments.

| Workload | Documents | Segments | Distinct `container` values | Shape |
|---|---:|---:|---:|---|
| Captured panel corpus | 7 | 3 (3/2/2 docs) | 3 (`worker`, `db`, `api`) | Exact captured seven-doc attribute fixture; two documents outside the range |
| Dense low-cardinality | 30,000 | 3 (10,000 docs each) | 5 (`v0`..`v4`) | Each segment has 2,000 docs per value; dense postings lists |
| Near-cap cardinality | 30,000 | 3 (10,000 docs each) | 10,000 (`c00000`..`c09999`) | Each segment holds all 10,000 distinct values once; 3 docs per value globally |

Requests are the captured `_msearch` item bodies from
[`fixtures/grafana/terms-only.json`](../../fixtures/grafana/terms-only.json) and
[`fixtures/grafana/terms-service-breakdown.json`](../../fixtures/grafana/terms-service-breakdown.json):
`size: 0` hits, `@timestamp` range plus `query_string: "*"`, outer terms `size: 10`,
`order: {"_key": "desc"}`, `min_doc_count: 1`; the service-breakdown variant adds the nested
`1m` `date_histogram` (`min_doc_count: 0`, `extended_bounds` `1797768000000..1797768179999`).
The captured cases compare the cold and warm result wire JSON against the captured expected
aggregations; the synthetic cases check exact bucket keys/counts, `sum_other_doc_count`,
matching totals, and nested sums.

## Methodology

`tests/terms_bench.rs` runs only when `SPOCK_S3_TEST_URL` is set (otherwise it is a no-op
test, like `tests/s3.rs`). Defaults: **3 cold samples** and **5 warm samples** per case
(`SPOCK_TERMS_BENCH_COLD`, `SPOCK_TERMS_BENCH_WARM`).

- **Cold sample:** a fresh `Reader::open_with_counts(&index, ReaderConfig::default())`
  (default 256 MiB memory-only block cache, default 1 MiB suffix `first_read`), then
  `Counters::scope(terms::prepare(...))`, then `Counters::scope(prepared.collect())`.
  Reader open is timed and counted separately from prepare.
- **Warm samples:** after the first cold sample on the same reader/view, `terms::prepare`
  and `prepared.collect` are repeated five times under `Counters::scope`, asserting zero
  requests, zero bytes, zero rounds and identical results/stats. The additive production
  wrapper `search_response(...)` is also run warm once per case and asserted zero reads/
  rounds and equal wire aggregation.
- **Counters:** `Counters` record S3 GET/RangeGet/HEAD/LIST/PUT/DELETE requests, bytes,
  retries, and the explicit reader rounds (`count_rounds`); warm repeats count zero rounds.
- **WarmStats:** `postings_range_bytes` is the sum across segments of the contiguous
  attribute postings bytes from the first to last candidate `TermInfo` range; it is the
  logical value checked against `MAX_POSTINGS_WARM_BYTES`. Store bytes include block-cache
  reads (16 KiB blocks, coalesced) and dictionary/base-query warm-up, so they are larger
  than the logical span.
- **Decoded collection work (dense):** computed from the deterministic fixture because
  every document has exactly one string attribute and the base query matches all docs. Pass
  1 decodes candidate postings for every document; the nested pass 2 additionally decodes
  postings for the returned buckets (all five dense values for `size: 10`).
- **Memory:** process `VmRSS`/`VmHWM` from `/proc/self/status` before/after prepare/collect
  and `WarmStats.prepared_structure_bytes`. RSS is process-wide and cumulative across cases
  in one test process; prepared-structure bytes are per-case and exact for the retained
  structures.

## Results

### Shapes, postings accounting, and store counters

Cold counters are identical across all three cold samples (they are shown once); warm
repeat counters are zero for every warm sample and for the production wrapper.

| Case | docs/seg/values | Candidate terms | Postings terms | Postings bytes | Postings range bytes | Cap |
|---|---|---:|---:|---:|---:|---:|
| `captured-terms-only` | 7/3/3 | 3 | 5 | 7 | 7 | 8,388,608 |
| `captured-service-breakdown` | 7/3/3 | 3 | 5 | 7 | 7 | 8,388,608 |
| `dense-terms-only` | 30000/3/5 | 5 | 15 | 13,140 | 13,140 | 8,388,608 |
| `dense-service-breakdown` | 30000/3/5 | 5 | 15 | 13,140 | 13,140 | 8,388,608 |
| `near-cap-terms-only` | 30000/3/10000 | 10,000 | 30,000 | 59,616 | 59,616 | 8,388,608 |
| `near-cap-service-breakdown` | 30000/3/10000 | 10,000 | 30,000 | 59,616 | 59,616 | 8,388,608 |

Counter columns are **bytes / requests / rounds**:

| Case | Cold reader open | Cold prepare | Cold sync collect | Warm repeat prepare; collect | Prepared structure B |
|---|---:|---:|---:|---:|---:|
| `captured-terms-only` | 33,424 / 9 / 5 | 0 / 0 / 0 | 0 / 0 / 0 | 0/0; 0/0 | 939 |
| `captured-service-breakdown` | 33,424 / 9 / 5 | 0 / 0 / 0 | 0 / 0 / 0 | 0/0; 0/0 | 939 |
| `dense-terms-only` | 112,950 / 9 / 5 | 98,304 / 6 / 2 | 0 / 0 / 0 | 0/0; 0/0 | 1,466 |
| `dense-service-breakdown` | 112,950 / 9 / 5 | 98,304 / 6 / 2 | 0 / 0 / 0 | 0/0; 0/0 | 1,466 |
| `near-cap-terms-only` | 113,878 / 9 / 5 | 180,224 / 8 / 3 | 0 / 0 / 0 | 0/0; 0/0 | 1,740,616 |
| `near-cap-service-breakdown` | 113,878 / 9 / 5 | 180,224 / 8 / 3 | 0 / 0 / 0 | 0/0; 0/0 | 1,740,616 |

The seven-document segments fit entirely in the reader's default 1 MiB suffix read, so
their cold prepare makes no additional requests; the cold open itself reads 33,424 bytes in
9 requests over 5 rounds. Dense and near-cap cold prepare reads are all RangeGets:
dense 6 RangeGets/98,304 B/2 rounds, near-cap 8 RangeGets/180,224 B/3 rounds. Every case's
cold synchronous `collect()` made zero requests, zero bytes, and zero rounds across all
three samples; warm prepare/collect and the warm production wrapper made zero requests/
bytes/rounds across all five repeats.

### Latency (milliseconds)

Cold values are median (min–max) over 3 fresh-reader samples; warm values are median
(min–max) over 5 repeats on the first cold reader. Wrapper is the single warm
`search_response` check.

| Case | Cold prepare | Cold collect | Warm prepare | Warm collect | Warm wrapper | Wrapper req/round |
|---|---:|---:|---:|---:|---:|---:|
| `captured-terms-only` | 0.13 (0.08–0.14) | 0.11 (0.08–0.13) | 0.04 (0.04–0.05) | 0.03 (0.03–0.04) | 0.07 | 0/0 |
| `captured-service-breakdown` | 0.11 (0.07–0.42) | 0.08 (0.06–0.35) | 0.27 (0.20–0.36) | 0.28 (0.13–0.33) | 0.59 | 0/0 |
| `dense-terms-only` | 105.50 (89.38–121.43) | 0.17 (0.16–0.27) | 0.04 (0.04–0.07) | 0.13 (0.13–0.13) | 0.17 | 0/0 |
| `dense-service-breakdown` | 109.03 (82.05–181.48) | 0.83 (0.74–0.91) | 0.04 (0.04–0.07) | 0.75 (0.70–0.77) | 0.80 | 0/0 |
| `near-cap-terms-only` | 217.71 (216.55–258.36) | 18.68 (13.73–42.65) | 7.54 (7.51–7.80) | 13.72 (13.68–13.78) | 21.35 | 0/0 |
| `near-cap-service-breakdown` | 145.54 (127.16–215.76) | 14.08 (14.00–14.56) | 7.45 (7.31–7.59) | 13.87 (13.65–13.90) | 21.20 | 0/0 |

### Per-workload observations

1. **Captured 7-doc panel/corpus.** Both captured requests produce exact fixture
   aggregations: terms-only `worker=3, db=1, api=1`; service-breakdown adds `worker [2,1,0]`,
   `db [0,1,0]`, `api [0,0,1]`. The logical postings range is 7 bytes across 3 segments; the
   cold open cost dominates because the tiny index is loaded with each segment suffix read.
   Warm repeats make zero requests/rounds.

2. **Dense low-cardinality.** 30,000 docs / 5 values / 3 segments decode **30,000 posting
   documents in pass 1** (terms-only) and **60,000 posting documents across both passes**
   (nested service-breakdown, since all 5 returned values cover all documents), yet the
   compressed postings range is only **13,140 bytes** (~0.44 bytes per decoded doc) and cold
   prepare reads 98,304 store bytes. Collection stays sub-millisecond (0.17 ms terms-only,
   0.83 ms nested), while cold prepare latency is ~82–181 ms dominated by the proxy's
   per-request delay and RTTs over 6 RangeGets/2 rounds. **The compressed postings-range
   byte cap bounds I/O only; it is not a bound on decoded collection work or CPU**, so dense
   attributes can accept a request with tiny compressed bytes and many decoded doc ids. The
   measured collection cost remains bounded by the 30,000 docs in this fixture (60k decoded
   with nested) and is reported separately from I/O.

3. **Near-cap cardinality.** 30,000 docs / 10,000 distinct values / 3 segments yields exactly
   10,000 candidate terms and 30,000 postings terms, accepted below the 10,000-term candidate
   cap and the 8 MiB postings cap. Logical postings range is **59,616 bytes** (actual cold
   prepare 180,224 store bytes over 8 RangeGets/3 rounds), and nested term pass 2 decodes only
   the 30 documents in the returned top 10 values. Warm prepare still spends ~7.5 ms building
   the 10,000-term union and term metadata even with zero store reads/rounds; warm collect is
   ~13.9 ms for pass 1/2; cold prepare is ~146–218 ms through the proxy. `prepared_structure_bytes`
   is ~1.74 MB.

### Explicit budget overflow

The near-cap accepted case measures `postings_range_bytes = 59,616`. The overflow check used
`terms::prepare_with_postings_limit(...)` with an injected limit of **59,615** (one byte
below the exact accepted span; the production wrapper passes `MAX_POSTINGS_WARM_BYTES` to
the same check). It rejected with HTTP **400** `illegal_argument_exception`:

> `[terms] attribute postings range bytes 59616 exceed the maximum of 59615 bytes warmed for one request; narrow the query or aggregate a lower-volume attribute`

- **Cold overflow attempt:** 46.31 ms, 2 RangeGets / 32,768 bytes / **1 round** — only the
  asynchronous dictionary enumeration round. The accepted cold prepare for the same request
  made 8 requests / 180,224 bytes / 3 rounds, so the rejected request did not fetch the
  postings range or warm the base query and performed no partial fetch.
- **Warm repeat of the same overflow request on the same reader:** 7.06 ms, **0 requests /
  0 bytes / 0 rounds**, proving the rejection point is before any postings-range fetch.
- **Synchronous reads:** rejection returns no `PreparedTerms`; the collection step is never
  entered, `sync_reads = 0`, and the store counters are unchanged after the cached-dictionary
  repeat.

Existing unit/file tests in `src/query/terms.rs` and `tests/opensearch.rs` continue to pin
the exact cap boundary (`limit == bytes` accepted, `limit == bytes - 1` rejected), the
10,000-candidate/outer/nested caps, and all prior terms behavior; this benchmark adds the
same overflow proof against a real S3-backed late-stage request.

## Postings-range cap

**Final value: `MAX_POSTINGS_WARM_BYTES = 8 * 1024 * 1024 = 8,388,608` bytes (unchanged from
`ec5507d`).** No `src/query/terms.rs` edit was required; this benchmark measured the
provisional value and retained it.

The cap is request-wide, summed across segments over the contiguous `attrs` postings span
from first to last candidate term, enforced after dictionary enumeration and before any
postings-range fetch. Accepted counts are exact and never truncated; an over-cap request is
an explicit 400 `illegal_argument_exception` with no postings fetch and no collection.

Measured headroom:

| Case | Logical postings range | Cap / logical margin | Cold prepare store bytes | Cap / store-bytes margin |
|---|---:|---:|---:|---:|
| Captured terms-only / service-breakdown | 7 B | 1,198,373× | 0 B (open 33,424 B) | — |
| Dense low-cardinality | 13,140 B | 638.4× | 98,304 B | 85.3× |
| Near-cap cardinality | 59,616 B | 140.7× | 180,224 B | 46.6× |

Why retain 8 MiB rather than tune down from these measurements:

- All three required production shapes are accepted with at least **140× logical margin**
  and **46× actual cold-prepare store-byte margin**; the largest measured cold prepare is
  ~218 ms p50 (258 ms max) at the proxy's 30 ms p50/150 ms p99 delay and 40 MiB/s
  per-stream cap.
- The near-cap fixture has only 3 documents per distinct value; a production log index with
  the same 10,000-term ceiling but orders of magnitude more documents per value can scale
  postings bytes toward megabytes. A 1 MiB cap would leave only ~17.6× logical / ~5.8×
  measured store-byte margin and could reject realistic denser attributes; 2 MiB leaves
  ~35× logical. 8 MiB keeps room for a much denser near-cap attribute while still bounding a
  single request's postings warm: at 40 MiB/s the logical cap alone is ~0.21 s transfer,
  and the measured block/dictionary overhead (3.0× near-cap logical, 7.5× dense logical)
  still keeps worst-case warm bytes in the low tens of MiB and latency bounded to roughly
  the order of a second plus per-round RTTs.
- The logical span excludes block-cache inflation and dictionary/base-query warm bytes;
  those are counted separately in the results above and are why the cap is a guard on the
  dominant per-attribute postings range rather than a hard total-I/O byte cap.

## Reproduction

Commands used (from the `terms-aggregation` worktree; logs in
`/home/rajat/.local/state/spock-terms-bench/`):

```sh
# 1. Start local MinIO + latency proxy (Docker mode because this host has no native minio).
#    On a host with a native minio binary omit MINIO_MODE=docker. Proxy settings are exact.
mkdir -p /home/rajat/.local/state/spock-terms-bench/tmp
MINIO_MODE=docker \
BENCH_STACK_JSON=/home/rajat/.local/state/spock-terms-bench/stack.json \
  bash scripts/bench/minio-up.sh \
  -p50 30ms -p99 150ms -mbps 40 -aggregate-mbps 200 -conn-delay 15ms

export AWS_ACCESS_KEY_ID=spockbench
export AWS_SECRET_ACCESS_KEY=spockbench-secret
export AWS_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
export SPOCK_S3_ENDPOINT=http://127.0.0.1:19035

# 2. Build the release benchmark test.
cargo test --release --offline --locked --test terms_bench --no-run

# 3. Run the benchmark (3 cold samples, 5 warm repeats per case; JSON + log under state).
SPOCK_S3_TEST_URL=s3://spock-bench/terms-bench \
SPOCK_TERMS_BENCH_COLD=3 SPOCK_TERMS_BENCH_WARM=5 \
SPOCK_TERMS_BENCH_NOTE="delay-proxy p50=30ms p99=150ms mbps=40 aggregate-mbps=200 conn-delay=15ms seed=1, MinIO docker spock-bench-minio" \
SPOCK_TERMS_BENCH_OUT=/home/rajat/.local/state/spock-terms-bench/terms-bench.json \
TMPDIR=/home/rajat/.local/state/spock-terms-bench/tmp \
cargo test --release --offline --locked --test terms_bench -- --nocapture \
  2>&1 | tee /home/rajat/.local/state/spock-terms-bench/terms-bench.log

# 4. Stop the proxy (prints the sampled latency summary) and remove MinIO + its data volume.
scripts/bench/minio-down.sh --purge
```

Result logs: `terms-bench.json` (full per-sample JSON), `terms-bench.log` (stdout),
`proxy.log` (SIGINT summary), `minio.log`, `stack.json` (calibration), all under
`/home/rajat/.local/state/spock-terms-bench/`.

The test itself deletes its unique `s3://spock-bench/terms-bench/terms-bench-<uuid>/`
prefix on success; a failed run leaves that prefix for inspection and cleanup.

## Verification run

- `cargo fmt --all` (then `cargo fmt --all -- --check`): clean; only
  `tests/terms_bench.rs` formatted.
- `cargo clippy --offline --locked --test terms_bench -- -D warnings`: exit 0.
- `cargo test --offline --locked --test terms_bench`: passes/skips without
  `SPOCK_S3_TEST_URL` (`terms-bench-skip.log`).
- `cargo test --release --offline --locked --test terms_bench -- --nocapture` with the
  stack environment above: **1 passed** in 28.97 s; six cases + overflow assertions green;
  all 3 cold samples/case and 5 warm samples/case; zero sync reads/rounds assertions and
  zero warm repeats/wrapper reads/rounds.
- `cargo test --offline --locked --test opensearch terms_`: **9 passed**
  (`targeted-opensearch-terms.log`), confirming the existing terms tests remain green with
  unchanged `src/query/terms.rs`.

## Unverified / caveats

- **Local MinIO + proxy, not cloud S3.** These measurements emulate per-request first-byte
  latency (p50 30 ms, p99 150 ms) and response bandwidth (40 MiB/s per stream, 200 MiB/s
  aggregate) plus 15 ms connection setup, but not throttling/503 SlowDown, per-prefix rate
  limits, real TLS/cross-AZ variance, request pricing, upload bandwidth, multipart/redirect
  behavior, or cloud connection-pool behavior. Docker on this Linux host added sub-ms
  direct latency (direct p50 0.47 ms); Docker Desktop on macOS adds ~25 ms and is not
  comparable.
- **Synthetic datasets and single concurrency.** Three shapes as specified, one request at
  a time, no concurrent readers, no segment counts beyond three, and cold samples use a
  fresh reader/cache per sample (not a fresh process per sample). RSS/VmHWM are process-wide
  and cumulative across cases; prepared-structure bytes are the isolated heap estimate.
- **Captured cold prepare locality.** The 7-doc segments fit in the default 1 MiB suffix
  read, so their cold prepare time is CPU-only and all cold I/O appears in reader open.
- **Decoded collection work** is computed deterministically from the fixture (each doc has
  one string attribute; all docs match `query_string: "*"`) rather than from an
  instrumented posting-entry counter; collection latency is measured wall-clock on one
  machine and includes task scheduling noise (visible in the near-cap cold max 42.65 ms).
- **Overflow test limit.** No specified benchmark shape exceeds the production 8 MiB cap,
  so the S3 overflow proof injects `59,615` (one byte below the accepted near-cap span)
  through the same `prepare_with_postings_limit`/budget-check path; the exact production
  `MAX_POSTINGS_WARM_BYTES` boundary is covered by `src/query/terms.rs` unit tests and
  `tests/opensearch.rs`. No production AWS/S3 run was performed.
