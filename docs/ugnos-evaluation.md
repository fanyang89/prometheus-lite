# ugnos feasibility evaluation

## Decision

**Do not select ugnos 0.6.0 unchanged for prom-lite.** Its compression and small
durability tests work, but neither memory behavior nor the query semantics meet
the current direction. This is a pinned-release evaluation, not a claim about
future releases or every possible configuration.

The target remains 10,000 active series, a 30-second interval, seven days of
history, and commonly used PromQL. The full 201,600,000-sample target was **not**
completed. No collector, HTTP API, Grafana integration, or UI was implemented.

## Method

- Published `ugnos = "=0.6.0"`, `default-features = false`, development-only.
- Linux x86-64, Ryzen 9 9955HX, Rust 1.99.1, release build, NVMe-backed Btrfs.
- `enable_segments = true`, `enable_snapshots = false`, Gorilla XOR floats,
  zstd level 3, default tag index and background compaction settings.
- Two query workers; no configurable ingest memory budget exists in `DbConfig`.
- Explicit `max_series_cardinality = Some(u64::MAX)` so the public PromQL API
  can enumerate persisted label sets. This also persists a cardinality journal.
- WAL buffer size equals active series count: a complete simulated scrape
  reaches a WAL fsync boundary. Individual `insert()` acknowledgements before
  that boundary must not be treated as durable.
- Timed flush interval is one hour; the probe explicitly flushes after every
  simulated scrape by default (`--flush-every 1`). This bounds pending data and
  makes query visibility deterministic. The long interval also affects WAL
  crash tests, so they do not accidentally flush before the kill.
- Accelerated historical insertion, with retention disabled during the load;
  separate tests exercise TTL and compaction.
- Counter resets, smooth gauges, high-entropy gauges and four labels match the
  tsink workload. Both probes use the same generators in `examples/support`.
- Single runs without cold-cache controls; timings are observations, not
  reproducible latency guarantees. Nanosecond timestamps are used consistently
  by the ugnos storage and evaluator; tsink uses second timestamps.

## Measurements (2026-10-27)

The full-target attempt crossed the probe's **soft 512 MiB RSS stop line after
42 rounds / 420,000 samples**, with process-reported high-water RSS of
544,202,752 bytes. At 120k, 240k and 360k samples, sampled RSS was approximately
190, 319 and 461 MiB. No background errors were reported.

This was a probe guard, **not a library memory-budget rejection or system OOM**.
The guard checks Linux `VmHWM` between rounds; flush/compaction can transiently
exceed it. Unwinding still performs the library's normal shutdown. Disabling the
guard would not make the tested configuration a bounded-memory engine.

### Matched short-history comparison

Both runs used 10,000 series × 24 rounds = 240,000 samples, 30-second intervals,
identical values/labels, no churn, and fresh processes for querying. The nominal
one-hour query was clamped to the **690 seconds (11.5 minutes) of available
history**, with a 300-second step. Both returned 10 groups and 20 output points.

| Measurement | ugnos 0.6.0 | tsink 0.10.2 |
| --- | ---: | ---: |
| Seed through flush/compaction/close | 10.740 s | 1.865 s |
| GNU time peak RSS during seed | 321,532 KiB | 195,104 KiB |
| Logical files at close, excluding completion manifest | 4,085,990 bytes | See note below |
| Fresh-process reopen | 0.032 s | 0.087 s |
| Grouped rate query | 22.133 s | 0.029 s |

The tsink closed-file report includes its completion manifest and totals
3,028,782 bytes. ugnos reports closed files before writing its completion
manifest, so the byte totals are not an exact accounting match. Reopening ugnos
checkpointed cardinality state and reduced its logical files to 4,006,155 bytes.
Do not infer seven-day size from this short history.

ugnos's all-four-label single-series rate query took 0.029 s and returned two
points. The very different grouped-query cost is consistent with the public
evaluator issuing separate storage queries for each matched label set. Segment
blocks are grouped by metric name rather than complete label-set identity.
This is a measured bottleneck plus a source-level explanation, not a claim that
every query will have the same cost. Performance runs do not establish numeric
PromQL correctness.

## PromQL reference comparison

The unchanged `tests/fixtures/promql.json` contains 21 expression/time cases.
It passed upstream promtool 3.8.0 again. For ugnos, **9 passed and 12 failed** in
each of the four paths: instant/range × before/after restart. This is a targeted
fixture result, not a general compliance percentage.

Representative failures:

| Case | Prometheus reference | ugnos |
| --- | --- | --- |
| `rate(requests_total{instance="a"}[2m])` | 0.722222… | 0.791666… and retained metric name |
| `increase` on the same counter | 86.666666… | 95 and retained metric name |
| `rate` with missing samples, instance b | 1.25 | 1.5 and retained metric name |
| `rate(...[30s])` with only one sample in the left-open window | Empty | One sample with value 1 |
| `avg_over_time(...[1m])` | 45 | 40 and retained metric name |
| Instant lookback, 270 s after the last sample | Last sample | Empty |
| `irate`, `histogram_quantile` | Supported | Parse errors |
| Arithmetic/vector matching and boolean comparison | Supported | Binary expressions unsupported |

The published evaluator uses a **one-second** instant-selector lookback rather
than Prometheus's default five minutes. This matters especially for 30-second
scrapes: a selector can appear empty between scrapes. Its range windows include
the left boundary, and its rate/increase helpers do not implement Prometheus's
full extrapolation behavior.

An additional test queried 0.5 seconds after an explicit stale marker. ugnos
returned a NaN sample instead of omitting the series. The two `status` cases in
the shared fixture alone would not reveal this: the one-second lookback hides
the older stale sample. Passing those cases is not evidence of correct staleness.

The regular test suite checks the passing subset and explicitly reproduces
several known bad behaviors. The full strict compatibility gate is intentionally
ignored by default and fails when run explicitly. The diagnostic report command
only writes outcomes; a successful command is not a compatibility pass.

Validation: 23 regular tests passed across both engines and their probes; seven
reference/diagnostic/known-failure/helper tests are intentionally ignored by
default. The upstream reference was run separately and passed. The explicit
ugnos strict gate failed as expected, so the green regular suite is not a claim
that the candidate is compatible.

## Persistence, retention and integration findings

- With `wal_buffer_size = 1`, a WAL-only write survived SIGKILL and recovery.
  With the default buffer of 1,000 and no flush, an acknowledged single insert
  was lost after SIGKILL. Both cases are deliberate contract tests. Neither is
  a power-loss or filesystem-corruption test.
- Flushed data and tracked label sets survive restart. The probe verifies first
  and last samples for IDs 0–3, not a full historical integrity scan.
- Without cardinality tracking (`None`, the library default), a flushed raw
  storage query finds data but PromQL enumeration returns no series. Explicit
  tracking is therefore required for this integration, not merely optional
  limit enforcement.
- Tombstone retention plus compaction removed expired data, reduced segment-file
  bytes, preserved live data, and survived restart. Idle TTL hid expired samples
  without new inserts.
- Expired label sets **remain in the cardinality registry**, including after
  restart. A churn-heavy workload can accumulate metadata and keep consuming a
  configured series limit.
- Source inspection of `core.rs` shows every successful segment flush also
  appends all samples, with per-point tags, to `InMemoryStorage` even when
  snapshots are disabled. `storage.rs` re-sorts accumulated data and clones tags
  while appending. There is no corresponding retention eviction in that legacy
  store. This explains why compressed disk storage does not imply bounded RAM.
- HTTP/gRPC and protobuf code generation are unconditional dependencies of the
  library; disabling default features only disables its built-in Prometheus
  exporter. A working `protoc` is required (tested with 3.19.6).

## Reproduction

```sh
cargo build --release --example ugnos_probe
target/release/examples/ugnos_probe seed \
  --data-dir /path/on/nvme/ugnos-short --series 10000 --rounds 24
target/release/examples/ugnos_probe query \
  --data-dir /path/on/nvme/ugnos-short --range-secs 3600 --step-secs 300

# Expected to stop early on RSS, not complete seven days.
target/release/examples/ugnos_probe seed \
  --data-dir /path/on/nvme/ugnos-target --rounds 20160 --rss-stop-mib 512

UGNOS_REPORT=./ugnos-compatibility.json cargo test --test ugnos_contract \
  report_promql_compatibility -- --ignored --nocapture
cargo test --test ugnos_contract strict_promql_compatibility -- --ignored
```

The probe refuses existing seed directories. Failed seeds are retained for
diagnosis but have no completion manifest and are rejected by `query`.
For the matched tsink run, use its probe with `--series 10000 --rounds 24` and
the same query range and step. Structured measurements and case summaries are
in [ugnos-results.json](ugnos-results.json).

## Next direction

Neither evaluated all-in-one crate has passed the requirements. Rather than
adopting one based on a feature list, the next useful experiment is to evaluate
a mature embedded KV engine plus compressed time-series chunks, keeping WAL,
atomic persistence and recovery in existing crates. That would still require a
small series/index/retention layer and a separately validated PromQL evaluator;
it is not a claim that a complete alternative is already selected or built.

Full-week capacity, large-history recovery, high-volume churn, corruption,
disk-full behavior and production API compatibility remain unverified.

## Sources

- [Published ugnos 0.6.0 package](https://docs.rs/crate/ugnos/0.6.0)
- [Pinned core source](https://docs.rs/crate/ugnos/0.6.0/source/src/core.rs)
- [Pinned in-memory storage source](https://docs.rs/crate/ugnos/0.6.0/source/src/storage.rs)
- [Pinned PromQL evaluation source](https://docs.rs/crate/ugnos/0.6.0/source/src/prometheus_api.rs)
- [Pinned range-function source](https://docs.rs/crate/ugnos/0.6.0/source/src/query.rs)
