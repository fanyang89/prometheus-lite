# tsink feasibility evaluation

## Scope

Evaluate the published `tsink = "=0.10.2"` crate before building the collector.
The target is 10,000 active series at 30-second intervals for seven days:

- 28,800,000 samples/day; 201,600,000 samples/week.
- Average ingestion is only 333 samples/second, but each scrape can deliver a
  10,000-sample batch.
- Raw `(i64 timestamp, f64 value)` pairs alone occupy 3,225,600,000 bytes.
  Actual Rust data structures, indexes, labels, and WAL can be much larger.

The suggested resource goals (not measurements or guarantees) are <=256 MiB
steady process RSS and <=512 MiB peak for representative bounded queries.

## Measured outcome (2026-10-27)

**Do not adopt this version unchanged for the low-memory target.** Small-case
durability, retention and numeric queries work, but the attempted full-target
load stopped early under the 128 MiB storage budget. A larger budget completed
a short load, with substantially higher process memory than that budget.

Environment: Linux x86-64, Ryzen 9 9955HX (16 cores/32 threads), Rust 1.99.1,
release build, two configured write workers, per-append WAL fsync. The failing
128 MiB runs used tmpfs; the successful short run used NVMe-backed Btrfs.
Ingestion was accelerated, not real-time paced. These are single-run probes,
not controlled cold-cache benchmarks or seven-day soak tests.

| Probe | Outcome |
| --- | --- |
| 10,000 series, 128 MiB engine budget, 120-point chunks, 8 open heads | Failed at zero-based round 189; GNU time peak RSS 508,104 KiB |
| Same, 1 open head | Failed at round 187; peak RSS 507,844 KiB |
| 10,000 series, 256 MiB engine budget, 120-point chunks, 1 head, 240 rounds | 2,400,000 samples persisted and closed in 22.47 s; peak RSS 1,032,872 KiB |
| Closed short-run files | 20,238,645 logical bytes; 20,770,816 allocated bytes; WAL size 0 |
| Reopen short run in a fresh process | 0.166 s; sampled boundary values passed |
| One-hour `sum by (instance) (rate(requests_total[5m]))`, 300 s step | 0.110 s query; 10 output series, 130 output points; process-reported high-water RSS 145,571,840 bytes |
| One-hour rate query selecting exactly one series with all four labels | 0.054 s query; 1 series, 13 points; high-water RSS 138,731,520 bytes despite the narrow selector |
| Shared 21-expression reference fixture | Passed with upstream promtool 3.8.0 |
| Strict tsink metric-name fixture | Failed as expected; six expression cases differ in `__name__` |
| Default test suite | 10 tests passed, 3 contract tests intentionally ignored |

The 256 MiB run reached about 660 MiB RSS before close and about 1 GiB peak
during close/compaction. Its final files average 8.43 bytes per sample including
indexes/metadata. **Do not extrapolate either size or memory linearly to seven
days:** the full 201.6-million-sample workload was not completed.

The 128 MiB error after reducing to one head was:

```text
Error: write round 187
Caused by:
    Memory budget exceeded: budget 134217728 bytes, required at least 136481638 bytes
```

These accelerated-load failures do not prove real-time scraping will fail at
the same sample count. They do show that the tested configuration has not met
the memory/recovery requirements, and must not be presented as validated.

The reference binary came from the upstream Prometheus v3.8.0 release. The
archive SHA-256 was verified against the upstream release's `sha256sums.txt`:
`6f451d0331ceb4ae16aefbb2b28762142251fddd7caadd414d030ff55130b25b`.
The structured measurements are in [tsink-results.json](tsink-results.json).

To reproduce the successful short-run workload (use a new data directory):

```sh
cargo build --release --example tsink_probe
/usr/bin/time -v target/release/examples/tsink_probe seed \
  --data-dir /path/on/nvme/probe-short --series 10000 --rounds 240 \
  --memory-mib 256 --chunk-points 120 --max-partition-heads 1
/usr/bin/time -v target/release/examples/tsink_probe query \
  --data-dir /path/on/nvme/probe-short --range-secs 3600 --step-secs 300
```

### Decision and follow-up

- Keep the probe and contract suite; do not build the product around an assumed
  passing storage engine.
- Next evaluate `ugnos` against the same workload and shared PromQL fixture.
  Its README's feature list alone is not evidence that it meets the target.
- Reconsider tsink if bounded ingestion/compaction memory and query prefetch
  are addressed, and metric-name semantics are fixed.
- Full seven-day capacity, retained-cardinality churn, crash recovery under
  large history, and disk-full/corruption behavior remain unverified.
- No scraping service, HTTP compatibility or Grafana/UI validation was done.

## Reproducible checks

`tests/fixtures/promql.json` is shared by Rust tests and the upstream promtool
reference test. It contains 21 expression/evaluation-time pairs covering:

- `rate`, `increase`, `irate`, counter resets, missing samples and extrapolation;
- left-open range boundaries and insufficient samples;
- aggregation with `by`/`without`, over-time functions;
- regex and negative matchers, missing labels, instant lookback;
- explicit stale markers and series reappearance;
- arithmetic with `on`/`group_left`, boolean comparisons;
- classic histogram quantiles over bucket rates.

The Rust tests exercise both instant evaluation and the range-query prefetch
path, before and after disk reopen. The regular suite deliberately compares
numeric results and non-name labels only. The stricter, ignored test includes
`__name__` and is expected to fail with this pinned version. It must not be
treated as full compatibility merely because the regular suite passes.

The reference suite uses `fuzzy_compare: true`, which allows last-mantissa-bit
floating-point differences; label comparisons remain strict. No upstream engine
is downloaded or launched automatically by the tests.

Additional tests check:

- A WAL write acknowledged as durable survives a child-process SIGKILL and is
  replayed on reopen. This is a process-crash test, not a power-loss or filesystem
  corruption test.
- New series are rejected at the cardinality limit; existing series remain
  writable.
- Reopening with retention removes expired segment data and expired series
  metadata, preserves live data, and reduces file sizes.
- Idle data becomes logically invisible after TTL without additional writes.
- Unknown functions produce an error rather than a fabricated result.

## Confirmed issues

### Range functions retain metric names

In the fixture, tsink returns the original metric name from `rate`, `increase`,
`irate`, `avg_over_time`, and `max_over_time`. The upstream Prometheus reference
drops the metric name for these operations. Numeric values and the other labels
match in these cases.

This needs a real evaluator fix or a query-aware adaptation. Blindly deleting
`__name__` from every HTTP response is not correct: plain selectors retain it,
and metric identity also affects intermediate expressions and vector matching.

### The storage memory limit is not a process RSS limit

The default head capacity is 2,048 samples per series. Even a batch with few
samples across many new series can reserve large active buffers. In an initial
test, a 32 MiB engine budget rejected a batch of 1,000 series because the minimum
estimated requirement was 82,839,171 bytes. Setting `chunk_points` to 120 made
the small contract tests pass.

The probe therefore exposes head capacity, memory budget and maximum open
partition heads explicitly. Their values must be benchmarked together; a small
chunk trades lower active-buffer memory for more chunk/index overhead.

### Range-query prefetch is not bounded

Inspection of the published crate's `src/promql/eval/mod.rs` shows that
`build_prefetch_cache` calls `storage.select_all` for each metric over the entire
query interval plus lookback. Label filtering happens later. This can load a
large metric family even when the expression selects one labelled series.

The query cache and returned vectors are not bounded by `with_memory_limit`.
Raising the query step alone does not eliminate this initial load. Do not expose
unrestricted seven-day queries with the current evaluator. Possible follow-up
work is selector pushdown and bounded evaluation, not merely a larger storage
budget. Splitting arbitrary PromQL into independent time windows also requires
care around `@ start()`, `@ end()`, offsets and subqueries.

## Sources

- [Published tsink API](https://docs.rs/tsink/0.10.2/tsink/)
- [Storage builder](https://docs.rs/tsink/0.10.2/tsink/storage/struct.StorageBuilder.html)
- [PromQL engine](https://docs.rs/tsink/0.10.2/tsink/promql/eval/struct.Engine.html)
- [Prometheus rule-unit-test format](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/)

Repository `master` documentation may describe features newer than the crate.
The pinned package source and measurements, rather than project marketing or
head-of-branch feature lists, are authoritative for this evaluation.
