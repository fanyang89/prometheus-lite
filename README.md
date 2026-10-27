# prometheus-lite

An experimental, single-binary metrics collector with a dufs-style CLI:

```sh
# Intended interface; the collector is not implemented yet.
prom-lite localhost:9100 localhost:9200 --interval 30s --retention 7d
```

Target workload: 10,000 active series, a 30-second scrape interval, and seven
days of local history (201,600,000 samples). Priorities are bounded resource
usage, compressed persistent storage, and commonly used PromQL expressions.

## Current stage: embedded-engine feasibility

This repository currently contains a reproducible evaluation of **tsink 0.10.2**,
not an operational collector or a Prometheus replacement. No exporter scraping,
HTTP API, Grafana integration, or UI is implemented yet. The initial `main.rs`
is still a placeholder.

See [the evaluation notes](docs/tsink-evaluation.md) for findings and limitations.
The current result is **not accepted for the low-memory target**: the 128 MiB
storage-budget run stopped early, and a 2.4-million-sample run with a 256 MiB
storage budget peaked around 1 GiB RSS during close/compaction. `tsink` remains
a development-only dependency while alternatives or fixes are evaluated.

### Checks

```sh
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The contract tests cover numeric PromQL results and non-name labels before and
after reopening, acknowledged WAL recovery after SIGKILL (Unix), cardinality
limits, retention visibility, and expired-data/metadata reclamation on restart.

Three contract tests are intentionally ignored:

- `optional_promtool_reference`: requires an external reference engine.
- `strict_promql_metric_name_compatibility`: reproduces a known tsink mismatch.
- `wal_writer_child`: subprocess helper, invoked by the SIGKILL test.

Run the shared fixture against an upstream Prometheus `promtool` binary:

```sh
PROMTOOL=/path/to/promtool cargo test --test tsink_contract \
  optional_promtool_reference -- --ignored --nocapture
```

Run the known metric-name incompatibility test explicitly (expected to fail):

```sh
cargo test --test tsink_contract strict_promql_metric_name_compatibility \
  -- --ignored --nocapture
```

### Storage and query probe

The probe refuses to overwrite an existing data directory. Use a directory on
the intended storage filesystem; tmpfs is useful for smoke tests, but its write
timings are not representative of durable disk storage.

```sh
cargo build --release --example tsink_probe

# Quick smoke test, including label churn on 10% of series.
target/release/examples/tsink_probe seed \
  --data-dir ./probe-smoke --series 100 --rounds 12 --churn-every 4
target/release/examples/tsink_probe query --data-dir ./probe-smoke \
  --range-secs 300 --step-secs 30

# Full target workload. This is an experiment, not a validated configuration.
target/release/examples/tsink_probe seed --data-dir ./probe-full \
  --series 10000 --rounds 20160 --interval-secs 30 \
  --memory-mib 128 --chunk-points 120 --max-partition-heads 1

# Reopen in a fresh process, check sampled boundary values, and query one hour.
target/release/examples/tsink_probe query --data-dir ./probe-full \
  --query 'sum by (instance) (rate(requests_total[5m]))' \
  --range-secs 3600 --step-secs 300
```

Output is JSON Lines with elapsed times, logical/allocated file bytes, engine
memory accounting, and Linux RSS/high-water/anonymous/file-backed memory. Query
output reports result cardinality rather than dumping every sample. Use
`/usr/bin/time -v` to also capture process high-water memory on failures.

Important probe properties:

- Uses two write workers, per-append WAL fsync, and millisecond-free integer
  **second** timestamps consistently in both storage and query engine.
- Half the active series are counters with resets; one quarter are smooth
  gauges; one quarter are deterministic high-entropy gauges.
- Each series has `job`, `instance`, `id`, and `generation` labels.
- `--churn-every N` changes `generation` on 10% of series every N rounds.
  Retained cardinality therefore grows beyond the active series count.
- Historical insertion is accelerated, with retention **disabled** so the
  dataset does not age out during measurements. Retention has separate tests.
- A successful seed writes `workload.json` only after `close()` succeeds.
  A failed seed leaves data for diagnosis, but is not accepted by `query` as a
  completed workload. There is no automatic deletion or resume operation.
- Query boundary checks sample four series families at the first/last round;
  they are not a complete data-integrity scan.
- Raw PromQL queries currently use the crate's evaluator without admission
  limits. Long queries can use substantial memory; do not expose this probe as
  a service or assume the engine's storage budget limits query allocations.
