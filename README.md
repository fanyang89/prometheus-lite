# prometheus-lite

An experimental, single-binary metrics collector with a dufs-style CLI:

```sh
cargo build --release --bin prom-lite
./target/release/prom-lite localhost:9100 localhost:9200 --interval 30s --retention 7d
```

Target workload: 10,000 active series, a 30-second scrape interval, and seven
days of local history (201,600,000 samples). Priorities are bounded resource
usage, compressed persistent storage, and commonly used PromQL expressions.

## MVP: local collector

`prom-lite <exporters...>` now collects classic text metrics into a dynamic,
sparse Fjall + zstd store. It supports durable writes/recovery, cardinality and
scrape limits, automatic expiry, target status, bounded raw-history queries and
crate-backed PromQL instant/range queries. It is **not a Prometheus replacement**:
full compatibility, Grafana integration, rules and remote write are not implemented.
An embedded [web UI](webui/README.md), reusing trimmed VMUI chart components,
provides query/chart/table views, retained-catalog completion and collector status.
Open `http://127.0.0.1:9090/` after starting the collector; no Node runtime is needed.

The MVP boundary is a standalone local collector: explicit exporters, bounded
scrapes, dynamic identities, durable history/recovery, automatic retention and
bounded query access. PromQL evaluation reuses `tsink =0.10.2` over a replaceable,
read-only storage adapter; collection/persistence still use Fjall, not tsink's TSDB.
See [query support and compatibility limits](docs/promql.md), especially the
known metric-name retention defect in some range functions.

The API listens on `127.0.0.1:9090` by default; data goes to `./prom-lite-data`.
Use `--listen` and `--data-dir` to change these. Exporter URLs without a path
default to `/metrics`; HTTP and HTTPS are supported. Use a **new directory** for
collector data, not a previous experiment's directory.

```sh
curl http://127.0.0.1:9090/api/targets
curl http://127.0.0.1:9090/api/status

curl -G http://127.0.0.1:9090/api/v1/query --data-urlencode 'query=sum(up)'
curl -G http://127.0.0.1:9090/api/v1/query_range \
  --data-urlencode 'query=rate(node_cpu_seconds_total[2m])' \
  --data-urlencode "start=$(date -d '5 minutes ago' +%s)" \
  --data-urlencode "end=$(date +%s)" --data-urlencode step=30s

# Half-open millisecond range; no PromQL evaluation, interpolation or downsampling.
end_ms=$(date +%s)000
start_ms=$((end_ms - 3600000))
curl -G http://127.0.0.1:9090/api/history \
  --data-urlencode metric=up \
  --data-urlencode start_ms="$start_ms" --data-urlencode end_ms="$end_ms"
```

Read the [collector contract and limits](docs/collector.md) before use. The API
has **no authentication or TLS**; keep it on a trusted loopback interface.
History queries also accept exact label matches, for example
`--data-urlencode 'labels={"cpu":"0","mode":"idle"}'`, so a high-cardinality
metric can be narrowed without raising the query limits.

The production storage format has its own [capacity/recovery probe](docs/dynamic-storage-evaluation.md):

```sh
cargo build --release --example dynamic_probe
target/release/examples/dynamic_probe seed --data-dir ./dynamic-full
target/release/examples/dynamic_probe verify --data-dir ./dynamic-full
```

### Storage feasibility results

Reproducible evaluations of **tsink 0.10.2**, **ugnos 0.6.0**, and the separate
**fixed-catalog Fjall prototype** remain available:

Current results:

- [Production dynamic storage](docs/dynamic-storage-evaluation.md): completed
  **201.6 million samples** and verified every timestamp, identity and value bit
  after reopening. Seed peak RSS was **111 MiB** (GNU time); reopened files were
  about **1.81 GB**. This is an accelerated storage-capacity run, not a seven-day
  elapsed soak or a PromQL benchmark. The real HTTP binary separately passed a
  10,000-series / 1.25-million-sample SIGKILL/restart/query smoke test.

- [Fjall + chunk experiment](docs/fjall-evaluation.md): the fixed-catalog
  prototype completed all **201.6 million samples**, then verified every sample
  after reopening. Seed peak RSS was about **63 MiB**, with about **1.49 GB**
  logical files after reopening. This validates the tested storage direction,
  not a complete TSDB or PromQL implementation.

- [tsink evaluation](docs/tsink-evaluation.md): the 128 MiB storage-budget run
  stopped early; a 2.4-million-sample run peaked around 1 GiB RSS during close.
- [ugnos evaluation](docs/ugnos-evaluation.md): the probe stopped at 420,000
  samples after crossing its 512 MiB RSS line; 12 of the 21 targeted PromQL
  cases failed strict reference comparison, including numeric differences.

Fjall, zstd and the collector's supporting crates are now runtime dependencies;
Only tsink's evaluator is used at runtime; ugnos remains development-only.
The dynamic collector and fixed-catalog
prototype now have **separate full-capacity measurements**; do not attribute the
prototype's faster/lower-memory result to the collector. Long-running churn and
concurrent-query behavior still need measurement. Passing tests does not imply
Prometheus compatibility.

Retention hides/deletes expired samples, but immediate disk-space reclamation
is not guaranteed: the bulk-expiry test retained substantial old file space
pending backend compaction. See the dynamic-storage report for this MVP limit.

### Checks

The development-only ugnos dependency requires a working `protoc` executable on
`PATH` for tests/examples (tested with libprotoc 3.19.6), even with its default
features disabled. Building only the collector binary does not require it.

```sh
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The tsink contract tests cover numeric PromQL results and non-name labels before and
after reopening, acknowledged WAL recovery after SIGKILL (Unix), cardinality
limits, retention visibility, and expired-data/metadata reclamation on restart.

Three tsink contract tests are intentionally ignored:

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

### tsink storage and query probe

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
- This historical tsink probe uses the crate's evaluator without admission
  limits. Long queries can use substantial memory; do not expose this probe as
  a service or assume the engine's storage budget limits query allocations.

### ugnos probe

The probes share deterministic counter/gauge samples and measurement helpers in
`examples/support/mod.rs`. The ugnos adapter explicitly enables cardinality
tracking for PromQL enumeration, disables snapshots, uses Gorilla XOR + zstd,
and flushes each simulated scrape by default. There is no engine memory budget:
`--rss-stop-mib` is only a soft, between-round Linux high-water RSS check.

```sh
cargo build --release --example ugnos_probe

# Short persisted history; use a new directory.
target/release/examples/ugnos_probe seed \
  --data-dir ./ugnos-short --series 10000 --rounds 24
target/release/examples/ugnos_probe query --data-dir ./ugnos-short \
  --range-secs 3600 --step-secs 300

# Attempt full target, stopping early if the soft RSS line is crossed.
target/release/examples/ugnos_probe seed \
  --data-dir ./ugnos-full --rounds 20160 --rss-stop-mib 512

# Report all 21 shared query cases, instant/range and before/after restart.
UGNOS_REPORT=./ugnos-compatibility.json cargo test --test ugnos_contract \
  report_promql_compatibility -- --ignored --nocapture

# Expected to fail for the pinned version.
cargo test --test ugnos_contract strict_promql_compatibility -- --ignored
```

The diagnostic report command succeeds when it produces a report, **not** when
all expressions are compatible. The strict test is the compatibility gate.
Both probes refuse existing seed directories and leave failed runs for diagnosis.
The query command requires a completed seed and clamps its time range to the
available history. Neither query adapter has memory/time admission limits.

### Fjall + compressed chunk probe

This prototype stores a fixed catalog once and compresses 120-point per-series
blocks with zstd. Each scrape is durable before acknowledgement, including
unsealed tails. Fjall handles the journal, atomic batches, recovery and
compaction; the application adds only the catalog, chunk layout and pending
scrape representation. It is not a PromQL evaluator or a general dynamic TSDB.

```sh
cargo build --release --example chunk_probe
target/release/examples/chunk_probe seed \
  --data-dir ./chunk-full --series 10000 --rounds 20160
target/release/examples/chunk_probe verify --data-dir ./chunk-full --all

# Changes this experimental dataset: retain one day and reclaim old chunks.
target/release/examples/chunk_probe expire --data-dir ./chunk-full --keep-rounds 2880
target/release/examples/chunk_probe verify --data-dir ./chunk-full --all
```

Use `--all` for full verification; without it, only IDs 0–3 are checked. Expiry
cannot be undone or move backwards. This separate probe does not support sparse
scrapes, dynamic series or automatic expiry; those use the collector's new
storage format. Neither format implements PromQL semantics.
See the [design, measurements and limits](docs/fjall-evaluation.md).
