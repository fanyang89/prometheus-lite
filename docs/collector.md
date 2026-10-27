# Minimal collector contract

## Run

```sh
cargo build --release --bin prom-lite
./target/release/prom-lite localhost:9100 https://example.net/metrics \
  --interval 30s --retention 7d --timeout 10s \
  --data-dir ./prom-lite-data --listen 127.0.0.1:9090
```

The data path must be new or an existing dynamic collector database; unrelated
directories and the fixed-catalog experiment format are rejected. One process
opens a database at a time. There is no migration/backup command yet. Changing
retention to a longer duration cannot restore expired data. SIGINT/SIGTERM stop
new work and let in-flight storage operations finish. Persistence does not rely
on graceful shutdown; acknowledged writes use synchronous atomic commits.

## Scraping and identity

- Up to 64 explicit HTTP(S) targets, four active scrape/parse/write operations
  globally. Each target waits the configured interval **after completion**;
  scrapes never overlap for that target and there are no catch-up bursts.
  This is a fixed-delay schedule, not Prometheus's exact scrape scheduling.
- Redirects and system proxy discovery are disabled. TLS certificate verification
  uses reqwest's rustls integration. URL credentials, query strings and fragments
  are rejected; auth headers, custom CA configuration and discovery are future work.
- The collector requests `text/plain;version=0.0.4`. Responses must have a
  `text/plain` Content-Type and, if supplied, version `0.0.4` / UTF-8 charset.
  Gzip is supported; byte limits apply **after decompression**, including streams
  with no known Content-Length. The HTTP timeout covers reading the response.
- Supports legacy ASCII metric/label names and classic float samples. Label
  escapes (`\\`, `\"`, `\n`), commas/equals/braces inside values, empty braces,
  trailing commas, signed zero, `NaN` and infinities are handled explicitly.
  Empty label values canonicalize to absent labels. Duplicate identities or
  label names fail the entire scrape, including duplicates introduced by
  canonicalization. Series identity uses metric plus ordered labels, not a hash
  assumed to be collision-free.
- Classic histogram buckets/sum/count and summary quantiles remain separate raw
  series. HELP/TYPE/comments are ignored, not stored or semantically validated;
  histogram consistency and counter monotonicity are not checked.
- Explicit exporter timestamps are syntax-checked but **ignored**. All samples
  in a scrape receive one collector completion timestamp in Unix milliseconds.
  Global timestamps advance monotonically, including across restarts. Equal or
  backwards wall-clock readings are advanced to the previous timestamp + 1 ms.
- Attached labels are `job="prom-lite"` and `instance="<normalized full URL>"`.
  Full URLs distinguish different paths on the same host. Exporter collisions
  move to `exported_job` / `exported_instance`, adding further `exported_` prefixes
  when those names already exist. Reserved `__*` label names are rejected.
- Collector metric names `up`, `scrape_duration_seconds` and
  `scrape_samples_scraped` are reserved: an exporter emitting one fails the
  scrape rather than overwriting collector state.
- OpenMetrics, exemplars, native histograms, protobuf exposition, UTF-8 quoted
   metric/label names are **not supported**. The collector does not emit stale markers.

Every scrape stores self-metrics. Successful scrapes write `up=1`, duration and
sample count together with all exporter samples. Network/protocol/parser/limit
failures discard all exporter samples and durably write `up=0`, duration and
count zero. Target error text is bounded to 1,024 characters and kept only in
memory (`/api/targets`); historical `up` persists failure/success indicators, not
full error messages. Self-metric identities are initially reserved with zero
values at each startup; those initial zeros are **initialization**, not an
observed failed scrape. A storage/commit error stops the collector instead of
pretending ingestion succeeded. Failed commits fence the storage adapter until
reopen.

Disappearing series get no fabricated zero or stale-marker sample. Their earlier
points remain queryable until retention expires. Raw history never carries a value
forward; PromQL selectors use the engine's five-minute lookback. This is not
Prometheus scrape-staleness behavior. Cardinality includes all retained identities, not only metrics
in the most recent scrape.

## Storage and retention

The collector has a **new dynamic format**, separate from
`experiments/chunk_store.rs`:

| Keyspace | Role |
| --- | --- |
| `collector_meta` | Format and monotonic state: IDs, timestamp, cutoff, pending count |
| `catalog` | Canonical identity per ID, written on creation only |
| `seen` | Ordered `(last_timestamp, id)` metadata expiry index |
| `tail` | Durable sparse `(id, float bits)` batches keyed by timestamp |
| `data` | zstd-compressed `(timestamp, float bits)` chunks keyed by `(id, end)` |
| `expiry` | Ordered `(chunk_end, id)` physical expiry index |

Each successful append is one cross-keyspace Fjall batch using
`PersistMode::SyncAll`. Every 120 **append batches**, heads seal into per-series
chunks atomically with removal of old tail records. Different targets can
contribute different subsets of series. Chunk size is therefore at most 120
points, not necessarily an hour of samples. Sparse heads have independent
timestamps; no full-catalog scrape vector is required.

Recovery loads the bounded catalog/last-seen index and at most 119 sparse tail
batches, not sealed history. Tail count, identity and timestamp consistency are
checked. Framed chunks/tails have a version magic, uncompressed length, CRC32 and
bounded decompression. Decoding preserves float bits. CRC32 is not authentication;
startup checks do not constitute a complete database integrity scan.

Once per second, maintenance advances the durable wall-clock retention cutoff
and deletes at most **1,024 expired chunks/metadata entries in total**. Ordered
expiry indexes avoid scanning the entire chunk history each time. Visibility
changes immediately at the persisted cutoff; physical deletion can lag, and
partially overlapping chunks retain their old bytes until fully expired.
Metadata is retired only after all fully expired chunks have been visited.
Expired pending points are filtered during recovery even if their IDs were
retired; IDs are never reused. In-memory head pruning visits the bounded catalog
and at most its current 119 batches; backend compaction work is not bounded by
the 1,024-entry application budget.

### Default limits

| Item | Default / hard bound |
| --- | --- |
| Retained series, including collector self-metrics | `--max-series 20000`, hard maximum 100000 |
| Exporter samples per scrape | `--max-samples 15000`, no greater than max-series |
| Decompressed response bytes | `--max-body-bytes 8388608`, maximum 64 MiB |
| Labels per final series | 32, including attached/collision-renamed labels |
| Metric/label name | 256 bytes |
| Label value / canonical identity | 4096 bytes / 16 KiB |
| Exposition sample line | 32 KiB |
| Interval, timeout, retention | 10 ms to 366 days |

Increasing limits increases potential memory use. A successful scrape must fit
its exporter samples **plus three self-metrics**. Self-metric reservations keep
normal exporter cardinality failures reportable. With very short retention and
slow targets, even those identities can expire; if their new allocation cannot
fit, the collector stops rather than silently dropping failure indicators.

Fjall uses a 32 MiB block cache, 8 MiB memtable thresholds per keyspace, a 64 MiB
journal threshold and two workers. These and the application limits are **not a
hard process memory or disk quota**. Allocator overhead, identities, compression,
requests, query results, backend journal recovery and compaction also use memory.
Retention is not a disk-space guarantee; no admission control on free disk space
exists yet. There is no full-load seven-day result for this dynamic format.

## HTTP API (not Prometheus-compatible)

The API is read-only, without authentication/TLS/CORS configuration. Keep the
default loopback address; it is not a hardened public-facing server.

- `GET /api/targets`: configured targets and last scrape outcome. Status starts
  fresh after process restart; retained samples do not.
- `GET /api/status`: series/head counts, retention cutoff and backend memory
  counters. Returns 503 if storage is busy; this is not a readiness/liveness API.
- `GET /api/history?metric=NAME&start_ms=N&end_ms=N[&instance=URL][&labels=JSON][&limit=N]`:
  exact metric name and optional exact instance/label matches, half-open raw time range.
  Values are strings so NaN/infinities are not silently turned into JSON null.

`labels` is a URL-encoded JSON object of string equality matchers, limited to
16 KiB and 32 labels. An empty matcher value also matches an absent label.
All supplied conditions must match. Regex and PromQL selector syntax are not
supported. For example, narrow a high-cardinality CPU metric without raising
query resource limits:

```sh
curl -G http://127.0.0.1:9090/api/history \
  --data-urlencode metric=node_cpu_seconds_total \
  --data-urlencode 'labels={"cpu":"0","mode":"idle"}' \
  --data-urlencode start_ms="$start_ms" --data-urlencode end_ms="$end_ms"
```

Example response:

```json
{"series":[{"series":{"metric":"up","labels":{"instance":"http://localhost:9100/metrics","job":"prom-lite"}},"points":[[1793110000000,"1"]]}]}
```

Limits: one query at a time shared with PromQL (additional queries return 429), at most 100
matched series, 31 days, 100,000 scanned chunks and 100,000 returned points total
(default point limit 10,000). Limit violations fail the whole query rather than
returning an unmarked partial result. A retained identity can have no points in
the requested range. Query/ingest/retention access is serialized; queries can
delay writes. Only equality matchers are available, not regex or PromQL
selectors on this raw endpoint. Use the separate
[`/api/v1/query` and `/api/v1/query_range` endpoints](promql.md) for crate-backed
PromQL evaluation. Invalid history requests/limit failures return 400; backend read errors
are also currently surfaced as history errors, not classified separately.

## Validation and remaining work

Tests cover sparse/dynamic writes and sealing, restart/SIGKILL recovery, frame
corruption, float bits, query bounds, metadata churn/reclamation, mixed retention
blocks, preserving unrelated directories, HTTP exporter changes, malformed
scrapes, reserved-label collisions, HTTP errors, body/cardinality limits, gzip
decompression bounds, timeout, automatic retention, non-overlap and HTTP history
after restart. Process-crash tests are not power-loss or IO fault injection.

An explicit **release-binary HTTP smoke test** on 2026-10-27 collected 10,000
series for 125 rounds, killed the collector with SIGKILL and verified all
**1,250,000 samples** through HTTP after restarting it. Values and cross-series
timestamp alignment matched exactly. The fixture uses 100 metric names with
100 series each; it stops returning successful scrapes after round 125. The
exporter/test runner is a separate process from the measured collector.

| Smoke observation | Value |
| --- | --- |
| Collection through first failure-status observation | 6.749 s |
| Collector process peak RSS before kill (`/proc/PID/status` VmHWM) | 120,912 KiB (118 MiB) |
| Restart through first failure-status observation | 1.167 s |
| Reopened collector peak RSS after all history queries | 65,320 KiB |

This is an accelerated short smoke (10 ms fixed delay, local HTTP, stable IDs,
integer-valued gauges), **not** seven-day capacity, a sustained-churn benchmark,
an isolated memory benchmark or a query-latency benchmark. The host was Linux
x86-64 / Ryzen 9 9955HX / Rust 1.99.1; other activity and page cache were not
controlled. RSS is not total system/page-cache consumption. Reproduce explicitly:

```sh
cargo test --release --test collector_http collector_binary_high_cardinality_smoke \
  -- --ignored --nocapture
```

The load smoke is ignored by default; ordinary HTTP/store tests run with
`cargo test --all-targets`. The ignored crash-writer helpers are called by their
regular parent tests. Previous intentionally failing PromQL gates remain ignored.
After query integration, all 62 regular tests passed (10 helpers/optional gates/load
tests ignored by default), along with Clippy `-D warnings` and formatting checks.

The production-format capacity probe and its interpretation are documented in
[dynamic-storage-evaluation.md](dynamic-storage-evaluation.md).

Dynamic-format seven-day capacity has now been verified in an accelerated
storage-only run: all 201.6 million samples passed full fresh-process checks.
It does not replace the separate real-binary HTTP smoke or establish a wall-clock
soak. Bulk expiry also verified all 28.8 million retained samples, but did **not**
promptly reclaim most old file space without forced compaction (about 1.71 GB
still allocated). Next gates: a bounded compaction/physical-reclamation policy,
sustained high-cardinality churn,
concurrent ingestion/query/retention resource measurements, IO/disk-full failure
injection and broader PromQL compatibility/resource validation. The historical
[fixed-catalog measurements](fjall-evaluation.md) and earlier failed engine
compatibility gates remain unchanged.

References: [classic exposition](https://prometheus.io/docs/instrumenting/exposition_formats/),
[reqwest response streaming](https://docs.rs/reqwest/0.13.5/reqwest/struct.Response.html#method.chunk),
[axum server shutdown](https://docs.rs/axum/0.8.9/axum/serve/struct.Serve.html#method.with_graceful_shutdown).
