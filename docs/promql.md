# Crate-backed PromQL queries

The collector reuses **tsink 0.10.2** (`MIT`) for parsing, label/regex matching,
arithmetic, counter-reset/extrapolation logic, aggregation and evaluation. There
is no locally implemented query evaluator, patched dependency cache or second
TSDB. Runtime persistence remains Fjall + zstd.

## HTTP API

- `GET /api/v1/query?query=EXPR[&time=TIME]`: instant query; time defaults to now.
- `GET /api/v1/query_range?query=EXPR&start=TIME&end=TIME&step=STEP`: inclusive
  evaluation grid, including start and each step not greater than end.

Times accept Unix seconds (fractional supported) or RFC3339; internal precision
is milliseconds. Step accepts seconds or duration strings such as `30s`.
Successful responses use Prometheus's `status`, `data.resultType` and
`data.result` shapes: vector, matrix, scalar or string. Float values are strings,
including `NaN`, `+Inf` and `-Inf`. Instant result timestamps are the requested
evaluation time, not the time of the latest stored sample. Raw matrix samples
retain their original timestamps.

```sh
curl -G http://127.0.0.1:9090/api/v1/query \
  --data-urlencode 'query=sum by (job) (up)'
curl -G http://127.0.0.1:9090/api/v1/query_range \
  --data-urlencode 'query=rate(node_cpu_seconds_total{cpu="0"}[2m])' \
  --data-urlencode start=1793100000 --data-urlencode end=1793100300 \
  --data-urlencode step=30s
```

Missing/unknown parameters, parse errors and invalid times return HTTP 400 with
`status=error`, `errorType=bad_data`, and `error`. Evaluation/storage/budget failures
return 422 (`execution`), concurrent query admission returns 429, and task failures
return 500 (`internal`). Limit failures never return unmarked partial data.
Only GET is implemented; POST, timeout, limit, stats and other Prometheus API
options are not implemented. This does not provide complete Grafana compatibility.

The embedded [web UI](../webui/README.md) uses these query endpoints. Separate
retained-catalog label discovery endpoints support bounded `limit` and one
`match[]`; they do not implement historical time filtering or HELP/TYPE metadata.

## Replaceable storage

`prometheus_lite::promql::Query::execute` accepts `Arc<dyn tsink::Storage>`.
An alternative read-only backend supplies `list_metrics`, `select`, `select_all`
and any additional methods it needs; it must bound its own input and IO. Tests
run the same evaluator with the Fjall adapter and an independently constructed
tsink in-memory backend.

For the collector, `Query::snapshot`:

1. Reads the catalog under the existing store lock and uses the crate's
   `Storage::select_series` matcher implementation to identify the union of
   required series (including anchored regex and absent/empty equivalence).
2. Copies only their bounded numeric history, including lookback, from sealed
   chunks and pending heads. It preserves exact float bits, including stale NaNs.
3. Returns an immutable, read-only `Storage` snapshot. The lock is released
   before evaluation, so ingest/expiry may proceed without changing the query.

Snapshot creation still serializes with ingestion/expiry and may delay writes.
The tsink storage builder, WAL, background workers and compaction are **not**
started by the collector's evaluator path.

## Admission and limits

| Bound | Limit |
| --- | --- |
| Concurrent queries, shared with raw history | 1 |
| Expression | 4,096 bytes / 256 lexer tokens / 64 AST nodes / depth 16 |
| Query range including required lookback | Less than 31 days |
| Selected series | 10,000 |
| Snapshot samples, total across all selectors | 250,000 |
| Scanned chunks | 100,000 |
| Range evaluation times | 1,000 |
| Conservative evaluation budget | steps × max(selected series, 1) × AST nodes ≤ 100,000 |
| Output samples | 100,000 |

The evaluation budget is deliberately conservative: a broad aggregation can be
rejected despite a small final output. Narrow labels or reduce the range/number
of evaluation steps. The snapshot uses the largest selector window for every
selected series, so unrelated wide windows may increase input cost. There is
no hard cgroup memory cap or cancellable wall-clock execution timeout; the
asynchronous permit stays held until blocking execution finishes, even if the
HTTP client disconnects. Intermediate allocations and crate CPU work are not
proven worst-case bounded by these application-level sample counts.

Subqueries, `offset` and `@` modifiers are explicitly rejected for now. Root
matrix/string expressions are not accepted as range queries. Native histograms
are not collected. Supported functions/operators are those implemented by tsink;
unknown functions return execution errors, never invented values.

## Compatibility evidence and limitations

`tests/promql_adapter.rs` runs the existing 21-expression reference fixture in
instant and range modes, before and after reopen. All **21** match numeric values
and non-name labels: reset/sparse counters, left-open windows, aggregates,
over-time functions, anchored regex, absent labels, stale markers, lookback,
group matching, boolean comparisons and classic histogram quantiles.

**Only 15/21 pass strict label identity.** The known upstream defect is retained
metric names for these six fixture cases: `rate` (two cases), `increase`, `irate`,
`avg_over_time` and `max_over_time`. Tests assert the exact failure list rather
than hiding it or changing reference expectations. No serialization shim tries
to emulate missing engine semantics. Nested uses may inherit related issues;
full Prometheus compatibility is not claimed.

Stored stale-marker bits are honored by the engine, but the collector does not
generate them when a scrape fails or a series disappears. Selectors may return
the previous value for up to five minutes, unlike Prometheus's scrape-staleness
behavior. Plain exporter NaNs are not stale markers.

Additional tests cover a 10,000-series sum, input/evaluation budget rejection,
regex pushdown under broad-query rejection, snapshot consistency through writes
and expiry, sealed/head reads after reopen, range-grid alignment, non-finite
serialization, real collector HTTP historical queries after restart, error
envelopes and shared query admission.

### Production-format query smoke (2026-10-27)

`examples/promql_probe.rs` was run in fresh release processes against the existing
10,000-series capacity dataset after it had been shortened to one day (28.8
million retained samples, same dynamic format). It asserted exact aggregate
answers at the latest stored timestamp:

| Query | Snapshot | Evaluation | GNU time process peak RSS |
| --- | --- | --- | --- |
| `sum(requests_total)` (5,000 series; expected 129,511,815) | 0.267 s | 0.0065 s | 92,812 KiB |
| `count({job="dynamic-probe"})` (10,000 series; expected 10,000) | 0.867 s | 0.130 s | 101,136 KiB |

Store open took 0.756/0.784 s respectively; this is excluded from the snapshot
and evaluation columns, but included in process RSS. The broad count's snapshot
contained 110,000 points (five minutes inclusive, 30-second interval). Host:
Linux x86-64 / Ryzen 9 9955HX / Rust 1.99.1. No cold-cache control or host isolation;
other validation jobs ran concurrently. This is not concurrent collector latency,
a percentile benchmark, a worst-case memory guarantee or a full-history scan.

```sh
cargo build --release --example promql_probe
/usr/bin/time -v target/release/examples/promql_probe \
  --data-dir ./dynamic-full/data --query 'sum(requests_total)' --expect 129511815
```

The probe requires an existing store and does not append/expire logical data;
backend open/recovery/compaction may still change files. Do not open a running
collector's directory in another process. The real release-binary HTTP smoke
also checks PromQL instant/range aggregates after SIGKILL/restart.

## Candidate selection

- tsink 0.10.2 exposes the real execution engine over a public `Storage` trait.
  Earlier resource rejection concerned its TSDB, which is not used here. The
  earlier strict-label defect remains visible and limits compatibility.
- nmbrs-metricsql 0.4.0 exposes `MetricAccess` and is promising, but documents a
  partial evaluator. Its advertised upstream parity fixtures concern parsing
  and prettifying, not complete evaluator parity. It was not selected here.
- metriken-query 0.42.2 provides parquet/TSDB-specific execution; its public
  `MetricsSource` is an already-evaluated-query interface, not a minimal raw
  sample provider for reusing the evaluator over this collector store.
- Parser-only crates cannot supply execution without a new local evaluator.

Sources: [tsink engine](https://docs.rs/tsink/0.10.2/tsink/promql/struct.Engine.html),
[Storage](https://docs.rs/tsink/0.10.2/tsink/trait.Storage.html),
[nmbrs-metricsql](https://docs.rs/nmbrs-metricsql/0.4.0/nmbrs_metricsql/),
[metriken-query](https://docs.rs/metriken-query/0.42.2/metriken_query/).
Context7 was not available in this environment; published crate sources and
READMEs were inspected directly.
