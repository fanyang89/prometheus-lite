# Dynamic collector storage capacity validation

This probe exercises `src/store.rs`, the runtime collector's dynamic/sparse
format. It does not use the earlier fixed-catalog adapter. The HTTP binary smoke
and failure/recovery tests are documented separately in [collector.md](collector.md).

## Workload and verification

`examples/dynamic_probe.rs` appends 10,000 series at 30-second simulated intervals
for 20,160 rounds: 201,600,000 samples spanning seven days. It uses the same
deterministic counters, smooth gauges and high-entropy gauges as the previous
engine evaluations. Each series has four labels; instances are unique per ID to
allow complete per-series reads through the bounded public history method.
This differs from the fixed-catalog probe's ten shared instance labels.

Every batch is acknowledged only after the production adapter's cross-keyspace
`SyncAll` commit. The probe also calls the bounded production maintenance method
periodically without shortening the seven-day history. It does not bypass
cardinality validation, write directly into Fjall or use a special bulk loader.

A separate verification process reads **every sample of every series**, checks
the full canonical identity, timestamps, counts and exact float bits (after
round-tripping the raw-history string representation). Only one series is
materialized at a time. A separate 119-round dataset exercises the maximum
unsealed tail, including replay of 1,190,000 sparse pending points on reopen.

Expiry shortens the full dataset to one day and repeatedly invokes the same
1,024-entry bounded maintenance operation until no more eligible entries remain.
It then closes and reopens the database for full verification of the remaining
28,800,000 samples. There is no special forced compaction in this probe; physical
file release may lag logical expiry because of backend compaction and journals.

## Reproduce

Use fresh paths on the intended storage filesystem. The commands emit JSONL;
`/usr/bin/time -v` can additionally measure process peak RSS and filesystem output.

```sh
cargo build --release --example dynamic_probe
target/release/examples/dynamic_probe seed \
  --data-dir ./dynamic-full --series 10000 --rounds 20160
target/release/examples/dynamic_probe verify --data-dir ./dynamic-full

# Destructively shorten only this probe's history; cannot be undone.
target/release/examples/dynamic_probe expire \
  --data-dir ./dynamic-full --keep-rounds 2880
target/release/examples/dynamic_probe verify --data-dir ./dynamic-full

target/release/examples/dynamic_probe seed \
  --data-dir ./dynamic-tail --series 10000 --rounds 119
target/release/examples/dynamic_probe verify --data-dir ./dynamic-tail
```

`seed` refuses existing directories. Failed seeds retain diagnostic data but
have no completion manifest and cannot be accepted by `verify`. The default
soft RSS stop line is 512 MiB, sampled every 120 rounds on Linux; this is not a
hard memory limit or a claim of 512 MiB worst-case RSS. The database's actual
runtime limits and the effect of concurrent queries are separate considerations.

## Measured resources (2026-10-27)

Environment: Linux x86-64, Ryzen 9 9955HX, Rust 1.99.1 release build, NVMe-backed
Btrfs. Fjall uses two workers, a 32 MiB block cache, six keyspaces with 8 MiB
memtable thresholds, and a 64 MiB journal threshold. Other validation jobs and
short smoke tests ran on the host during the accelerated seed; there was no
machine isolation or cold-cache control.

| Completed operation | Observation |
| --- | --- |
| Full seed / close | 201,600,000 samples / 516.579 s |
| Full seed GNU time peak RSS | 113,320 KiB (110.7 MiB) |
| Closed logical / allocated directory bytes | 1,840,959,657 / 1,814,249,472 |
| Fresh-process reopen | 1.054 s |
| Full verification | All 201,600,000 samples / 27.564 s |
| Full verification GNU time peak RSS | 67,968 KiB |
| Reopened logical / allocated bytes | 1,813,661,837 / 1,814,319,104 |
| Maximum pending tail | 119 batches / 1,190,000 points |
| Tail reopen / all-sample verification | 1.272 s / 1.134 s |
| Tail verification GNU time peak RSS | 67,052 KiB |
| Expire six days of history | 1,440,000 chunks deleted / 65.758 s through close |
| Expiry GNU time peak RSS | 113,552 KiB |
| Post-expiry closed logical / allocated bytes | 1,772,185,854 / 1,711,112,192 |
| Fresh-process verification after expiry | All 28,800,000 retained samples / 5.320 s |
| Post-expiry reopen / GNU time verification peak RSS | 0.765 s / 77,012 KiB |

**Logical deletion is not immediate file-space reclamation.** Without forced
compaction, this cleanup left about 1.71 GB allocated after close, despite
retaining only one day's samples. Old SST contents/tombstones and journals can
remain until further backend maintenance. This probe therefore does **not**
establish prompt physical-space recovery under idle retention. A future bounded
compaction policy and sustained-retention test are required before claiming a
disk-space bound. Per-call application deletion counts do not bound the storage
engine's internal tombstone traversal/compaction cost; the 65.8-second bulk cleanup
also makes that distinction important.

All measurements are recorded in [dynamic-storage-results.json](dynamic-storage-results.json).

The full seed's GNU time filesystem-output counter was 82,189,664 Linux units
(approximately 42.1 GB at 512 bytes per unit), **not physical SSD writes**. Journal,
last-seen index updates, flushes and compaction make write amplification material.
The dynamic path is substantially slower than the fixed-catalog prototype because
it maintains/validates real identities and sparse, per-series lifecycle indexes;
the old prototype's 40.6-second result must not be attributed to this implementation.

Sampled RSS was 108,683,264 bytes after 12 million samples and 118,587,392 after
close at 201.6 million samples. `/proc` samples and GNU time peak accounting are
reported separately rather than treated as interchangeable. These observations
are not a hard memory bound for longer labels, higher limits or concurrent loads.

## Interpretation

This is an accelerated storage validation, **not seven days of elapsed
operation**. It does not measure HTTP parsing, TLS, exporter load, PromQL, sustained
label churn or concurrent query/ingest/expiry behavior. The separate HTTP smoke
covers the real CLI and scrape/restart/query path. Ordinary tests cover sparse
metrics and metadata churn. Process-crash tests do not establish power-loss,
disk-full or IO-fault tolerance beyond the underlying engine's guarantees.

Results must distinguish the dynamic format from the historical
[fixed-catalog experiment](fjall-evaluation.md). Backend journal replay,
compaction, filesystem page cache and other machine activity affect resource
measurements; final directory size is not peak disk usage or physical SSD writes.
