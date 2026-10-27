# Fjall + compressed chunk storage experiment

## Outcome

**The fixed-catalog storage prototype completed the target load:** 10,000 series,
30-second intervals, 20,160 rounds, and 201,600,000 samples. A fresh process then
verified every timestamp and every float bit in every series, not just boundary
samples.

This supports proceeding with the storage direction, **not** declaring a complete
Prometheus replacement. The experiment has no PromQL evaluator, scraper, HTTP
API, dynamic series registration, sparse scrapes, or automatic retention timer.
The prototype lives in `experiments/chunk_store.rs`, not the production entry
point. Previous tsink and ugnos evaluations remain unchanged.

## Crate selection

- `fjall = 3.1.13`, with `lsm-tree = 3.1.10` in the lockfile: existing KV engine,
  journal, cross-keyspace atomic batches, fsync, recovery, cache, compaction and
  process locking. Selected for the append/delete workload and bounded block
  cache/memtable controls. Redb was considered but not benchmarked in this round.
- `zstd = 0.13.3`, level 1: existing general-purpose compression rather than a
  newly written float/timestamp codec. No Gorilla compression claim is made.
- `crc32fast = 1.5.3`: application-frame checksums. These are accidental-corruption
  checks, not cryptographic authentication or a complete corruption test suite.

All remain development-only dependencies. No new build system or external
database service was introduced.

## Minimal data layout and durability

Three keyspaces share one Fjall database:

| Keyspace | Contents |
| --- | --- |
| `meta` | Versioned fixed series catalog, latest acknowledged timestamp, retention cutoff |
| `pending` | One compressed value vector per acknowledged, unsealed scrape, keyed by timestamp |
| `chunks` | Compressed point blocks keyed by big-endian `(series_id, block_end_timestamp)` |

The catalog stores metric names and labels once, not on every sample. IDs are
catalog positions, and duplicate identities are rejected. Each append covers the
entire catalog at one strictly increasing second timestamp. These constraints
are deliberate experiment limits, not assumptions a real collector can make.

Active heads contain only the current block: one timestamp vector shared by all
series, and at most 120 values per series. At the tested size, the value capacity
is 9.6 MB. Configuration rejects heads exceeding 32 MiB.

Every append commits a Fjall batch with **`PersistMode::SyncAll` before returning**:

1. Normally, persist a compressed scrape vector and update the latest timestamp.
2. When the block reaches 120 rounds, atomically write all per-series chunks,
   remove the old pending scrape records, and update the latest timestamp.
3. Update the in-memory heads only after the durable batch succeeds. A commit
   error fences the adapter until reopen.

Pending records are application-level data in the KV store, not a separate
file-based WAL. Fjall handles journal atomicity and persistence. Reopening only
reconstructs at most 119 pending scrape vectors; it does not load sealed history
into RAM. Acknowledged partial blocks are therefore not discarded on restart.

Each chunk has a version magic, uncompressed length, CRC32 and zstd payload.
Decoding has explicit size limits, checks lengths/checksums and verifies timestamp
ordering and the chunk end key. Float bits, including signed zero, infinities,
ordinary NaN and the Prometheus stale-NaN payload, are preserved. Preservation
does not implement PromQL's staleness semantics.

## Measurements (2026-10-27)

Environment: Linux x86-64, Ryzen 9 9955HX, Rust 1.99.1, release build, NVMe-backed
Btrfs, two Fjall workers, 32 MiB block cache, 8 MiB memtables per keyspace and
64 MiB journal threshold. Each simulated scrape has a synchronous durable batch.
The workload uses the same counter/smooth-gauge/high-entropy-gauge values and four
labels as earlier probes, with stable labels and no churn.
Fjall's default features and native table compression policy are also enabled
(uncompressed upper levels, LZ4 on lower levels); zstd describes the application
point frames, not the entire underlying KV file format.

These are single accelerated runs, **not seven days of elapsed operation**.
There were no cold-cache controls or isolation from other machine activity.
RSS does not account for all filesystem page cache; the configured buffers and
probe's soft RSS stop line are not a hard process/cgroup memory limit.

| Operation | Result |
| --- | --- |
| Full seed, checkpoint and close | 201,600,000 samples in 40.594 s |
| GNU time seed peak RSS | 64,856 KiB (about 63.3 MiB) |
| Closed directory logical / allocated bytes | 1,515,455,805 / 1,488,621,568 |
| Fresh-process reopen | 0.052 s |
| Reopened logical file bytes | 1,488,476,738 (about 7.38 bytes/sample, including KV metadata) |
| Verify every sample in all 10,000 series | 201,600,000 exact timestamp/value-bit comparisons passed in 5.726 s |
| GNU time verification peak RSS | 62,204 KiB |
| Worst unsealed tail at this block size | 119 rounds / 1,190,000 samples recovered on reopen |
| Tail reopen / full tail verification | 0.027 s / 0.011 s |

Verification is a sequential raw-storage integrity check, **not a PromQL latency
benchmark**. The 32 MiB read cache filled during verification, while ingestion
mostly used write buffers. Journal preallocation, background table cleanup and
startup maintenance explain why logical and allocated directory sizes differ
and why reopening can change file sizes without changing logical data.

GNU time reported 35,780,384 filesystem output units for the full seed
(approximately 18.3 GB on this Linux system). Write amplification from staging,
journaling, table flushes and compaction is therefore material even though the
final directory is around 1.5 GB. This is not a physical SSD-write or endurance
measurement.

## Retention and recovery

Retention is an explicit monotonic cutoff, not a background wall-clock policy.
The cutoff and removal of expired pending rows commit atomically before physical
cleanup. Reads immediately filter expired points, including points inside a
partially overlapping chunk. Fully expired chunks are deleted in batches of at
most 1,024 keys; cleanup can be retried after restart. Partial chunks retain old
bytes until the entire chunk expires, so physical retention is block-granular.
The current cleanup scans chunk keys rather than using a separate expiry index;
its bounded write batches do not imply bounded total scan work. A production
timer should not blindly run this full scan after every scrape.

After full verification, the experiment shortened the retained history to one
day (2,880 rounds), deliberately exercising a large cleanup rather than simulating
the final seven-day retention policy:

- Removed 1,440,000 fully expired per-series chunks.
- Kept 28,800,000 samples, verified again in a fresh process.
- Cleanup and compaction/close took 3.527 s; GNU time peak RSS was 220,860 KiB
  (about 216 MiB), substantially higher than ordinary ingest/read RSS.
- Allocated directory bytes fell to 231,280,640 after close. Old table versions
  can remain while readers/background references exist, so an immediate
  pre-close directory sample was still much larger.

The post-cleanup reopen took 0.623 s and reported 56,135,680 bytes in Fjall write
buffers; subsequent full verification of the remaining 28.8 million samples
took 0.776 s. This is slower/heavier than the first reopen and shows that Fjall's
own journal recovery/maintenance is additional to the adapter's bounded pending
replay. The application head bound is not a bound on all backend recovery work.
Compaction also temporarily requires extra disk space before obsolete tables
are released; final file size is not peak disk usage.

Small contract tests additionally cover SIGKILL after an acknowledged pending
write, after a seal, and after the following partial tail; fresh-process reads
recover all acknowledged samples. These are process-crash tests, not power-loss,
disk-full or mid-commit fault injection. Tests also cover explicit corruption,
frame size limits, invalid writes, half-open queries, query point caps, mixed
retention blocks, duplicate catalogs and preserving existing directories.

Validation: `cargo test --all-targets` passed 36 regular tests, with eight
reference/diagnostic/known-failure/subprocess helpers intentionally ignored by
default. Clippy with `-D warnings`, formatting checks and measurement-log
consistency checks passed. Existing PromQL incompatibility gates are unchanged;
this storage experiment does not make them pass.

## Reproduction

Use a new directory on the desired storage filesystem:

```sh
cargo build --release --example chunk_probe
/usr/bin/time -v target/release/examples/chunk_probe seed \
  --data-dir /path/on/nvme/chunk-full --series 10000 --rounds 20160
/usr/bin/time -v target/release/examples/chunk_probe verify \
  --data-dir /path/on/nvme/chunk-full --all

# Modifies this experiment's dataset: shorten history, compact, then verify.
target/release/examples/chunk_probe expire \
  --data-dir /path/on/nvme/chunk-full --keep-rounds 2880
target/release/examples/chunk_probe verify \
  --data-dir /path/on/nvme/chunk-full --all

# Separate dataset with the maximum unsealed tail.
target/release/examples/chunk_probe seed \
  --data-dir /path/on/nvme/chunk-tail --series 10000 --rounds 119
target/release/examples/chunk_probe verify \
  --data-dir /path/on/nvme/chunk-tail --all
```

`verify` without `--all` checks all available samples for only IDs 0–3; it must
not be reported as full verification. A failed seed retains diagnostic files
but does not write `workload.json`, so the probe does not accept it as complete.
The expiry command cannot restore history or move the cutoff backwards.
Structured results are in [fjall-results.json](fjall-results.json).

## Remaining work before selecting a production storage layer

- Sparse/failed scrapes and different timestamps per series; dynamic metric
  registration, label indexing, collision-safe identity and cardinality limits.
- High-cardinality churn and metadata reclamation. The current immutable catalog
  never grows, but also cannot represent series lifecycle changes.
- Automatic seven-day retention and bounded background cleanup/compaction under
  simultaneous reads and writes; the prototype is a single-writer experiment.
- Crash/IO fault injection during sealing/retention, disk full, filesystem power
  loss, backups, migrations and long-running resource behavior.
- A correct bounded PromQL executor and API-level limits. Neither the tsink nor
  ugnos compatibility failures are fixed by changing the storage engine.

The result justifies proceeding with this architecture under the measured
constraints, while retaining the existing PromQL reference fixture as a future
compatibility gate.

## Sources

- [Fjall 3.1.13](https://docs.rs/fjall/3.1.13/fjall/)
- [Atomic write batch and durability source](https://docs.rs/crate/fjall/3.1.13/source/src/batch/mod.rs)
- [Database cache and worker configuration](https://docs.rs/fjall/3.1.13/fjall/struct.DatabaseBuilder.html)
- [Keyspace memtable settings](https://docs.rs/fjall/3.1.13/fjall/struct.KeyspaceCreateOptions.html)
- [zstd 0.13.3 bulk codec](https://docs.rs/zstd/0.13.3/zstd/bulk/index.html)
