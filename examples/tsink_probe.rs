//! Reproducible embedded-engine probe, not the prom-lite server.

#[path = "../tests/support/mod.rs"]
mod fixture_support;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::json;
use support::{directory_bytes, metric, process_memory, value};
use tsink::promql::{Engine, PromqlValue};
use tsink::{DataPoint, Label, Row, Storage, StorageBuilder, TimestampPrecision, WalSyncMode};

#[derive(Parser)]
#[command(about = "Measure tsink storage, restart and PromQL costs; emits JSON Lines")]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Generate accelerated history. Refuses to overwrite an existing directory.
    Seed {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        series: usize,
        #[arg(long, default_value_t = 20_160)]
        rounds: usize,
        #[arg(long, default_value_t = 30)]
        interval_secs: i64,
        #[arg(long, default_value_t = 128)]
        memory_mib: usize,
        #[arg(long, default_value_t = 120)]
        chunk_points: usize,
        #[arg(long, default_value_t = 1)]
        max_partition_heads: usize,
        /// Change a generation label on 10% of series every N rounds; 0 disables churn.
        #[arg(long, default_value_t = 0)]
        churn_every: usize,
    },
    /// Open existing data in a fresh process, verify boundary samples, then query.
    Query {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "sum by (instance) (rate(requests_total[5m]))")]
        query: String,
        #[arg(long, default_value_t = 3_600)]
        range_secs: i64,
        #[arg(long, default_value_t = 300)]
        step_secs: i64,
    },
    /// Emit the shared compatibility fixture for `promtool test rules`.
    PromtoolFixture,
}

#[derive(Serialize, Deserialize)]
struct Workload {
    series: usize,
    rounds: usize,
    interval_secs: i64,
    memory_mib: usize,
    chunk_points: usize,
    max_partition_heads: usize,
    churn_every: usize,
    start: i64,
}

impl Workload {
    fn timestamp(&self, round: usize) -> i64 {
        self.start + round as i64 * self.interval_secs
    }

    fn generation(&self, id: usize, round: usize) -> usize {
        if self.churn_every > 0 && id.is_multiple_of(10) {
            round / self.churn_every
        } else {
            0
        }
    }

    fn labels(&self, id: usize, round: usize) -> Vec<Label> {
        vec![
            Label::new("job", "probe"),
            Label::new("instance", format!("exporter-{}:9100", id % 10)),
            Label::new("id", id.to_string()),
            Label::new("generation", self.generation(id, round).to_string()),
        ]
    }

    fn storage(&self, path: &Path) -> Result<std::sync::Arc<dyn Storage>> {
        Ok(StorageBuilder::new()
            .with_data_path(path.join("data"))
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(self.chunk_points)
            .with_max_active_partition_heads_per_series(self.max_partition_heads)
            .with_max_writers(2)
            .with_memory_limit(self.memory_mib * 1024 * 1024)
            .with_wal_sync_mode(WalSyncMode::PerAppend)
            // Accelerated historical loads must not age out while measuring them.
            // Retention enforcement is exercised separately by contract tests.
            .with_retention_enforced(false)
            .build()?)
    }
}

fn report(
    stage: &str,
    path: &Path,
    storage: &dyn Storage,
    started: Instant,
    samples: usize,
) -> Result<()> {
    let (disk_bytes, allocated_bytes) = directory_bytes(path)?;
    let snapshot = storage.observability_snapshot();
    println!(
        "{}",
        json!({
            "stage": stage,
            "elapsed_secs": started.elapsed().as_secs_f64(),
            "samples": samples,
            "disk_bytes": disk_bytes,
            "allocated_bytes": allocated_bytes,
            "process": process_memory(),
            "engine_budgeted_bytes": snapshot.memory.budgeted_bytes,
            "engine_excluded_bytes": snapshot.memory.excluded_bytes,
            "registry_bytes": snapshot.memory.registry_bytes,
            "persisted_index_bytes": snapshot.memory.persisted_index_bytes,
            "wal_bytes": snapshot.wal.size_bytes,
            "compaction_runs": snapshot.compaction.runs_total,
            "background_errors": snapshot.health.background_errors_total,
        })
    );
    ensure!(
        !snapshot.health.degraded,
        "engine degraded: {:?}",
        snapshot.health
    );
    Ok(())
}

fn seed(path: &Path, workload: Workload) -> Result<()> {
    ensure!(
        workload.series > 0 && workload.rounds > 0 && workload.interval_secs > 0,
        "series, rounds and interval must be positive"
    );
    ensure!(
        workload.memory_mib > 0 && workload.memory_mib <= usize::MAX / (1024 * 1024),
        "invalid memory budget"
    );
    ensure!(
        (1..=u16::MAX as usize).contains(&workload.chunk_points),
        "invalid chunk size"
    );
    ensure!(
        workload.max_partition_heads > 0,
        "partition heads must be positive"
    );
    let total = workload
        .series
        .checked_mul(workload.rounds)
        .context("sample count overflow")?;
    fs::create_dir(path).context("data directory must be new and its parent must exist")?;
    println!(
        "{}",
        json!({"stage": "workload", "config": workload, "total_samples": total})
    );
    let started = Instant::now();
    let storage = workload.storage(path)?;
    let mut rows = (0..workload.series)
        .map(|id| {
            Row::with_labels(
                metric(id),
                workload.labels(id, 0),
                DataPoint::new(workload.start, 0.0),
            )
        })
        .collect::<Vec<_>>();
    for round in 0..workload.rounds {
        for (id, row) in rows.iter_mut().enumerate() {
            row.set_data_point(DataPoint::new(workload.timestamp(round), value(id, round)));
            if workload.churn_every > 0
                && round.is_multiple_of(workload.churn_every)
                && id.is_multiple_of(10)
            {
                row.set_labels(workload.labels(id, round));
            }
        }
        storage
            .insert_rows(&rows)
            .with_context(|| format!("write round {round}"))?;
        if (round + 1).is_multiple_of(120) || round + 1 == workload.rounds {
            report(
                "ingest",
                path,
                &*storage,
                started,
                (round + 1) * workload.series,
            )?;
        }
    }
    drop(rows);
    storage.close()?;
    fs::write(
        path.join("workload.json"),
        serde_json::to_vec_pretty(&workload)?,
    )?;
    report("closed", path, &*storage, started, total)
}

fn query(path: &Path, query: &str, range: i64, step: i64) -> Result<()> {
    ensure!(
        range >= 0 && step > 0,
        "range must be nonnegative and step positive"
    );
    let workload: Workload = serde_json::from_slice(&fs::read(path.join("workload.json"))?)?;
    let started = Instant::now();
    let storage = workload.storage(path)?;
    report("reopened", path, &*storage, started, 0)?;
    let end = workload.timestamp(workload.rounds - 1);
    // Verify first and last samples in each metric family, including churned labels.
    for id in 0..workload.series.min(4) {
        for round in [0, workload.rounds - 1] {
            let time = workload.timestamp(round);
            let points = storage.select(metric(id), &workload.labels(id, round), time, time + 1)?;
            ensure!(
                points == vec![DataPoint::new(time, value(id, round))],
                "boundary mismatch: {id}/{round}"
            );
        }
    }
    let start = end.saturating_sub(range).max(workload.start);
    let engine = Engine::with_precision(storage.clone(), TimestampPrecision::Seconds);
    let started = Instant::now();
    let result = engine.range_query(query, start, end, step)?;
    let (series, points) = match &result {
        PromqlValue::RangeVector(series) => (
            series.len(),
            series.iter().map(|s| s.samples.len()).sum::<usize>(),
        ),
        other => anyhow::bail!("unexpected query result: {other:?}"),
    };
    println!(
        "{}",
        json!({"stage": "query_result", "query": query, "start": start, "end": end,
        "step_secs": step, "output_series": series, "output_points": points})
    );
    report("queried", path, &*storage, started, points)?;
    drop(result);
    storage.close()?;
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Action::Seed {
            data_dir,
            series,
            rounds,
            interval_secs,
            memory_mib,
            chunk_points,
            max_partition_heads,
            churn_every,
        } => {
            ensure!(
                rounds > 0 && interval_secs > 0,
                "rounds and interval must be positive"
            );
            let span = i64::try_from(rounds - 1)?
                .checked_mul(interval_secs)
                .context("time span overflow")?;
            let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
            let start = now.checked_sub(span).context("timestamp overflow")?;
            seed(
                &data_dir,
                Workload {
                    series,
                    rounds,
                    interval_secs,
                    memory_mib,
                    chunk_points,
                    max_partition_heads,
                    churn_every,
                    start,
                },
            )
        }
        Action::Query {
            data_dir,
            query: expression,
            range_secs,
            step_secs,
        } => query(&data_dir, &expression, range_secs, step_secs),
        Action::PromtoolFixture => {
            println!(
                "{}",
                serde_json::to_string_pretty(&fixture_support::promtool_suite(
                    &fixture_support::fixture()
                ))?
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workload() -> Workload {
        Workload {
            series: 100,
            rounds: 12,
            interval_secs: 30,
            memory_mib: 32,
            chunk_points: 120,
            max_partition_heads: 1,
            churn_every: 4,
            start: 1_700_000_000,
        }
    }

    #[test]
    fn cli_is_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn generation_changes_only_ten_percent_of_series() {
        let workload = workload();
        assert_eq!(workload.generation(0, 3), 0);
        assert_eq!(workload.generation(0, 4), 1);
        assert_eq!(workload.generation(10, 8), 2);
        assert_eq!(workload.generation(11, 8), 0);
        assert_eq!(workload.timestamp(11), workload.start + 330);
    }

    #[test]
    fn seed_never_overwrites_existing_data() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("keep"), b"original")?;
        ensure!(seed(dir.path(), workload()).is_err());
        ensure!(fs::read(dir.path().join("keep"))? == b"original");
        Ok(())
    }

    #[test]
    fn small_workload_reopens_with_churn() -> Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("probe");
        seed(&path, workload())?;
        query(&path, "sum(rate(requests_total[5m]))", 300, 30)
    }
}
