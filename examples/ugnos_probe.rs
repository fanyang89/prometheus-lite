//! Reproducible ugnos probe, not the metrics collector.

mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::json;
use support::{directory_bytes, metric, process_memory, value};
use ugnos::encoding::{BlockCompression, FloatEncoding};
use ugnos::{DbConfig, DbCore, DbEvent, DbEventListener, TagSet};

const SECOND: u64 = 1_000_000_000;

#[derive(Parser)]
#[command(about = "Probe ugnos storage and PromQL; emits JSON Lines")]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    Seed {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        series: usize,
        #[arg(long, default_value_t = 240)]
        rounds: usize,
        #[arg(long, default_value_t = 30)]
        interval_secs: u64,
        #[arg(long, default_value_t = 0)]
        churn_every: usize,
        #[arg(long, default_value_t = 1)]
        flush_every: usize,
        /// Soft Linux high-water RSS stop line, NOT an engine budget; 0 disables it.
        #[arg(long, default_value_t = 512)]
        rss_stop_mib: u64,
    },
    Query {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "sum by (instance) (rate(requests_total[5m]))")]
        query: String,
        #[arg(long, default_value_t = 3600)]
        range_secs: u64,
        #[arg(long, default_value_t = 300)]
        step_secs: u64,
    },
}

#[derive(Serialize, Deserialize)]
struct Workload {
    series: usize,
    rounds: usize,
    interval_secs: u64,
    churn_every: usize,
    flush_every: usize,
    rss_stop_mib: u64,
    start_ns: u64,
}

impl Workload {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.series > 0 && self.rounds > 0 && self.interval_secs > 0 && self.flush_every > 0,
            "series, rounds, interval and flush interval must be positive"
        );
        self.series
            .checked_mul(self.rounds)
            .context("sample count overflow")?;
        self.rss_stop_mib
            .checked_mul(1024 * 1024)
            .context("RSS limit overflow")?;
        let span = u64::try_from(self.rounds - 1)?
            .checked_mul(self.interval_secs)
            .and_then(|seconds| seconds.checked_mul(SECOND))
            .context("time span overflow")?;
        self.start_ns
            .checked_add(span)
            .context("end timestamp overflow")?;
        if self.rss_stop_mib > 0 {
            ensure!(
                process_memory().contains_key("VmHWM_bytes"),
                "RSS guard requires Linux /proc; use --rss-stop-mib 0 to disable"
            );
        }
        Ok(())
    }

    fn timestamp(&self, round: usize) -> u64 {
        self.start_ns + round as u64 * self.interval_secs * SECOND
    }

    fn tags(&self, id: usize, round: usize) -> TagSet {
        let generation = if self.churn_every > 0 && id.is_multiple_of(10) {
            round / self.churn_every
        } else {
            0
        };
        TagSet::from([
            ("job".into(), "probe".into()),
            ("instance".into(), format!("exporter-{}:9100", id % 10)),
            ("id".into(), id.to_string()),
            ("generation".into(), generation.to_string()),
        ])
    }

    fn open(&self, path: &Path, events: Arc<Errors>) -> Result<Arc<DbCore>> {
        let mut config = DbConfig {
            data_dir: path.join("data"),
            enable_snapshots: false,
            flush_interval: Duration::from_secs(3600),
            wal_buffer_size: self.series,
            // Required for PromQL series enumeration, including after restart.
            max_series_cardinality: Some(u64::MAX),
            query_max_parallel_series: Some(2),
            event_listener: events,
            // Backfill must not age out while measuring; retention is tested separately.
            retention_ttl: None,
            ..DbConfig::default()
        };
        config.segment_store.encoding.float_encoding = FloatEncoding::GorillaXor;
        config.segment_store.encoding.compression = BlockCompression::Zstd { level: 3 };
        let mut db = DbCore::with_config(config)?;
        db.recover()?;
        Ok(Arc::new(db))
    }
}

#[derive(Debug, Default)]
struct Errors(Mutex<Vec<String>>);

impl DbEventListener for Errors {
    fn on_event(&self, event: DbEvent) {
        match event {
            DbEvent::FlushThreadStarted
            | DbEvent::FlushThreadStopping
            | DbEvent::SnapshotCreated { .. }
            | DbEvent::RetentionAdvanced { .. } => {}
            event => self.0.lock().unwrap().push(format!("{event:?}")),
        }
    }
}

fn report(
    stage: &str,
    path: &Path,
    started: Instant,
    samples: usize,
    errors: &Errors,
) -> Result<()> {
    let (disk_bytes, allocated_bytes) = directory_bytes(path)?;
    let errors = errors.0.lock().unwrap();
    println!(
        "{}",
        json!({"stage": stage, "elapsed_secs": started.elapsed().as_secs_f64(),
        "samples": samples, "disk_bytes": disk_bytes, "allocated_bytes": allocated_bytes,
        "process": process_memory(), "background_errors": *errors})
    );
    ensure!(errors.is_empty(), "background failures: {errors:?}");
    Ok(())
}

fn seed(path: &Path, workload: Workload) -> Result<()> {
    workload.validate()?;
    fs::create_dir(path).context("data directory must be new and its parent must exist")?;
    println!("{}", json!({"stage": "workload", "config": workload}));
    let started = Instant::now();
    let errors = Arc::new(Errors::default());
    let db = workload.open(path, errors.clone())?;
    let mut tags = (0..workload.series)
        .map(|id| workload.tags(id, 0))
        .collect::<Vec<_>>();
    for round in 0..workload.rounds {
        for (id, tags) in tags.iter_mut().enumerate() {
            if workload.churn_every > 0
                && round.is_multiple_of(workload.churn_every)
                && id.is_multiple_of(10)
            {
                *tags = workload.tags(id, round);
            }
            db.insert(
                metric(id),
                workload.timestamp(round),
                value(id, round),
                tags.clone(),
            )?;
        }
        if (round + 1).is_multiple_of(workload.flush_every) || round + 1 == workload.rounds {
            db.flush()?;
        }
        if (round + 1).is_multiple_of(12) || round + 1 == workload.rounds {
            report(
                "ingest",
                path,
                started,
                (round + 1) * workload.series,
                &errors,
            )?;
        }
        if workload.rss_stop_mib > 0
            && process_memory()
                .get("VmHWM_bytes")
                .is_some_and(|peak| *peak > workload.rss_stop_mib * 1024 * 1024)
        {
            report(
                "rss_stop",
                path,
                started,
                (round + 1) * workload.series,
                &errors,
            )?;
            anyhow::bail!(
                "probe RSS stop line exceeded at completed round {} ({} MiB); not an engine budget error",
                round + 1,
                workload.rss_stop_mib
            );
        }
    }
    drop(tags);
    db.flush()?;
    db.compact()?;
    report(
        "compacted",
        path,
        started,
        workload.series * workload.rounds,
        &errors,
    )?;
    drop(db);
    report(
        "closed",
        path,
        started,
        workload.series * workload.rounds,
        &errors,
    )?;
    fs::write(
        path.join("workload.json"),
        serde_json::to_vec_pretty(&workload)?,
    )?;
    Ok(())
}

fn query(path: &Path, expression: &str, range_secs: u64, step_secs: u64) -> Result<()> {
    ensure!(
        range_secs > 0 && step_secs > 0,
        "range and step must be positive"
    );
    let range = range_secs.checked_mul(SECOND).context("range overflow")?;
    let step = step_secs.checked_mul(SECOND).context("step overflow")?;
    let workload: Workload = serde_json::from_slice(&fs::read(path.join("workload.json"))?)?;
    workload.validate()?;
    let errors = Arc::new(Errors::default());
    let started = Instant::now();
    let db = workload.open(path, errors.clone())?;
    report("reopened", path, started, 0, &errors)?;
    for id in 0..workload.series.min(4) {
        for round in [0, workload.rounds - 1] {
            let time = workload.timestamp(round);
            ensure!(
                db.query(metric(id), time..time + 1, Some(&workload.tags(id, round)))?
                    == vec![(time, value(id, round))],
                "boundary mismatch: {id}/{round}"
            );
        }
    }
    let end = workload.timestamp(workload.rounds - 1);
    let start = end.saturating_sub(range).max(workload.start_ns);
    let started = Instant::now();
    let result = ugnos::promql::query_range(&db, expression, start, end, step)?;
    let points = result
        .iter()
        .map(|series| series.steps.len())
        .sum::<usize>();
    println!(
        "{}",
        json!({"stage": "query_result", "query": expression,
        "output_series": result.len(), "output_points": points, "start_ns": start, "end_ns": end, "step_secs": step_secs})
    );
    report("queried", path, started, points, &errors)?;
    drop(result);
    drop(db);
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Action::Seed {
            data_dir,
            series,
            rounds,
            interval_secs,
            churn_every,
            flush_every,
            rss_stop_mib,
        } => {
            let span = u64::try_from(rounds.checked_sub(1).context("rounds must be positive")?)?
                .checked_mul(interval_secs)
                .and_then(|s| s.checked_mul(SECOND))
                .context("span overflow")?;
            let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
            let start_ns = now.checked_sub(span).context("history before Unix epoch")?;
            seed(
                &data_dir,
                Workload {
                    series,
                    rounds,
                    interval_secs,
                    churn_every,
                    flush_every,
                    rss_stop_mib,
                    start_ns,
                },
            )
        }
        Action::Query {
            data_dir,
            query: expression,
            range_secs,
            step_secs,
        } => query(&data_dir, &expression, range_secs, step_secs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workload() -> Workload {
        Workload {
            series: 20,
            rounds: 12,
            interval_secs: 30,
            churn_every: 4,
            flush_every: 1,
            rss_stop_mib: 0,
            start_ns: 1_700_000_000 * SECOND,
        }
    }

    #[test]
    fn cli_is_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn new_directory_required() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("keep"), b"original")?;
        ensure!(seed(dir.path(), workload()).is_err());
        ensure!(fs::read(dir.path().join("keep"))? == b"original");
        Ok(())
    }

    #[test]
    fn small_history_reopens_with_churn() -> Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("probe");
        seed(&path, workload())?;
        query(&path, "sum(rate(requests_total[5m]))", 300, 30)
    }

    #[test]
    fn overflowing_workload_is_rejected() {
        let mut config = workload();
        config.interval_secs = u64::MAX;
        assert!(config.validate().is_err());
        config = workload();
        config.rounds = 0;
        assert!(config.validate().is_err());
    }
}
