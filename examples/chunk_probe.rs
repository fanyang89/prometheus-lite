//! Storage-only experiment; no scraping or PromQL execution.

#[path = "../experiments/chunk_store.rs"]
mod chunk_store;
mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use chunk_store::{ChunkStore, Series};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::json;
use support::{directory_bytes, metric, process_memory, value};

#[derive(Parser)]
#[command(about = "Fixed-catalog fjall + zstd storage probe, not a PromQL server")]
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
        #[arg(long, default_value_t = 20_160)]
        rounds: usize,
        #[arg(long, default_value_t = 30)]
        interval_secs: u64,
        #[arg(long, default_value_t = 120)]
        chunk_points: usize,
        #[arg(long, default_value_t = 512)]
        rss_stop_mib: u64,
    },
    Verify {
        #[arg(long)]
        data_dir: PathBuf,
        /// Verify every stored sample in every series, one series at a time.
        #[arg(long)]
        all: bool,
    },
    Expire {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        keep_rounds: usize,
    },
}

#[derive(Serialize, Deserialize)]
struct Workload {
    series: usize,
    rounds: usize,
    interval_secs: u64,
    chunk_points: usize,
    rss_stop_mib: u64,
    start: u64,
}

impl Workload {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.series > 0 && self.rounds > 0 && self.interval_secs > 0,
            "counts and interval must be positive"
        );
        self.series
            .checked_mul(self.rounds)
            .context("sample count overflow")?;
        let span = u64::try_from(self.rounds - 1)?
            .checked_mul(self.interval_secs)
            .context("time span overflow")?;
        self.start
            .checked_add(span)
            .and_then(|time| time.checked_add(1))
            .context("timestamp overflow")?;
        self.rss_stop_mib
            .checked_mul(1024 * 1024)
            .context("RSS stop overflow")?;
        if self.rss_stop_mib > 0 {
            ensure!(
                process_memory().contains_key("VmHWM_bytes"),
                "RSS guard requires Linux /proc or --rss-stop-mib 0"
            );
        }
        Ok(())
    }

    fn timestamp(&self, round: usize) -> u64 {
        self.start + round as u64 * self.interval_secs
    }

    fn catalog(&self) -> Vec<Series> {
        (0..self.series)
            .map(|id| Series {
                metric: metric(id).into(),
                labels: BTreeMap::from([
                    ("job".into(), "probe".into()),
                    ("instance".into(), format!("exporter-{}:9100", id % 10)),
                    ("id".into(), id.to_string()),
                    ("generation".into(), "0".into()),
                ]),
            })
            .collect()
    }
}

fn report(
    stage: &str,
    path: &Path,
    started: Instant,
    samples: usize,
    store: Option<&ChunkStore>,
) -> Result<()> {
    let (disk_bytes, allocated_bytes) = directory_bytes(path)?;
    println!(
        "{}",
        json!({"stage": stage, "elapsed_secs": started.elapsed().as_secs_f64(),
        "samples": samples, "disk_bytes": disk_bytes, "allocated_bytes": allocated_bytes,
        "process": process_memory(), "engine": store.map(ChunkStore::stats)})
    );
    Ok(())
}

fn seed(path: &Path, workload: Workload) -> Result<()> {
    workload.validate()?;
    ensure!(
        (1..=100_000).contains(&workload.series),
        "catalog is limited to 100000 fixed series"
    );
    fs::create_dir(path).context("seed directory must be new and its parent must exist")?;
    println!("{}", json!({"stage": "workload", "config": workload}));
    let started = Instant::now();
    let mut store = ChunkStore::create(
        &path.join("data"),
        workload.catalog(),
        workload.chunk_points,
    )?;
    let mut values = vec![0.0; workload.series];
    for round in 0..workload.rounds {
        for (id, sample) in values.iter_mut().enumerate() {
            *sample = value(id, round);
        }
        store.append(workload.timestamp(round), &values)?;
        if (round + 1).is_multiple_of(1200) || round + 1 == workload.rounds {
            report(
                "ingest",
                path,
                started,
                (round + 1) * workload.series,
                Some(&store),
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
                Some(&store),
            )?;
            anyhow::bail!("probe RSS stop line exceeded at round {}", round + 1);
        }
    }
    store.checkpoint(false)?;
    report(
        "checkpointed",
        path,
        started,
        workload.series * workload.rounds,
        Some(&store),
    )?;
    drop(store);
    fs::write(
        path.join("workload.json"),
        serde_json::to_vec_pretty(&workload)?,
    )?;
    report(
        "closed",
        path,
        started,
        workload.series * workload.rounds,
        None,
    )
}

fn load(path: &Path) -> Result<Workload> {
    let workload: Workload = serde_json::from_slice(&fs::read(path.join("workload.json"))?)?;
    workload.validate()?;
    Ok(workload)
}

fn verify(path: &Path, all: bool) -> Result<()> {
    let workload = load(path)?;
    let started = Instant::now();
    let store = ChunkStore::open(&path.join("data"))?;
    report("reopened", path, started, 0, Some(&store))?;
    ensure!(store.catalog() == workload.catalog(), "catalog mismatch");
    let start = store.cutoff().max(workload.start);
    let end = workload.timestamp(workload.rounds - 1) + 1;
    let first_round = usize::try_from(
        start
            .saturating_sub(workload.start)
            .div_ceil(workload.interval_secs),
    )?
    .min(workload.rounds);
    let expected_count = workload.rounds - first_round;
    let started = Instant::now();
    let count = if all {
        workload.series
    } else {
        workload.series.min(4)
    };
    let mut verified = 0;
    for id in 0..count {
        let points = if start < end {
            store.select(id, start, end, workload.rounds)?
        } else {
            Vec::new()
        };
        ensure!(
            points.len() == expected_count,
            "point count mismatch for series {id}: {} != {expected_count}",
            points.len()
        );
        for (offset, (time, sample)) in points.into_iter().enumerate() {
            let round = first_round + offset;
            ensure!(
                time == workload.timestamp(round) && sample.to_bits() == value(id, round).to_bits(),
                "sample mismatch for series {id}, round {round}"
            );
            verified += 1;
        }
    }
    println!(
        "{}",
        json!({"stage": "verification_result", "all_series": all,
        "verified_series": count, "verified_samples": verified, "remaining_rounds": expected_count})
    );
    report("verified", path, started, verified, Some(&store))
}

fn expire(path: &Path, keep_rounds: usize) -> Result<()> {
    let workload = load(path)?;
    ensure!(
        keep_rounds <= workload.rounds,
        "keep count exceeds original workload"
    );
    let cutoff = if keep_rounds == 0 {
        workload.timestamp(workload.rounds - 1) + 1
    } else {
        workload.timestamp(workload.rounds - keep_rounds)
    };
    let mut store = ChunkStore::open(&path.join("data"))?;
    let started = Instant::now();
    let removed = store.retain_from(cutoff)?;
    store.checkpoint(true)?;
    println!(
        "{}",
        json!({"stage": "retention_result", "cutoff": cutoff, "keep_rounds": keep_rounds, "removed_chunks": removed})
    );
    report(
        "expired",
        path,
        started,
        keep_rounds * workload.series,
        Some(&store),
    )?;
    drop(store);
    report(
        "retention_closed",
        path,
        started,
        keep_rounds * workload.series,
        None,
    )
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Action::Seed {
            data_dir,
            series,
            rounds,
            interval_secs,
            chunk_points,
            rss_stop_mib,
        } => {
            let span = u64::try_from(
                rounds
                    .checked_sub(1)
                    .context("round count must be positive")?,
            )?
            .checked_mul(interval_secs)
            .context("span overflow")?;
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
            let start = now.checked_sub(span).context("history before Unix epoch")?;
            seed(
                &data_dir,
                Workload {
                    series,
                    rounds,
                    interval_secs,
                    chunk_points,
                    rss_stop_mib,
                    start,
                },
            )
        }
        Action::Verify { data_dir, all } => verify(&data_dir, all),
        Action::Expire {
            data_dir,
            keep_rounds,
        } => expire(&data_dir, keep_rounds),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workload() -> Workload {
        Workload {
            series: 20,
            rounds: 13,
            interval_secs: 30,
            chunk_points: 5,
            rss_stop_mib: 0,
            start: 1_700_000_000,
        }
    }

    #[test]
    fn cli_is_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn small_dataset_verifies_and_expires() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("probe");
        seed(&path, workload())?;
        verify(&path, true)?;
        expire(&path, 3)?;
        verify(&path, true)?;
        expire(&path, 0)?;
        verify(&path, true)
    }

    #[test]
    fn seed_preserves_existing_directory() -> Result<()> {
        let root = tempfile::tempdir()?;
        fs::write(root.path().join("keep"), b"original")?;
        ensure!(seed(root.path(), workload()).is_err());
        ensure!(fs::read(root.path().join("keep"))? == b"original");
        Ok(())
    }
}
