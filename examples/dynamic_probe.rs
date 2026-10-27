//! Capacity/recovery probe using the actual dynamic collector storage format.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use prometheus_lite::exposition::{Sample, Series};
use prometheus_lite::store::Store;
use serde::{Deserialize, Serialize};
use serde_json::json;
use support::{directory_bytes, metric, process_memory, value};

#[derive(Parser)]
#[command(about = "Capacity probe for the dynamic collector store, not an HTTP/PromQL benchmark")]
struct Cli {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    Seed {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 10000)]
        series: usize,
        #[arg(long, default_value_t = 20160)]
        rounds: usize,
        #[arg(long, default_value_t = 30)]
        interval_secs: u64,
        #[arg(long, default_value_t = 512)]
        rss_stop_mib: u64,
    },
    Verify {
        #[arg(long)]
        data_dir: PathBuf,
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
    interval_ms: u64,
    start_ms: u64,
    rss_stop_mib: u64,
}

impl Workload {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=100000).contains(&self.series)
                && (1..=100000).contains(&self.rounds)
                && self.interval_ms > 0,
            "invalid workload size/interval"
        );
        let span = (self.rounds as u64 - 1)
            .checked_mul(self.interval_ms)
            .context("time overflow")?;
        ensure!(
            span < 31 * 86400 * 1000 && self.start_ms.checked_add(span + 1).is_some(),
            "workload exceeds query range/timestamp bounds"
        );
        self.series
            .checked_mul(self.rounds)
            .context("sample count overflow")?;
        self.rss_stop_mib
            .checked_mul(1024 * 1024)
            .context("RSS guard overflow")?;
        if self.rss_stop_mib > 0 {
            ensure!(
                process_memory().contains_key("VmHWM_bytes"),
                "RSS guard requires Linux or --rss-stop-mib 0"
            );
        }
        Ok(())
    }

    fn time(&self, round: usize) -> u64 {
        self.start_ms + round as u64 * self.interval_ms
    }

    fn identity(&self, id: usize) -> Series {
        Series {
            metric: metric(id).into(),
            labels: BTreeMap::from([
                ("job".into(), "dynamic-probe".into()),
                // Unique instances allow complete per-series verification using the public bounded query API.
                ("instance".into(), format!("exporter-{id}:9100")),
                ("id".into(), id.to_string()),
                ("generation".into(), "0".into()),
            ]),
        }
    }
}

fn report(
    stage: &str,
    path: &Path,
    started: Instant,
    samples: usize,
    store: Option<&Store>,
) -> Result<()> {
    let (logical, allocated) = directory_bytes(path)?;
    println!(
        "{}",
        json!({"stage": stage, "elapsed_secs": started.elapsed().as_secs_f64(), "samples": samples,
        "disk_bytes": logical, "allocated_bytes": allocated, "process": process_memory(), "store": store.map(Store::stats)})
    );
    Ok(())
}

fn seed(path: &Path, workload: Workload) -> Result<()> {
    workload.validate()?;
    fs::create_dir(path).context("seed path must be new and parent must exist")?;
    println!("{}", json!({"stage": "workload", "config": workload}));
    let started = Instant::now();
    let mut store = Store::open(&path.join("data"), workload.series)?;
    let mut samples: Vec<_> = (0..workload.series)
        .map(|id| Sample {
            series: workload.identity(id),
            value: 0.0,
        })
        .collect();
    for round in 0..workload.rounds {
        for (id, sample) in samples.iter_mut().enumerate() {
            sample.value = value(id, round);
        }
        store.append(workload.time(round), &samples)?;
        if (round + 1).is_multiple_of(1200) || round + 1 == workload.rounds {
            // Exercise the production expiry indexes without shortening the target seven-day history.
            store.maintain(workload.time(round).saturating_sub(7 * 86400 * 1000), 1024)?;
            report(
                "ingest",
                path,
                started,
                (round + 1) * workload.series,
                Some(&store),
            )?;
        }
        if workload.rss_stop_mib > 0 && round.is_multiple_of(120) {
            ensure!(
                process_memory()
                    .get("VmHWM_bytes")
                    .is_none_or(|peak| *peak <= workload.rss_stop_mib * 1024 * 1024),
                "RSS stop line exceeded at round {round}"
            );
        }
    }
    report(
        "before_close",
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

fn verify(path: &Path) -> Result<()> {
    let workload = load(path)?;
    let started = Instant::now();
    let store = Store::open(&path.join("data"), workload.series)?;
    report("reopened", path, started, 0, Some(&store))?;
    let end = workload.time(workload.rounds - 1) + 1;
    let first = (store.cutoff().saturating_sub(workload.start_ms))
        .div_ceil(workload.interval_ms)
        .min(workload.rounds as u64) as usize;
    let expected_series = if first == workload.rounds {
        0
    } else {
        workload.series
    };
    ensure!(
        store.stats()["series"] == expected_series,
        "catalog size mismatch"
    );
    let mut verified = 0;
    let started = Instant::now();
    for id in 0..workload.series {
        let identity = workload.identity(id);
        let result = if store.cutoff() < end {
            store.history(
                &identity.metric,
                Some(&identity.labels["instance"]),
                workload.start_ms,
                end,
                workload.rounds,
            )?
        } else {
            Vec::new()
        };
        if first == workload.rounds {
            ensure!(
                result.iter().all(|h| h.points.is_empty()),
                "expired samples remain visible"
            );
            continue;
        }
        ensure!(
            result.len() == 1
                && result[0].series == identity
                && result[0].points.len() == workload.rounds - first,
            "series {id} identity/count mismatch"
        );
        for (offset, (time, sample)) in result[0].points.iter().enumerate() {
            let round = first + offset;
            ensure!(
                *time == workload.time(round)
                    && sample.parse::<f64>()?.to_bits() == value(id, round).to_bits(),
                "series {id}, round {round} sample mismatch"
            );
            verified += 1;
        }
    }
    println!(
        "{}",
        json!({"stage": "verification_result", "all_series": true, "verified_series": workload.series, "verified_samples": verified, "remaining_rounds": workload.rounds - first})
    );
    report("verified", path, started, verified, Some(&store))
}

fn expire(path: &Path, keep_rounds: usize) -> Result<()> {
    let workload = load(path)?;
    ensure!(
        keep_rounds <= workload.rounds,
        "keep-rounds exceeds seeded history"
    );
    let cutoff = if keep_rounds == 0 {
        workload.time(workload.rounds - 1) + 1
    } else {
        workload.time(workload.rounds - keep_rounds)
    };
    let started = Instant::now();
    let mut store = Store::open(&path.join("data"), workload.series)?;
    ensure!(cutoff >= store.cutoff(), "retention cannot move backwards");
    let mut removed = 0;
    loop {
        let count = store.maintain(cutoff, 1024)?;
        removed += count;
        if count < 1024 {
            break;
        }
    }
    println!(
        "{}",
        json!({"stage": "retention_result", "keep_rounds": keep_rounds, "removed_entries": removed, "cutoff_ms": cutoff})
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
    match Cli::parse().action {
        Action::Seed {
            data_dir,
            series,
            rounds,
            interval_secs,
            rss_stop_mib,
        } => {
            let interval_ms = interval_secs
                .checked_mul(1000)
                .context("interval overflow")?;
            let span = u64::try_from(rounds.checked_sub(1).context("rounds must be positive")?)?
                .checked_mul(interval_ms)
                .context("span overflow")?;
            let now: u64 = SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis()
                .try_into()?;
            seed(
                &data_dir,
                Workload {
                    series,
                    rounds,
                    interval_ms,
                    start_ms: now.checked_sub(span).context("history before Unix epoch")?,
                    rss_stop_mib,
                },
            )
        }
        Action::Verify { data_dir } => verify(&data_dir),
        Action::Expire {
            data_dir,
            keep_rounds,
        } => expire(&data_dir, keep_rounds),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_and_small_workload() -> Result<()> {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        let root = tempfile::tempdir()?;
        let path = root.path().join("probe");
        seed(
            &path,
            Workload {
                series: 20,
                rounds: 125,
                interval_ms: 30000,
                start_ms: 1700000000000,
                rss_stop_mib: 0,
            },
        )?;
        verify(&path)?;
        expire(&path, 3)?;
        verify(&path)?;
        expire(&path, 0)?;
        verify(&path)?;
        // Full expiry reclaims identities as well as data.
        let store = Store::open(&path.join("data"), 20)?;
        ensure!(store.stats()["series"] == 0);
        Ok(())
    }

    #[test]
    fn existing_seed_and_invalid_workloads_are_rejected() -> Result<()> {
        let root = tempfile::tempdir()?;
        let workload = Workload {
            series: 1,
            rounds: 1,
            interval_ms: 30000,
            start_ms: 1700000000000,
            rss_stop_mib: 0,
        };
        fs::write(root.path().join("keep"), b"original")?;
        ensure!(seed(root.path(), workload).is_err());
        ensure!(fs::read(root.path().join("keep"))? == b"original");
        ensure!(
            Workload {
                series: 1,
                rounds: 100001,
                interval_ms: 1,
                start_ms: 0,
                rss_stop_mib: 0
            }
            .validate()
            .is_err()
        );
        Ok(())
    }
}
