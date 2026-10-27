use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use prometheus_lite::exposition::{Sample, Series};
use prometheus_lite::store::Store;

fn sample(id: usize, value: f64) -> Sample {
    Sample {
        series: Series {
            metric: "dynamic".into(),
            labels: BTreeMap::from([("id".into(), id.to_string())]),
        },
        value,
    }
}

#[test]
fn sparse_dynamic_series_seals_and_recovers_exact_bits() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("data");
    let values = [
        -0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::from_bits(0x7ff0_0000_0000_0002),
        f64::NAN,
        1.25,
    ];
    let mut store = Store::open(&path, 100)?;
    for round in 0..245 {
        let samples = if round % 3 == 0 {
            vec![
                sample(0, values[round % values.len()]),
                sample(1, round as f64),
            ]
        } else {
            vec![sample(2 + round / 10, round as f64)]
        };
        store.append(1000 + round as u64 * 10, &samples)?;
        if [0, 118, 119, 120, 239, 244].contains(&round) {
            drop(store);
            store = Store::open(&path, 100)?;
        }
    }
    let history = store.history("dynamic", None, 0, 10000, 1000)?;
    let first = history
        .iter()
        .find(|h| h.series.labels["id"] == "0")
        .unwrap();
    let expected: Vec<_> = (0..245)
        .filter(|round| round % 3 == 0)
        .map(|round| {
            (
                1000 + round as u64 * 10,
                values[round % values.len()].to_string(),
            )
        })
        .collect();
    ensure!(first.points == expected);
    ensure!(store.stats()["pending_batches"] == 5);
    ensure!(history.iter().map(|h| h.points.len()).sum::<usize>() == 327);
    Ok(())
}

#[test]
fn canonical_identity_limits_and_invalid_writes_are_atomic() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = Store::open(&root.path().join("data"), 2)?;
    store.append(1, &[sample(0, 1.0)])?;
    ensure!(store.append(2, &[sample(1, 2.0), sample(2, 3.0)]).is_err());
    ensure!(store.append(2, &[sample(0, 2.0), sample(0, 3.0)]).is_err());
    ensure!(store.append(1, &[sample(0, 2.0)]).is_err());
    ensure!(store.stats()["series"] == 1);
    ensure!(store.stats()["last_timestamp_ms"] == 1);
    store.append(2, &[sample(1, 2.0)])?;
    ensure!(store.history("dynamic", None, 0, 3, 1).is_err());
    ensure!(store.history("dynamic", None, 3, 3, 10).is_err());
    ensure!(
        store
            .history("dynamic", None, 0, 32 * 86400 * 1000, 10)
            .is_err()
    );
    ensure!(store.history("dynamic", None, 0, 3, 0).is_err());
    ensure!(store.history("dynamic", None, 0, 2, 10)?[0].points == vec![(1, "1".into())]);
    Ok(())
}

#[test]
fn bounded_retention_reclaims_metadata_and_replays_expired_pending() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("data");
    let mut store = Store::open(&path, 3)?;
    for time in 0..120 {
        store.append(time, &[sample(0, time as f64), sample(1, time as f64)])?;
    }
    store.append(120, &[sample(2, 120.0)])?;
    // Two fully expired chunks, then two metadata entries: at most one per call.
    for _ in 0..4 {
        ensure!(store.maintain(120, 1)? <= 1);
    }
    ensure!(store.stats()["series"] == 1);
    ensure!(store.history("dynamic", None, 0, 121, 10)?.len() == 1);
    store.append(121, &[sample(3, 121.0)])?;
    store.maintain(122, 3)?;
    ensure!(store.stats()["series"] == 0);
    drop(store);
    let mut store = Store::open(&path, 3)?;
    ensure!(store.stats()["series"] == 0);
    ensure!(store.stats()["head_points"] == 0);
    store.append(122, &[sample(3, 42.0)])?;
    drop(store);
    let store = Store::open(&path, 3)?;
    ensure!(store.history("dynamic", None, 0, 123, 10)?[0].points == vec![(122, "42".into())]);
    Ok(())
}

#[test]
fn mixed_blocks_hide_expired_points_and_churn_is_bounded() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("data");
    let mut store = Store::open(&path, 10)?;
    for time in 0..125 {
        store.append(time, &[sample(0, time as f64)])?;
    }
    store.maintain(115, 10)?;
    drop(store);
    let mut store = Store::open(&path, 10)?;
    ensure!(store.history("dynamic", None, 0, 125, 100)?[0].points.len() == 10);
    for id in 1..300 {
        let time = 1000 + id as u64;
        store.maintain(time, 10)?;
        store.append(time, &[sample(id, id as f64)])?;
        ensure!(store.stats()["series"].as_u64().unwrap() <= 2);
    }
    drop(store);
    let store = Store::open(&path, 10)?;
    ensure!(store.stats()["series"].as_u64().unwrap() <= 2);
    Ok(())
}

#[test]
fn existing_unrelated_directories_are_preserved() -> Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("keep"), b"original")?;
    ensure!(Store::open(root.path(), 10).is_err());
    ensure!(std::fs::read(root.path().join("keep"))? == b"original");
    ensure!(!root.path().join("version").exists());
    Ok(())
}

#[test]
fn series_limit_can_be_narrowed_by_exact_instance() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = Store::open(&root.path().join("data"), 200)?;
    let samples: Vec<_> = (0..101)
        .map(|id| {
            let mut sample = sample(id, id as f64);
            sample
                .series
                .labels
                .insert("instance".into(), if id == 0 { "a" } else { "b" }.into());
            sample
        })
        .collect();
    store.append(1, &samples)?;
    ensure!(store.history("dynamic", None, 0, 2, 1000).is_err());
    ensure!(store.history("dynamic", Some("a"), 0, 2, 1000)?.len() == 1);
    ensure!(
        store
            .history("dynamic", Some("missing"), 0, 2, 1000)?
            .is_empty()
    );
    let labels = BTreeMap::from([("id".into(), "0".into())]);
    ensure!(
        store
            .history_matching("dynamic", None, &labels, 0..2, 1000)?
            .len()
            == 1
    );
    let absent = BTreeMap::from([("absent".into(), String::new())]);
    ensure!(
        store
            .history_matching("dynamic", Some("a"), &absent, 0..2, 1000)?
            .len()
            == 1
    );
    let missing_id = BTreeMap::from([("id".into(), String::new())]);
    ensure!(
        store
            .history_matching("dynamic", None, &missing_id, 0..2, 1000)?
            .is_empty()
    );
    let invalid = BTreeMap::from([("__name__".into(), "dynamic".into())]);
    ensure!(
        store
            .history_matching("dynamic", None, &invalid, 0..2, 1000)
            .is_err()
    );
    Ok(())
}

#[test]
#[ignore = "subprocess helper"]
fn dynamic_crash_writer() -> Result<()> {
    let root = std::env::var_os("DYNAMIC_CRASH_ROOT")
        .ok_or_else(|| anyhow::anyhow!("set DYNAMIC_CRASH_ROOT"))?;
    let rounds: u64 = std::env::var("DYNAMIC_CRASH_ROUNDS")?.parse()?;
    let root = Path::new(&root);
    let mut store = Store::open(&root.join("data"), 10)?;
    for round in 0..rounds {
        store.append(round, &[sample((round % 3) as usize, round as f64)])?;
    }
    let cutoff: u64 = std::env::var("DYNAMIC_CRASH_CUTOFF")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    store.maintain(cutoff, 1)?;
    std::fs::write(root.join("ack"), b"ready")?;
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn acknowledged_sparse_pending_seal_and_tail_survive_sigkill() -> Result<()> {
    for (rounds, cutoff) in [(1, 0), (119, 0), (120, 0), (121, 0), (125, 121)] {
        let root = tempfile::tempdir()?;
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "dynamic_crash_writer", "--ignored"])
            .env("DYNAMIC_CRASH_ROOT", root.path())
            .env("DYNAMIC_CRASH_ROUNDS", rounds.to_string())
            .env("DYNAMIC_CRASH_CUTOFF", cutoff.to_string())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while !root.path().join("ack").exists() {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("child exited: {status}");
            }
            if Instant::now() > deadline {
                child.kill()?;
                child.wait()?;
                anyhow::bail!("child timed out");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        child.wait()?;
        let store = Store::open(&root.path().join("data"), 10)?;
        let history = store.history("dynamic", None, 0, 1000, 1000)?;
        ensure!(store.cutoff() == cutoff);
        ensure!(
            history.iter().map(|h| h.points.len()).sum::<usize>() == (rounds - cutoff) as usize
        );
        for h in history {
            let id: u64 = h.series.labels["id"].parse()?;
            ensure!(
                h.points
                    == (cutoff..rounds)
                        .filter(|round| round % 3 == id)
                        .map(|round| (round, (round as f64).to_string()))
                        .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}
