#[path = "../experiments/chunk_store.rs"]
mod chunk_store;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use chunk_store::{ChunkStore, Series};

fn catalog() -> Vec<Series> {
    (0..2)
        .map(|id| Series {
            metric: "counter".into(),
            labels: BTreeMap::from([("id".into(), id.to_string())]),
        })
        .collect()
}

#[test]
fn pending_sealed_and_partial_tail_survive_restart() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let mut store = ChunkStore::create(&path, catalog(), 3)?;
    ensure!(store.catalog() == catalog());
    for round in 0..8 {
        store.append(10 + round, &[round as f64, 100.0 + round as f64])?;
        drop(store);
        store = ChunkStore::open(&path)?;
        for id in 0..2 {
            let values = store.select(id, 0, 100, 100)?;
            ensure!(
                values
                    == (0..=round)
                        .map(|r| (10 + r, id as f64 * 100.0 + r as f64))
                        .collect::<Vec<_>>()
            );
        }
    }
    ensure!(store.stats()["head_rounds"] == 2);
    store.checkpoint(false)?;
    Ok(())
}

#[test]
fn float_bits_and_query_boundaries_are_preserved() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let values = [
        0.0,
        -0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::from_bits(0x7ff0_0000_0000_0002),
        f64::NAN,
    ];
    let mut store = ChunkStore::create(&path, catalog(), 4)?;
    for (index, value) in values.iter().enumerate() {
        store.append(index as u64, &[*value, *value])?;
    }
    drop(store);
    let store = ChunkStore::open(&path)?;
    let points = store.select(0, 0, 6, 6)?;
    ensure!(
        points
            .iter()
            .map(|(_, value)| value.to_bits())
            .collect::<Vec<_>>()
            == values
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
    );
    ensure!(store.select(0, 2, 3, 1)?.len() == 1);
    ensure!(store.select(0, 2, 2, 1).is_err());
    ensure!(store.select(0, 0, 6, 5).is_err());
    ensure!(store.select(2, 0, 6, 5).is_err());
    Ok(())
}

#[test]
fn invalid_writes_do_not_advance_state_or_replace_existing_data() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let mut store = ChunkStore::create(&path, catalog(), 3)?;
    store.append(10, &[1.0, 2.0])?;
    ensure!(store.append(10, &[3.0, 4.0]).is_err());
    ensure!(store.append(9, &[3.0, 4.0]).is_err());
    ensure!(store.append(11, &[3.0]).is_err());
    ensure!(store.select(0, 0, 20, 10)? == vec![(10, 1.0)]);
    ensure!(ChunkStore::create(&path, catalog(), 3).is_err());
    store.append(11, &[3.0, 4.0])?;
    ensure!(store.select(0, 0, 20, 10)?.len() == 2);
    Ok(())
}

#[test]
fn retention_hides_mixed_blocks_and_reclaims_complete_blocks() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let mut store = ChunkStore::create(&path, catalog(), 3)?;
    for time in 0..8 {
        store.append(time, &[time as f64, time as f64])?;
    }
    ensure!(store.retain_from(4)? == 2);
    ensure!(store.cutoff() == 4);
    ensure!(
        store
            .select(0, 0, 100, 100)?
            .iter()
            .map(|(time, _)| *time)
            .collect::<Vec<_>>()
            == vec![4, 5, 6, 7]
    );
    ensure!(store.retain_from(3).is_err());
    store.checkpoint(true)?;
    drop(store);
    let mut store = ChunkStore::open(&path)?;
    ensure!(store.cutoff() == 4);
    ensure!(store.select(0, 0, 4, 100)?.is_empty());
    store.retain_from(20)?;
    ensure!(store.select(0, 0, 100, 100)?.is_empty());
    ensure!(store.append(19, &[1.0, 2.0]).is_err());
    store.append(20, &[1.0, 2.0])?;
    drop(store);
    let store = ChunkStore::open(&path)?;
    ensure!(store.select(0, 0, 100, 100)? == vec![(20, 1.0)]);
    Ok(())
}

#[test]
fn duplicate_catalog_and_excessive_heads_are_rejected() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let mut duplicate = catalog();
    duplicate[1] = duplicate[0].clone();
    ensure!(ChunkStore::create(&path, duplicate, 3).is_err());
    ensure!(ChunkStore::create(&path, catalog(), 0).is_err());
    let many = (0..10_000)
        .map(|id| Series {
            metric: format!("m{id}"),
            labels: BTreeMap::new(),
        })
        .collect();
    ensure!(ChunkStore::create(&path, many, 4096).is_err());
    ensure!(!path.exists());
    Ok(())
}

#[test]
#[ignore = "subprocess helper for acknowledged-write crash tests"]
fn crash_writer_child() -> Result<()> {
    let root = std::env::var_os("CHUNK_CRASH_ROOT")
        .ok_or_else(|| anyhow::anyhow!("set CHUNK_CRASH_ROOT"))?;
    let rounds: u64 = std::env::var("CHUNK_CRASH_ROUNDS")?.parse()?;
    let root = Path::new(&root);
    let mut store = ChunkStore::create(&root.join("db"), catalog(), 3)?;
    for round in 0..rounds {
        store.append(10 + round, &[round as f64, 100.0 + round as f64])?;
    }
    std::fs::write(root.join("acknowledged"), b"ready")?;
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn acknowledged_pending_seal_and_tail_survive_sigkill() -> Result<()> {
    for rounds in [1, 3, 4] {
        let root = tempfile::tempdir()?;
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "crash_writer_child", "--ignored"])
            .env("CHUNK_CRASH_ROOT", root.path())
            .env("CHUNK_CRASH_ROUNDS", rounds.to_string())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while !root.path().join("acknowledged").exists() {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("child exited: {status}");
            }
            if Instant::now() >= deadline {
                child.kill()?;
                child.wait()?;
                anyhow::bail!("child timed out");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        child.wait()?;
        let store = ChunkStore::open(&root.path().join("db"))?;
        for id in 0..2 {
            ensure!(
                store.select(id, 0, 100, 100)?
                    == (0..rounds)
                        .map(|round| (10 + round, id as f64 * 100.0 + round as f64))
                        .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}
