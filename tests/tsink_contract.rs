mod support;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, ensure};
use tsink::promql::types::PROMETHEUS_STALE_NAN_BITS;
use tsink::promql::{Engine, PromqlValue};
use tsink::{DataPoint, Label, Row, StorageBuilder, TimestampPrecision, WalSyncMode};

const BASE: i64 = 1_700_000_000;

fn builder(path: &Path) -> StorageBuilder {
    StorageBuilder::new()
        .with_data_path(path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_max_writers(2)
        .with_chunk_points(120)
        .with_memory_limit(32 * 1024 * 1024)
        .with_wal_sync_mode(WalSyncMode::PerAppend)
}

fn fixture_rows(fixture: &support::Fixture) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for input in &fixture.inputs {
        let labels = input
            .labels
            .iter()
            .map(|(name, value)| Label::new(name, value))
            .collect::<Vec<_>>();
        for (step, value) in input.values.split_whitespace().enumerate() {
            let value = match value {
                "_" => continue,
                "stale" => f64::from_bits(PROMETHEUS_STALE_NAN_BITS),
                value => value.parse()?,
            };
            rows.push(Row::with_labels(
                &input.metric,
                labels.clone(),
                DataPoint::new(BASE + step as i64 * fixture.interval_secs, value),
            ));
        }
    }
    Ok(rows)
}

fn check_result(query: &support::Query, result: PromqlValue, metric_names: bool) -> Result<()> {
    let PromqlValue::InstantVector(samples) = result else {
        anyhow::bail!("{}: expected instant vector, got {result:?}", query.expr);
    };
    let mut actual = BTreeMap::new();
    for sample in samples {
        let mut labels = sample
            .labels
            .into_iter()
            .map(|label| (label.name, label.value))
            .collect::<BTreeMap<_, _>>();
        if metric_names && !sample.metric.is_empty() {
            labels.insert("__name__".into(), sample.metric);
        }
        if !metric_names {
            labels.remove("__name__");
        }
        ensure!(
            actual.insert(labels, sample.value).is_none(),
            "duplicate series"
        );
    }
    ensure!(
        actual.len() == query.expected.len(),
        "{}: expected {} series, got {actual:?}",
        query.expr,
        query.expected.len()
    );
    for expected in &query.expected {
        let mut labels = expected.labels.clone();
        if !metric_names {
            labels.remove("__name__");
        }
        let value = actual.get(&labels);
        ensure!(
            value.is_some_and(|value| (value - expected.value).abs() <= 1e-9),
            "{}: expected {:?} = {}, got {actual:?}",
            query.expr,
            expected.labels,
            expected.value
        );
    }
    Ok(())
}

fn run_promql_fixture(metric_names: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = support::fixture();
    let storage = builder(dir.path()).build()?;
    storage.insert_rows(&fixture_rows(&fixture)?)?;
    for reopened in [false, true] {
        let storage = if reopened {
            builder(dir.path()).build()?
        } else {
            storage.clone()
        };
        let engine = Engine::with_precision(storage.clone(), TimestampPrecision::Seconds);
        let mut failures = Vec::new();
        for query in &fixture.queries {
            let time = BASE + query.eval_secs;
            let result = engine
                .instant_query(&query.expr, time)
                .map_err(anyhow::Error::from)
                .and_then(|value| check_result(query, value, metric_names));
            if let Err(error) = result {
                failures.push(format!("instant: {error:#}"));
            }
            // Exercise the separate range-query prefetch path at the same evaluation time.
            let result = engine.range_query(&query.expr, time, time, 30);
            let result = match result {
                Ok(PromqlValue::RangeVector(series)) => PromqlValue::InstantVector(
                    series
                        .into_iter()
                        .flat_map(|series| {
                            series.samples.into_iter().map(move |(timestamp, value)| {
                                tsink::promql::Sample {
                                    metric: series.metric.clone(),
                                    labels: series.labels.clone(),
                                    timestamp,
                                    value,
                                    histogram: None,
                                }
                            })
                        })
                        .collect(),
                ),
                other => anyhow::bail!("unexpected range result: {other:?}"),
            };
            if let Err(error) = check_result(query, result, metric_names) {
                failures.push(format!("range: {error:#}"));
            }
        }
        storage.close()?;
        ensure!(
            failures.is_empty(),
            "reopened={reopened}:\n{}",
            failures.join("\n")
        );
    }
    Ok(())
}

#[test]
fn common_promql_values_and_non_name_labels_survive_restart() -> Result<()> {
    run_promql_fixture(false)
}

#[test]
#[ignore = "known tsink 0.10.2 incompatibility: range functions retain __name__"]
fn strict_promql_metric_name_compatibility() -> Result<()> {
    run_promql_fixture(true)
}

#[test]
#[ignore = "requires PROMTOOL pointing to an upstream reference binary"]
fn optional_promtool_reference() -> Result<()> {
    let promtool = std::env::var_os("PROMTOOL").ok_or_else(|| anyhow::anyhow!("set PROMTOOL"))?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reference.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&support::promtool_suite(&support::fixture()))?,
    )?;
    let output = Command::new(promtool)
        .args(["test", "rules"])
        .arg(path)
        .output()?;
    ensure!(
        output.status.success(),
        "promtool failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn unknown_function_is_an_error() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = builder(dir.path()).build()?;
    let engine = Engine::with_precision(storage.clone(), TimestampPrecision::Seconds);
    ensure!(
        engine
            .instant_query("not_a_function(temperature)", BASE)
            .is_err()
    );
    storage.close()?;
    Ok(())
}

#[test]
fn cardinality_limit_rejects_new_series_but_accepts_existing_series() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = builder(dir.path()).with_cardinality_limit(1).build()?;
    storage.insert_rows(&[Row::new("a", DataPoint::new(BASE, 1.0))])?;
    ensure!(
        storage
            .insert_rows(&[Row::new("b", DataPoint::new(BASE, 2.0))])
            .is_err()
    );
    storage.insert_rows(&[Row::new("a", DataPoint::new(BASE + 30, 3.0))])?;
    ensure!(storage.select("a", &[], BASE, BASE + 31)?.len() == 2);
    storage.close()?;
    Ok(())
}

fn directory_bytes(path: &Path) -> Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        total += if meta.is_dir() {
            directory_bytes(&entry.path())?
        } else {
            meta.len()
        };
    }
    Ok(total)
}

#[test]
fn retention_reclaims_expired_segments_and_metadata_on_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let storage = builder(dir.path()).build()?;
    let mut rows = Vec::new();
    for id in 0..1_000 {
        for step in 0..10 {
            rows.push(Row::with_labels(
                "expired",
                vec![Label::new("id", id.to_string())],
                DataPoint::new(now - 3_600 + step, id as f64 + step as f64),
            ));
        }
    }
    rows.push(Row::new("live", DataPoint::new(now, 1.0)));
    storage.insert_rows(&rows)?;
    storage.close()?;
    drop(storage);
    let before = directory_bytes(dir.path())?;
    let storage = builder(dir.path())
        .with_retention(Duration::from_secs(60))
        .build()?;
    let series = storage.list_metrics()?;
    ensure!(
        series.iter().all(|series| series.name != "expired"),
        "expired metadata: {series:?}"
    );
    ensure!(storage.select("live", &[], now, now + 1)?.len() == 1);
    storage.close()?;
    drop(storage);
    let after = directory_bytes(dir.path())?;
    ensure!(
        after < before,
        "retention did not reclaim bytes: before={before}, after={after}"
    );
    Ok(())
}

#[test]
fn idle_retention_hides_expired_samples_without_new_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let storage = builder(dir.path())
        .with_retention(Duration::from_secs(2))
        .build()?;
    storage.insert_rows(&[Row::new("idle", DataPoint::new(now, 1.0))])?;
    ensure!(storage.select("idle", &[], now, now + 1)?.len() == 1);
    std::thread::sleep(Duration::from_secs(3));
    ensure!(storage.select("idle", &[], now, now + 1)?.is_empty());
    storage.close()?;
    Ok(())
}

#[test]
#[ignore = "subprocess helper for the SIGKILL test"]
fn wal_writer_child() -> Result<()> {
    let path = std::env::var_os("PROM_LITE_CRASH_TEST_DIR")
        .ok_or_else(|| anyhow::anyhow!("set PROM_LITE_CRASH_TEST_DIR"))?;
    let storage = builder(Path::new(&path)).build()?;
    let result =
        storage.insert_rows_with_result(&[Row::new("durable", DataPoint::new(BASE, 42.0))])?;
    ensure!(result.is_durable());
    // Parent kills the process only after the per-append fsync has acknowledged the write.
    std::fs::write(Path::new(&path).join("acknowledged"), b"ready")?;
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn acknowledged_wal_survives_sigkill() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", "wal_writer_child", "--ignored", "--nocapture"])
        .env("PROM_LITE_CRASH_TEST_DIR", dir.path())
        .spawn()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !dir.path().join("acknowledged").exists() {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("WAL child exited before acknowledgement: {status}");
        }
        if std::time::Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            anyhow::bail!("timed out waiting for WAL acknowledgement");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill()?;
    child.wait()?;
    let storage = builder(dir.path()).build()?;
    let points = storage.select("durable", &[], BASE, BASE + 1)?;
    ensure!(
        points == vec![DataPoint::new(BASE, 42.0)],
        "recovered: {points:?}"
    );
    ensure!(storage.observability_snapshot().wal.replay_points_total >= 1);
    storage.close()?;
    Ok(())
}
