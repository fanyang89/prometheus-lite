mod support;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use serde_json::json;
use ugnos::encoding::{BlockCompression, FloatEncoding};
use ugnos::{DbConfig, DbCore, TagSet};

const BASE: u64 = 1_700_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;

fn config(path: &Path) -> DbConfig {
    let mut config = DbConfig {
        data_dir: path.into(),
        enable_snapshots: false,
        // Disable timed flushes so visibility boundaries are explicit in these tests.
        flush_interval: Duration::from_secs(3600),
        max_series_cardinality: Some(100_000),
        query_max_parallel_series: Some(2),
        ..DbConfig::default()
    };
    config.segment_store.encoding.float_encoding = FloatEncoding::GorillaXor;
    config.segment_store.encoding.compression = BlockCompression::Zstd { level: 3 };
    config.segment_store.compaction_check_interval = Duration::from_secs(3600);
    config
}

fn open(config: DbConfig) -> Result<Arc<DbCore>> {
    let mut db = DbCore::with_config(config)?;
    db.recover()?;
    Ok(Arc::new(db))
}

fn query_allow_missing(db: &DbCore, metric: &str, start: u64, end: u64) -> Result<Vec<(u64, f64)>> {
    match db.query(metric, start..end, None) {
        Ok(points) => Ok(points),
        Err(ugnos::DbError::SeriesNotFound(_)) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

fn segment_bytes(path: &Path) -> Result<u64> {
    let mut bytes = 0;
    for entry in std::fs::read_dir(path.join("engine/segments"))? {
        let entry = entry?;
        if entry.path().extension().is_some_and(|ext| ext == "seg") {
            bytes += entry.metadata()?.len();
        }
    }
    Ok(bytes)
}

fn insert_fixture(db: &DbCore, fixture: &support::Fixture) -> Result<()> {
    for input in &fixture.inputs {
        let tags = input
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<TagSet>();
        for (step, value) in input.values.split_whitespace().enumerate() {
            let value = match value {
                "_" => continue,
                "stale" => f64::from_bits(0x7ff0_0000_0000_0002),
                value => value.parse()?,
            };
            db.insert(
                &input.metric,
                BASE + step as u64 * fixture.interval_secs as u64 * SECOND,
                value,
                tags.clone(),
            )?;
        }
    }
    db.flush()?;
    Ok(())
}

fn mismatch(query: &support::Query, samples: Vec<ugnos::InstantSample>) -> Result<()> {
    let mut actual = BTreeMap::new();
    for sample in samples {
        let labels = sample.metric.into_iter().collect::<BTreeMap<_, _>>();
        ensure!(
            actual.insert(labels, sample.value).is_none(),
            "duplicate series"
        );
    }
    ensure!(
        actual.len() == query.expected.len(),
        "expected {} series, got {actual:?}",
        query.expected.len()
    );
    for expected in &query.expected {
        ensure!(
            actual
                .get(&expected.labels)
                .is_some_and(|value| (value - expected.value).abs() <= 1e-9),
            "expected {:?} = {}, got {actual:?}",
            expected.labels,
            expected.value
        );
    }
    Ok(())
}

fn fixture_results() -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let fixture = support::fixture();
    let mut results = Vec::new();
    for reopened in [false, true] {
        let db = open(config(dir.path()))?;
        if !reopened {
            insert_fixture(&db, &fixture)?;
        }
        for (case_index, query) in fixture.queries.iter().enumerate() {
            let time = BASE + query.eval_secs as u64 * SECOND;
            let instant = ugnos::promql::query_instant(&db, &query.expr, time)
                .map_err(anyhow::Error::from)
                .and_then(|samples| mismatch(query, samples));
            // ugnos rejects start == end. Evaluate at time and time+1 ns; check the first grid point.
            let range = ugnos::promql::query_range(&db, &query.expr, time, time + 1, SECOND)
                .map_err(anyhow::Error::from)
                .and_then(|series| {
                    let samples = series
                        .into_iter()
                        .flat_map(|series| {
                            series.steps.into_iter().filter(|(ts, _)| *ts == time).map(
                                move |(ts_ns, value)| ugnos::InstantSample {
                                    metric: series.metric.clone(),
                                    ts_ns,
                                    value,
                                },
                            )
                        })
                        .collect();
                    mismatch(query, samples)
                });
            for (mode, outcome) in [("instant", instant), ("range", range)] {
                results.push(json!({"reopened": reopened, "mode": mode, "case_index": case_index,
                    "expr": query.expr, "eval_secs": query.eval_secs,
                    "passed": outcome.is_ok(), "error": outcome.err().map(|error| error.to_string())}));
            }
        }
        drop(db);
    }
    Ok(json!({"crate": "ugnos", "version": "0.6.0", "results": results}))
}

#[test]
fn supported_fixture_cases_survive_restart() -> Result<()> {
    // These cases passed the reference comparison; this is NOT full PromQL compliance.
    let supported = [5, 7, 10, 11, 12, 13, 14, 15, 17];
    let result = fixture_results()?;
    for case in result["results"].as_array().unwrap() {
        if supported.contains(&case["case_index"].as_u64().unwrap()) {
            ensure!(case["passed"] == true, "supported case regressed: {case}");
        }
    }
    Ok(())
}

#[test]
fn stale_marker_is_returned_as_nan_instead_of_absent_series() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(config(dir.path()))?;
    db.insert("status", BASE, 1.0, TagSet::new())?;
    db.insert(
        "status",
        BASE + SECOND,
        f64::from_bits(0x7ff0_0000_0000_0002),
        TagSet::new(),
    )?;
    db.flush()?;
    let result = ugnos::promql::query_instant(&db, "status", BASE + SECOND + SECOND / 2)?;
    ensure!(
        result.len() == 1 && result[0].value.is_nan(),
        "expected to reproduce stale-marker mismatch: {result:?}"
    );
    Ok(())
}

#[test]
#[ignore = "diagnostic report: set UGNOS_REPORT to save all strict compatibility outcomes"]
fn report_promql_compatibility() -> Result<()> {
    let result = fixture_results()?;
    if let Some(path) = std::env::var_os("UGNOS_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&result)?)?;
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

#[test]
#[ignore = "known ugnos 0.6.0 incompatibilities; run diagnostic report for individual cases"]
fn strict_promql_compatibility() -> Result<()> {
    let result = fixture_results()?;
    let failures = result["results"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|result| result["passed"] == false)
        .collect::<Vec<_>>();
    ensure!(
        failures.is_empty(),
        "{}",
        serde_json::to_string_pretty(&failures)?
    );
    Ok(())
}

#[test]
fn flushed_samples_and_tracked_series_survive_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let tags = TagSet::from([("id".into(), "a".into())]);
    {
        let db = open(config(dir.path()))?;
        db.insert("counter", BASE, 1.0, tags.clone())?;
        db.insert("counter", BASE + SECOND, 2.0, tags.clone())?;
        db.flush()?;
    }
    let db = open(config(dir.path()))?;
    let mut points = db.query("counter", BASE..BASE + 2 * SECOND, Some(&tags))?;
    points.sort_by_key(|(ts, _)| *ts);
    ensure!(points == vec![(BASE, 1.0), (BASE + SECOND, 2.0)]);
    ensure!(db.list_series_keys().len() == 1);
    Ok(())
}

#[test]
fn default_cardinality_configuration_hides_series_from_promql() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(dir.path());
    cfg.max_series_cardinality = None;
    let db = open(cfg)?;
    db.insert("counter", BASE, 42.0, TagSet::new())?;
    db.flush()?;
    ensure!(db.query("counter", BASE..BASE + 1, None)? == vec![(BASE, 42.0)]);
    ensure!(db.list_series_keys().is_empty());
    ensure!(ugnos::promql::query_instant(&db, "counter", BASE)?.is_empty());
    Ok(())
}

#[test]
fn cardinality_limit_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(dir.path());
    cfg.max_series_cardinality = Some(1);
    {
        let db = open(cfg.clone())?;
        db.insert("a", BASE, 1.0, TagSet::new())?;
        db.flush()?;
    }
    let db = open(cfg)?;
    ensure!(matches!(
        db.insert("b", BASE, 2.0, TagSet::new()),
        Err(ugnos::DbError::SeriesCardinalityLimitExceeded { .. })
    ));
    db.insert("a", BASE + SECOND, 3.0, TagSet::new())?;
    db.flush()?;
    Ok(())
}

#[test]
fn retention_removes_data_but_leaves_tracked_series_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(config(dir.path()))?;
    for step in 0..20 {
        db.insert("expired", BASE + step, step as f64, TagSet::new())?;
    }
    db.flush()?;
    db.insert("live", BASE + SECOND, 1.0, TagSet::new())?;
    db.flush()?;
    let before = segment_bytes(dir.path())?;
    db.set_delete_before(BASE + SECOND)?;
    db.compact()?;
    ensure!(query_allow_missing(&db, "expired", BASE, BASE + SECOND)?.is_empty());
    ensure!(db.query("live", BASE..BASE + 2 * SECOND, None)?.len() == 1);
    ensure!(db.list_series_keys().len() == 2);
    ensure!(
        segment_bytes(dir.path())? < before,
        "expired segment space not reclaimed"
    );
    drop(db);
    let db = open(config(dir.path()))?;
    ensure!(query_allow_missing(&db, "expired", BASE, BASE + SECOND)?.is_empty());
    ensure!(db.list_series_keys().len() == 2);
    Ok(())
}

#[test]
fn idle_ttl_hides_expired_samples_without_new_inserts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(dir.path());
    cfg.retention_ttl = Some(Duration::from_secs(2));
    cfg.retention_check_interval = Duration::from_millis(100);
    cfg.flush_interval = Duration::from_millis(100);
    let db = open(cfg)?;
    let time = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos(),
    )?;
    db.insert("idle", time, 42.0, TagSet::new())?;
    db.flush()?;
    ensure!(db.query("idle", time..time + 1, None)?.len() == 1);
    std::thread::sleep(Duration::from_secs(3));
    db.flush()?;
    ensure!(query_allow_missing(&db, "idle", time, time + 1)?.is_empty());
    Ok(())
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
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
#[ignore = "subprocess helper for the WAL SIGKILL test"]
fn wal_writer_child() -> Result<()> {
    let path = std::env::var_os("UGNOS_CRASH_TEST_DIR")
        .ok_or_else(|| anyhow::anyhow!("set UGNOS_CRASH_TEST_DIR"))?;
    let buffered = std::env::var_os("UGNOS_BUFFERED_WAL").is_some();
    let mut cfg = config(Path::new(&path));
    cfg.wal_buffer_size = if buffered { 1000 } else { 1 };
    let db = open(cfg)?;
    db.insert("wal_only", BASE, 42.0, TagSet::new())?;
    std::fs::write(Path::new(&path).join("acknowledged"), b"ready")?;
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
fn wal_crash_case(buffered: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["--exact", "wal_writer_child", "--ignored"])
        .env("UGNOS_CRASH_TEST_DIR", dir.path());
    if buffered {
        command.env("UGNOS_BUFFERED_WAL", "1");
    } else {
        command.env_remove("UGNOS_BUFFERED_WAL");
    }
    let mut child = command.spawn()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !dir.path().join("acknowledged").exists() {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("WAL writer exited: {status}");
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            anyhow::bail!("WAL writer timeout");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill()?;
    child.wait()?;
    let db = open(config(dir.path()))?;
    let points = query_allow_missing(&db, "wal_only", BASE, BASE + 1)?;
    if buffered {
        ensure!(
            points.is_empty(),
            "buffered write unexpectedly persisted: {points:?}"
        );
    } else {
        ensure!(
            points == vec![(BASE, 42.0)],
            "fsynced write missing: {points:?}"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn fsynced_wal_survives_sigkill() -> Result<()> {
    wal_crash_case(false)
}

#[cfg(unix)]
#[test]
fn default_buffered_wal_acknowledgement_is_not_durable() -> Result<()> {
    wal_crash_case(true)
}
