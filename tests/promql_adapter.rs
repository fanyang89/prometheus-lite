mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Result, ensure};
use prometheus_lite::exposition::{Sample, Series};
use prometheus_lite::promql::Query;
use prometheus_lite::store::Store;
use serde_json::Value;
use tsink::{DataPoint, Label, Row, StorageBuilder, TimestampPrecision};

const BASE: i64 = 1_700_000_000_000;

fn check(query: &support::Query, response: &Value, names: bool) -> Result<()> {
    ensure!(response["data"]["resultType"] == "vector");
    let mut actual = BTreeMap::new();
    for row in response["data"]["result"].as_array().unwrap() {
        let mut labels: BTreeMap<String, String> = serde_json::from_value(row["metric"].clone())?;
        if !names {
            labels.remove("__name__");
        }
        ensure!(
            actual
                .insert(labels, row["value"][1].as_str().unwrap().parse::<f64>()?)
                .is_none()
        );
    }
    ensure!(
        actual.len() == query.expected.len(),
        "{}: {actual:?}",
        query.expr
    );
    for expected in &query.expected {
        let mut labels = expected.labels.clone();
        if !names {
            labels.remove("__name__");
        }
        ensure!(
            actual
                .get(&labels)
                .is_some_and(|v| (v - expected.value).abs() < 1e-9),
            "{}: {actual:?}",
            query.expr
        );
    }
    Ok(())
}

#[test]
fn shared_fixture_on_fjall_before_and_after_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("store");
    let fixture = support::fixture();
    let _reference = support::promtool_suite(&fixture);
    let mut store = Store::open(&path, 100)?;
    for round in 0..6 {
        let mut samples = Vec::new();
        for input in &fixture.inputs {
            let value = match input.values.split_whitespace().nth(round).unwrap() {
                "_" => continue,
                "stale" => f64::from_bits(0x7ff0_0000_0000_0002),
                v => v.parse()?,
            };
            samples.push(Sample {
                series: Series {
                    metric: input.metric.clone(),
                    labels: input.labels.clone(),
                },
                value,
            });
        }
        store.append(
            (BASE + round as i64 * fixture.interval_secs * 1000) as u64,
            &samples,
        )?;
    }
    for reopen in [false, true] {
        if reopen {
            drop(store);
            store = Store::open(&path, 100)?;
        }
        let mut strict_failures = Vec::new();
        let mut strict_range_failures = Vec::new();
        for expected in &fixture.queries {
            let time = BASE + expected.eval_secs * 1000;
            let query = Query::new(&expected.expr, time, time, None)?;
            let value = query.execute(query.snapshot(&store)?)?;
            check(expected, &value, false)?;
            if check(expected, &value, true).is_err() {
                strict_failures.push(expected.expr.as_str());
            }
            let range = Query::new(&expected.expr, time, time, Some(30_000))?;
            let mut result = range.execute(range.snapshot(&store)?)?;
            result["data"]["resultType"] = "vector".into();
            for row in result["data"]["result"].as_array_mut().unwrap() {
                row["value"] = row["values"][0].clone();
            }
            check(expected, &result, false)?;
            if check(expected, &result, true).is_err() {
                strict_range_failures.push(expected.expr.as_str());
            }
        }
        ensure!(
            strict_range_failures == strict_failures,
            "instant/range compatibility defects differ"
        );
        // Keep the upstream compatibility defect visible and detect any change in its extent.
        ensure!(
            strict_failures
                == [
                    "rate(requests_total{instance=\"a\"}[2m])",
                    "increase(requests_total{instance=\"a\"}[2m])",
                    "irate(requests_total{instance=\"a\"}[2m])",
                    "rate(requests_total{instance=\"b\"}[2m])",
                    "avg_over_time(temperature{instance=\"a\"}[1m])",
                    "max_over_time(temperature{instance=\"a\"}[2m])",
                ],
            "strict failures: {strict_failures:?}"
        );
    }
    Ok(())
}

#[test]
fn backend_can_be_replaced_without_changing_the_evaluator() -> Result<()> {
    let backend = StorageBuilder::new()
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()?;
    backend.insert_rows(&[Row::with_labels(
        "m",
        vec![Label::new("host", "a")],
        DataPoint::new(BASE, 7.0),
    )])?;
    let query = Query::new("sum(m)", BASE, BASE, None)?;
    ensure!(query.execute(backend.clone())?["data"]["result"][0]["value"][1] == "7");
    backend.close()?;
    Ok(())
}

#[test]
fn snapshot_preserves_stale_bits_special_values_and_consistency() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = Store::open(&root.path().join("data"), 10)?;
    let sample = |v| Sample {
        series: Series {
            metric: "m".into(),
            labels: BTreeMap::new(),
        },
        value: v,
    };
    store.append(BASE as u64, &[sample(1.0)])?;
    let query = Query::new("m", BASE, BASE, None)?;
    let snapshot = query.snapshot(&store)?;
    let scalar = Query::new("1+2", BASE, BASE, None)?;
    ensure!(
        scalar.execute(scalar.snapshot(&store)?)?["data"]["result"]
            == serde_json::json!([BASE as f64 / 1000.0, "3"])
    );
    let string = Query::new(r#""hello""#, BASE, BASE, None)?;
    ensure!(
        string.execute(string.snapshot(&store)?)?["data"]["result"]
            == serde_json::json!([BASE as f64 / 1000.0, "hello"])
    );
    assert!(snapshot.insert_rows(&[]).is_err());
    store.append(
        BASE as u64 + 1,
        &[sample(f64::from_bits(0x7ff0_0000_0000_0002))],
    )?;
    ensure!(query.execute(Arc::clone(&snapshot))?["data"]["result"][0]["value"][1] == "1");
    let stale = Query::new("m", BASE + 1, BASE + 1, None)?;
    ensure!(stale.execute(stale.snapshot(&store)?)?["data"]["result"] == serde_json::json!([]));
    for (i, value, expected) in [
        (2, f64::INFINITY, "+Inf"),
        (3, f64::NEG_INFINITY, "-Inf"),
        (4, f64::NAN, "NaN"),
    ] {
        store.append((BASE + i) as u64, &[sample(value)])?;
        let query = Query::new("m", BASE + i, BASE + i, None)?;
        ensure!(
            query.execute(query.snapshot(&store)?)?["data"]["result"][0]["value"][1] == expected
        );
    }
    store.maintain(BASE as u64 + 5, 1024)?;
    ensure!(query.execute(snapshot)?["data"]["result"][0]["value"][1] == "1");
    ensure!(query.execute(query.snapshot(&store)?)?["data"]["result"] == serde_json::json!([]));
    Ok(())
}

#[test]
fn invalid_and_expensive_queries_fail_admission() {
    for expr in [
        "",
        "m offset 1m",
        "m @ 123",
        "sum_over_time(m[1h:1s])",
        "m[32d]",
        "rate(",
    ] {
        assert!(Query::new(expr, BASE, BASE, None).is_err(), "{expr}");
    }
    assert!(Query::new("m", BASE, BASE + 1000, Some(0)).is_err());
    assert!(Query::new("m", BASE, BASE + 1_000_000, Some(1)).is_err());
    assert!(Query::new("m", -1, 0, None).is_err());
    assert!(Query::new("m[1m]", BASE, BASE, Some(1000)).is_err());
    assert!(Query::new("(m[1m])", BASE, BASE, Some(1000)).is_err());
    assert!(
        Query::new(
            &format!("{}m{}", "(".repeat(100), ")".repeat(100)),
            BASE,
            BASE,
            None
        )
        .is_err()
    );
    assert!(Query::new(&vec!["m"; 100].join("+"), BASE, BASE, None).is_err());
}

#[test]
fn high_cardinality_limits_and_matcher_pushdown() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = Store::open(&root.path().join("data"), 10_000)?;
    let samples: Vec<_> = (0..10_000)
        .map(|id| Sample {
            series: Series {
                metric: "many".into(),
                labels: BTreeMap::from([("id".into(), id.to_string())]),
            },
            value: id as f64,
        })
        .collect();
    for round in 0..11 {
        store.append((BASE + round * 30_000) as u64, &samples)?;
    }
    let time = BASE + 300_000;
    let query = Query::new("sum(many)", time, time, None)?;
    let snapshot = query.snapshot(&store)?;
    ensure!(query.execute(snapshot)?["data"]["result"][0]["value"][1] == "49995000");
    let expensive = Query::new("sum(many)", time - 270_000, time, Some(30_000))?;
    ensure!(
        expensive
            .execute(expensive.snapshot(&store)?)
            .unwrap_err()
            .to_string()
            .contains("budget")
    );
    // Dense input exceeds the snapshot budget, but a selective regex still reads only two series.
    for round in 1..=26 {
        store.append((time + round) as u64, &samples)?;
    }
    let broad = Query::new("many", time + 26, time + 26, None)?;
    ensure!(broad.snapshot(&store).is_err());
    let narrow = Query::new(r#"sum(many{id=~"0|1"})"#, time + 26, time + 26, None)?;
    ensure!(narrow.execute(narrow.snapshot(&store)?)?["data"]["result"][0]["value"][1] == "1");
    Ok(())
}

#[test]
fn sealed_samples_reopen_and_range_grid() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("data");
    let mut store = Store::open(&path, 10)?;
    for round in 0..125 {
        store.append(
            (BASE + round * 30_000) as u64,
            &[Sample {
                series: Series {
                    metric: "counter".into(),
                    labels: BTreeMap::new(),
                },
                value: round as f64,
            }],
        )?;
    }
    drop(store);
    let store = Store::open(&path, 10)?;
    let matrix = Query::new(
        "counter[1m]",
        BASE + 124 * 30_000,
        BASE + 124 * 30_000,
        None,
    )?;
    let raw = matrix.execute(matrix.snapshot(&store)?)?;
    ensure!(raw["data"]["resultType"] == "matrix");
    ensure!(raw["data"]["result"][0]["values"].as_array().unwrap().len() == 2);
    ensure!(
        raw["data"]["result"][0]["values"][0][0].as_f64()
            == Some((BASE + 123 * 30_000) as f64 / 1000.0)
    );
    let query = Query::new(
        "rate(counter[2m])",
        BASE + 118 * 30_000,
        BASE + 124 * 30_000,
        Some(30_000),
    )?;
    let result = query.execute(query.snapshot(&store)?)?;
    let points = result["data"]["result"][0]["values"].as_array().unwrap();
    ensure!(points.len() == 7);
    for (i, p) in points.iter().enumerate() {
        ensure!(p[0].as_f64() == Some((BASE + (118 + i as i64) * 30_000) as f64 / 1000.0));
        ensure!((p[1].as_str().unwrap().parse::<f64>()? - 1.0 / 30.0).abs() < 1e-9);
    }
    Ok(())
}
