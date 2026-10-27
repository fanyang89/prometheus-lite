//! Read-only query resource probe over an existing production-format collector store.

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use prometheus_lite::{promql::Query, store::Store};
use serde_json::json;

#[derive(Parser)]
struct Cli {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    query: String,
    #[arg(long)]
    start_ms: Option<i64>,
    #[arg(long)]
    end_ms: Option<i64>,
    #[arg(long)]
    step_ms: Option<i64>,
    /// Assert a single output sample's numeric value.
    #[arg(long)]
    expect: Option<f64>,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(
        cli.data_dir.join("version").exists(),
        "probe requires an existing collector directory"
    );
    let started = Instant::now();
    let store = Store::open(&cli.data_dir, 100_000)?;
    let open_secs = started.elapsed().as_secs_f64();
    let latest = store.stats()["last_timestamp_ms"]
        .as_i64()
        .context("empty store")?;
    let end = cli.end_ms.unwrap_or(latest);
    let start = cli.start_ms.unwrap_or(end);
    let query = Query::new(&cli.query, start, end, cli.step_ms)?;
    let started = Instant::now();
    let snapshot = query.snapshot(&store)?;
    let snapshot_secs = started.elapsed().as_secs_f64();
    let started = Instant::now();
    let result = query.execute(snapshot)?;
    let eval_secs = started.elapsed().as_secs_f64();
    if let Some(expected) = cli.expect {
        let rows = result["data"]["result"]
            .as_array()
            .context("expected vector result")?;
        ensure!(rows.len() == 1, "expected one output series");
        let value: f64 = rows[0]["value"][1]
            .as_str()
            .context("expected instant sample")?
            .parse()?;
        ensure!(
            (value - expected).abs() <= expected.abs().max(1.0) * 1e-12,
            "unexpected result: {value}"
        );
    }
    let rows = result["data"]["result"].as_array();
    println!(
        "{}",
        json!({"query":cli.query,"start_ms":start,"end_ms":end,"open_secs":open_secs,"snapshot_secs":snapshot_secs,"eval_secs":eval_secs,"result_type":result["data"]["resultType"],"output_series":rows.map(Vec::len),"first_result":rows.and_then(|rows| rows.first())})
    );
    Ok(())
}
