use std::io::Write;
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::State,
    http::{Response, StatusCode},
    routing::get,
};
use clap::Parser;
use prometheus_lite::collector::{Config, run, scrape};
use reqwest::Client;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

#[derive(Clone, Default)]
struct Exporter {
    mode: Arc<AtomicU8>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    rounds: Arc<AtomicUsize>,
}

async fn metrics(State(state): State<Exporter>) -> Response<Body> {
    let active = state.active.fetch_add(1, Ordering::SeqCst) + 1;
    state.peak.fetch_max(active, Ordering::SeqCst);
    let mode = state.mode.load(Ordering::SeqCst);
    let round = if mode == 10 {
        state.rounds.fetch_add(1, Ordering::SeqCst) + 1
    } else {
        0
    };
    if mode == 9 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let text = match mode {
        0 | 9 => "counter{job=\"exporter\",instance=\"original\"} 1\ndisappearing 2\n".to_owned(),
        1 => "counter{job=\"exporter\",instance=\"original\"} 2\nnew_metric 3\n".to_owned(),
        2 => "failed\n".to_owned(),
        3 => "partial 1\nbroken{a=\"unterminated} 2\n".to_owned(),
        4 => "x".repeat(8192),
        5 => "up 999\n".to_owned(),
        6 => (0..7).map(|id| format!("new_{id} 1\n")).collect::<String>(),
        7 => "m 1\n".to_owned(),
        8 => "m 1\n".repeat(1000),
        10 => (0..10_000)
            .map(|id| format!("probe_{}{{id=\"{id}\"}} {}\n", id % 100, id * 1000 + round))
            .collect(),
        11 => (0..11).map(|id| format!("many_{id} 1\n")).collect(),
        _ => unreachable!(),
    };
    let content_type = if mode == 7 {
        "application/openmetrics-text"
    } else {
        "text/plain; version=0.0.4"
    };
    let mut builder = Response::builder()
        .status(if mode == 2 || (mode == 10 && round > 125) {
            StatusCode::INTERNAL_SERVER_ERROR
        } else {
            StatusCode::OK
        })
        .header("content-type", content_type);
    let body = if mode == 8 {
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(text.as_bytes()).unwrap();
        builder = builder.header("content-encoding", "gzip");
        gzip.finish().unwrap()
    } else {
        text.into_bytes()
    };
    state.active.fetch_sub(1, Ordering::SeqCst);
    builder.body(Body::from(body)).unwrap()
}

async fn exporter() -> Result<(Exporter, String, tokio::task::JoinHandle<()>)> {
    let state = Exporter::default();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/metrics", listener.local_addr()?);
    let app = Router::new()
        .route("/metrics", get(metrics))
        .with_state(state.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Ok((state, url, task))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

async fn json(client: &Client, url: String) -> Result<Value> {
    let response = client.get(url).send().await?.error_for_status()?;
    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn wait_target(client: &Client, base: &str, after: u64, up: bool) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let targets = json(client, format!("{base}/api/targets")).await?;
        if targets[0]["last_scrape_ms"]
            .as_u64()
            .is_some_and(|time| time > after)
            && targets[0]["up"] == up
        {
            return Ok(targets[0].clone());
        }
        ensure!(
            Instant::now() < deadline,
            "target did not reach expected state: {targets}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn history(client: &Client, base: &str, metric: &str) -> Result<Value> {
    json(
        client,
        format!(
            "{base}/api/history?metric={metric}&start_ms={}&end_ms={}",
            now() - 3_600_000,
            now() + 60_000
        ),
    )
    .await
}

async fn start(
    config: Config,
) -> Result<(
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let (stop, receiver) = oneshot::channel();
    let task = tokio::spawn(run(config, listener, async move {
        let _ = receiver.await;
    }));
    Ok((base, stop, task))
}

#[tokio::test]
async fn embedded_ui_and_retained_catalog_survive_restart() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (_exporter, url, exporter_task) = exporter().await?;
    let mut config = Config::try_parse_from(["prom-lite", &url])?;
    config.data_dir = root.path().join("data");
    config.interval = Duration::from_millis(30);
    let client = Client::builder().no_proxy().build()?;
    let (base, stop, task) = start(config.clone()).await?;
    wait_target(&client, &base, 0, true).await?;
    let response = client.get(&base).send().await?.error_for_status()?;
    ensure!(response.headers()["content-type"] == "text/html; charset=utf-8");
    ensure!(response.headers()["cache-control"] == "no-cache");
    let html = response.text().await?;
    ensure!(html.contains("<title>prom-lite</title>"));
    let asset = html
        .split("src=\"")
        .nth(1)
        .context("missing embedded script")?
        .split('"')
        .next()
        .unwrap();
    let response = client
        .get(format!("{base}{asset}"))
        .send()
        .await?
        .error_for_status()?;
    ensure!(response.headers()["content-type"] == "text/javascript; charset=utf-8");
    ensure!(response.headers()["cache-control"] == "public, max-age=31536000, immutable");
    ensure!(response.bytes().await?.len() > 1000);
    let licenses = client
        .get(format!("{base}/licenses.txt"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    ensure!(
        licenses.contains("VictoriaMetrics")
            && licenses.contains("uplot")
            && licenses.contains("preact")
    );
    for path in ["/assets/missing.js", "/api/v1/unknown", "/not-a-page"] {
        ensure!(client.get(format!("{base}{path}")).send().await?.status() == 404);
    }
    let names = json(&client, format!("{base}/api/v1/label/__name__/values")).await?;
    ensure!(
        names["data"]
            .as_array()
            .unwrap()
            .contains(&Value::String("counter".into()))
    );
    let narrow = json(
        &client,
        format!("{base}/api/v1/label/__name__/values?match%5B%5D=counter"),
    )
    .await?;
    ensure!(narrow["data"] == serde_json::json!(["counter"]));
    let labels = json(&client, format!("{base}/api/v1/labels?match%5B%5D=up")).await?;
    ensure!(labels["data"] == serde_json::json!(["__name__", "instance", "job"]));
    let jobs = json(
        &client,
        format!("{base}/api/v1/label/job/values?match%5B%5D=up"),
    )
    .await?;
    ensure!(jobs["data"] == serde_json::json!(["prom-lite"]));
    let missing = json(&client, format!("{base}/api/v1/label/missing/values")).await?;
    ensure!(missing["data"] == serde_json::json!([]));
    let limited = json(
        &client,
        format!("{base}/api/v1/label/__name__/values?limit=1"),
    )
    .await?;
    ensure!(limited["data"].as_array().unwrap().len() == 1 && limited["warnings"].is_array());
    for suffix in [
        "limit=0",
        "limit=1001",
        "start=0",
        "match%5B%5D=sum(up)",
        "match%5B%5D=up%5B5m%5D",
        "match%5B%5D=%7B",
    ] {
        let response = client
            .get(format!("{base}/api/v1/labels?{suffix}"))
            .send()
            .await?;
        ensure!(response.status() == 400, "{suffix}");
        let body: Value = serde_json::from_slice(&response.bytes().await?)?;
        ensure!(body["status"] == "error");
    }
    stop.send(()).unwrap();
    task.await??;
    let (base, stop, task) = start(config).await?;
    let reopened = json(&client, format!("{base}/api/v1/label/__name__/values")).await?;
    ensure!(reopened == names);
    ensure!(client.get(&base).send().await?.status() == 200);
    stop.send(()).unwrap();
    task.await??;
    exporter_task.abort();
    Ok(())
}

#[tokio::test]
async fn collects_dynamic_metrics_failures_limits_and_restart() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (exporter, url, exporter_task) = exporter().await?;
    let mut config = Config::try_parse_from(["prom-lite", &url])?;
    config.data_dir = root.path().join("data");
    config.interval = Duration::from_millis(30);
    config.timeout = Duration::from_millis(500);
    config.max_series = 12;
    config.max_samples = 10;
    config.max_body_bytes = 4096;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()?;
    let (base, stop, task) = start(config.clone()).await?;
    let first = wait_target(&client, &base, 0, true).await?;
    let old_time = first["last_scrape_ms"].as_u64().unwrap();
    let counter = history(&client, &base, "counter").await?;
    ensure!(counter["series"][0]["series"]["labels"]["instance"] == url);
    ensure!(counter["series"][0]["series"]["labels"]["exported_instance"] == "original");
    let selected = json(&client, format!("{base}/api/history?metric=counter&start_ms={}&end_ms={}&labels=%7B%22exported_job%22%3A%22exporter%22%7D", now() - 3600000, now() + 60000)).await?;
    ensure!(selected["series"].as_array().unwrap().len() == 1);
    let empty = json(&client, format!("{base}/api/history?metric=counter&start_ms={}&end_ms={}&labels=%7B%22exported_job%22%3A%22missing%22%7D", now() - 3600000, now() + 60000)).await?;
    ensure!(empty["series"] == serde_json::json!([]));
    ensure!(
        client
            .get(format!(
                "{base}/api/history?metric=counter&start_ms=1&end_ms=2&labels=%5B%5D"
            ))
            .send()
            .await?
            .status()
            == 400
    );
    exporter.mode.store(1, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut after = old_time;
    let next = loop {
        let next = wait_target(&client, &base, after, true).await?;
        if !history(&client, &base, "new_metric").await?["series"]
            .as_array()
            .unwrap()
            .is_empty()
        {
            break next;
        }
        ensure!(Instant::now() < deadline, "new metric was not collected");
        after = next["last_scrape_ms"].as_u64().unwrap();
    };
    ensure!(
        !history(&client, &base, "disappearing").await?["series"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let mut last = next["last_scrape_ms"].as_u64().unwrap();
    for (mode, expected_error) in [
        (2, "HTTP status"),
        (3, "invalid sample"),
        (4, "byte limit"),
        (5, "reserved"),
        (6, "cardinality"),
        (7, "classic text/plain"),
        (11, "sample limit"),
    ] {
        exporter.mode.store(mode, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let target = wait_target(&client, &base, last, false).await?;
            last = target["last_scrape_ms"].as_u64().unwrap();
            if target["last_error"]
                .as_str()
                .is_some_and(|s| s.contains(expected_error))
            {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "missing error {expected_error}: {target}"
            );
        }
    }
    ensure!(history(&client, &base, "partial").await?["series"] == serde_json::json!([]));
    ensure!(history(&client, &base, "new_0").await?["series"] == serde_json::json!([]));
    let up = history(&client, &base, "up").await?;
    ensure!(
        up["series"][0]["points"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p[1] == "0")
    );
    ensure!(
        client
            .get(format!("{base}/api/history?metric=up&start_ms=2&end_ms=1"))
            .send()
            .await?
            .status()
            == 400
    );
    ensure!(
        client
            .get(format!(
                "{base}/api/history?metric=up&start_ms=1&end_ms=2&limit=100001"
            ))
            .send()
            .await?
            .status()
            == 400
    );
    let instant = json(&client, format!("{base}/api/v1/query?query=up")).await?;
    ensure!(instant["status"] == "success" && instant["data"]["resultType"] == "vector");
    ensure!(instant["data"]["result"][0]["value"][1] == "0");
    for (path, expected_status) in [
        ("query?query=rate(", 400),
        ("query?query=up&time=NaN", 400),
        ("query?query=up&time=-1", 400),
        ("query?query=up&timeout=1s", 400),
        ("query", 400),
        ("query_range?query=up&start=0&end=1&step=0", 400),
        ("query_range?query=up&start=0&end=1001&step=1", 400),
        ("query?query=unknown_function(up)", 422),
    ] {
        let response = client.get(format!("{base}/api/v1/{path}")).send().await?;
        ensure!(
            response.status() == expected_status,
            "{path}: {}",
            response.status()
        );
        let body: Value = serde_json::from_slice(&response.bytes().await?)?;
        ensure!(
            body["status"] == "error" && body["errorType"].is_string() && body["error"].is_string()
        );
    }
    stop.send(()).ok();
    task.await??;
    exporter.mode.store(1, Ordering::SeqCst);
    let (base, stop, task) = start(config).await?;
    wait_target(&client, &base, last, true).await?;
    let counter = history(&client, &base, "counter").await?;
    ensure!(
        counter["series"][0]["points"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p[0] == old_time)
    );
    let historical = json(
        &client,
        format!(
            "{base}/api/v1/query?query=counter&time={}",
            old_time as f64 / 1000.0
        ),
    )
    .await?;
    ensure!(historical["data"]["result"][0]["value"][1] == "1");
    ensure!(historical["data"]["result"][0]["value"][0].as_f64() == Some(old_time as f64 / 1000.0));
    let range = json(
        &client,
        format!(
            "{base}/api/v1/query_range?query=sum(counter)&start={}&end={}&step=30s",
            old_time as f64 / 1000.0,
            old_time as f64 / 1000.0
        ),
    )
    .await?;
    ensure!(range["data"]["resultType"] == "matrix");
    ensure!(range["data"]["result"][0]["values"][0][1] == "1");
    stop.send(()).ok();
    task.await??;
    exporter_task.abort();
    Ok(())
}

#[tokio::test]
async fn decompressed_body_limit_and_timeout_are_enforced() -> Result<()> {
    let (exporter, url, task) = exporter().await?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(30))
        .gzip(true)
        .build()?;
    exporter.mode.store(8, Ordering::SeqCst);
    let error = scrape(&client, &url, 1000, 2000).await.unwrap_err();
    ensure!(error.to_string().contains("byte limit"), "{error:#}");
    exporter.mode.store(9, Ordering::SeqCst);
    ensure!(scrape(&client, &url, 4096, 10).await.is_err());
    task.abort();
    Ok(())
}

#[tokio::test]
async fn automatic_retention_and_nonoverlapping_scrapes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (exporter, url, exporter_task) = exporter().await?;
    exporter.mode.store(9, Ordering::SeqCst);
    let mut config = Config::try_parse_from(["prom-lite", &url])?;
    config.data_dir = root.path().join("data");
    config.interval = Duration::from_millis(20);
    config.retention = Duration::from_millis(200);
    config.timeout = Duration::from_secs(1);
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()?;
    let (base, stop, task) = start(config).await?;
    let first = wait_target(&client, &base, 0, true).await?;
    let old_time = first["last_scrape_ms"]
        .as_u64()
        .context("missing scrape time")?;
    exporter.mode.store(1, Ordering::SeqCst);
    wait_target(&client, &base, old_time, true).await?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let response = client.get(format!("{base}/api/status")).send().await?;
        if response.status().is_success() {
            let status: Value = serde_json::from_slice(&response.bytes().await?)?;
            if status["cutoff_ms"].as_u64().unwrap_or(0) > old_time + 300 {
                break;
            }
        }
        ensure!(Instant::now() < deadline, "retention did not advance");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let old = history(&client, &base, "disappearing").await?;
    ensure!(
        old["series"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["points"].as_array().unwrap().is_empty())
    );
    ensure!(exporter.peak.load(Ordering::SeqCst) == 1);
    stop.send(()).ok();
    task.await??;
    exporter_task.abort();
    Ok(())
}

struct Binary(std::process::Child);
impl Drop for Binary {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_binary(url: &str, data: &std::path::Path) -> Result<(Binary, String)> {
    use std::io::BufRead;
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_prom-lite"))
        .args([
            url,
            "--listen",
            "127.0.0.1:0",
            "--interval",
            "10ms",
            "--timeout",
            "3s",
            "--data-dir",
        ])
        .arg(data)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let mut child = Binary(child);
    let mut line = String::new();
    std::io::BufReader::new(child.0.stderr.take().unwrap()).read_line(&mut line)?;
    let base = line
        .split_whitespace()
        .nth(3)
        .context("missing binary listen address")?
        .to_owned();
    Ok((child, base))
}

fn process_peak_kib(id: u32) -> Result<u64> {
    let status = std::fs::read_to_string(format!("/proc/{id}/status"))?;
    Ok(status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .context("missing VmHWM")?
        .split_whitespace()
        .nth(1)
        .context("missing VmHWM value")?
        .parse()?)
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "accelerated 10000-series binary smoke; run explicitly in release mode"]
async fn collector_binary_high_cardinality_smoke() -> Result<()> {
    let root = tempfile::tempdir()?;
    let data = root.path().join("data");
    let (exporter, url, exporter_task) = exporter().await?;
    exporter.mode.store(10, Ordering::SeqCst);
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let started = Instant::now();
    let (binary, base) = start_binary(&url, &data)?;
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let targets = json(&client, format!("{base}/api/targets")).await?;
        if exporter.rounds.load(Ordering::SeqCst) > 125
            && targets[0]["up"] == false
            && targets[0]["last_scrape_ms"].is_u64()
        {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "10000-series scrape smoke timed out: {targets}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ingest_secs = started.elapsed().as_secs_f64();
    let ingest_peak = process_peak_kib(binary.0.id())?;
    drop(binary); // SIGKILL, not graceful shutdown.
    let reopened = Instant::now();
    let (binary, base) = start_binary(&url, &data)?;
    wait_target(&client, &base, 0, false).await?;
    let reopen_ready_secs = reopened.elapsed().as_secs_f64();
    let mut reference_times = None;
    let mut verified = 0;
    for metric in 0..100 {
        let result = json(
            &client,
            format!(
                "{base}/api/history?metric=probe_{metric}&start_ms={}&end_ms={}&limit=100000",
                now() - 3600000,
                now() + 60000
            ),
        )
        .await?;
        let series = result["series"].as_array().context("missing series")?;
        ensure!(series.len() == 100);
        for s in series {
            let id: u64 = s["series"]["labels"]["id"]
                .as_str()
                .context("missing id")?
                .parse()?;
            ensure!(id % 100 == metric);
            let points = s["points"].as_array().context("missing points")?;
            ensure!(
                points.len() == 125,
                "series {id} has {} points",
                points.len()
            );
            let times: Vec<_> = points.iter().map(|p| p[0].as_u64().unwrap()).collect();
            ensure!(times.windows(2).all(|w| w[0] < w[1]));
            if let Some(reference) = &reference_times {
                ensure!(&times == reference);
            } else {
                reference_times = Some(times);
            }
            for (round, point) in points.iter().enumerate() {
                ensure!(
                    point[1]
                        .as_str()
                        .context("non-string sample value")?
                        .parse::<u64>()?
                        == id * 1000 + round as u64 + 1,
                    "series {id} round {round} mismatch"
                );
                verified += 1;
            }
        }
    }
    let last_time = reference_times.as_ref().unwrap().last().unwrap();
    let promql = json(
        &client,
        format!(
            "{base}/api/v1/query?query=sum(probe_0)&time={}",
            *last_time as f64 / 1000.0
        ),
    )
    .await?;
    ensure!(promql["data"]["result"][0]["value"][1] == "495012500");
    let range = json(
        &client,
        format!(
            "{base}/api/v1/query_range?query=sum(probe_0)&start={0}&end={0}&step=30s",
            *last_time as f64 / 1000.0
        ),
    )
    .await?;
    ensure!(range["data"]["result"][0]["values"][0][1] == "495012500");
    let query_peak = process_peak_kib(binary.0.id())?;
    println!(
        "{}",
        serde_json::json!({"stage": "dynamic_collector_binary_smoke", "series": 10000,
        "rounds": 125, "verified_samples_after_sigkill": verified, "ingest_elapsed_secs": ingest_secs,
        "ingest_process_peak_rss_kib": ingest_peak, "reopen_to_first_failure_status_secs": reopen_ready_secs,
        "reopened_query_process_peak_rss_kib": query_peak, "note": "Accelerated HTTP smoke, not seven-day capacity or isolated RSS benchmark"})
    );
    ensure!(verified == 1_250_000);
    drop(binary);
    exporter_task.abort();
    Ok(())
}
