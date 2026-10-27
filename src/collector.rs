use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::get,
};
use clap::Parser;
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
};

use crate::exposition::{self, Sample, Series};
use crate::store::Store;

#[derive(Clone, Debug, Parser)]
#[command(
    name = "prom-lite",
    version,
    about = "Small persistent exporter collector with bounded PromQL queries"
)]
pub struct Config {
    /// Exporter host:port or http(s) URL. Missing path defaults to /metrics.
    #[arg(required = true)]
    pub exporters: Vec<String>,
    #[arg(long, default_value = "30s", value_parser = humantime::parse_duration)]
    pub interval: Duration,
    #[arg(long, default_value = "7d", value_parser = humantime::parse_duration)]
    pub retention: Duration,
    #[arg(long, default_value = "10s", value_parser = humantime::parse_duration)]
    pub timeout: Duration,
    #[arg(long, default_value = "./prom-lite-data")]
    pub data_dir: PathBuf,
    #[arg(long, default_value = "127.0.0.1:9090")]
    pub listen: SocketAddr,
    #[arg(long, default_value_t = 20_000)]
    pub max_series: usize,
    #[arg(long, default_value_t = 15_000)]
    pub max_samples: usize,
    /// Maximum decompressed bytes per scrape.
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    pub max_body_bytes: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct Target {
    pub url: String,
    pub last_scrape_ms: Option<u64>,
    pub up: bool,
    pub samples: usize,
    pub last_error: Option<String>,
}

impl Config {
    pub fn targets(&self) -> Result<Vec<Target>> {
        ensure!(
            (1..=64).contains(&self.exporters.len()),
            "provide 1 to 64 exporters"
        );
        for (name, duration) in [
            ("interval", self.interval),
            ("timeout", self.timeout),
            ("retention", self.retention),
        ] {
            ensure!(
                duration >= Duration::from_millis(10)
                    && duration <= Duration::from_secs(366 * 86400),
                "{name} must be between 10ms and 366d"
            );
        }
        ensure!(
            (1..=100_000).contains(&self.max_series) && self.max_series >= self.exporters.len() * 3,
            "max-series must fit target self-metrics and not exceed 100000"
        );
        ensure!(
            self.max_samples > 0 && self.max_samples <= self.max_series,
            "max-samples must be between 1 and max-series"
        );
        ensure!(
            (1..=64 * 1024 * 1024).contains(&self.max_body_bytes),
            "max-body-bytes must be between 1 and 64 MiB"
        );
        let mut urls = BTreeSet::new();
        let mut targets = Vec::new();
        for address in &self.exporters {
            ensure!(address.len() <= 2048, "exporter URL too long");
            let address = if address.contains("://") {
                address.clone()
            } else {
                format!("http://{address}")
            };
            let mut url = Url::parse(&address).context("invalid exporter URL")?;
            ensure!(
                matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
                "exporter must be HTTP(S)"
            );
            ensure!(
                url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "URL credentials, queries and fragments are unsupported"
            );
            if url.path() == "/" {
                url.set_path("/metrics");
            }
            let url = url.to_string();
            ensure!(urls.insert(url.clone()), "duplicate exporter URL");
            targets.push(Target {
                url,
                last_scrape_ms: None,
                up: false,
                samples: 0,
                last_error: None,
            });
        }
        Ok(targets)
    }
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn labels(url: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("job".into(), "prom-lite".into()),
        ("instance".into(), url.into()),
    ])
}

fn internal(url: &str, up: bool, duration: f64, count: usize) -> Vec<Sample> {
    [
        ("up", if up { 1.0 } else { 0.0 }),
        ("scrape_duration_seconds", duration),
        ("scrape_samples_scraped", count as f64),
    ]
    .map(|(metric, value)| Sample {
        series: Series {
            metric: metric.into(),
            labels: labels(url),
        },
        value,
    })
    .to_vec()
}

fn attach_labels(samples: &mut [Sample], url: &str) -> Result<()> {
    for sample in samples {
        ensure!(
            !matches!(
                sample.series.metric.as_str(),
                "up" | "scrape_duration_seconds" | "scrape_samples_scraped"
            ),
            "exporter uses a reserved collector metric name"
        );
        for (key, value) in labels(url) {
            if let Some(exported) = sample.series.labels.remove(&key) {
                let mut renamed = format!("exported_{key}");
                while sample.series.labels.contains_key(&renamed) {
                    renamed = format!("exported_{renamed}");
                }
                sample.series.labels.insert(renamed, exported);
            }
            sample.series.labels.insert(key, value);
        }
        sample.series.validate()?;
    }
    Ok(())
}

pub async fn scrape(
    client: &Client,
    url: &str,
    max_body: usize,
    max_samples: usize,
) -> Result<Vec<Sample>> {
    let mut response = client
        .get(url)
        .header("Accept", "text/plain;version=0.0.4")
        .send()
        .await?;
    ensure!(
        response.status().is_success(),
        "exporter HTTP status {}",
        response.status()
    );
    let content_type = response
        .headers()
        .get("content-type")
        .context("missing Content-Type")?
        .to_str()?;
    let mut parts = content_type.split(';').map(str::trim);
    ensure!(
        parts
            .next()
            .is_some_and(|s| s.eq_ignore_ascii_case("text/plain")),
        "only classic text/plain exposition is supported"
    );
    for parameter in parts {
        if let Some((name, value)) = parameter.split_once('=') {
            if name.eq_ignore_ascii_case("version") {
                ensure!(
                    value.trim_matches('"') == "0.0.4",
                    "unsupported text version"
                );
            }
            if name.eq_ignore_ascii_case("charset") {
                ensure!(
                    value.trim_matches('"').eq_ignore_ascii_case("utf-8"),
                    "only UTF-8 is supported"
                );
            }
        }
    }
    ensure!(
        response
            .content_length()
            .is_none_or(|len| len <= max_body as u64),
        "scrape body exceeds byte limit"
    );
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            chunk.len() <= max_body - body.len(),
            "scrape body exceeds byte limit"
        );
        body.extend_from_slice(&chunk);
    }
    let url = url.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut samples = exposition::parse(
            std::str::from_utf8(&body).context("non-UTF-8 exposition")?,
            max_samples,
        )?;
        attach_labels(&mut samples, &url)?;
        Ok(samples)
    })
    .await?
}

#[derive(Clone)]
struct App {
    store: Arc<Mutex<Store>>,
    targets: Arc<Mutex<Vec<Target>>>,
    queries: Arc<Semaphore>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    metric: String,
    instance: Option<String>,
    labels: Option<String>,
    start_ms: u64,
    end_ms: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_limit() -> usize {
    10_000
}
type ApiError = (StatusCode, Json<serde_json::Value>);
fn api_error(status: StatusCode, message: impl ToString) -> ApiError {
    (
        status,
        Json(serde_json::json!({"error": message.to_string()})),
    )
}

async fn history(
    State(app): State<App>,
    Query(query): Query<HistoryQuery>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let permit = app.queries.clone().try_acquire_owned().map_err(|_| {
        api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "one history query is already running",
        )
    })?;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let labels = match query.labels {
            Some(labels) => {
                ensure!(labels.len() <= 16 * 1024, "label matchers too large");
                serde_json::from_str::<BTreeMap<String, String>>(&labels)
                    .context("labels must be a JSON object of string equality matchers")?
            }
            None => BTreeMap::new(),
        };
        app.store.lock().unwrap().history_matching(
            &query.metric,
            query.instance.as_deref(),
            &labels,
            query.start_ms..query.end_ms,
            query.limit,
        )
    })
    .await
    .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?
    .map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(serde_json::json!({"series": result})))
}

async fn targets(State(app): State<App>) -> Json<Vec<Target>> {
    Json(app.targets.lock().unwrap().clone())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiscoveryQuery {
    #[serde(rename = "match[]")]
    selector: Option<String>,
    #[serde(default = "discovery_limit")]
    limit: usize,
}
fn discovery_limit() -> usize {
    1000
}

async fn discovery(
    app: App,
    query: std::result::Result<Query<DiscoveryQuery>, axum::extract::rejection::QueryRejection>,
    label: Option<String>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let query = query
        .map_err(|e| promql_error(StatusCode::BAD_REQUEST, "bad_data", e))?
        .0;
    let permit = app.queries.clone().try_acquire_owned().map_err(|_| {
        promql_error(
            StatusCode::TOO_MANY_REQUESTS,
            "execution",
            "one query is already running",
        )
    })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let identities = app
            .store
            .lock()
            .map_err(|_| anyhow::anyhow!("storage lock poisoned"))?
            .identities()?;
        crate::promql::discover(
            identities,
            query.selector.as_deref(),
            label.as_deref(),
            query.limit,
        )
    })
    .await
    .map_err(|e| promql_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e))?
    .map(Json)
    .map_err(|e| promql_error(StatusCode::BAD_REQUEST, "bad_data", e))
}
async fn label_names(
    State(app): State<App>,
    query: std::result::Result<Query<DiscoveryQuery>, axum::extract::rejection::QueryRejection>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    discovery(app, query, None).await
}
async fn label_values(
    State(app): State<App>,
    axum::extract::Path(label): axum::extract::Path<String>,
    query: std::result::Result<Query<DiscoveryQuery>, axum::extract::rejection::QueryRejection>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    discovery(app, query, Some(label)).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstantQuery {
    query: String,
    time: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeQuery {
    query: String,
    start: String,
    end: String,
    step: String,
}

fn promql_error(status: StatusCode, kind: &str, message: impl ToString) -> ApiError {
    (
        status,
        Json(serde_json::json!({"status":"error", "errorType":kind, "error":message.to_string()})),
    )
}

fn timestamp_ms(text: &str) -> Result<i64> {
    if let Ok(seconds) = text.parse::<f64>() {
        ensure!(
            seconds.is_finite() && (0.0..=253_402_300_799.0).contains(&seconds),
            "invalid Unix timestamp"
        );
        Ok((seconds * 1000.0).round() as i64)
    } else {
        Ok(humantime::parse_rfc3339(text)?
            .duration_since(UNIX_EPOCH)?
            .as_millis()
            .try_into()?)
    }
}

fn step_ms(text: &str) -> Result<i64> {
    let millis = if let Ok(seconds) = text.parse::<f64>() {
        ensure!(
            seconds.is_finite() && seconds > 0.0 && seconds <= 31.0 * 86400.0,
            "invalid step"
        );
        (seconds * 1000.0).round() as i64
    } else {
        humantime::parse_duration(text)?.as_millis().try_into()?
    };
    ensure!(millis > 0, "step must be at least 1ms");
    Ok(millis)
}

async fn execute_promql(
    app: App,
    query: Result<crate::promql::Query>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let query = query.map_err(|e| promql_error(StatusCode::BAD_REQUEST, "bad_data", e))?;
    let permit = app.queries.clone().try_acquire_owned().map_err(|_| {
        promql_error(
            StatusCode::TOO_MANY_REQUESTS,
            "execution",
            "one query is already running",
        )
    })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // Only snapshot creation holds the lock; evaluation runs independently of ingestion.
        let backend = {
            let store = app
                .store
                .lock()
                .map_err(|_| anyhow::anyhow!("storage lock poisoned"))?;
            query.snapshot(&store)?
        };
        query.execute(backend)
    })
    .await
    .map_err(|e| promql_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e))?
    .map(Json)
    .map_err(|e| promql_error(StatusCode::UNPROCESSABLE_ENTITY, "execution", e))
}

async fn instant_query(
    State(app): State<App>,
    query: std::result::Result<Query<InstantQuery>, axum::extract::rejection::QueryRejection>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let query = query
        .map_err(|e| promql_error(StatusCode::BAD_REQUEST, "bad_data", e))?
        .0;
    execute_promql(
        app,
        (|| {
            let time = match query.time {
                Some(time) => timestamp_ms(&time)?,
                None => now_ms()?.try_into()?,
            };
            crate::promql::Query::new(&query.query, time, time, None)
        })(),
    )
    .await
}

async fn range_query(
    State(app): State<App>,
    query: std::result::Result<Query<RangeQuery>, axum::extract::rejection::QueryRejection>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let query = query
        .map_err(|e| promql_error(StatusCode::BAD_REQUEST, "bad_data", e))?
        .0;
    execute_promql(
        app,
        (|| {
            crate::promql::Query::new(
                &query.query,
                timestamp_ms(&query.start)?,
                timestamp_ms(&query.end)?,
                Some(step_ms(&query.step)?),
            )
        })(),
    )
    .await
}

async fn status(State(app): State<App>) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let store = app
        .store
        .try_lock()
        .map_err(|_| api_error(StatusCode::SERVICE_UNAVAILABLE, "storage busy"))?;
    Ok(Json(store.stats()))
}

async fn target_loop(
    app: App,
    config: Config,
    client: Client,
    gate: Arc<Semaphore>,
    id: usize,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let url = app.targets.lock().unwrap()[id].url.clone();
    loop {
        let permit = tokio::select! { p = gate.clone().acquire_owned() => p?, _ = stop.changed() => return Ok(()) };
        let started = Instant::now();
        let result = tokio::select! {
            result = scrape(&client, &url, config.max_body_bytes, config.max_samples) => result,
            _ = stop.changed() => return Ok(()),
        };
        let duration = started.elapsed().as_secs_f64();
        let shared = app.clone();
        let target_url = url.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _permit = permit;
            let mut store = shared.store.lock().unwrap();
            let (mut samples, mut error) = match result {
                Ok(samples) => (samples, None),
                Err(error) => (Vec::new(), Some(format!("{error:#}"))),
            };
            let count = samples.len();
            samples.extend(internal(&target_url, error.is_none(), duration, count));
            if error.is_none()
                && let Err(problem) = store.validate_scrape(&samples)
            {
                error = Some(problem.to_string());
            }
            if error.is_some() {
                samples = internal(&target_url, false, duration, 0);
            }
            let time = store.next_timestamp(now_ms()?)?;
            store.append(time, &samples)?;
            let mut targets = shared.targets.lock().unwrap();
            let target = &mut targets[id];
            target.up = error.is_none();
            target.samples = if target.up { count } else { 0 };
            target.last_scrape_ms = Some(time);
            // Parser errors contain line numbers, not exporter-controlled label values.
            target.last_error = error.map(|error| error.chars().take(1024).collect());
            Ok(())
        })
        .await??;
        // Fixed delay after completion: no overlapping scrapes or catch-up bursts.
        tokio::select! { _ = tokio::time::sleep(config.interval) => (), _ = stop.changed() => return Ok(()) }
    }
}

pub async fn run(
    config: Config,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let target_list = config.targets()?;
    let mut store = Store::open(&config.data_dir, config.max_series)?;
    let reserved: Vec<_> = target_list
        .iter()
        .flat_map(|target| internal(&target.url, false, 0.0, 0))
        .collect();
    // Reserve self-metric identities before exporter cardinality can consume the catalog.
    store.append(store.next_timestamp(now_ms()?)?, &reserved)?;
    let app = App {
        store: Arc::new(Mutex::new(store)),
        targets: Arc::new(Mutex::new(target_list)),
        queries: Arc::new(Semaphore::new(1)),
    };
    let client = Client::builder()
        .timeout(config.timeout)
        .connect_timeout(config.timeout)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .gzip(true)
        .build()?;
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let gate = Arc::new(Semaphore::new(4));
    for id in 0..config.exporters.len() {
        tasks.spawn(target_loop(
            app.clone(),
            config.clone(),
            client.clone(),
            gate.clone(),
            id,
            stop_rx.clone(),
        ));
    }
    let maintenance = app.clone();
    let retention_ms: u64 = config.retention.as_millis().try_into()?;
    let mut maintenance_stop = stop_rx.clone();
    tasks.spawn(async move {
        loop {
            let store = maintenance.store.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                let mut store = store.lock().unwrap();
                let cutoff = now_ms()?.saturating_sub(retention_ms).max(store.cutoff());
                store.maintain(cutoff, 1024)?;
                Ok(())
            }).await??;
            tokio::select! { _ = tokio::time::sleep(Duration::from_secs(1)) => (), _ = maintenance_stop.changed() => return Ok(()) }
        }
    });
    let router = Router::new()
        .route("/", get(crate::webui::asset))
        .route("/index.html", get(crate::webui::asset))
        .route("/licenses.txt", get(crate::webui::asset))
        .route("/assets/{*path}", get(crate::webui::asset))
        .route("/api/v1/labels", get(label_names))
        .route("/api/v1/label/{label}/values", get(label_values))
        .route("/api/v1/query", get(instant_query))
        .route("/api/v1/query_range", get(range_query))
        .route("/api/history", get(history))
        .route("/api/targets", get(targets))
        .route("/api/status", get(status))
        .with_state(app);
    let mut server_stop = stop_rx;
    tasks.spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = server_stop.changed().await;
            })
            .await?;
        Ok(())
    });
    tokio::pin!(shutdown);
    let mut outcome = tokio::select! {
        _ = &mut shutdown => Ok(()),
        task = tasks.join_next() => match task { Some(result) => result.context("collector task panicked").and_then(|result| result), None => Ok(()) },
    };
    let _ = stop_tx.send(true);
    // Commits already acknowledged are durable. Let in-flight blocking commits finish.
    while let Some(task) = tasks.join_next().await {
        if let Err(error) = task
            .context("collector task panicked")
            .and_then(|result| result)
            && outcome.is_ok()
        {
            outcome = Err(error);
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_time_and_step_validation() -> Result<()> {
        assert_eq!(timestamp_ms("1.234")?, 1234);
        assert_eq!(timestamp_ms("1970-01-01T00:00:01.234Z")?, 1234);
        assert_eq!(step_ms("0.5")?, 500);
        assert_eq!(step_ms("30s")?, 30000);
        for value in ["NaN", "inf", "-1", "", "253402300800"] {
            assert!(timestamp_ms(value).is_err(), "{value}");
        }
        for value in ["NaN", "inf", "-1", "0", "500us", ""] {
            assert!(step_ms(value).is_err(), "{value}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn promql_uses_the_shared_query_admission_gate() -> Result<()> {
        let root = tempfile::tempdir()?;
        let app = App {
            store: Arc::new(Mutex::new(Store::open(&root.path().join("data"), 10)?)),
            targets: Arc::new(Mutex::new(Vec::new())),
            queries: Arc::new(Semaphore::new(1)),
        };
        let permit = app.queries.clone().try_acquire_owned()?;
        let error = execute_promql(
            app.clone(),
            crate::promql::Query::new("1", 1000, 1000, None),
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.1.0["status"], "error");
        drop(permit);
        let result = execute_promql(app, crate::promql::Query::new("1", 1000, 1000, None))
            .await
            .unwrap();
        assert_eq!(result.0["data"]["resultType"], "scalar");
        Ok(())
    }

    #[test]
    fn cli_and_collision_handling() -> Result<()> {
        use clap::CommandFactory;
        Config::command().debug_assert();
        let config = Config::try_parse_from(["prom-lite", "localhost:9100"])?;
        assert_eq!(config.targets()?[0].url, "http://localhost:9100/metrics");
        let mut samples =
            exposition::parse("m{job=\"x\",instance=\"y\",exported_job=\"z\"} 1\n", 10)?;
        attach_labels(&mut samples, "http://localhost:9100/metrics")?;
        assert_eq!(samples[0].series.labels["exported_exported_job"], "x");
        assert_eq!(samples[0].series.labels["exported_job"], "z");
        assert_eq!(samples[0].series.labels["job"], "prom-lite");
        assert!(
            Config::try_parse_from(["prom-lite", "x:1", "x:1"])?
                .targets()
                .is_err()
        );
        Ok(())
    }
}
