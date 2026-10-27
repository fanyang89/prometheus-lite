//! Bounded query admission and read-only storage adaptation; evaluation belongs to tsink.

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Result, ensure};
use serde_json::{Value, json};
use tsink::promql::ast::{Expr, MatchOp};
use tsink::promql::lexer::{Lexer, TokenKind};
use tsink::promql::{Engine, PromqlValue};
use tsink::{
    DataPoint, Label, MetricSeries, QueryOptions, Row, SeriesMatcher, SeriesMatcherOp,
    SeriesSelection, Storage, TimestampPrecision, TsinkError,
};

use crate::store::Store;

const MAX_POINTS: usize = 100_000;
const MAX_INPUT_POINTS: usize = 250_000;
const MAX_SERIES: usize = 10_000;
const MAX_RANGE_MS: i64 = 31 * 86400 * 1000;

pub struct Query {
    expression: String,
    start: i64,
    end: i64,
    step: Option<i64>,
    selectors: Vec<SeriesSelection>,
    window: i64,
    nodes: usize,
}

impl Query {
    /// Times are nonnegative Unix milliseconds. A missing step requests an instant query.
    pub fn new(expression: &str, start: i64, end: i64, step: Option<i64>) -> Result<Self> {
        ensure!(
            !expression.is_empty() && expression.len() <= 4096,
            "query must contain 1..4096 bytes"
        );
        // Bound parser recursion before handing untrusted expressions to the crate.
        let tokens = Lexer::new(expression).tokenize()?;
        ensure!(tokens.len() <= 256, "query token limit exceeded");
        let mut depth = 0usize;
        for token in tokens {
            if matches!(
                token.kind,
                TokenKind::LParen | TokenKind::LBracket | TokenKind::LBrace
            ) {
                depth += 1;
                ensure!(depth <= 16, "query nesting limit exceeded");
            }
            if matches!(
                token.kind,
                TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace
            ) {
                depth = depth.saturating_sub(1);
            }
        }
        ensure!(
            start >= 0 && end >= start && end <= 253_402_300_799_000 && end - start <= MAX_RANGE_MS,
            "invalid query time/range (maximum 31 days)"
        );
        ensure!(
            step.is_some() || start == end,
            "instant query requires one time"
        );
        if let Some(step) = step {
            ensure!(
                step > 0 && (end - start) / step < 1000,
                "range query requires positive step and at most 1000 steps"
            );
        }
        let expr = tsink::promql::parse(expression)?;
        if step.is_some() {
            ensure!(
                !matrix_or_string(&expr),
                "range queries require scalar or instant-vector expressions"
            );
        }
        let mut query = Self {
            expression: expression.into(),
            start,
            end,
            step,
            selectors: Vec::new(),
            window: 300_000,
            nodes: 0,
        };
        query.inspect(&expr, 0)?;
        ensure!(
            end - start + query.window < MAX_RANGE_MS,
            "query including lookback exceeds 31 days"
        );
        Ok(query)
    }

    fn inspect(&mut self, expr: &Expr, depth: usize) -> Result<()> {
        self.nodes += 1;
        ensure!(self.nodes <= 64 && depth <= 16, "query AST limit exceeded");
        match expr {
            Expr::VectorSelector(s) => {
                ensure!(
                    s.offset == 0 && s.at.is_none(),
                    "offset and @ modifiers are not supported by this adapter yet"
                );
                self.selectors.push(SeriesSelection {
                    metric: s.metric_name.clone(),
                    matchers: s
                        .matchers
                        .iter()
                        .map(|m| {
                            SeriesMatcher::new(
                                &m.name,
                                match m.op {
                                    MatchOp::Equal => SeriesMatcherOp::Equal,
                                    MatchOp::NotEqual => SeriesMatcherOp::NotEqual,
                                    MatchOp::RegexMatch => SeriesMatcherOp::RegexMatch,
                                    MatchOp::RegexNoMatch => SeriesMatcherOp::RegexNoMatch,
                                },
                                &m.value,
                            )
                        })
                        .collect(),
                    ..Default::default()
                });
            }
            Expr::MatrixSelector(s) => {
                ensure!(
                    s.range > 0 && s.range < MAX_RANGE_MS,
                    "invalid selector window"
                );
                self.window = self.window.max(s.range);
                self.inspect(&Expr::VectorSelector(s.vector.clone()), depth + 1)?;
            }
            Expr::Subquery(_) => {
                anyhow::bail!("subqueries are not supported by this bounded adapter yet")
            }
            Expr::Unary(e) => self.inspect(&e.expr, depth + 1)?,
            Expr::Paren(e) => self.inspect(e, depth + 1)?,
            Expr::Binary(e) => {
                self.inspect(&e.lhs, depth + 1)?;
                self.inspect(&e.rhs, depth + 1)?;
            }
            Expr::Aggregation(e) => {
                self.inspect(&e.expr, depth + 1)?;
                if let Some(p) = &e.param {
                    self.inspect(p, depth + 1)?;
                }
            }
            Expr::Call(e) => {
                for arg in &e.args {
                    self.inspect(arg, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Materialize one consistent, bounded Fjall snapshot, then release the collector lock.
    pub fn snapshot(&self, store: &Store) -> Result<Arc<dyn Storage>> {
        // Reuse the crate's anchored regex/absent-label matching before any chunk IO.
        let catalog = Snapshot {
            rows: store
                .identities()?
                .into_iter()
                .map(|s| {
                    (
                        MetricSeries {
                            name: s.metric,
                            labels: s
                                .labels
                                .into_iter()
                                .map(|(k, v)| Label::new(k, v))
                                .collect(),
                        },
                        Vec::new(),
                    )
                })
                .collect(),
        };
        let mut selected = BTreeSet::new();
        for selector in &self.selectors {
            for series in catalog.select_series(selector)? {
                selected.insert(crate::exposition::Series {
                    metric: series.name,
                    labels: series
                        .labels
                        .into_iter()
                        .map(|l| (l.name, l.value))
                        .collect(),
                });
                ensure!(
                    selected.len() <= MAX_SERIES,
                    "query series limit exceeded ({MAX_SERIES})"
                );
            }
        }
        let rows = store.read_matching(
            |s| selected.contains(s),
            self.start.saturating_sub(self.window).max(0) as u64..self.end as u64 + 1,
            MAX_SERIES,
            MAX_INPUT_POINTS,
        )?;
        let rows = rows
            .into_iter()
            .map(|(series, points)| {
                (
                    MetricSeries {
                        name: series.metric,
                        labels: series
                            .labels
                            .into_iter()
                            .map(|(k, v)| Label::new(k, v))
                            .collect(),
                    },
                    points
                        .into_iter()
                        .map(|(t, v)| DataPoint::new(t as i64, v))
                        .collect(),
                )
            })
            .collect();
        Ok(Arc::new(Snapshot { rows }))
    }

    /// The backend is replaceable. It must enforce its own input/IO bounds, as the Fjall snapshot does.
    pub fn execute(&self, backend: Arc<dyn Storage>) -> Result<Value> {
        let series = backend.list_metrics()?.len();
        let steps = self
            .step
            .map_or(1, |step| (self.end - self.start) / step + 1) as usize;
        ensure!(
            series <= MAX_SERIES
                && steps
                    .saturating_mul(series.max(1))
                    .saturating_mul(self.nodes)
                    <= MAX_POINTS,
            "query evaluation budget exceeded"
        );
        let engine = Engine::with_precision(backend, TimestampPrecision::Milliseconds);
        let value = match self.step {
            Some(step) => engine.range_query(&self.expression, self.start, self.end, step)?,
            None => engine.instant_query(&self.expression, self.start)?,
        };
        let labels = |metric: String, labels: Vec<Label>| {
            let mut result: std::collections::BTreeMap<_, _> =
                labels.into_iter().map(|l| (l.name, l.value)).collect();
            if !metric.is_empty() {
                result.insert("__name__".into(), metric);
            }
            result
        };
        let (kind, result) = match value {
            PromqlValue::Scalar(value, _) => {
                ("scalar", json!([self.start as f64 / 1000.0, float(value)]))
            }
            PromqlValue::String(value, _) => ("string", json!([self.start as f64 / 1000.0, value])),
            PromqlValue::InstantVector(samples) => {
                ensure!(samples.len() <= MAX_POINTS, "query output limit exceeded");
                ensure!(
                    samples.iter().all(|s| s.histogram.is_none()),
                    "native histogram results are unsupported"
                );
                ("vector", Value::Array(samples.into_iter().map(|s| json!({"metric": labels(s.metric,s.labels), "value": [self.start as f64/1000.0,float(s.value)]})).collect()))
            }
            PromqlValue::RangeVector(series) => {
                ensure!(
                    series.iter().all(|s| s.histograms.is_empty()),
                    "native histogram results are unsupported"
                );
                ensure!(
                    series.iter().map(|s| s.samples.len()).sum::<usize>() <= MAX_POINTS,
                    "query output limit exceeded"
                );
                ("matrix", Value::Array(series.into_iter().map(|s| json!({"metric": labels(s.metric,s.labels), "values": s.samples.into_iter().map(|(t,v)| json!([t as f64/1000.0,float(v)])).collect::<Vec<_>>()})).collect()))
            }
        };
        Ok(json!({"status":"success", "data":{"resultType":kind,"result":result}}))
    }
}

fn float(value: f64) -> String {
    if value == f64::INFINITY {
        "+Inf".into()
    } else if value == f64::NEG_INFINITY {
        "-Inf".into()
    } else {
        value.to_string()
    }
}

/// Retained-identity discovery only: no sample/time-range scan or claimed metadata.
pub(crate) fn discover(
    identities: Vec<crate::exposition::Series>,
    selector: Option<&str>,
    label: Option<&str>,
    limit: usize,
) -> Result<Value> {
    ensure!(
        (1..=1000).contains(&limit),
        "discovery limit must be 1..1000"
    );
    let selection = if let Some(selector) = selector {
        let query = Query::new(selector, 0, 0, None)?;
        ensure!(
            matches!(tsink::promql::parse(selector)?, Expr::VectorSelector(_)),
            "match[] must be a single instant-vector selector"
        );
        query.selectors.into_iter().next().unwrap()
    } else {
        SeriesSelection::default()
    };
    let catalog = Snapshot {
        rows: identities
            .into_iter()
            .map(|s| {
                (
                    MetricSeries {
                        name: s.metric,
                        labels: s
                            .labels
                            .into_iter()
                            .map(|(k, v)| Label::new(k, v))
                            .collect(),
                    },
                    Vec::new(),
                )
            })
            .collect(),
    };
    let mut values = BTreeSet::new();
    let mut truncated = false;
    for series in catalog.select_series(&selection)? {
        let items = match label {
            Some("__name__") => vec![series.name],
            Some(label) => series
                .labels
                .into_iter()
                .filter(|l| l.name == label)
                .map(|l| l.value)
                .collect(),
            None => std::iter::once("__name__".to_owned())
                .chain(series.labels.into_iter().map(|l| l.name))
                .collect(),
        };
        for item in items {
            values.insert(item);
            if values.len() > limit {
                values.pop_last();
                truncated = true;
            }
        }
    }
    let mut result = json!({"status":"success", "data":values});
    if truncated {
        result["warnings"] = json!(["Discovery results truncated; narrow the metric selector."]);
    }
    Ok(result)
}

fn matrix_or_string(expr: &Expr) -> bool {
    match expr {
        Expr::MatrixSelector(_) | Expr::StringLiteral(_) => true,
        Expr::Paren(expr) => matrix_or_string(expr),
        _ => false,
    }
}

type Rows = Vec<(MetricSeries, Vec<DataPoint>)>;
struct Snapshot {
    rows: Rows,
}

fn unsupported<T>() -> tsink::Result<T> {
    Err(TsinkError::Other(
        "read-only PromQL snapshot: operation unsupported".into(),
    ))
}

impl Storage for Snapshot {
    fn insert_rows(&self, _: &[Row]) -> tsink::Result<()> {
        unsupported()
    }
    fn close(&self) -> tsink::Result<()> {
        Ok(())
    }
    fn list_metrics(&self) -> tsink::Result<Vec<MetricSeries>> {
        Ok(self.rows.iter().map(|(s, _)| s.clone()).collect())
    }
    fn select(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
    ) -> tsink::Result<Vec<DataPoint>> {
        Ok(self
            .rows
            .iter()
            .filter(|(s, _)| s.name == metric && s.labels == labels)
            .flat_map(|(_, p)| {
                p.iter()
                    .filter(|p| p.timestamp >= start && p.timestamp < end)
                    .cloned()
            })
            .collect())
    }
    fn select_all(
        &self,
        metric: &str,
        start: i64,
        end: i64,
    ) -> tsink::Result<Vec<(Vec<Label>, Vec<DataPoint>)>> {
        Ok(self
            .rows
            .iter()
            .filter(|(s, _)| s.name == metric)
            .map(|(s, p)| {
                (
                    s.labels.clone(),
                    p.iter()
                        .filter(|p| p.timestamp >= start && p.timestamp < end)
                        .cloned()
                        .collect(),
                )
            })
            .collect())
    }
    fn select_with_options(&self, _: &str, _: QueryOptions) -> tsink::Result<Vec<DataPoint>> {
        unsupported()
    }
}
