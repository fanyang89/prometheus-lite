use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
pub struct Fixture {
    pub interval_secs: i64,
    pub inputs: Vec<Input>,
    pub queries: Vec<Query>,
}

#[derive(Deserialize)]
pub struct Input {
    pub metric: String,
    pub labels: BTreeMap<String, String>,
    pub values: String,
}

#[derive(Deserialize)]
pub struct Query {
    pub expr: String,
    pub eval_secs: i64,
    pub expected: Vec<Expected>,
}

#[derive(Deserialize)]
pub struct Expected {
    pub labels: BTreeMap<String, String>,
    pub value: f64,
}

pub fn fixture() -> Fixture {
    serde_json::from_str(include_str!("../fixtures/promql.json")).expect("valid PromQL fixture")
}

fn label_set(labels: &BTreeMap<String, String>) -> String {
    let labels = labels
        .iter()
        .map(|(name, value)| format!("{name}={}", serde_json::to_string(value).unwrap()))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{{labels}}}")
}

// JSON is a subset of YAML and can be passed directly to `promtool test rules`.
pub fn promtool_suite(fixture: &Fixture) -> Value {
    json!({
        "rule_files": [],
        "fuzzy_compare": true,
        "evaluation_interval": format!("{}s", fixture.interval_secs),
        "tests": [{
            "interval": format!("{}s", fixture.interval_secs),
            "input_series": fixture.inputs.iter().map(|input| json!({
                "series": format!("{}{}", input.metric, label_set(&input.labels)),
                "values": input.values,
            })).collect::<Vec<_>>(),
            "promql_expr_test": fixture.queries.iter().map(|query| json!({
                "expr": query.expr,
                "eval_time": format!("{}s", query.eval_secs),
                "exp_samples": query.expected.iter().map(|expected| json!({
                    "labels": label_set(&expected.labels),
                    "value": expected.value,
                })).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        }],
    })
}
