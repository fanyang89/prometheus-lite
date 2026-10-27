//! Classic text samples with legacy ASCII names; metadata is not interpreted.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Series {
    pub metric: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct Sample {
    pub series: Series,
    pub value: f64,
}

fn name_start(b: u8, metric: bool) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || (metric && b == b':')
}

fn name_len(s: &str, metric: bool) -> usize {
    if !s.as_bytes().first().is_some_and(|b| name_start(*b, metric)) {
        return 0;
    }
    s.bytes()
        .take_while(|b| name_start(*b, metric) || b.is_ascii_digit())
        .count()
}

impl Series {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.metric.is_empty()
                && self.metric.len() <= 256
                && name_len(&self.metric, true) == self.metric.len(),
            "invalid metric name"
        );
        ensure!(self.labels.len() <= 32, "too many labels");
        for (key, value) in &self.labels {
            ensure!(
                !key.is_empty()
                    && key.len() <= 256
                    && name_len(key, false) == key.len()
                    && !key.starts_with("__"),
                "invalid/reserved label name"
            );
            ensure!(
                !value.is_empty() && value.len() <= 4096,
                "empty or oversized canonical label"
            );
        }
        ensure!(
            serde_json::to_vec(self)?.len() <= 16 * 1024,
            "series identity too large"
        );
        Ok(())
    }
}

fn space(s: &str) -> &str {
    s.trim_start_matches([' ', '\t'])
}

fn label_value(s: &mut &str) -> Result<String> {
    ensure!(s.starts_with('"'), "expected quoted label value");
    *s = &s[1..];
    let mut out = String::new();
    let mut chars = s.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => {
                *s = &s[i + 1..];
                return Ok(out);
            }
            '\\' => out.push(match chars.next().map(|(_, c)| c) {
                Some('n') => '\n',
                Some('\\') => '\\',
                Some('"') => '"',
                _ => bail!("invalid label escape"),
            }),
            '\n' | '\r' => bail!("unescaped newline in label"),
            c => out.push(c),
        }
        ensure!(out.len() <= 4096, "label value too large");
    }
    bail!("unterminated label value")
}

fn sample(line: &str) -> Result<Sample> {
    let n = name_len(line, true);
    ensure!(n > 0, "expected legacy metric name");
    let metric = line[..n].to_owned();
    let mut rest = &line[n..];
    let mut labels = BTreeMap::new();
    let mut names = BTreeSet::new();
    if space(rest).starts_with('{') {
        rest = space(rest);
        rest = space(&rest[1..]);
        while !rest.starts_with('}') {
            let n = name_len(rest, false);
            ensure!(n > 0, "expected label name");
            let key = rest[..n].to_owned();
            ensure!(
                !key.starts_with("__") && names.insert(key.clone()) && names.len() <= 32,
                "duplicate/reserved/excess labels"
            );
            rest = space(&rest[n..]);
            ensure!(rest.starts_with('='), "expected label equals");
            rest = space(&rest[1..]);
            let value = label_value(&mut rest)?;
            // Empty and absent label values denote the same Prometheus identity.
            if !value.is_empty() {
                labels.insert(key, value);
            }
            rest = space(rest);
            if rest.starts_with(',') {
                rest = space(&rest[1..]);
            } else {
                ensure!(rest.starts_with('}'), "expected comma or closing brace");
            }
        }
        rest = &rest[1..];
    }
    ensure!(
        rest.starts_with([' ', '\t']),
        "missing sample/value separator"
    );
    let mut fields = rest.split_ascii_whitespace();
    let token = fields.next().context("missing sample value")?;
    let value = match token {
        "NaN" => f64::NAN,
        "+Inf" | "Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        _ => {
            ensure!(
                token
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)),
                "invalid float syntax"
            );
            let value: f64 = token.parse().context("invalid sample value")?;
            ensure!(value.is_finite(), "float overflow");
            value
        }
    };
    if let Some(timestamp) = fields.next() {
        timestamp
            .parse::<i64>()
            .context("invalid exporter timestamp")?;
    }
    ensure!(
        fields.next().is_none(),
        "unexpected sample suffix (exemplars are unsupported)"
    );
    let series = Series { metric, labels };
    series.validate()?;
    Ok(Sample { series, value })
}

pub fn parse(text: &str, max_samples: usize) -> Result<Vec<Sample>> {
    ensure!(
        text.is_empty() || text.ends_with('\n'),
        "text exposition must end with newline"
    );
    let mut samples = Vec::new();
    let mut identities = BTreeSet::new();
    for (index, line) in text.lines().enumerate() {
        ensure!(line.len() <= 32 * 1024, "line {} too large", index + 1);
        let line = line.trim_matches([' ', '\t']);
        if line.is_empty() {
            continue;
        }
        ensure!(line != "# EOF", "OpenMetrics is unsupported");
        if line.starts_with('#') {
            continue;
        }
        ensure!(samples.len() < max_samples, "scrape sample limit exceeded");
        let sample =
            sample(line).with_context(|| format!("invalid sample on line {}", index + 1))?;
        ensure!(
            identities.insert(sample.series.clone()),
            "duplicate sample identity on line {}",
            index + 1
        );
        samples.push(sample);
    }
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_and_classic_components_are_lossless() -> Result<()> {
        let samples = parse(
            "# TYPE h histogram\nh_bucket{le=\"+Inf\",path=\"a,b=c\\n\\\"\\\\\",} 2\nh_sum{} -0 123\nh_count 2\n",
            10,
        )?;
        assert_eq!(samples[0].series.labels["path"], "a,b=c\n\"\\");
        assert_eq!(samples[1].value.to_bits(), (-0.0_f64).to_bits());
        assert_eq!(
            samples
                .iter()
                .map(|s| s.series.metric.as_str())
                .collect::<Vec<_>>(),
            ["h_bucket", "h_sum", "h_count"]
        );
        Ok(())
    }

    #[test]
    fn malformed_and_duplicate_samples_fail_entire_scrape() {
        for text in [
            "m 1",
            "m{a=\"x\\t\"} 1\n",
            "m{a=\"x\",a=\"y\"} 1\n",
            "m 1 rubbish\n",
            "m 1 # exemplar\n",
            "m 1\nm{a=\"\"} 2\n",
            "m{__name__=\"x\"} 1\n",
            "m 1e999\n",
            "m{a=\"x\"b=\"y\"} 1\n",
            "# EOF\n",
        ] {
            assert!(parse(text, 10).is_err(), "accepted {text:?}");
        }
        assert!(parse("m 1\nn 2\n", 1).is_err());
    }
}
