//! Single-writer dynamic/sparse storage, independent of the fixed-catalog probe.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode};
use serde::{Deserialize, Serialize};

use crate::exposition::{Sample, Series};

const MIB: u64 = 1024 * 1024;
const BLOCK_BATCHES: usize = 120;
const MAX_SERIES: usize = 100_000;
const MAGIC: &[u8; 8] = b"PLDY0001";

#[derive(Clone, Default, Serialize, Deserialize)]
struct State {
    next_id: u64,
    last: Option<u64>,
    cutoff: u64,
    pending_batches: usize,
}

struct Entry {
    series: Series,
    last: u64,
}

#[derive(Debug, Serialize)]
pub struct History {
    pub series: Series,
    pub points: Vec<(u64, String)>,
}

pub(crate) type NumericHistory = (Series, Vec<(u64, f64)>);

pub struct Store {
    db: Database,
    meta: Keyspace,
    catalog: Keyspace,
    chunks: Keyspace,
    expiry: Keyspace,
    seen: Keyspace,
    pending: Keyspace,
    state: State,
    entries: BTreeMap<u64, Entry>,
    identities: BTreeMap<Series, u64>,
    heads: BTreeMap<u64, Vec<(u64, f64)>>,
    pending_times: Vec<u64>,
    max_series: usize,
    fenced: bool,
}

fn key(a: u64, b: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&a.to_be_bytes());
    key[8..].copy_from_slice(&b.to_be_bytes());
    key
}

fn pair(key: &[u8]) -> Result<(u64, u64)> {
    ensure!(key.len() == 16, "invalid index key");
    Ok((
        u64::from_be_bytes(key[..8].try_into()?),
        u64::from_be_bytes(key[8..].try_into()?),
    ))
}

fn pack(raw: &[u8]) -> Result<Vec<u8>> {
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&u32::try_from(raw.len())?.to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(raw).to_le_bytes());
    out.extend_from_slice(&zstd::bulk::compress(raw, 1)?);
    Ok(out)
}

fn unpack(frame: &[u8], limit: usize) -> Result<Vec<u8>> {
    ensure!(
        frame.len() >= 16 && &frame[..8] == MAGIC,
        "invalid data frame"
    );
    let len = u32::from_le_bytes(frame[8..12].try_into()?) as usize;
    ensure!(len <= limit && len.is_multiple_of(16), "invalid frame size");
    let raw = zstd::bulk::decompress(&frame[16..], len)?;
    ensure!(
        raw.len() == len && crc32fast::hash(&raw) == u32::from_le_bytes(frame[12..16].try_into()?),
        "frame checksum/length mismatch"
    );
    Ok(raw)
}

fn encode(points: impl IntoIterator<Item = (u64, f64)>) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    for (a, b) in points {
        raw.extend_from_slice(&a.to_le_bytes());
        raw.extend_from_slice(&b.to_bits().to_le_bytes());
    }
    pack(&raw)
}

fn decode(raw: &[u8]) -> impl Iterator<Item = (u64, f64)> + '_ {
    raw.as_chunks::<16>().0.iter().map(|point| {
        (
            u64::from_le_bytes(point[..8].try_into().unwrap()),
            f64::from_bits(u64::from_le_bytes(point[8..].try_into().unwrap())),
        )
    })
}

impl Store {
    pub fn open(path: &Path, max_series: usize) -> Result<Self> {
        ensure!(
            (1..=MAX_SERIES).contains(&max_series),
            "max-series must be between 1 and {MAX_SERIES}"
        );
        let existing = path.try_exists()?;
        if existing {
            ensure!(
                path.join("version").is_file(),
                "refusing non-database directory (use a new data-dir)"
            );
        }
        let db = Database::builder(path)
            .cache_size(32 * MIB)
            .max_journaling_size(64 * MIB)
            .worker_threads(2)
            .open()?;
        if existing {
            ensure!(
                db.keyspace_exists("collector_meta"),
                "not a dynamic collector database"
            );
        }
        let options = || KeyspaceCreateOptions::default().max_memtable_size(8 * MIB);
        let meta = db.keyspace("collector_meta", options)?;
        if existing {
            ensure!(
                meta.get("format")?.as_deref() == Some(b"dynamic-v1"),
                "unsupported collector format"
            );
        }
        let catalog = db.keyspace("catalog", options)?;
        let chunks = db.keyspace("data", options)?;
        let expiry = db.keyspace("expiry", options)?;
        let seen = db.keyspace("seen", options)?;
        let pending = db.keyspace("tail", options)?;
        if !existing {
            let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
            batch.insert(&meta, "format", b"dynamic-v1");
            batch.insert(&meta, "state", serde_json::to_vec(&State::default())?);
            batch.commit()?;
        }
        let state: State = serde_json::from_slice(&meta.get("state")?.context("missing state")?)?;
        ensure!(
            state.pending_batches < BLOCK_BATCHES,
            "invalid pending batch count"
        );
        let mut store = Self {
            db,
            meta,
            catalog,
            chunks,
            expiry,
            seen,
            pending,
            state,
            entries: BTreeMap::new(),
            identities: BTreeMap::new(),
            heads: BTreeMap::new(),
            pending_times: Vec::new(),
            max_series,
            fenced: false,
        };
        for item in store.catalog.iter() {
            ensure!(
                store.entries.len() < max_series,
                "existing catalog exceeds max-series"
            );
            let (key, value) = item.into_inner()?;
            let id = u64::from_be_bytes(key.as_ref().try_into()?);
            let series: Series = serde_json::from_slice(&value)?;
            series.validate()?;
            let entry = Entry { series, last: 0 };
            ensure!(id < store.state.next_id, "invalid catalog state");
            ensure!(
                store.identities.insert(entry.series.clone(), id).is_none(),
                "duplicate catalog identity"
            );
            store.entries.insert(id, entry);
        }
        let mut seen_ids = BTreeSet::new();
        for item in store.seen.iter() {
            ensure!(
                seen_ids.len() < store.entries.len(),
                "excess last-seen records"
            );
            let (last, id) = pair(&item.key()?)?;
            ensure!(
                seen_ids.insert(id) && store.state.last.is_some_and(|time| last <= time),
                "invalid last-seen index"
            );
            store
                .entries
                .get_mut(&id)
                .context("unknown last-seen identity")?
                .last = last;
        }
        ensure!(
            seen_ids.len() == store.entries.len(),
            "missing last-seen records"
        );
        for item in store.pending.iter() {
            ensure!(
                store.pending_times.len() < store.state.pending_batches,
                "excess pending records"
            );
            let (key, frame) = item.into_inner()?;
            let time = u64::from_be_bytes(key.as_ref().try_into()?);
            ensure!(
                store
                    .pending_times
                    .last()
                    .is_none_or(|previous| *previous < time)
                    && store.state.last.is_some_and(|last| time <= last),
                "invalid pending timestamp"
            );
            let raw = unpack(&frame, MAX_SERIES * 16)?;
            let mut ids = BTreeSet::new();
            for (id, value) in decode(&raw) {
                ensure!(ids.insert(id), "duplicate pending identity");
                if time >= store.state.cutoff {
                    ensure!(
                        store.entries.get(&id).is_some_and(|e| e.last >= time),
                        "unknown pending identity"
                    );
                    store.heads.entry(id).or_default().push((time, value));
                }
            }
            store.pending_times.push(time);
        }
        ensure!(
            store.pending_times.len() == store.state.pending_batches,
            "missing pending records"
        );
        ensure!(
            store
                .pending_times
                .last()
                .is_none_or(|time| Some(*time) == store.state.last),
            "pending tail disagrees with state"
        );
        for (id, entry) in &store.entries {
            ensure!(
                store.seen.contains_key(key(entry.last, *id))?,
                "missing last-seen index"
            );
            if entry.last >= store.state.cutoff {
                ensure!(
                    store
                        .heads
                        .get(id)
                        .and_then(|head| head.last())
                        .is_some_and(|(time, _)| *time == entry.last)
                        || store.chunks.contains_key(key(*id, entry.last))?,
                    "missing acknowledged series tail"
                );
            }
        }
        Ok(store)
    }

    fn healthy(&self) -> Result<()> {
        ensure!(
            !self.fenced,
            "store fenced after failed commit; reopen required"
        );
        Ok(())
    }

    fn commit(&mut self, batch: OwnedWriteBatch) -> Result<()> {
        if let Err(error) = batch.commit() {
            self.fenced = true;
            return Err(error.into());
        }
        Ok(())
    }

    pub fn next_timestamp(&self, wall_time: u64) -> Result<u64> {
        self.healthy()?;
        Ok(wall_time
            .max(self.state.cutoff)
            .max(self.state.last.map_or(Ok(0), |last| {
                last.checked_add(1).context("timestamp overflow")
            })?))
    }

    /// Validate the entire scrape before changing state. A successful return is durable.
    pub fn append(&mut self, time: u64, samples: &[Sample]) -> Result<()> {
        self.healthy()?;
        self.validate_scrape(samples)?;
        ensure!(
            time < u64::MAX
                && time >= self.state.cutoff
                && self.state.last.is_none_or(|last| time > last),
            "timestamp must increase"
        );
        let mut additions = Vec::new();
        let mut resolved = BTreeMap::new();
        let mut state = self.state.clone();
        for sample in samples {
            let id = match self.identities.get(&sample.series) {
                Some(id) => *id,
                None => {
                    ensure!(
                        self.entries.len() + additions.len() < self.max_series,
                        "series cardinality limit exceeded"
                    );
                    let id = state.next_id;
                    state.next_id = id.checked_add(1).context("series id overflow")?;
                    additions.push((id, sample.series.clone()));
                    id
                }
            };
            resolved.insert(id, sample.value);
        }
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        for id in resolved.keys() {
            if let Some(entry) = self.entries.get(id) {
                batch.remove(&self.seen, key(entry.last, *id));
            }
            batch.insert(&self.seen, key(time, *id), []);
        }
        for (id, series) in &additions {
            batch.insert(&self.catalog, id.to_be_bytes(), serde_json::to_vec(series)?);
        }
        let sealing = self.pending_times.len() + 1 == BLOCK_BATCHES;
        if sealing {
            let ids: BTreeSet<_> = self.heads.keys().chain(resolved.keys()).copied().collect();
            for id in ids {
                let points = self
                    .heads
                    .get(&id)
                    .into_iter()
                    .flatten()
                    .copied()
                    .chain(resolved.get(&id).map(|value| (time, *value)));
                let end = if resolved.contains_key(&id) {
                    time
                } else {
                    self.heads[&id].last().unwrap().0
                };
                batch.insert(&self.chunks, key(id, end), encode(points)?);
                batch.insert(&self.expiry, key(end, id), []);
            }
            for time in &self.pending_times {
                batch.remove(&self.pending, time.to_be_bytes());
            }
            state.pending_batches = 0;
        } else {
            batch.insert(
                &self.pending,
                time.to_be_bytes(),
                encode(resolved.iter().map(|(id, value)| (*id, *value)))?,
            );
            state.pending_batches += 1;
        }
        state.last = Some(time);
        batch.insert(&self.meta, "state", serde_json::to_vec(&state)?);
        self.commit(batch)?;
        self.state = state;
        for (id, series) in additions {
            self.identities.insert(series.clone(), id);
            self.entries.insert(id, Entry { series, last: time });
        }
        for id in resolved.keys() {
            self.entries.get_mut(id).unwrap().last = time;
        }
        if sealing {
            self.heads.clear();
            self.pending_times.clear();
        } else {
            self.pending_times.push(time);
            for (id, value) in resolved {
                self.heads.entry(id).or_default().push((time, value));
            }
        }
        Ok(())
    }

    pub fn validate_scrape(&self, samples: &[Sample]) -> Result<()> {
        self.healthy()?;
        ensure!(
            !samples.is_empty() && samples.len() <= self.max_series,
            "invalid sample count"
        );
        let mut unique = BTreeSet::new();
        let mut new = 0;
        for sample in samples {
            sample.series.validate()?;
            ensure!(unique.insert(&sample.series), "duplicate sample identity");
            if !self.identities.contains_key(&sample.series) {
                new += 1;
            }
        }
        ensure!(
            self.entries.len() + new <= self.max_series,
            "series cardinality limit exceeded"
        );
        Ok(())
    }

    pub fn cutoff(&self) -> u64 {
        self.state.cutoff
    }

    /// Ordered expiry indexes bound disk scan/delete work, including metadata reclamation.
    pub fn maintain(&mut self, cutoff: u64, budget: usize) -> Result<usize> {
        self.healthy()?;
        ensure!(
            cutoff >= self.state.cutoff && (1..=4096).contains(&budget),
            "invalid retention cutoff/budget"
        );
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        let mut state = self.state.clone();
        state.cutoff = cutoff;
        batch.insert(&self.meta, "state", serde_json::to_vec(&state)?);
        let mut removed = 0;
        for item in self.expiry.range(..key(cutoff, 0)).take(budget) {
            let index = item.key()?;
            let (end, id) = pair(&index)?;
            batch.remove(&self.chunks, key(id, end));
            batch.remove(&self.expiry, index);
            removed += 1;
        }
        let mut retired = Vec::new();
        // Only retire metadata once all fully expired chunks were visited. Every
        // chunk of a retired series ends before cutoff; old pending rows are ignored on replay.
        if removed < budget {
            for item in self.seen.range(..key(cutoff, 0)).take(budget - removed) {
                let index = item.key()?;
                let (last, id) = pair(&index)?;
                ensure!(
                    self.entries
                        .get(&id)
                        .is_some_and(|entry| entry.last == last),
                    "invalid last-seen index"
                );
                batch.remove(&self.catalog, id.to_be_bytes());
                batch.remove(&self.seen, index);
                retired.push(id);
                removed += 1;
            }
        }
        self.commit(batch)?;
        self.state = state;
        for id in retired {
            let entry = self.entries.remove(&id).unwrap();
            self.identities.remove(&entry.series);
        }
        self.heads.retain(|_, points| {
            points.retain(|(time, _)| *time >= cutoff);
            !points.is_empty()
        });
        Ok(removed)
    }

    pub fn history(
        &self,
        metric: &str,
        instance: Option<&str>,
        start: u64,
        end: u64,
        max_points: usize,
    ) -> Result<Vec<History>> {
        self.history_matching(metric, instance, &BTreeMap::new(), start..end, max_points)
    }

    pub fn history_matching(
        &self,
        metric: &str,
        instance: Option<&str>,
        labels: &BTreeMap<String, String>,
        range: std::ops::Range<u64>,
        max_points: usize,
    ) -> Result<Vec<History>> {
        self.healthy()?;
        ensure!(
            (1..=100_000).contains(&max_points),
            "invalid point limit (maximum 100000 points)"
        );
        // Validate matcher names and size, including empty values (which match absent labels).
        Series {
            metric: metric.to_owned(),
            labels: labels
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        if value.is_empty() {
                            "x".into()
                        } else {
                            value.clone()
                        },
                    )
                })
                .collect(),
        }
        .validate()?;
        let raw = self.read_matching(
            |series| {
                series.metric == metric
                    && instance.is_none_or(|s| {
                        series.labels.get("instance").map(String::as_str) == Some(s)
                    })
                    && labels.iter().all(|(key, value)| {
                        series.labels.get(key).map_or("", String::as_str) == value
                    })
            },
            range,
            100,
            max_points,
        )?;
        Ok(raw
            .into_iter()
            .map(|(series, points)| History {
                series,
                points: points
                    .into_iter()
                    .map(|(time, value)| (time, value.to_string()))
                    .collect(),
            })
            .collect())
    }

    pub(crate) fn identities(&self) -> Result<Vec<Series>> {
        self.healthy()?;
        Ok(self
            .entries
            .values()
            .map(|entry| entry.series.clone())
            .collect())
    }

    // Shared bounded read path; PromQL must retain float bits, including stale NaNs.
    pub(crate) fn read_matching(
        &self,
        matches: impl Fn(&Series) -> bool,
        range: std::ops::Range<u64>,
        max_series: usize,
        max_points: usize,
    ) -> Result<Vec<NumericHistory>> {
        self.healthy()?;
        let start = range.start;
        let end = range.end;
        ensure!(
            start < end && end - start <= 31 * 86400 * 1000 && (1..=250_000).contains(&max_points),
            "invalid range/point limit (maximum 31 days / 250000 points)"
        );
        let start = start.max(self.state.cutoff);
        if start >= end {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        let mut total = 0;
        let mut scanned = 0;
        for (id, entry) in &self.entries {
            if !matches(&entry.series) {
                continue;
            }
            ensure!(
                result.len() < max_series,
                "query series limit exceeded ({max_series})"
            );
            let mut points = Vec::new();
            let mut push = |time, value: f64| -> Result<()> {
                if time >= start && time < end {
                    ensure!(total < max_points, "query point limit exceeded");
                    ensure!(
                        points.last().is_none_or(|(previous, _)| *previous < time),
                        "non-increasing stored points"
                    );
                    points.push((time, value));
                    total += 1;
                }
                Ok(())
            };
            for item in self.chunks.range(key(*id, start)..=key(*id, u64::MAX)) {
                scanned += 1;
                ensure!(scanned <= 100_000, "query block scan limit exceeded");
                let (key, frame) = item.into_inner()?;
                let raw = unpack(&frame, BLOCK_BATCHES * 16)?;
                ensure!(!raw.is_empty(), "empty data block");
                let mut last = None;
                let mut first = 0;
                for (time, value) in decode(&raw) {
                    if last.is_none() {
                        first = time;
                    }
                    ensure!(
                        last.is_none_or(|previous| previous < time),
                        "invalid block ordering"
                    );
                    last = Some(time);
                    push(time, value)?;
                }
                ensure!(last == Some(pair(&key)?.1), "block end mismatch");
                if first >= end || last.is_some_and(|time| time >= end) {
                    break;
                }
            }
            for (time, value) in self.heads.get(id).into_iter().flatten() {
                push(*time, *value)?;
            }
            result.push((entry.series.clone(), points));
        }
        Ok(result)
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({"series": self.entries.len(), "max_series": self.max_series,
            "head_points": self.heads.values().map(Vec::len).sum::<usize>(),
            "pending_batches": self.pending_times.len(), "last_timestamp_ms": self.state.last,
            "cutoff_ms": self.state.cutoff, "fenced": self.fenced,
            "kv_cache_bytes": self.db.cache_size(), "kv_write_buffer_bytes": self.db.write_buffer_size()})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_and_pending_float_bits_survive_reopen() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("data");
        let values = [
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0002),
        ];
        let mut store = Store::open(&path, 10)?;
        for time in 0..126 {
            store.append(
                time,
                &[Sample {
                    series: Series {
                        metric: "m".into(),
                        labels: BTreeMap::new(),
                    },
                    value: values[time as usize % values.len()],
                }],
            )?;
        }
        drop(store);
        let store = Store::open(&path, 10)?;
        assert_eq!(
            store.heads[&0]
                .iter()
                .map(|(_, value)| value.to_bits())
                .collect::<Vec<_>>(),
            values.map(f64::to_bits)
        );
        let frame = store
            .chunks
            .get(key(0, 119))?
            .context("missing sealed block")?;
        let raw = unpack(&frame, 120 * 16)?;
        assert_eq!(
            decode(&raw)
                .map(|(time, value)| (time, value.to_bits()))
                .collect::<Vec<_>>(),
            (0..120)
                .map(|time| (time, values[time as usize % values.len()].to_bits()))
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn frames_preserve_float_bits_and_reject_corruption() -> Result<()> {
        let values = [
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0002),
        ];
        let mut frame = encode(
            values
                .into_iter()
                .enumerate()
                .map(|(id, value)| (id as u64, value)),
        )?;
        let raw = unpack(&frame, 96)?;
        assert_eq!(
            decode(&raw)
                .map(|(_, value)| value.to_bits())
                .collect::<Vec<_>>(),
            values.map(f64::to_bits)
        );
        assert!(unpack(&frame, 80).is_err());
        frame[12] ^= 1;
        assert!(unpack(&frame, 96).is_err());
        Ok(())
    }

    #[test]
    fn missing_pending_or_sealed_acknowledged_tail_is_an_error() -> Result<()> {
        for rounds in [1, 120] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("data");
            let mut store = Store::open(&path, 10)?;
            let sample = Sample {
                series: Series {
                    metric: "m".into(),
                    labels: BTreeMap::new(),
                },
                value: -0.0,
            };
            for time in 0..rounds {
                store.append(time, std::slice::from_ref(&sample))?;
            }
            if rounds == 1 {
                store.pending.remove(0_u64.to_be_bytes())?;
            } else {
                store.chunks.remove(key(0, rounds - 1))?;
            }
            store.db.persist(PersistMode::SyncAll)?;
            drop(store);
            assert!(Store::open(&path, 10).is_err());
        }
        Ok(())
    }
}
