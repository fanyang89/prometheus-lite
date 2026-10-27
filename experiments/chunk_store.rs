//! Fixed-catalog, single-writer experiment. Not a general-purpose TSDB or public API.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use serde::{Deserialize, Serialize};

const MIB: u64 = 1024 * 1024;
const MAGIC: &[u8; 8] = b"PLCH0001";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Series {
    pub metric: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    series: Vec<Series>,
    chunk_points: usize,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct State {
    last: Option<u64>,
    cutoff: u64,
}

pub struct ChunkStore {
    db: Database,
    meta: Keyspace,
    chunks: Keyspace,
    pending: Keyspace,
    manifest: Manifest,
    state: State,
    times: Vec<u64>,
    heads: Vec<Vec<f64>>,
    fenced: bool,
}

fn database(path: &Path) -> Result<(Database, Keyspace, Keyspace, Keyspace)> {
    let db = Database::builder(path)
        .cache_size(32 * MIB)
        .max_journaling_size(64 * MIB)
        .worker_threads(2)
        .open()?;
    let options = || KeyspaceCreateOptions::default().max_memtable_size(8 * MIB);
    let meta = db.keyspace("meta", options)?;
    let chunks = db.keyspace("chunks", options)?;
    let pending = db.keyspace("pending", options)?;
    Ok((db, meta, chunks, pending))
}

fn validate_manifest(manifest: &Manifest) -> Result<()> {
    ensure!(manifest.version == 1, "unsupported storage version");
    ensure!(
        (1..=100_000).contains(&manifest.series.len()),
        "invalid catalog size"
    );
    ensure!(
        (1..=4096).contains(&manifest.chunk_points),
        "invalid chunk capacity"
    );
    ensure!(
        manifest.series.len() * manifest.chunk_points * 8 <= 32 * MIB as usize,
        "active heads exceed the experiment's 32 MiB limit"
    );
    let mut identities = HashSet::new();
    for series in &manifest.series {
        ensure!(
            !series.metric.is_empty() && !series.labels.contains_key("__name__"),
            "invalid series identity"
        );
        ensure!(
            identities.insert(serde_json::to_vec(series)?),
            "duplicate series identity"
        );
    }
    Ok(())
}

fn pack(raw: &[u8]) -> Result<Vec<u8>> {
    let mut frame = Vec::with_capacity(raw.len() + 16);
    frame.extend_from_slice(MAGIC);
    frame.extend_from_slice(&u32::try_from(raw.len())?.to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(raw).to_le_bytes());
    frame.extend_from_slice(&zstd::bulk::compress(raw, 1)?);
    Ok(frame)
}

fn unpack(frame: &[u8], limit: usize) -> Result<Vec<u8>> {
    ensure!(
        frame.len() >= 16 && &frame[..8] == MAGIC,
        "invalid chunk frame"
    );
    let len = u32::from_le_bytes(frame[8..12].try_into()?) as usize;
    ensure!(len <= limit, "chunk decompression limit exceeded");
    let checksum = u32::from_le_bytes(frame[12..16].try_into()?);
    let raw = zstd::bulk::decompress(&frame[16..], len)?;
    ensure!(
        raw.len() == len && crc32fast::hash(&raw) == checksum,
        "chunk checksum/length mismatch"
    );
    Ok(raw)
}

fn chunk_key(id: usize, end: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&(id as u64).to_be_bytes());
    key[8..].copy_from_slice(&end.to_be_bytes());
    key
}

impl ChunkStore {
    pub fn create(path: &Path, series: Vec<Series>, chunk_points: usize) -> Result<Self> {
        let manifest = Manifest {
            version: 1,
            series,
            chunk_points,
        };
        validate_manifest(&manifest)?;
        ensure!(
            !path.exists(),
            "refusing to overwrite an existing database path"
        );
        let (db, meta, chunks, pending) = database(path)?;
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&meta, "manifest", serde_json::to_vec(&manifest)?);
        batch.insert(&meta, "state", serde_json::to_vec(&State::default())?);
        batch.commit()?;
        Self::load(db, meta, chunks, pending, manifest)
    }

    pub fn open(path: &Path) -> Result<Self> {
        ensure!(path.is_dir(), "database does not exist");
        let (db, meta, chunks, pending) = database(path)?;
        let manifest = serde_json::from_slice(&meta.get("manifest")?.context("missing manifest")?)?;
        validate_manifest(&manifest)?;
        Self::load(db, meta, chunks, pending, manifest)
    }

    fn load(
        db: Database,
        meta: Keyspace,
        chunks: Keyspace,
        pending: Keyspace,
        manifest: Manifest,
    ) -> Result<Self> {
        let state: State = serde_json::from_slice(&meta.get("state")?.context("missing state")?)?;
        let heads = (0..manifest.series.len())
            .map(|_| Vec::with_capacity(manifest.chunk_points))
            .collect();
        let mut store = Self {
            db,
            meta,
            chunks,
            pending,
            manifest,
            state,
            times: Vec::new(),
            heads,
            fenced: false,
        };
        // At most chunk_points-1 durable scrape records need replay, not the full history.
        for item in store.pending.iter() {
            let (key, value) = item.into_inner()?;
            ensure!(
                key.len() == 8 && store.times.len() < store.manifest.chunk_points - 1,
                "invalid pending record count/key"
            );
            let time = u64::from_be_bytes(key.as_ref().try_into()?);
            ensure!(
                time >= store.state.cutoff && store.state.last.is_some_and(|last| time <= last),
                "invalid pending timestamp"
            );
            ensure!(
                store.times.last().is_none_or(|previous| time > *previous),
                "pending records out of order"
            );
            let raw = unpack(&value, store.heads.len() * 8)?;
            ensure!(
                raw.len() == store.heads.len() * 8,
                "pending series count mismatch"
            );
            for (head, bytes) in store.heads.iter_mut().zip(raw.as_chunks::<8>().0) {
                head.push(f64::from_bits(u64::from_le_bytes(*bytes)));
            }
            store.times.push(time);
        }
        ensure!(
            store
                .times
                .last()
                .is_none_or(|time| Some(*time) == store.state.last),
            "pending tail disagrees with state"
        );
        if store.times.is_empty()
            && let Some(last) = store.state.last.filter(|last| *last >= store.state.cutoff)
        {
            ensure!(
                store.chunks.contains_key(chunk_key(0, last))?,
                "acknowledged tail has neither pending nor sealed data"
            );
        }
        Ok(store)
    }

    pub fn catalog(&self) -> &[Series] {
        &self.manifest.series
    }
    pub fn cutoff(&self) -> u64 {
        self.state.cutoff
    }

    pub fn append(&mut self, time: u64, values: &[f64]) -> Result<()> {
        ensure!(
            !self.fenced,
            "store fenced after failed commit; reopen required"
        );
        ensure!(
            values.len() == self.heads.len(),
            "scrape must cover the fixed catalog"
        );
        ensure!(
            time < u64::MAX
                && time >= self.state.cutoff
                && self.state.last.is_none_or(|last| time > last),
            "timestamp must increase and not precede retention"
        );
        let sealing = self.times.len() + 1 == self.manifest.chunk_points;
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        if sealing {
            for (id, value) in values.iter().enumerate() {
                let mut raw = Vec::with_capacity(self.manifest.chunk_points * 16);
                for (time, value) in self
                    .times
                    .iter()
                    .zip(&self.heads[id])
                    .chain(std::iter::once((&time, value)))
                {
                    raw.extend_from_slice(&time.to_le_bytes());
                    raw.extend_from_slice(&value.to_bits().to_le_bytes());
                }
                batch.insert(&self.chunks, chunk_key(id, time), pack(&raw)?);
            }
            for time in &self.times {
                batch.remove(&self.pending, time.to_be_bytes());
            }
        } else {
            let raw = values
                .iter()
                .flat_map(|value| value.to_bits().to_le_bytes())
                .collect::<Vec<_>>();
            batch.insert(&self.pending, time.to_be_bytes(), pack(&raw)?);
        }
        let mut state = self.state.clone();
        state.last = Some(time);
        batch.insert(&self.meta, "state", serde_json::to_vec(&state)?);
        if let Err(error) = batch.commit() {
            self.fenced = true;
            return Err(error.into());
        }
        self.state = state;
        if sealing {
            self.times.clear();
            for head in &mut self.heads {
                head.clear();
            }
        } else {
            self.times.push(time);
            for (head, value) in self.heads.iter_mut().zip(values) {
                head.push(*value);
            }
        }
        Ok(())
    }

    /// Half-open query range. Only one series is materialized; max_points is a hard result cap.
    pub fn select(
        &self,
        id: usize,
        start: u64,
        end: u64,
        max_points: usize,
    ) -> Result<Vec<(u64, f64)>> {
        ensure!(
            !self.fenced && id < self.heads.len() && start < end,
            "invalid read/fenced store"
        );
        let start = start.max(self.state.cutoff);
        if start >= end {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut push = |time: u64, value: f64| -> Result<()> {
            if time >= start && time < end {
                ensure!(out.len() < max_points, "query result point limit exceeded");
                ensure!(
                    out.last().is_none_or(|(previous, _)| time > *previous),
                    "non-increasing stored points"
                );
                out.push((time, value));
            }
            Ok(())
        };
        for item in self
            .chunks
            .range(chunk_key(id, start)..=chunk_key(id, u64::MAX))
        {
            let (key, frame) = item.into_inner()?;
            let raw = unpack(&frame, self.manifest.chunk_points * 16)?;
            ensure!(
                !raw.is_empty() && raw.len().is_multiple_of(16),
                "invalid point block length"
            );
            let mut last = None;
            let first = u64::from_le_bytes(raw[..8].try_into()?);
            for point in raw.as_chunks::<16>().0 {
                let time = u64::from_le_bytes(point[..8].try_into()?);
                ensure!(
                    last.is_none_or(|previous| time > previous),
                    "invalid block ordering"
                );
                last = Some(time);
                push(
                    time,
                    f64::from_bits(u64::from_le_bytes(point[8..].try_into()?)),
                )?;
            }
            ensure!(
                key.len() == 16 && last == Some(u64::from_be_bytes(key[8..].try_into()?)),
                "chunk key/end mismatch"
            );
            if first >= end {
                break;
            }
        }
        for (time, value) in self.times.iter().zip(&self.heads[id]) {
            push(*time, *value)?;
        }
        Ok(out)
    }

    /// Persist visibility first; physical cleanup is restartable and bounded per write batch.
    pub fn retain_from(&mut self, cutoff: u64) -> Result<usize> {
        ensure!(
            !self.fenced && cutoff >= self.state.cutoff,
            "retention cannot move backwards"
        );
        let mut state = self.state.clone();
        state.cutoff = cutoff;
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&self.meta, "state", serde_json::to_vec(&state)?);
        for time in &self.times {
            if *time < cutoff {
                batch.remove(&self.pending, time.to_be_bytes());
            }
        }
        if let Err(error) = batch.commit() {
            self.fenced = true;
            return Err(error.into());
        }
        let drop_count = self.times.partition_point(|time| *time < cutoff);
        self.times.drain(..drop_count);
        for head in &mut self.heads {
            head.drain(..drop_count);
        }
        self.state = state;
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        let mut removed = 0;
        for item in self.chunks.iter() {
            let key = item.key()?;
            ensure!(key.len() == 16, "invalid chunk key");
            if u64::from_be_bytes(key[8..].try_into()?) < cutoff {
                batch.remove(&self.chunks, key);
                removed += 1;
                if batch.len() == 1024 {
                    if let Err(error) = batch.commit() {
                        self.fenced = true;
                        return Err(error.into());
                    }
                    batch = self.db.batch().durability(Some(PersistMode::SyncAll));
                }
            }
        }
        if let Err(error) = batch.commit() {
            self.fenced = true;
            return Err(error.into());
        }
        Ok(removed)
    }

    pub fn checkpoint(&self, compact: bool) -> Result<()> {
        ensure!(!self.fenced, "store fenced; reopen required");
        for keyspace in [&self.meta, &self.pending, &self.chunks] {
            keyspace.rotate_memtable_and_wait()?;
            if compact {
                keyspace.major_compact()?;
            }
        }
        self.db.persist(PersistMode::SyncAll)?;
        Ok(())
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({"head_rounds": self.times.len(), "last_timestamp": self.state.last,
            "cutoff": self.state.cutoff, "kv_cache_usage_bytes": self.db.cache_size(),
            "kv_write_buffer_bytes": self.db.write_buffer_size(), "journals": self.db.journal_count(),
            "active_compactions": self.db.active_compactions(), "compactions_completed": self.db.compactions_completed()})
    }
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    #[test]
    fn framing_rejects_corruption_and_oversized_payloads() -> Result<()> {
        let raw = b"repeated repeated repeated repeated";
        let frame = pack(raw)?;
        ensure!(unpack(&frame, raw.len())? == raw);
        ensure!(unpack(&frame, raw.len() - 1).is_err());
        let mut bad = frame.clone();
        bad[12] ^= 1;
        ensure!(unpack(&bad, raw.len()).is_err());
        ensure!(unpack(&frame[..frame.len() - 1], raw.len()).is_err());
        Ok(())
    }

    #[test]
    fn missing_pending_tail_and_corrupt_blocks_are_not_silently_accepted() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("pending");
        let catalog = vec![Series {
            metric: "m".into(),
            labels: BTreeMap::new(),
        }];
        let mut store = ChunkStore::create(&path, catalog.clone(), 3)?;
        store.append(1, &[42.0])?;
        store.pending.remove(1_u64.to_be_bytes())?;
        store.db.persist(PersistMode::SyncAll)?;
        drop(store);
        ensure!(ChunkStore::open(&path).is_err());

        let mut store = ChunkStore::create(&root.path().join("sealed"), catalog, 1)?;
        store.append(1, &[42.0])?;
        let key = chunk_key(0, 1);
        let mut frame = store.chunks.get(key)?.unwrap().to_vec();
        frame[12] ^= 1;
        store.chunks.insert(key, frame)?;
        ensure!(store.select(0, 0, 2, 10).is_err());
        Ok(())
    }
}
