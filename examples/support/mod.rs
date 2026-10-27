//! Shared measurements and deterministic samples for the engine probes.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::Result;

pub fn metric(id: usize) -> &'static str {
    match id % 4 {
        0 | 1 => "requests_total",
        2 => "temperature",
        _ => "noise",
    }
}

pub fn value(id: usize, round: usize) -> f64 {
    match id % 4 {
        // Daily resets at the default 30-second interval.
        0 | 1 => ((round % 2_880) * (id % 17 + 1)) as f64,
        2 => 20.0 + (round as f64 / 30.0 + id as f64).sin() * 10.0,
        _ => {
            // Include deterministic high-entropy gauges, not only compressible counters.
            let mut bits = (id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ round as u64;
            bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((bits ^ (bits >> 31)) >> 11) as f64 / (1_u64 << 53) as f64
        }
    }
}

pub fn directory_bytes(path: &Path) -> Result<(u64, u64)> {
    let mut logical = 0;
    let mut allocated = 0;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        // Compaction can atomically remove files during sampling.
        let meta = match entry.metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if meta.is_dir() {
            match directory_bytes(&entry.path()) {
                Ok((child_logical, child_allocated)) => {
                    logical += child_logical;
                    allocated += child_allocated;
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {}
                Err(error) => return Err(error),
            }
        } else {
            logical += meta.len();
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                allocated += meta.blocks() * 512;
            }
            #[cfg(not(unix))]
            {
                allocated += meta.len();
            }
        }
    }
    Ok((logical, allocated))
}

pub fn process_memory() -> BTreeMap<String, u64> {
    // Includes resident mmap pages, but not all system page cache.
    fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let (key, rest) = line.split_once(':')?;
            if !["VmRSS", "VmHWM", "RssAnon", "RssFile"].contains(&key) {
                return None;
            }
            Some((
                format!("{key}_bytes"),
                rest.split_whitespace().next()?.parse::<u64>().ok()? * 1024,
            ))
        })
        .collect()
}
