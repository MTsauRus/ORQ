//! `LinkLengths` / `MapLinkLengths`: rail map link lengths for the D1 rule. `None` = map unavailable, the fallback
//! rule ("remainMm present and >= 0") applies.
//!
//! Java checks `MapService.current()` on the hub thread every 30 s. Here a separate task does the check (the
//! conversion is blocking file work) and hands a new table to the hub through a watch channel, so a map reload
//! never delays deltas.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use oht_map::MapService;
use tokio::sync::watch;

/// (from, to) -> length in mm.
pub type Links = Option<Arc<HashMap<u64, i32>>>;

pub fn key(from: i32, to: i32) -> u64 {
    ((from as u32 as u64) << 32) | to as u32 as u64
}

/// A fixed table (tests, map snapshot).
pub fn of(lengths: impl IntoIterator<Item = (i32, i32, i32)>) -> Links {
    Some(Arc::new(lengths.into_iter().map(|(f, t, len)| (key(f, t), len)).collect()))
}

pub const REFRESH: Duration = Duration::from_secs(30);

/// Checks the map now and every `refresh`; rebuilds the table only when the map object changed.
pub fn spawn_refresh(maps: Arc<MapService>, refresh: Duration, tx: watch::Sender<Links>) {
    tokio::spawn(async move {
        let mut source: Option<Arc<oht_map::RailMap>> = None;
        let mut last_problem: Option<String> = None;
        let mut tick = tokio::time::interval(refresh);
        loop {
            tick.tick().await;
            let m = maps.clone();
            let current = match tokio::task::spawn_blocking(move || m.current()).await {
                Ok(r) => r.map_err(|e| e.code.to_string()),
                Err(_) => Err("JoinError".to_string()),
            };
            match current {
                Ok(loaded) => {
                    if !source.as_ref().is_some_and(|s| Arc::ptr_eq(s, &loaded.map)) {
                        let table: HashMap<u64, i32> = loaded.map.links.iter().map(|l| (key(l.from, l.to), l.length)).collect();
                        oht_metrics::info!("live: rail map link lengths loaded ({} links) — D1 rule uses link length", table.len());
                        source = Some(loaded.map.clone());
                        if tx.send(Some(Arc::new(table))).is_err() {
                            return;
                        }
                    }
                    last_problem = None;
                }
                Err(problem) => {
                    if last_problem.as_deref() != Some(problem.as_str()) {
                        oht_metrics::warn!("live: rail map not available ({problem}) — D1 falls back to 'remainMm present'");
                    }
                    last_problem = Some(problem);
                    if source.take().is_some() && tx.send(None).is_err() {
                        return;
                    }
                    if tx.is_closed() {
                        return;
                    }
                }
            }
        }
    });
}
