//! `MapService`: converts the configured map file on the first request and keeps the result in memory;
//! a change of file size or modification time converts again. Nothing is written to disk (confidential).
//! A format error is cached for the same file too; other failures are retried on the next request.

use std::fs;
use std::io::Read;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use oht_core::time::Instant;
use sha2::{Digest, Sha256};

use crate::config::MapProperties;
use crate::model::{RailMap, Source};
use crate::{ConvertError, MapConverter};

pub const MAP_NOT_CONFIGURED: &str = "MAP_NOT_CONFIGURED";
pub const MAP_UNAVAILABLE: &str = "MAP_UNAVAILABLE";
pub const MAP_INVALID: &str = "MAP_INVALID";

/// `MapUnavailableException`: `code` is the response `error`. The message never holds a server path or map values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapUnavailable {
    pub code: &'static str,
    pub message: String,
}

impl MapUnavailable {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        MapUnavailable { code, message: message.into() }
    }

    /// 404 for MAP_NOT_CONFIGURED, 503 otherwise (`MapExceptionHandler`).
    pub fn status(&self) -> u16 {
        if self.code == MAP_NOT_CONFIGURED {
            404
        } else {
            503
        }
    }
}

/// The current map and its serialized JSON (the response body).
#[derive(Clone, Debug)]
pub struct Loaded {
    pub map: Arc<RailMap>,
    pub json: Bytes,
}

pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

#[derive(Clone, Debug, PartialEq)]
struct Stamp {
    path: PathBuf,
    size: u64,
    modified: Option<SystemTime>,
}

#[derive(Default)]
struct Cache {
    stamp: Option<Stamp>,
    map: Option<Loaded>,
    failure: Option<MapUnavailable>,
}

pub struct MapService {
    props: MapProperties,
    converter: Box<dyn MapConverter>,
    clock: Clock,
    cache: Mutex<Cache>,
}

impl MapService {
    pub fn new(props: MapProperties, converter: Box<dyn MapConverter>, clock: Clock) -> MapService {
        MapService { props, converter, clock, cache: Mutex::new(Cache::default()) }
    }

    pub fn props(&self) -> &MapProperties {
        &self.props
    }

    /// `MapService.current()` (synchronized). Blocking: reads and converts the file when it changed.
    pub fn current(&self) -> Result<Loaded, MapUnavailable> {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let Some(path) = self.props.path.as_deref() else {
            return Err(MapUnavailable::new(MAP_NOT_CONFIGURED, "rail map file is not configured (oht.map.path)"));
        };
        let meta = match fs::metadata(path) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("rail map file is not readable: {} ({:?})", file_name(path), e.kind());
                return Err(MapUnavailable::new(MAP_UNAVAILABLE, "rail map file is not readable"));
            }
        };
        if !meta.is_file() {
            return Err(MapUnavailable::new(MAP_UNAVAILABLE, "rail map path is not a regular file"));
        }
        if meta.len() > self.props.max_file_bytes {
            return Err(MapUnavailable::new(MAP_UNAVAILABLE, "rail map file exceeds oht.map.max-file-bytes"));
        }
        let modified = meta.modified().ok();
        let now = Stamp { path: path.to_path_buf(), size: meta.len(), modified };
        if cache.stamp.as_ref() == Some(&now) {
            if let Some(f) = &cache.failure {
                return Err(f.clone());
            }
            if let Some(m) = &cache.map {
                return Ok(m.clone());
            }
        }
        // The stamp is kept only once the outcome (map or format error) is settled; other failures retry.
        *cache = Cache::default();
        let sha = match sha256_prefix(path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("rail map file is not readable: {} ({:?})", file_name(path), e.kind());
                return Err(MapUnavailable::new(MAP_UNAVAILABLE, "rail map file is not readable"));
            }
        };
        let converted = catch_unwind(AssertUnwindSafe(|| self.converter.convert(path, self.props.max_entry_bytes)));
        match converted {
            Ok(Ok(c)) => {
                let source = Source {
                    format: self.converter.format().to_string(),
                    converter: self.converter.version(),
                    file_name: file_name(path),
                    file_bytes: meta.len() as i64,
                    modified_at: instant(modified.unwrap_or(UNIX_EPOCH)),
                    sha256: sha,
                    loaded_at: (self.clock)(),
                };
                let map = RailMap { source: Some(source), ..c };
                let json = Bytes::from(map.to_json());
                eprintln!("rail map loaded with {}: {} warning kinds", self.converter.version(), map.warnings.len());
                let loaded = Loaded { map: Arc::new(map), json };
                cache.map = Some(loaded.clone());
                cache.stamp = Some(now);
                Ok(loaded)
            }
            Ok(Err(ConvertError::Format(message))) => {
                eprintln!("rail map file is invalid: {message}");
                let failure = MapUnavailable::new(MAP_INVALID, message);
                cache.failure = Some(failure.clone());
                cache.stamp = Some(now);
                Err(failure)
            }
            Ok(Err(ConvertError::Io(e))) => {
                eprintln!("rail map file is not readable: {} ({:?})", file_name(path), e.kind());
                Err(MapUnavailable::new(MAP_UNAVAILABLE, "rail map file is not readable"))
            }
            Ok(Err(ConvertError::Runtime(what))) => {
                eprintln!("rail map conversion failed: {what}");
                Err(MapUnavailable::new(MAP_INVALID, "rail map file could not be converted"))
            }
            Err(_) => {
                eprintln!("rail map conversion failed: panic");
                Err(MapUnavailable::new(MAP_INVALID, "rail map file could not be converted"))
            }
        }
    }
}

/// `path.getFileName().toString()`.
fn file_name(path: &Path) -> String {
    path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

/// First 16 hex chars of the file's SHA-256.
fn sha256_prefix(path: &Path) -> std::io::Result<String> {
    let mut f = fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    let d = h.finalize();
    Ok(d.iter().take(8).map(|b| format!("{b:02x}")).collect())
}

/// `FileTime.toInstant()`.
pub fn instant(t: SystemTime) -> Instant {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => Instant { secs: d.as_secs() as i64, nanos: d.subsec_nanos() },
        Err(e) => {
            let d = e.duration();
            if d.subsec_nanos() == 0 {
                Instant { secs: -(d.as_secs() as i64), nanos: 0 }
            } else {
                Instant { secs: -(d.as_secs() as i64) - 1, nanos: 1_000_000_000 - d.subsec_nanos() }
            }
        }
    }
}
