//! DSH-517 rail map: `GET /api/v1/map`, a behavioral twin of the Spring `ssafy.a508.logcollector.map`
//! package (DSH-514): same configuration (`oht.map.*` / `OHT_MAP_*`), same converter (`smat2022@2`), same
//! RailMap JSON bytes (Jackson record order and number text), same errors (404 MAP_NOT_CONFIGURED,
//! 503 MAP_UNAVAILABLE / MAP_INVALID), `Cache-Control: no-store` on every response.
//!
//! ```ignore
//! let app = axum::Router::new().merge(oht_map::router(oht_map::MapState::from_env()?));
//! ```

pub mod config;
pub mod java;
pub mod json;
pub mod model;
pub mod service;
pub mod smat2022;
pub mod xlsx;
mod xml;

use std::path::Path;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

pub use config::MapProperties;
pub use model::RailMap;
pub use service::{Clock, Loaded, MapService, MapUnavailable};
pub use smat2022::Smat2022Converter;

/// Why a conversion failed (`MapFormatException` / `IOException` / an unchecked exception in Java).
#[derive(Debug)]
pub enum ConvertError {
    /// Required sheet or column missing, broken reference, not a number... (503 MAP_INVALID, cached per file).
    /// The message holds sheet, column and row numbers only, never cell values.
    Format(String),
    /// Reading failed, maybe temporarily (503 MAP_UNAVAILABLE, retried on the next request).
    Io(std::io::Error),
    /// Unexpected failure (503 MAP_INVALID "rail map file could not be converted", retried).
    Runtime(String),
}

/// Map file -> [`RailMap`]. Another site format would be another implementation chosen by `oht.map.format`.
pub trait MapConverter: Send + Sync {
    /// The `oht.map.format` value, e.g. `smat2022`.
    fn format(&self) -> &str;
    /// Name and version for `source.converter`; bumped when the output changes.
    fn version(&self) -> String;
    /// The map with assumptions and warnings; `source` is left `None` (the service fills it).
    fn convert(&self, file: &Path, max_entry_bytes: u64) -> Result<RailMap, ConvertError>;
}

/// Shared state of the map router.
#[derive(Clone)]
pub struct MapState {
    service: Arc<MapService>,
}

impl MapState {
    /// `MapConfig`: picks the converter named by `props.format` (only `smat2022` exists).
    pub fn new(props: MapProperties) -> Result<MapState, String> {
        let clock: Clock = Arc::new(oht_core::time::Instant::now);
        Self::with_clock(props, clock)
    }

    pub fn with_clock(props: MapProperties, clock: Clock) -> Result<MapState, String> {
        let converters: Vec<Box<dyn MapConverter>> = vec![Box::new(Smat2022Converter)];
        let names: Vec<String> = converters.iter().map(|c| c.format().to_string()).collect();
        let converter = converters
            .into_iter()
            .find(|c| c.format() == props.format)
            .ok_or_else(|| format!("oht.map.format must be one of [{}]", names.join(", ")))?;
        Ok(MapState { service: Arc::new(MapService::new(props, converter, clock)) })
    }

    /// Configuration from `OHT_MAP_PATH`, `OHT_MAP_FORMAT`, `OHT_MAP_MAX_FILE_BYTES`, `OHT_MAP_MAX_ENTRY_BYTES`.
    pub fn from_env() -> Result<MapState, String> {
        Self::new(MapProperties::from_env()?)
    }

    pub fn service(&self) -> &Arc<MapService> {
        &self.service
    }
}

/// `GET /api/v1/map` (HEAD is answered by axum from the same handler).
pub fn router(state: MapState) -> Router {
    Router::new().route("/api/v1/map", get(get_map)).with_state(state)
}

async fn get_map(State(state): State<MapState>) -> Response {
    let service = state.service.clone();
    match tokio::task::spawn_blocking(move || service.current()).await {
        Ok(Ok(loaded)) => json_response(StatusCode::OK, loaded.json),
        Ok(Err(e)) => {
            let status = StatusCode::from_u16(e.status()).expect("status");
            json_response(status, model::error_json(e.code, &e.message).into())
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn json_response(status: StatusCode, body: axum::body::Bytes) -> Response {
    let mut r = (status, body).into_response();
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    r
}
