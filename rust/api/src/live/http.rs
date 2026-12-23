//! `LiveController` (contract v0.2 §3 · §4): `GET /api/v1/live/snapshot` and `GET /api/v1/live/stream` (SSE:
//! delta · heartbeat). Errors are `LiveUnavailableException` as `ApiExceptionHandler` writes it: 503,
//! `{"error":code,"message":..}`, `Retry-After` when > 0.
//!
//! A stream body is the first heartbeat, then the hub's broadcast frames as they are (`Bytes` shared by every
//! connection). A receiver that lagged past the ring is a slow client: the stream ends (no resync event).

use std::convert::Infallible;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use serde::Serialize;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::config::LiveProperties;
use super::hub::{snapshot_json, HubShared, LiveHub, Source, Subscription};
use crate::json;

pub const WARMING_UP: &str = "LIVE_WARMING_UP";
pub const UNAVAILABLE: &str = "LIVE_UNAVAILABLE";
pub const BUSY: &str = "LIVE_BUSY";

pub struct LiveApi {
    hub: LiveHub,
    connections: Arc<Semaphore>,
    snapshots: Arc<Semaphore>,
}

impl LiveApi {
    pub fn new(hub: LiveHub, props: &LiveProperties) -> Arc<LiveApi> {
        Arc::new(LiveApi {
            hub,
            connections: Arc::new(Semaphore::new(props.max_connections)),
            snapshots: Arc::new(Semaphore::new(props.max_snapshot_concurrent)),
        })
    }
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    message: &'a str,
}

/// `ApiExceptionHandler.live`.
pub fn unavailable(code: &str, message: &str, retry_after_seconds: u32) -> Response {
    let mut r = Response::new(Body::from(json::to_vec(&ErrorBody { error: code, message })));
    *r.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if retry_after_seconds > 0 {
        h.insert(header::RETRY_AFTER, HeaderValue::from(retry_after_seconds));
    }
    r
}

/// Initial state; only on connect and resync. Never cached (§3-6).
async fn snapshot(State(api): State<Arc<LiveApi>>) -> Response {
    let Ok(_permit) = api.snapshots.try_acquire() else {
        return unavailable(BUSY, "too many concurrent snapshot requests", 1);
    };
    match api.hub.source() {
        Source::WarmingUp => return unavailable(WARMING_UP, "live state is being rebuilt from Kafka; retry shortly", 2),
        Source::Down => return unavailable(UNAVAILABLE, "live Kafka consumption is stalled; state is not trustworthy", 5),
        Source::Disabled => {
            return unavailable(UNAVAILABLE, "live position API is disabled on this instance (oht.live.enabled=false)", 0)
        }
        Source::Ready => {}
    }
    let Some(copy) = api.hub.snapshot().await else {
        return unavailable(UNAVAILABLE, "live hub is shutting down", 0);
    };
    let mut r = Response::new(Body::from(snapshot_json(api.hub.stream_id(), &copy)));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    r
}

/// One stream: holds the connection slot and the gauge count until the body is dropped.
struct Connection {
    first: Option<Bytes>,
    frames: tokio::sync::broadcast::Receiver<Bytes>,
    shared: Arc<HubShared>,
    _slot: OwnedSemaphorePermit,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.shared.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The body: first heartbeat, then broadcast frames until the hub stops or this receiver lagged (slow client).
fn body_stream(conn: Connection) -> impl futures::Stream<Item = Result<Bytes, Infallible>> {
    futures::stream::unfold(conn, |mut c| async move {
        if let Some(f) = c.first.take() {
            return Some((Ok(f), c));
        }
        match c.frames.recv().await {
            Ok(f) => Some((Ok(f), c)),
            Err(RecvError::Lagged(_)) => {
                c.shared.overflow_closed.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(RecvError::Closed) => None,
        }
    })
}

async fn stream(State(api): State<Arc<LiveApi>>) -> Response {
    let Ok(slot) = api.connections.clone().try_acquire_owned() else {
        return unavailable(BUSY, "live stream connection limit reached", 5);
    };
    let Some(Subscription { first, frames }) = api.hub.subscribe().await else {
        return unavailable(UNAVAILABLE, "live stream is shutting down", 0);
    };
    let shared = api.hub.shared.clone();
    shared.connections.fetch_add(1, Ordering::Relaxed);
    let body = body_stream(Connection { first: Some(first), frames, shared, _slot: slot });
    let mut r = Response::new(Body::from_stream(body));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache, no-transform"));
    h.insert("X-Accel-Buffering", HeaderValue::from_static("no"));
    r
}

pub fn router(api: Arc<LiveApi>) -> Router {
    Router::new().route("/api/v1/live/snapshot", get(snapshot)).route("/api/v1/live/stream", get(stream)).with_state(api)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::StreamExt;

    use super::*;

    #[tokio::test]
    async fn a_lagged_stream_ends_after_the_heartbeat_and_counts_overflow() {
        let props = LiveProperties {
            client_queue_size: 2,
            delta_interval: Duration::from_secs(3600),
            heartbeat_interval: Duration::from_secs(3600),
            ..LiveProperties::default()
        };
        let hub = LiveHub::start(&props, tokio::sync::watch::channel(None).1);
        hub.mark_ready();
        let api = LiveApi::new(hub.clone(), &props);
        let slot = api.connections.clone().try_acquire_owned().unwrap();
        let Subscription { first, frames: rx } = hub.subscribe().await.unwrap();
        hub.shared.connections.fetch_add(1, Ordering::Relaxed);
        let body = body_stream(Connection { first: Some(first), frames: rx, shared: hub.shared.clone(), _slot: slot });
        for i in 0..3 {
            let t = oht_core::time::Instant { secs: 1_900_000_000 + i, nanos: 0 };
            let e = oht_core::record::LogEvent {
                schema_version: 1,
                device_id: "OHT-0001".into(),
                source: "run/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl".into(),
                offset: i,
                log_family: None,
                log_type: Some("SIDEA".into()),
                collected_at: t,
                received_at: t,
                event_time: t,
                event_time_source: None,
                level: None,
                event_group: Some("MOT".into()),
                event_name: Some("REACHED".into()),
                data_json: Some(format!("{{\"node\":{}}}", i + 1)),
                parse_status: None,
                parse_error: None,
                raw: String::new(),
            };
            hub.offer(vec![e]).await;
            hub.flush_now().await;
        }
        let out: Vec<Bytes> = body.map(|r| r.unwrap()).collect().await;
        assert_eq!(out.len(), 1, "heartbeat only, then closed without resync-required");
        assert!(out[0].starts_with(b"event:heartbeat
data:"));
        assert_eq!(hub.shared.overflow_closed.load(Ordering::Relaxed), 1);
        assert_eq!(hub.shared.connections.load(Ordering::Relaxed), 0, "slot and gauge released with the body");
        assert_eq!(api.connections.available_permits(), props.max_connections);
        hub.shutdown();
    }
}
