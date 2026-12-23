//! `http_server_requests_*` like Spring MVC's server observation, and the `/actuator/prometheus` route.
//!
//! Install with `Router::layer(axum::middleware::from_fn(track))` after the routes (so `MatchedPath` is set) and
//! `.route("/actuator/prometheus", get(prometheus))`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use axum::body::Body;
use axum::extract::{MatchedPath, Request};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::{gauge, histogram, GaugeFamily, HistogramFamily, SECONDS_TO_30};

struct Families {
    requests: HistogramFamily,
    active: GaugeFamily,
    /// Requests in progress per (method, uri); the gauge reads the counter.
    active_counts: Mutex<HashMap<(String, String), Arc<AtomicI64>>>,
}

fn families() -> &'static Families {
    static F: OnceLock<Families> = OnceLock::new();
    F.get_or_init(|| Families {
        requests: histogram("http_server_requests_seconds", "Duration of HTTP server request handling",
                            &["method", "uri", "status", "outcome"], &SECONDS_TO_30),
        active: gauge("http_server_requests_active_seconds_gcount", "HTTP server requests in progress", &["method", "uri"]),
        active_counts: Mutex::new(HashMap::new()),
    })
}

/// Registers the families so `/actuator/prometheus` lists them before the first request.
pub fn init() {
    families();
}

fn outcome(status: StatusCode) -> &'static str {
    match status.as_u16() {
        100..=199 => "INFORMATIONAL",
        200..=299 => "SUCCESS",
        300..=399 => "REDIRECTION",
        400..=499 => "CLIENT_ERROR",
        _ => "SERVER_ERROR",
    }
}

fn active_counter(method: &str, uri: &str) -> Arc<AtomicI64> {
    let f = families();
    let mut map = f.active_counts.lock().unwrap();
    if let Some(c) = map.get(&(method.to_string(), uri.to_string())) {
        return c.clone();
    }
    let c = Arc::new(AtomicI64::new(0));
    let read = c.clone();
    f.active.with_fn(&[method, uri], move || read.load(Ordering::Relaxed) as f64);
    map.insert((method.to_string(), uri.to_string()), c.clone());
    c
}

pub async fn track(req: Request, next: Next) -> Response {
    let method = req.method().as_str().to_string();
    let uri = req.extensions().get::<MatchedPath>().map(|p| p.as_str().to_string()).unwrap_or_else(|| "UNKNOWN".into());
    let active = active_counter(&method, &uri);
    active.fetch_add(1, Ordering::Relaxed);
    let t0 = Instant::now();
    let response = next.run(req).await;
    active.fetch_sub(1, Ordering::Relaxed);
    let status = response.status();
    families().requests.with(&[&method, &uri, status.as_str(), outcome(status)]).observe(t0.elapsed().as_secs_f64());
    response
}

/// `GET /actuator/prometheus`: the registry as Prometheus text (process gauges are sampled here).
pub async fn prometheus() -> Response {
    crate::process::sample();
    let body = crate::render();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        Body::from(body),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    #[tokio::test]
    async fn records_route_template_status_and_active_count() {
        let app = Router::new()
            .route("/api/v1/logs/{id}", get(|| async { (StatusCode::NOT_FOUND, "no") }))
            .route("/actuator/prometheus", get(prometheus))
            .layer(axum::middleware::from_fn(track));
        let r = app.clone().oneshot(Request::get("/api/v1/logs/7").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = app.clone().oneshot(Request::get("/nope").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = app.oneshot(Request::get("/actuator/prometheus").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let text = String::from_utf8(axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
        assert!(text.contains("http_server_requests_seconds_count{method=\"GET\",uri=\"/api/v1/logs/{id}\",status=\"404\",outcome=\"CLIENT_ERROR\"} 1"), "{text}");
        assert!(text.contains("uri=\"UNKNOWN\",status=\"404\""), "{text}");
        assert!(text.contains("http_server_requests_active_seconds_gcount{method=\"GET\",uri=\"/api/v1/logs/{id}\"} 0"), "{text}");
        assert!(text.contains("# TYPE http_server_requests_seconds histogram"), "{text}");
        assert!(!text.contains("internal"), "{text}");
    }
}
