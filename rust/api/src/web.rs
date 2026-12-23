//! HTTP layer: the controllers of the Spring `api` role, `ApiExceptionHandler`, Spring Boot's default error JSON for
//! what the handler does not cover (missing parameter, 404, 405, uncaught exceptions) and the actuator health
//! endpoints the bench and compose files read.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{RawQuery, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use oht_core::time::Instant;
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::sync::{mpsc, Semaphore};

use crate::java;
use crate::json::{self, Inst};
use crate::query::{
    self, content_cursor, search_cursor, DocRequest, DocumentedLogQuery, Invalid, LegacyRequest, LogContextQuery, LogQuery, LogSearch,
    LogSearchParams, LogSearchQuery,
};
use crate::readers::{Failure, ListItem, StoredLog, Store};

pub struct AppState {
    pub store: Store,
    stream_slots: Arc<Semaphore>,
    pub stream_rejected: AtomicU64,
}

pub type Shared = Arc<AppState>;

const MAX_STREAM_CONNECTIONS: usize = 4;

impl AppState {
    pub fn new(store: Store) -> Shared {
        let state = Arc::new(AppState { store, stream_slots: Arc::new(Semaphore::new(MAX_STREAM_CONNECTIONS)), stream_rejected: AtomicU64::new(0) });
        // SRV-216: LogStreamController meters.
        let s = state.clone();
        oht_metrics::gauge("oht_sse_connections", "live stream connections open now", &[])
            .with_fn(&[], move || (MAX_STREAM_CONNECTIONS - s.stream_slots.available_permits()) as f64);
        oht_metrics::gauge("oht_sse_connections_limit", "configured max live stream connections", &[])
            .with_fn(&[], || MAX_STREAM_CONNECTIONS as f64);
        let s = state.clone();
        oht_metrics::counter("oht_sse_rejected", "live stream connections rejected by the limit", &[])
            .with_fn(&[], move || s.stream_rejected.load(Ordering::Relaxed));
        state
    }
}

// ---------- errors ----------

/// Marks a response whose body is Spring Boot's `/error` JSON; [`spring_errors`] fills in the request path.
#[derive(Clone, Copy, Debug)]
struct SpringError(StatusCode);

#[derive(Debug)]
pub enum ApiError {
    BadQuery(String),
    BadBody,
    UnsupportedMedia,
    NotFound(String),
    Store(String),
    /// Spring MVC default handling (`DefaultHandlerExceptionResolver` / uncaught exception → BasicErrorController).
    Spring(StatusCode),
}

impl From<Invalid> for ApiError {
    fn from(e: Invalid) -> Self {
        match e {
            Invalid::Query(m) => ApiError::BadQuery(m),
            Invalid::Body => ApiError::BadBody,
        }
    }
}

impl From<Failure> for ApiError {
    fn from(e: Failure) -> Self {
        match e {
            Failure::Store(m) => ApiError::Store(m),
            Failure::Internal(code) => {
                oht_metrics::error!("request failed with an uncaught exception: {code}");
                ApiError::Spring(StatusCode::INTERNAL_SERVER_ERROR)
            }
        }
    }
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    message: &'a str,
}

fn json_response<T: Serialize + ?Sized>(status: StatusCode, value: &T) -> Response {
    let mut r = Response::new(Body::from(json::to_vec(value)));
    *r.status_mut() = status;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let error = |status, code, message: &str| json_response(status, &ErrorBody { error: code, message });
        match self {
            ApiError::BadQuery(m) => error(StatusCode::BAD_REQUEST, "INVALID_QUERY", &m),
            ApiError::BadBody => error(StatusCode::BAD_REQUEST, "INVALID_QUERY", "request body does not match the JSON search contract"),
            ApiError::UnsupportedMedia => {
                error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE", "Content-Type is not supported for this endpoint")
            }
            ApiError::NotFound(m) => error(StatusCode::NOT_FOUND, "LOG_NOT_FOUND", &m),
            ApiError::Store(m) => {
                oht_metrics::warn!("store unavailable for query: {m}");
                error(StatusCode::SERVICE_UNAVAILABLE, "STORE_UNAVAILABLE", &m)
            }
            ApiError::Spring(status) => {
                let mut r = Response::new(Body::empty());
                *r.status_mut() = status;
                r.extensions_mut().insert(SpringError(status));
                r
            }
        }
    }
}

/// `{"timestamp":"2026-11-03T01:02:03.456+00:00","status":404,"error":"Not Found","path":"/x"}`.
fn spring_error_body(status: StatusCode, path: &str) -> Vec<u8> {
    let now = Instant::now();
    let dt = chrono::DateTime::from_timestamp(now.secs, now.nanos).expect("now");
    let mut m = Map::new();
    m.insert("timestamp".into(), Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.3f+00:00").to_string()));
    m.insert("status".into(), Value::Number(status.as_u16().into()));
    m.insert("error".into(), Value::String(status.canonical_reason().unwrap_or("").into()));
    m.insert("path".into(), Value::String(path.into()));
    json::to_vec(&m)
}

async fn spring_errors(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let mut resp = next.run(req).await;
    if let Some(SpringError(status)) = resp.extensions().get::<SpringError>().copied() {
        *resp.body_mut() = Body::from(spring_error_body(status, &path));
        resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        resp.headers_mut().remove(header::CONTENT_LENGTH);
    }
    resp
}

async fn not_found() -> ApiError {
    ApiError::Spring(StatusCode::NOT_FOUND)
}

async fn method_not_allowed() -> ApiError {
    ApiError::Spring(StatusCode::METHOD_NOT_ALLOWED)
}

type Res = Result<Response, ApiError>;

fn ok<T: Serialize + ?Sized>(value: &T) -> Res {
    Ok(json_response(StatusCode::OK, value))
}

// ---------- request parameters (Servlet semantics) ----------

/// Query parameters in request order, decoded as UTF-8 form data (`+` is a space).
struct QueryParams(Vec<(String, String)>);

impl QueryParams {
    fn parse(raw: Option<String>) -> QueryParams {
        QueryParams(raw.map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect()).unwrap_or_default())
    }
    fn values(&self, name: &str) -> Vec<String> {
        self.0.iter().filter(|(k, _)| k == name).map(|(_, v)| v.clone()).collect()
    }
    /// `@RequestParam String`: several values are joined with commas (String[] → String conversion).
    fn get(&self, name: &str) -> Option<String> {
        let v = self.values(name);
        (!v.is_empty()).then(|| v.join(","))
    }
}

fn require_json(headers: &HeaderMap) -> Result<(), ApiError> {
    let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    let mime = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    if mime == "application/json" {
        Ok(())
    } else {
        Err(ApiError::UnsupportedMedia)
    }
}

// ---------- LogQueryController ----------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LogPage<'a> {
    device_id: Option<&'a str>,
    from: Inst,
    to: Inst,
    limit: i32,
    noise: &'a str,
    count: usize,
    items: &'a [StoredLog],
}

async fn find(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let q = LogQuery::of(p.get("deviceId").as_deref(), p.get("from").as_deref(), p.get("to").as_deref(), p.get("limit").as_deref())?;
    let filter = query::noise(p.get("noise").as_deref())?;
    let items = s.store.find(q.device_id.as_deref(), q.from, q.to, q.limit, filter).await?;
    ok(&LogPage {
        device_id: q.device_id.as_deref(),
        from: Inst(q.from),
        to: Inst(q.to),
        limit: q.limit,
        noise: filter.value(),
        count: items.len(),
        items: &items,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LogSummaryResponse<'a> {
    device_id: Option<&'a str>,
    from: Inst,
    to: Inst,
    total: i64,
    by_parse_status: &'a Map<String, Value>,
    noise_rules: &'a str,
    by_noise_class: &'a Map<String, Value>,
    by_level: &'a Map<String, Value>,
}

async fn summary(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let q = LogQuery::of(p.get("deviceId").as_deref(), p.get("from").as_deref(), p.get("to").as_deref(), None)?;
    let r = s.store.summarize(q.device_id.as_deref(), q.from, q.to).await?;
    ok(&LogSummaryResponse {
        device_id: q.device_id.as_deref(),
        from: Inst(q.from),
        to: Inst(q.to),
        total: r.total,
        by_parse_status: &r.by_parse_status,
        noise_rules: &r.noise_rules,
        by_noise_class: &r.by_noise_class,
        by_level: &r.by_level,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NoiseSummaryResponse<'a> {
    device_id: Option<&'a str>,
    from: Inst,
    to: Inst,
    noise_rules: &'a str,
    total: i64,
    hidden: i64,
    groups: &'a [crate::readers::NoiseGroup],
}

async fn noise_summary(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let q = LogQuery::of(p.get("deviceId").as_deref(), p.get("from").as_deref(), p.get("to").as_deref(), None)?;
    let r = s.store.noise_summary(q.device_id.as_deref(), q.from, q.to).await?;
    ok(&NoiseSummaryResponse {
        device_id: q.device_id.as_deref(),
        from: Inst(q.from),
        to: Inst(q.to),
        noise_rules: &r.noise_rules,
        total: r.total,
        hidden: r.hidden,
        groups: &r.groups,
    })
}

// ---------- LogSearchController ----------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SearchPageView<'a> {
    device_ids: &'a [String],
    from: Inst,
    to: Inst,
    order: &'a str,
    limit: i32,
    count: usize,
    items: &'a [ListItem],
    next_cursor: Option<String>,
}

async fn list_search(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let (devices, families, types, levels) = (p.values("deviceIds"), p.values("logFamilies"), p.values("logTypes"), p.values("levels"));
    let (from, to, order, limit, cursor, page, as_of) =
        (p.get("from"), p.get("to"), p.get("order"), p.get("limit"), p.get("cursor"), p.get("page"), p.get("asOf"));
    let q = LogSearch::of(&LogSearchParams {
        device_ids: &devices,
        from: from.as_deref(),
        to: to.as_deref(),
        log_families: &families,
        log_types: &types,
        levels: &levels,
        order: order.as_deref(),
        limit: limit.as_deref(),
        cursor: cursor.as_deref(),
        page: page.as_deref(),
        as_of: as_of.as_deref(),
    })?;
    let result = s.store.search(&q.criteria()).await?;
    let next = result.next.as_ref().map(|n| search_cursor::encode(q.descending, n));
    ok(&SearchPageView {
        device_ids: &q.device_ids,
        from: Inst(q.from),
        to: Inst(q.to),
        order: if q.descending { "desc" } else { "asc" },
        limit: q.limit,
        count: result.items.len(),
        items: &result.items,
        next_cursor: next,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AnchorView<'a> {
    device_id: Option<&'a str>,
    source: Option<&'a str>,
    offset: i64,
    event_time: Inst,
    event_time_source: Option<&'a str>,
    log_family: Option<&'a str>,
    log_type: Option<&'a str>,
    level: Option<&'a str>,
    event_group: Option<&'a str>,
    event_name: Option<&'a str>,
    parse_status: Option<&'a str>,
    parse_error: Option<&'a str>,
    summary: &'a str,
    collected_at: Inst,
    received_at: Inst,
    stored_at: Inst,
    data_json: Option<&'a str>,
    raw: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContextView<'a> {
    anchor: AnchorView<'a>,
    before: &'a [ListItem],
    after: &'a [ListItem],
    more_before: bool,
    more_after: bool,
}

async fn context(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let q = LogContextQuery::of(
        p.get("deviceId").as_deref(),
        p.get("source").as_deref(),
        p.get("offset").as_deref(),
        p.get("before").as_deref(),
        p.get("after").as_deref(),
    )?;
    let Some(c) = s.store.context(&q.device_id, &q.source, q.offset, q.before, q.after, query::CONTEXT_WINDOW_MS).await? else {
        return Err(ApiError::NotFound("no stored log at this deviceId, source and offset".into()));
    };
    let d = &c.anchor;
    let i = &d.item;
    ok(&ContextView {
        anchor: AnchorView {
            device_id: i.device_id.as_deref(),
            source: i.source.as_deref(),
            offset: i.offset,
            event_time: i.event_time,
            event_time_source: i.event_time_source.as_deref(),
            log_family: i.log_family.as_deref(),
            log_type: i.log_type.as_deref(),
            level: i.level.as_deref(),
            event_group: i.event_group.as_deref(),
            event_name: i.event_name.as_deref(),
            parse_status: i.parse_status.as_deref(),
            parse_error: i.parse_error.as_deref(),
            summary: &i.summary,
            collected_at: Inst(d.collected_at),
            received_at: Inst(d.received_at),
            stored_at: Inst(d.stored_at),
            data_json: d.data_json.as_deref(),
            raw: d.raw.as_deref(),
        },
        before: &c.before,
        after: &c.after,
        more_before: c.more_before,
        more_after: c.more_after,
    })
}

// ---------- DocumentedLogController ----------

async fn documented(s: Shared, headers: HeaderMap, body: Bytes, failures: bool) -> Res {
    require_json(&headers)?;
    let q = DocumentedLogQuery::of(DocRequest::parse(&body)?, java::now())?;
    ok(&s.store.documented_search(&q, failures).await?)
}

async fn documented_search(State(s): State<Shared>, headers: HeaderMap, body: Bytes) -> Res {
    documented(s, headers, body, false).await
}

async fn failures_search(State(s): State<Shared>, headers: HeaderMap, body: Bytes) -> Res {
    documented(s, headers, body, true).await
}

async fn detail(State(s): State<Shared>, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    // Required @RequestParam: absent → MissingServletRequestParameterException (Spring 400 error JSON).
    let (Some(device), Some(source), Some(offset)) = (p.get("device_id"), p.get("source"), p.get("offset")) else {
        return Err(ApiError::Spring(StatusCode::BAD_REQUEST));
    };
    let storage = p.get("storage_status");
    if let Some(st) = &storage {
        if st != "stored" && st != "failed" {
            return Err(ApiError::BadQuery("storage_status must be stored or failed".into()));
        }
    }
    let id = LogContextQuery::of(Some(&device), Some(&source), Some(&offset), Some("0"), Some("0"))?;
    match s.store.documented_detail(&id.device_id, &id.source, id.offset, storage.as_deref()).await? {
        Some(m) => ok(&m),
        None => Err(ApiError::NotFound("no stored log at this identity".into())),
    }
}

// ---------- LogContentSearchController ----------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContentPage<'a> {
    from: Inst,
    to: Inst,
    limit: i32,
    count: usize,
    items: &'a [StoredLog],
    next_cursor: Option<String>,
}

async fn legacy_search(State(s): State<Shared>, headers: HeaderMap, body: Bytes) -> Res {
    require_json(&headers)?;
    let q: LogSearchQuery = LogSearchQuery::of(LegacyRequest::parse(&body)?, java::now())?;
    let cursor = content_cursor::decode(&q)?
        .map(|c| (c.event_millis, c.device_id.unwrap_or_default(), c.source.unwrap_or_default(), c.offset));
    let found = s.store.content_search(&q, cursor).await?;
    let limit = q.limit as usize;
    let more = found.len() > limit;
    let items = if more { &found[..limit] } else { &found[..] };
    let next = if more {
        let last = items.last().expect("limit >= 1");
        Some(content_cursor::encode(
            &q,
            last.event_time.0,
            last.device_id.as_deref().unwrap_or_default(),
            last.source.as_deref().unwrap_or_default(),
            last.offset,
        ))
    } else {
        None
    };
    ok(&ContentPage { from: q.from, to: q.to, limit: q.limit, count: items.len(), items, next_cursor: next })
}

// ---------- LogStreamController (SSE) ----------

const WINDOW_SECONDS: i64 = 10;
const MAX_ROWS: i32 = 1000;

fn sse_event(name: &str, retry: Option<u64>, data: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(data.len() + 32);
    out.extend_from_slice(b"event:");
    out.extend_from_slice(name.as_bytes());
    out.push(b'\n');
    if let Some(ms) = retry {
        out.extend_from_slice(format!("retry:{ms}\n").as_bytes());
    }
    out.extend_from_slice(b"data:");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\n\n");
    Bytes::from(out)
}

async fn stream(State(s): State<Shared>, headers: HeaderMap, RawQuery(raw): RawQuery) -> Res {
    let p = QueryParams::parse(raw);
    let device = p.get("deviceId").filter(|d| !java::is_blank(d));
    if let Some(d) = &device {
        if !query::device_id_ok(d) {
            return Err(ApiError::BadQuery("invalid deviceId".into()));
        }
    }
    let last_event_id = headers.get("Last-Event-ID").map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
    if last_event_id.is_some_and(|v| !java::is_blank(&v)) {
        return Err(ApiError::BadQuery("durable SSE resume is not supported; query history and reconnect".into()));
    }
    let Ok(permit) = s.stream_slots.clone().try_acquire_owned() else {
        s.stream_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(ApiError::Store("live stream connection limit reached".into()));
    };
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    let state = s.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(1_800_000);
        let _ = tokio::time::timeout_at(deadline, run_stream(&state, &tx, device.as_deref())).await;
    });
    let body = Body::from_stream(futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<Bytes, Infallible>(b), rx))
    }));
    let mut r = Response::new(body);
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache, no-transform"));
    h.insert("X-Accel-Buffering", HeaderValue::from_static("no"));
    Ok(r)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Ready {
    connected_at: Inst,
    replay_from: Inst,
    poll_interval_millis: i32,
    durable_resume: bool,
}

#[derive(Serialize)]
struct Action<'a> {
    reason: &'a str,
    action: &'a str,
}

#[derive(Serialize)]
struct StreamError<'a> {
    error: &'a str,
    action: &'a str,
}

/// `LogStreamController.run`. Returns when the client is gone, a resync is required or the store fails.
async fn run_stream(s: &AppState, tx: &mpsc::Sender<Bytes>, device: Option<&str>) {
    let window_ms = WINDOW_SECONDS * 1000;
    let mut checked_at = java::now();
    let ready = Ready {
        connected_at: Inst(checked_at),
        replay_from: Inst(java::plus_millis(checked_at, -window_ms)),
        poll_interval_millis: 2000,
        durable_resume: false,
    };
    if tx.send(sse_event("ready", Some(3000), &json::to_vec(&ready))).await.is_err() {
        return;
    }
    let mut seen: std::collections::HashSet<(Option<String>, Option<String>, i64)> = Default::default();
    let resync = |reason: &str| sse_event("resync_required", None, &json::to_vec(&Action { reason, action: "query_history_and_reconnect" }));
    loop {
        let now = java::now();
        if java::before(java::plus_millis(checked_at, window_ms), now) {
            let _ = tx.send(resync("polling_gap")).await;
            return;
        }
        let rows = match s.store.recent(device, java::plus_millis(now, -window_ms), MAX_ROWS + 1).await {
            Ok(rows) => rows,
            Err(_) => {
                let e = StreamError { error: "STORE_UNAVAILABLE", action: "query_history_and_reconnect" };
                let _ = tx.send(sse_event("stream_error", None, &json::to_vec(&e))).await;
                return;
            }
        };
        if rows.len() > MAX_ROWS as usize {
            let _ = tx.send(resync("too_many_recent_logs")).await;
            return;
        }
        // Read without FINAL: copies of the same line can arrive together; only the first one is sent.
        let mut current = std::collections::HashSet::new();
        for row in &rows {
            let key = (row.device_id.clone(), row.source.clone(), row.offset);
            let first = current.insert(key.clone());
            if first && !seen.contains(&key) && tx.send(sse_event("log", None, &json::to_vec(row))).await.is_err() {
                return;
            }
        }
        seen = current;
        checked_at = now;
        if tx.send(Bytes::from_static(b":heartbeat\n\n")).await.is_err() {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(2000)) => {}
            _ = tx.closed() => return,
        }
    }
}

// ---------- actuator health ----------

const ACTUATOR_JSON: &str = "application/vnd.spring-boot.actuator.v3+json";

async fn clickhouse_component(s: &AppState) -> (bool, Value) {
    let mut c = Map::new();
    let mut details = Map::new();
    let up = match s.store.health().await {
        Ok(n) => {
            details.insert("table".into(), Value::String(s.store.table_name()));
            details.insert("physicalRows".into(), Value::Number(n.into()));
            true
        }
        Err(e) => {
            details.insert("error".into(), Value::String(e.describe()));
            false
        }
    };
    c.insert("status".into(), Value::String(if up { "UP" } else { "DOWN" }.into()));
    c.insert("details".into(), Value::Object(details));
    (up, Value::Object(c))
}

fn status_only() -> Value {
    let mut m = Map::new();
    m.insert("status".into(), Value::String("UP".into()));
    Value::Object(m)
}

fn health_response(up: bool, components: Map<String, Value>, groups: bool) -> Response {
    let mut m = Map::new();
    m.insert("status".into(), Value::String(if up { "UP" } else { "DOWN" }.into()));
    m.insert("components".into(), Value::Object(components));
    if groups {
        m.insert("groups".into(), serde_json::json!(["liveness", "readiness"]));
    }
    let mut r = json_response(if up { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, &m);
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(ACTUATOR_JSON));
    r
}

async fn health(State(s): State<Shared>) -> Response {
    let (up, ch) = clickhouse_component(&s).await;
    let mut c = Map::new();
    c.insert("clickhouse".into(), ch);
    c.insert("livenessState".into(), status_only());
    c.insert("ping".into(), status_only());
    c.insert("readinessState".into(), status_only());
    health_response(up, c, true)
}

async fn liveness() -> Response {
    let mut c = Map::new();
    c.insert("livenessState".into(), status_only());
    health_response(true, c, false)
}

async fn readiness(State(s): State<Shared>) -> Response {
    let (up, ch) = clickhouse_component(&s).await;
    let mut c = Map::new();
    c.insert("clickhouse".into(), ch);
    c.insert("readinessState".into(), status_only());
    health_response(up, c, false)
}

// ---------- router ----------

/// The api-role routes without fallbacks, for a crate that merges more routes (e.g. the map port).
pub fn routes(state: Shared) -> Router {
    Router::new()
        .route("/api/v1/logs", get(find))
        .route("/api/v1/logs/summary", get(summary))
        .route("/api/v1/logs/noise", get(noise_summary))
        .route("/api/v1/logs/search", get(list_search).post(documented_search))
        .route("/api/v1/logs/failures/search", post(failures_search))
        .route("/api/v1/logs/detail", get(detail))
        .route("/api/v1/logs/context", get(context))
        .route("/api/v1/logs/search/legacy", post(legacy_search))
        .route("/api/v1/logs/stream", get(stream))
        // GET /api/v1/map (oht-map) is merged in main.rs.
        .route("/actuator/health", get(health))
        .route("/actuator/health/liveness", get(liveness))
        .route("/actuator/health/readiness", get(readiness))
        .with_state(state)
}

/// Complete router: routes + Spring's 404/405/error JSON.
pub fn router(state: Shared) -> Router {
    finish(routes(state))
}

/// Adds Spring Boot's default error handling to a (possibly merged) router, plus `/actuator/prometheus` and the
/// `http_server_requests_*` layer (outermost, so it records the status Spring's error handling produced).
pub fn finish(router: Router) -> Router {
    router
        .route("/actuator/prometheus", get(oht_metrics::http::prometheus))
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(middleware::from_fn(spring_errors))
        .layer(middleware::from_fn(oht_metrics::http::track))
}
