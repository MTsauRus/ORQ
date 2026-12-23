//! HTTP contract of the error paths (ApiExceptionHandler + Spring Boot defaults), served by the real router.
//! ClickHouse points at a closed port, so every store call fails like a stopped database.

use std::net::SocketAddr;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use oht_api::config::{ChConfig, Config};

async fn serve() -> SocketAddr {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut clickhouse = ChConfig::defaults();
    clickhouse.url = format!("http://{closed}");
    clickhouse.query_max_retries = 0;
    let state = oht_api::state(&Config { port: 0, clickhouse }).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, oht_api::router(state)).await.unwrap() });
    addr
}

async fn call(addr: SocketAddr, method: &str, path: &str, content_type: Option<&str>, body: &str) -> (u16, String, serde_json::Value) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut req = hyper::Request::builder().method(method).uri(format!("http://{addr}{path}"));
    if let Some(ct) = content_type {
        req = req.header("Content-Type", ct);
    }
    let resp = client.request(req.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
    let status = resp.status().as_u16();
    let ct = resp.headers().get("content-type").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, ct, serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null))
}

const WINDOW: &str = "from=2030-01-01T00:00:00Z&to=2030-01-01T01:00:00Z";

#[tokio::test]
async fn api_errors_follow_the_spring_contract() {
    let a = serve().await;
    let (s, ct, v) = call(a, "GET", "/api/v1/logs?from=x&to=y", None, "").await;
    assert_eq!((s, ct.as_str()), (400, "application/json"));
    assert_eq!(v, serde_json::json!({"error": "INVALID_QUERY", "message": "from must be ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z"}));

    let (s, _, v) = call(a, "GET", &format!("/api/v1/logs?{WINDOW}"), None, "").await;
    assert_eq!(s, 503);
    assert_eq!(v["error"], "STORE_UNAVAILABLE");
    assert_eq!(v["message"], "query failed: ClientException <- ConnectException");

    let (s, _, v) = call(a, "GET", &format!("/api/v1/logs/search?deviceIds=TEST-0001&{WINDOW}"), None, "").await;
    assert_eq!(s, 503);
    assert!(v["message"].as_str().unwrap().starts_with("query failed: QueryException <- SQLException"));

    // DSH-501: page-number mode was removed; page or asOf is rejected before the store is asked.
    for extra in ["page=1", "asOf=2030-01-01T00:30:00Z", "page=2&cursor=x"] {
        let (s, _, v) = call(a, "GET", &format!("/api/v1/logs/search?deviceIds=TEST-0001&{WINDOW}&{extra}"), None, "").await;
        assert_eq!(s, 400, "{extra}");
        assert_eq!(v, serde_json::json!({"error": "INVALID_QUERY", "message": "page mode was removed; use cursor (nextCursor)"}));
    }

    let (s, _, v) = call(a, "POST", "/api/v1/logs/search", None, "{}").await;
    assert_eq!(s, 415);
    assert_eq!(v["error"], "UNSUPPORTED_MEDIA_TYPE");

    for body in ["", "{", "[]", "null", r#"{"raw":"x"}"#, r#"{"limit":"x"}"#] {
        let (s, _, v) = call(a, "POST", "/api/v1/logs/failures/search", Some("application/json; charset=UTF-8"), body).await;
        assert_eq!(s, 400, "{body}");
        assert_eq!(v["message"], "request body does not match the JSON search contract");
    }

    let (s, _, v) = call(a, "POST", "/api/v1/logs/search/legacy", Some("application/json"), r#"{"limit":0}"#).await;
    assert_eq!((s, v["message"].as_str()), (400, Some("limit must be between 1 and 500")));

    let (s, _, v) = call(a, "GET", "/api/v1/logs/detail?device_id=TEST-0001&source=a", None, "").await;
    assert_eq!(s, 400);
    assert_eq!(v["status"], 400);
    assert_eq!(v["error"], "Bad Request");
    assert_eq!(v["path"], "/api/v1/logs/detail");
    assert!(v["timestamp"].as_str().unwrap().ends_with("+00:00"));

    let (s, _, v) = call(a, "GET", "/api/v1/logs/", None, "").await;
    assert_eq!((s, v["error"].as_str()), (404, Some("Not Found")));
    let (s, _, v) = call(a, "DELETE", "/api/v1/logs", None, "").await;
    assert_eq!((s, v["error"].as_str()), (405, Some("Method Not Allowed")));

    let (s, ct, v) = call(a, "GET", "/actuator/health/readiness", None, "").await;
    assert_eq!((s, ct.as_str()), (503, "application/vnd.spring-boot.actuator.v3+json"));
    assert_eq!(v["components"]["clickhouse"]["status"], "DOWN");
    let (s, _, v) = call(a, "GET", "/actuator/health/liveness", None, "").await;
    assert_eq!((s, v["status"].as_str()), (200, Some("UP")));
}
