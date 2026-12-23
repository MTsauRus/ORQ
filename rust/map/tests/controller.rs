//! Port of Java `MapControllerTest`: GET /api/v1/map through the axum router.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use common::{TempDir, TestXlsx};
use oht_core::time::Instant;
use oht_map::{router, MapProperties, MapState};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

/// 2030-01-01T00:00:00Z
const NOW: i64 = 1_893_456_000;
/// 2029-12-31T12:00:00Z
const MTIME: i64 = NOW - 12 * 3600;

fn state(path: Option<PathBuf>, max_file: i64) -> MapState {
    let props = MapProperties::new(path, "smat2022", max_file, 16 << 20).unwrap();
    MapState::with_clock(props, Arc::new(|| Instant { secs: NOW, nanos: 0 })).unwrap()
}

fn set_mtime(file: &Path, secs: i64) {
    let f = std::fs::OpenOptions::new().write(true).open(file).unwrap();
    f.set_modified(UNIX_EPOCH + Duration::from_secs(secs as u64)).unwrap();
}

fn sample(dir: &TempDir) -> PathBuf {
    let file = TestXlsx::sample().write(&dir.join("site-map.xlsx"));
    set_mtime(&file, MTIME);
    file
}

struct Reply {
    status: StatusCode,
    content_type: Option<String>,
    cache_control: Option<String>,
    body: String,
}

async fn get(state: &MapState) -> Reply {
    let app = router(state.clone());
    let resp = app.oneshot(Request::get("/api/v1/map").body(Body::empty()).unwrap()).await.unwrap();
    let header = |n: &str| resp.headers().get(n).map(|v| v.to_str().unwrap().to_string());
    let (status, content_type, cache_control) = (resp.status(), header("content-type"), header("cache-control"));
    let body = String::from_utf8(to_bytes(resp.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    Reply { status, content_type, cache_control, body }
}

#[tokio::test]
async fn map_response_matches_the_contract() {
    let dir = TempDir::new();
    let file = sample(&dir);
    let r = get(&state(Some(file.clone()), 32 << 20)).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.cache_control.as_deref(), Some("no-store"));
    assert_eq!(r.content_type.as_deref(), Some("application/json"));
    assert!(!r.body.contains(&dir.path().to_string_lossy().to_string()));

    let bytes = std::fs::read(&file).unwrap();
    let sha: String = Sha256::digest(&bytes).iter().take(8).map(|b| format!("{b:02x}")).collect();
    let source = format!(
        "{{\"format\":\"smat2022\",\"converter\":\"smat2022@2\",\"fileName\":\"site-map.xlsx\",\"fileBytes\":{},\
         \"modifiedAt\":\"2029-12-31T12:00:00Z\",\"sha256\":\"{sha}\",\"loadedAt\":\"2030-01-01T00:00:00Z\"}}",
        bytes.len()
    );
    let rest = include_str!("fixtures/rail-map-contract.after-source.txt");
    assert_eq!(r.body, format!("{{\"schemaVersion\":1,\"unit\":\"mm\",\"source\":{source}{rest}"));
}

#[tokio::test]
async fn not_configured_is_404() {
    let r = get(&state(None, 32 << 20)).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert_eq!(r.cache_control.as_deref(), Some("no-store"));
    assert_eq!(r.content_type.as_deref(), Some("application/json"));
    assert_eq!(r.body, "{\"error\":\"MAP_NOT_CONFIGURED\",\"message\":\"rail map file is not configured (oht.map.path)\"}");
}

#[tokio::test]
async fn missing_or_too_big_is_503_unavailable_without_paths() {
    let dir = TempDir::new();
    let r = get(&state(Some(dir.join("missing.xlsx")), 32 << 20)).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.body, "{\"error\":\"MAP_UNAVAILABLE\",\"message\":\"rail map file is not readable\"}");
    assert!(!r.body.contains(&dir.path().to_string_lossy().to_string()));

    let r = get(&state(Some(sample(&dir)), 10)).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.cache_control.as_deref(), Some("no-store"));
    assert_eq!(r.body, "{\"error\":\"MAP_UNAVAILABLE\",\"message\":\"rail map file exceeds oht.map.max-file-bytes\"}");

    let r = get(&state(Some(dir.path().to_path_buf()), 32 << 20)).await;
    assert_eq!(r.body, "{\"error\":\"MAP_UNAVAILABLE\",\"message\":\"rail map path is not a regular file\"}");
}

#[tokio::test]
async fn invalid_then_fixed_file_is_reloaded() {
    let dir = TempDir::new();
    let file = dir.join("site-map.xlsx");
    TestXlsx::sample().sheet("Rail", vec![row!["NAME", "FROM_NODE", "TO_NODE"], row!["r", "n_A", "n_Z"]]).write(&file);
    set_mtime(&file, MTIME);
    let s = state(Some(file.clone()), 32 << 20);

    let r = get(&s).await;
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.cache_control.as_deref(), Some("no-store"));
    assert_eq!(r.body, "{\"error\":\"MAP_INVALID\",\"message\":\"Rail row 2: TO_NODE does not match any Address NAME\"}");
    // same file: the cached failure, without reading again
    assert_eq!(get(&s).await.body, r.body);

    TestXlsx::sample().write(&file);
    set_mtime(&file, MTIME + 60);
    let r = get(&s).await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains("\"modifiedAt\":\"2029-12-31T12:01:00Z\""), "{}", r.body);
    assert_eq!(r.body.matches("\"length\":").count(), 5);
}

#[tokio::test]
async fn unchanged_file_is_served_from_memory() {
    let dir = TempDir::new();
    let file = sample(&dir);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = calls.clone();
    let props = MapProperties::new(Some(file.clone()), "smat2022", 32 << 20, 16 << 20).unwrap();
    let s = MapState::with_clock(
        props,
        Arc::new(move || {
            c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Instant { secs: NOW, nanos: 0 }
        }),
    )
    .unwrap();
    let first = get(&s).await.body;
    assert_eq!(get(&s).await.body, first);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "converted once");

    // a corrupt file with the same size and mtime is not read again (Java compares size + mtime only)
    let len = std::fs::metadata(&file).unwrap().len() as usize;
    std::fs::write(&file, vec![b'x'; len]).unwrap();
    set_mtime(&file, MTIME);
    assert_eq!(get(&s).await.body, first);
}

#[test]
fn unknown_format_fails_at_startup() {
    let props = MapProperties::new(None, "other", 1, 1).unwrap();
    assert_eq!(MapState::new(props).err().as_deref(), Some("oht.map.format must be one of [smat2022]"));
    assert!(MapProperties::new(None, "smat2022", 0, 1).is_err());
}
