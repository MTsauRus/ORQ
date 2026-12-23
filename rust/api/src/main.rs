//! `oht-api`: the Spring `api` role in Rust. Configuration uses the Spring environment names
//! (`SERVER_PORT`, `OHT_STORE_CLICKHOUSE_*`); see `config.rs`.

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() {
    oht_metrics::http::init();
    oht_metrics::process::init();
    oht_metrics::log::init();
    let config = match oht_api::config::Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            oht_metrics::error!("invalid configuration: {e}");
            std::process::exit(1);
        }
    };
    let state = match oht_api::state(&config) {
        Ok(s) => s,
        Err(e) => {
            oht_metrics::error!("{e}");
            std::process::exit(1);
        }
    };
    // DSH-517: the api role also serves GET /api/v1/map (MapController twin), configured by OHT_MAP_*.
    let map = match oht_map::MapState::from_env() {
        Ok(m) => m,
        Err(e) => {
            oht_metrics::error!("{e}");
            std::process::exit(1);
        }
    };
    // DSH-516: GET /api/v1/live/{snapshot,stream}, configured by OHT_LIVE_* (D1 link lengths from the map above).
    let live_props = match oht_api::live::LiveProperties::from_env() {
        Ok(p) => p,
        Err(e) => {
            oht_metrics::error!("invalid configuration: {e}");
            std::process::exit(1);
        }
    };
    let mut live = oht_api::live::Live::start(&live_props, Some(map.service().clone()));
    let app = oht_api::web::finish(oht_api::web::routes(state).merge(oht_map::router(map)).merge(live.router()));
    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", config.port)).await {
        Ok(l) => l,
        Err(e) => {
            oht_metrics::error!("cannot listen on port {}: {e}", config.port);
            std::process::exit(1);
        }
    };
    oht_metrics::info!(
        "oht-api listening on :{} (clickhouse {} {}.{})",
        config.port, config.clickhouse.url, config.clickhouse.database, config.clickhouse.table
    );
    oht_metrics::info!(
        "live: enabled={} topic={} bootstrap={} replay={}s",
        live_props.enabled, live_props.topic, live_props.bootstrap_servers, live_props.replay.as_secs()
    );
    let hub = live.hub.clone();
    let stop = async move {
        shutdown().await;
        // Open SSE streams would hold the graceful shutdown forever; ending the hub ends them.
        hub.shutdown();
    };
    axum::serve(listener, app).with_graceful_shutdown(stop).await.expect("server");
    live.shutdown();
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}
