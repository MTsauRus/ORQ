//! DSH-516 live position API, a behavioral twin of the Spring `ssafy.a508.logcollector.live` package and
//! `LiveController`: same configuration (`oht.live.*`), same wire bytes (snapshot JSON, SSE frames), same 503
//! codes and headers, same `oht_live_*` gauges. [`Live::start`] wires hub, consumer and map link lengths.

pub mod body;
pub mod config;
pub mod dedup;
pub mod http;
pub mod hub;
pub mod kafka;
pub mod links;
pub mod normalize;
pub mod state;
pub mod vehicle;

use std::sync::Arc;

use axum::Router;
use tokio::sync::watch;

pub use config::LiveProperties;
pub use http::LiveApi;
pub use hub::{LiveHub, Source};

/// The running live API of one process.
pub struct Live {
    pub hub: LiveHub,
    pub api: Arc<LiveApi>,
    source: Option<kafka::LiveKafkaSource>,
}

impl Live {
    /// Starts the hub (and the Kafka consumer when enabled) on the current runtime. Link lengths come from the
    /// rail map service when given, checked every 30 s (`MapLinkLengths`).
    pub fn start(props: &LiveProperties, maps: Option<Arc<oht_map::MapService>>) -> Live {
        let (links_tx, links_rx) = watch::channel(None);
        if let Some(maps) = maps {
            links::spawn_refresh(maps, links::REFRESH, links_tx);
        }
        let hub = LiveHub::start(props, links_rx);
        hub.register_metrics();
        let source = props
            .enabled
            .then(|| kafka::LiveKafkaSource::start(props.clone(), hub.clone(), tokio::runtime::Handle::current()));
        let api = LiveApi::new(hub.clone(), props);
        Live { hub, api, source }
    }

    pub fn router(&self) -> Router {
        http::router(self.api.clone())
    }

    /// Ends every stream (so a graceful shutdown can finish) and stops the consumer.
    pub fn shutdown(&mut self) {
        self.hub.shutdown();
        if let Some(mut s) = self.source.take() {
            s.stop();
        }
    }
}
