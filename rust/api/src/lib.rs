//! DSH-517 query API: a behavioral twin of the Spring Boot `api` role (`backend/.../api` + the read side of
//! `store`) over the ClickHouse HTTP interface. [`router`] builds the complete axum router; [`web::routes`] and
//! [`web::finish`] let another crate merge more routes (the `/api/v1/map` port) before the Spring error handling.

pub mod ch;
pub mod config;
pub mod java;
pub mod json;
pub mod live;
pub mod noise;
pub mod query;
pub mod readers;
pub mod summary;
pub mod web;

use std::sync::Arc;

pub use web::{router, AppState, Shared};

/// Builds the shared state from a configuration (no connection is opened until the first query).
pub fn state(config: &config::Config) -> Result<Shared, String> {
    let rules = noise::NoiseRules::load()?;
    let client = Arc::new(ch::Client::new(config.clickhouse.clone()));
    Ok(AppState::new(readers::Store::new(client, rules)))
}
