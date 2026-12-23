//! SRV-214 contracts shared by the Rust ingest gateway and store worker. Each module mirrors one Spring class so
//! that both paths produce the same Kafka messages and the same ClickHouse rows.

pub mod codec;
pub mod line;
pub mod columns;
pub mod live;
pub mod record;
pub mod schema;
pub mod spring;
pub mod time;
