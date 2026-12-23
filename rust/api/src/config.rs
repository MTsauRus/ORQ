//! `oht.store.clickhouse` (StoreProperties) and `server.port`, read from the environment names Spring binds.

use std::time::Duration;

#[derive(Clone, Debug)]
pub struct ChConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub database: String,
    pub table: String,
    pub insert_timeout: Duration,
    pub query_timeout: Duration,
    pub query_max_memory_bytes: i64,
    pub query_max_threads: i32,
    pub query_max_retries: u32,
}

impl ChConfig {
    /// StoreProperties defaults.
    pub fn defaults() -> ChConfig {
        ChConfig {
            url: "http://localhost:18123".into(),
            user: "oht".into(),
            password: "oht_local_dev".into(),
            database: "oht".into(),
            table: "logs_v2".into(),
            insert_timeout: Duration::from_secs(30),
            query_timeout: Duration::from_secs(10),
            query_max_memory_bytes: 268_435_456,
            query_max_threads: 2,
            query_max_retries: 3,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub clickhouse: ChConfig,
}

/// Spring Boot `DurationStyle` (moved to `oht_core::spring` for the ingest live tap, SRV-220).
pub use oht_core::spring::parse_duration;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

impl Config {
    /// Reads the environment; `Err` carries the Spring property message (start-up fails like Spring's binder).
    pub fn from_env() -> Result<Config, String> {
        let mut c = ChConfig::defaults();
        let p = "OHT_STORE_CLICKHOUSE_";
        let s = |k: &str, slot: &mut String| {
            if let Some(v) = env(&format!("{p}{k}")) {
                *slot = v;
            }
        };
        s("URL", &mut c.url);
        s("USER", &mut c.user);
        s("PASSWORD", &mut c.password);
        s("DATABASE", &mut c.database);
        s("TABLE", &mut c.table);
        let duration = |k: &str, slot: &mut Duration| -> Result<(), String> {
            if let Some(v) = env(&format!("{p}{k}")) {
                *slot = parse_duration(&v).ok_or_else(|| format!("{p}{k}: invalid duration '{v}'"))?;
            }
            Ok(())
        };
        duration("INSERT_TIMEOUT", &mut c.insert_timeout)?;
        duration("QUERY_TIMEOUT", &mut c.query_timeout)?;
        let number = |k: &str| -> Result<Option<i64>, String> {
            env(&format!("{p}{k}")).map(|v| v.trim().parse::<i64>().map_err(|_| format!("{p}{k}: invalid number '{v}'"))).transpose()
        };
        if let Some(v) = number("QUERY_MAX_MEMORY_BYTES")? {
            c.query_max_memory_bytes = v;
        }
        if let Some(v) = number("QUERY_MAX_THREADS")? {
            c.query_max_threads = i32::try_from(v).map_err(|_| "query-max-threads out of range".to_string())?;
        }
        let mut retries = c.query_max_retries as i64;
        if let Some(v) = number("QUERY_MAX_RETRIES")? {
            retries = v;
        }
        let require = |ok: bool, msg: &str| if ok { Ok(()) } else { Err(format!("oht.store.clickhouse.{msg}")) };
        require(!c.query_timeout.is_zero(), "query-timeout must be positive")?;
        require(c.query_max_memory_bytes > 0, "query-max-memory-bytes must be positive")?;
        require(c.query_max_threads > 0, "query-max-threads must be positive")?;
        require(retries >= 0, "query-max-retries must not be negative")?;
        require(!c.insert_timeout.is_zero(), "insert-timeout must be positive")?;
        c.query_max_retries = retries as u32;
        let port = match env("SERVER_PORT") {
            Some(v) => v.trim().parse().map_err(|_| format!("SERVER_PORT: invalid port '{v}'"))?,
            None => 8080,
        };
        Ok(Config { port, clickhouse: c })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spring_duration_styles() {
        assert_eq!(parse_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("250"), Some(Duration::from_millis(250)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("PT1.5S"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_duration("PT1M"), Some(Duration::from_secs(60)));
        assert_eq!(parse_duration("ten"), None);
    }
}
