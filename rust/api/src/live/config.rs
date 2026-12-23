//! `LiveProperties` (`oht.live.*`), read from the environment names Spring binds: the canonical relaxed name
//! (`OHT_LIVE_DELTAINTERVAL`) first, then the legacy one with underscores (`OHT_LIVE_DELTA_INTERVAL`).
//! `application.yaml` placeholders are honored: `topic` falls back to `OHT_LIVE_TAP_TOPIC`, `bootstrap-servers`
//! to `SPRING_KAFKA_BOOTSTRAP_SERVERS`.

use std::time::Duration;

use crate::config::parse_duration;

#[derive(Clone, Debug)]
pub struct LiveProperties {
    pub enabled: bool,
    pub topic: String,
    pub bootstrap_servers: String,
    pub replay: Duration,
    pub delta_interval: Duration,
    pub heartbeat_interval: Duration,
    pub max_connections: usize,
    pub max_snapshot_concurrent: usize,
    pub client_queue_size: usize,
    pub heard_interval: Duration,
    pub command_valid: Duration,
    pub go_keep: usize,
    pub dedupe_ring: usize,
    pub poll_timeout: Duration,
    pub max_poll_records: usize,
    pub handoff_batches: usize,
}

impl Default for LiveProperties {
    /// `@DefaultValue`s and `application.yaml`.
    fn default() -> Self {
        LiveProperties {
            enabled: true,
            topic: "oht.live.v1".into(),
            bootstrap_servers: "localhost:19092".into(),
            replay: Duration::from_secs(300),
            delta_interval: Duration::from_millis(200),
            heartbeat_interval: Duration::from_secs(2),
            max_connections: 32,
            max_snapshot_concurrent: 4,
            client_queue_size: 256,
            heard_interval: Duration::from_secs(2),
            command_valid: Duration::from_secs(300),
            go_keep: 8,
            dedupe_ring: 128,
            poll_timeout: Duration::from_millis(500),
            max_poll_records: 2000,
            handoff_batches: 64,
        }
    }
}

/// Spring `StringToBooleanConverter` (shared with the ingest live tap, SRV-220).
use oht_core::spring::parse_bool;

impl LiveProperties {
    pub fn from_env() -> Result<LiveProperties, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    pub fn from_lookup(env: impl Fn(&str) -> Option<String>) -> Result<LiveProperties, String> {
        // Property `a-b` under prefix P: P_AB, then P_A_B.
        let relaxed = |prefix: &str, prop: &str| -> Option<String> {
            let up = prop.to_ascii_uppercase();
            env(&format!("{prefix}_{}", up.replace('-', ""))).or_else(|| env(&format!("{prefix}_{}", up.replace('-', "_"))))
        };
        let live = |prop: &str| relaxed("OHT_LIVE", prop);
        let mut p = LiveProperties::default();
        if let Some(v) = live("enabled") {
            p.enabled = parse_bool(&v).ok_or_else(|| format!("OHT_LIVE_ENABLED: invalid boolean '{v}'"))?;
        }
        if let Some(v) = live("topic").or_else(|| relaxed("OHT_LIVE_TAP", "topic")) {
            p.topic = v;
        }
        if let Some(v) = live("bootstrap-servers").or_else(|| relaxed("SPRING_KAFKA", "bootstrap-servers")) {
            p.bootstrap_servers = v;
        }
        let duration = |prop: &str, slot: &mut Duration| -> Result<(), String> {
            if let Some(v) = live(prop) {
                *slot = parse_duration(&v).ok_or_else(|| format!("oht.live.{prop}: invalid duration '{v}'"))?;
            }
            Ok(())
        };
        duration("replay", &mut p.replay)?;
        duration("delta-interval", &mut p.delta_interval)?;
        duration("heartbeat-interval", &mut p.heartbeat_interval)?;
        duration("heard-interval", &mut p.heard_interval)?;
        duration("command-valid", &mut p.command_valid)?;
        duration("poll-timeout", &mut p.poll_timeout)?;
        let number = |prop: &str, slot: &mut usize| -> Result<(), String> {
            if let Some(v) = live(prop) {
                let n: i64 = v.trim().parse().map_err(|_| format!("oht.live.{prop}: invalid number '{v}'"))?;
                // Negative values fail the >= checks below like the Java record constructor.
                *slot = if n < 0 { 0 } else { n as usize };
            }
            Ok(())
        };
        number("max-connections", &mut p.max_connections)?;
        number("max-snapshot-concurrent", &mut p.max_snapshot_concurrent)?;
        number("client-queue-size", &mut p.client_queue_size)?;
        number("go-keep", &mut p.go_keep)?;
        number("dedupe-ring", &mut p.dedupe_ring)?;
        number("max-poll-records", &mut p.max_poll_records)?;
        number("handoff-batches", &mut p.handoff_batches)?;
        p.validate()?;
        Ok(p)
    }

    /// The `LiveProperties` record constructor checks.
    pub fn validate(&self) -> Result<(), String> {
        let require = |ok: bool, msg: &str| if ok { Ok(()) } else { Err(format!("oht.live: {msg}")) };
        require(!crate::java::is_blank(&self.topic), "topic must not be blank")?;
        require(!self.delta_interval.is_zero(), "delta-interval must be positive")?;
        require(!self.heartbeat_interval.is_zero(), "heartbeat-interval must be positive")?;
        require(self.max_connections >= 1, "max-connections must be >= 1")?;
        require(self.max_snapshot_concurrent >= 1, "max-snapshot-concurrent must be >= 1")?;
        require(self.client_queue_size >= 2, "client-queue-size must be >= 2")?;
        require(!self.command_valid.is_zero(), "command-valid must be positive")?;
        require(self.go_keep >= 1, "go-keep must be >= 1")?;
        require(self.dedupe_ring >= 1, "dedupe-ring must be >= 1")?;
        require(!self.poll_timeout.is_zero(), "poll-timeout must be positive")?;
        require(self.max_poll_records >= 1, "max-poll-records must be >= 1")?;
        require(self.handoff_batches >= 1, "handoff-batches must be >= 1")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn props(vars: &[(&str, &str)]) -> Result<LiveProperties, String> {
        let m: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        LiveProperties::from_lookup(|k| m.get(k).cloned())
    }

    #[test]
    fn spring_names_and_defaults() {
        let p = props(&[]).unwrap();
        assert_eq!((p.enabled, p.topic.as_str(), p.bootstrap_servers.as_str()), (true, "oht.live.v1", "localhost:19092"));
        let p = props(&[
            ("OHT_LIVE_ENABLED", "false"),
            ("OHT_LIVE_TAP_TOPIC", "tap"),
            ("SPRING_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            ("OHT_LIVE_REPLAY", "0s"),
            ("OHT_LIVE_DELTAINTERVAL", "100ms"),
            ("OHT_LIVE_HEARTBEAT_INTERVAL", "3s"),
            ("OHT_LIVE_MAX_CONNECTIONS", "128"),
        ])
        .unwrap();
        assert!(!p.enabled);
        assert_eq!((p.topic.as_str(), p.bootstrap_servers.as_str()), ("tap", "kafka:9092"));
        assert_eq!((p.replay, p.delta_interval, p.heartbeat_interval), (Duration::ZERO, Duration::from_millis(100), Duration::from_secs(3)));
        assert_eq!(p.max_connections, 128);
        let p = props(&[("OHT_LIVE_TOPIC", "oht.logs.v1"), ("OHT_LIVE_TAP_TOPIC", "tap"), ("OHT_LIVE_BOOTSTRAP_SERVERS", "a:1")]).unwrap();
        assert_eq!((p.topic.as_str(), p.bootstrap_servers.as_str()), ("oht.logs.v1", "a:1"));
        assert!(props(&[("OHT_LIVE_CLIENT_QUEUE_SIZE", "1")]).unwrap_err().contains("client-queue-size"));
        assert!(props(&[("OHT_LIVE_DELTA_INTERVAL", "0ms")]).is_err());
    }
}
