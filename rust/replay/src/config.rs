//! Settings from the same environment variables Spring Boot binds for the `quarantine-replay` profile
//! (`oht.pipeline.*`, `spring.kafka.*`), with the same defaults and the same start-up checks
//! (`PipelineProperties` constructor and `StoreWorkerConfig.quarantineTopic`).

use crate::java::{spring_bool, spring_duration, spring_integer, Nanos};

/// `PipelineProperties.QUARANTINE_HEADER_ROOM_BYTES`.
pub const QUARANTINE_HEADER_ROOM_BYTES: i32 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// `spring.kafka.bootstrap-servers`
    pub bootstrap: String,
    /// `oht.pipeline.topic`: the only topic records go back to.
    pub topic: String,
    /// `oht.pipeline.quarantine.topic`
    pub quarantine_topic: String,
    /// `oht.pipeline.quarantine.replay.group`: its commit position = "replayed up to here".
    pub group: String,
    /// `spring.kafka.consumer.max-poll-records` (application.yaml 3000).
    pub max_poll_records: i32,
    /// `PipelineProperties.quarantineMaxMessageBytes()`: consumer fetch and producer request limit.
    pub quarantine_max_message_bytes: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub settings: Settings,
    /// `oht.pipeline.quarantine.replay.dry-run`: count only, send and commit nothing.
    pub dry_run: bool,
}

/// Environment names Spring maps a property to: `A_B_CD` first, then the legacy `A_B_C_D` (dash as underscore).
fn env_names(property: &str) -> [String; 2] {
    let upper = property.to_ascii_uppercase().replace('.', "_");
    [upper.replace('-', ""), upper.replace('-', "_")]
}

struct Env<F: Fn(&str) -> Option<String>>(F);

impl<F: Fn(&str) -> Option<String>> Env<F> {
    fn raw(&self, property: &str) -> Option<String> {
        env_names(property).iter().find_map(|n| (self.0)(n))
    }

    fn string(&self, property: &str, default: &str) -> String {
        self.raw(property).unwrap_or_else(|| default.to_string())
    }

    fn present(&self, property: &str) -> Option<String> {
        self.raw(property).filter(|v| !v.trim().is_empty())
    }

    fn integer(&self, property: &str, default: i64, min: i64, max: i64) -> Result<i64, String> {
        match self.present(property) {
            None => Ok(default),
            Some(v) => spring_integer(&v, min, max).ok_or_else(|| invalid(property)),
        }
    }

    fn int(&self, property: &str, default: i32) -> Result<i32, String> {
        self.integer(property, default.into(), i32::MIN.into(), i32::MAX.into()).map(|v| v as i32)
    }

    fn boolean(&self, property: &str, default: bool) -> Result<bool, String> {
        match self.present(property) {
            None => Ok(default),
            Some(v) => spring_bool(&v).map(|b| b.unwrap_or(default)).map_err(|_| invalid(property)),
        }
    }

    fn duration(&self, property: &str, default: &str) -> Result<Nanos, String> {
        let v = self.present(property).unwrap_or_else(|| default.to_string());
        spring_duration(v.trim()).ok_or_else(|| invalid(property))
    }
}

fn invalid(property: &str) -> String {
    format!("{property}: invalid value (env {})", env_names(property)[1])
}

fn require(ok: bool, message: &str) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(format!("oht.pipeline.{message}"))
    }
}

impl Config {
    /// `get` reads one environment variable (`std::env::var(..).ok()` in the binary).
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let env = Env(get);
        // spring.kafka.bootstrap-servers is a List<String>: comma separated, each element trimmed.
        let bootstrap = env
            .string("spring.kafka.bootstrap-servers", "localhost:19092")
            .split(',')
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(",");
        let topic = env.string("oht.pipeline.topic", "oht.logs.v1");
        let partitions = env.int("oht.pipeline.partitions", 24)?;
        let replication = env.integer("oht.pipeline.replication-factor", 1, i16::MIN.into(), i16::MAX.into())?;
        let min_insync = env.int("oht.pipeline.min-insync-replicas", 1)?;
        let retention = env.duration("oht.pipeline.retention", "7d")?;
        let retention_bytes = env.integer("oht.pipeline.retention-bytes", -1, i64::MIN, i64::MAX)?;
        let concurrency = env.int("oht.pipeline.concurrency", 12)?;
        env.duration("oht.pipeline.retry-interval", "2s")?;
        let max_message_bytes = env.int("oht.pipeline.max-message-bytes", 4_194_304)?;
        // application-quarantine-replay.yaml sets 0s; an environment variable still overrides it.
        let monitor_interval = env.duration("oht.pipeline.monitor-interval", "0s")?;
        let q_enabled = env.boolean("oht.pipeline.quarantine.enabled", true)?;
        let q_topic = env.string("oht.pipeline.quarantine.topic", "oht.logs.quarantine.v1");
        let q_partitions = env.int("oht.pipeline.quarantine.partitions", 1)?;
        let q_retention = env.duration("oht.pipeline.quarantine.retention", "30d")?;
        let q_publish_timeout = env.duration("oht.pipeline.quarantine.publish-timeout", "20s")?;
        let dry_run = env.boolean("oht.pipeline.quarantine.replay.dry-run", false)?;
        let group = env.string("oht.pipeline.quarantine.replay.group", "oht-quarantine-replay-v1");
        let max_poll_records = env.int("spring.kafka.consumer.max-poll-records", 3000)?;

        // PipelineProperties.Quarantine and PipelineProperties constructors (bound inner record first).
        require(q_partitions >= 1, "quarantine.partitions must be >= 1")?;
        require(q_retention > 0, "quarantine.retention must be positive")?;
        require(q_publish_timeout > 0, "quarantine.publish-timeout must be positive")?;
        require(partitions >= 1, "partitions must be >= 1")?;
        require(replication >= 1, "replication-factor must be >= 1")?;
        require(
            min_insync >= 1 && i64::from(min_insync) <= replication,
            &format!("min-insync-replicas must be between 1 and replication-factor ({replication})"),
        )?;
        require(retention > 0, "retention must be positive")?;
        require(retention_bytes == -1 || retention_bytes > 0, "retention-bytes must be -1 (unlimited) or positive")?;
        require(concurrency >= 1, "concurrency must be >= 1")?;
        require(monitor_interval >= 0, "monitor-interval must not be negative")?;
        require(q_topic != topic, "quarantine.topic must differ from topic")?;
        // StoreWorkerConfig.quarantineTopic (the replay profile runs on the store role).
        if q_enabled && q_retention < retention {
            return Err("oht.pipeline.quarantine.retention must be >= oht.pipeline.retention".to_string());
        }
        Ok(Config {
            settings: Settings {
                bootstrap,
                topic,
                quarantine_topic: q_topic,
                group,
                max_poll_records,
                // Java int arithmetic.
                quarantine_max_message_bytes: max_message_bytes.wrapping_add(QUARANTINE_HEADER_ROOM_BYTES),
            },
            dry_run,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn config(vars: &[(&str, &str)]) -> Result<Config, String> {
        let map: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Config::from_env(|k| map.get(k).cloned())
    }

    #[test]
    fn defaults_match_application_yaml() {
        let c = config(&[]).unwrap();
        assert!(!c.dry_run);
        assert_eq!(
            c.settings,
            Settings {
                bootstrap: "localhost:19092".into(),
                topic: "oht.logs.v1".into(),
                quarantine_topic: "oht.logs.quarantine.v1".into(),
                group: "oht-quarantine-replay-v1".into(),
                max_poll_records: 3000,
                quarantine_max_message_bytes: 4_194_304 + 65_536,
            }
        );
    }

    #[test]
    fn reads_the_spring_environment_names() {
        let c = config(&[
            ("SPRING_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092, kafka2:9092"),
            ("OHT_PIPELINE_TOPIC", "t.main"),
            ("OHT_PIPELINE_QUARANTINE_TOPIC", "t.q"),
            ("OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN", "true"),
            ("OHT_PIPELINE_QUARANTINE_REPLAY_GROUP", "g1"),
            ("OHT_PIPELINE_MAX_MESSAGE_BYTES", "1000"),
            ("SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS", "7"),
        ])
        .unwrap();
        assert!(c.dry_run);
        assert_eq!(c.settings.bootstrap, "kafka:9092,kafka2:9092");
        assert_eq!((c.settings.topic.as_str(), c.settings.quarantine_topic.as_str()), ("t.main", "t.q"));
        assert_eq!(c.settings.group, "g1");
        assert_eq!(c.settings.quarantine_max_message_bytes, 1000 + 65_536);
        assert_eq!(c.settings.max_poll_records, 7);
    }

    #[test]
    fn dashless_name_wins_over_the_legacy_name() {
        let c = config(&[
            ("OHT_PIPELINE_QUARANTINE_REPLAY_DRYRUN", "false"),
            ("OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN", "true"),
        ])
        .unwrap();
        assert!(!c.dry_run);
    }

    #[test]
    fn rejects_what_spring_rejects_at_start_up() {
        let err = |vars: &[(&str, &str)]| config(vars).unwrap_err();
        assert!(err(&[("OHT_PIPELINE_QUARANTINE_TOPIC", "oht.logs.v1")]).contains("must differ"));
        assert!(err(&[("OHT_PIPELINE_QUARANTINE_RETENTION", "6d")]).contains("quarantine.retention must be >="));
        assert!(err(&[("OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN", "maybe")]).contains("dry-run"));
        assert!(err(&[("OHT_PIPELINE_PARTITIONS", "0")]).contains("partitions must be >= 1"));
        assert!(err(&[("OHT_PIPELINE_MIN_INSYNC_REPLICAS", "2")]).contains("min-insync-replicas"));
        assert!(err(&[("OHT_PIPELINE_RETENTION_BYTES", "0")]).contains("retention-bytes"));
        assert!(err(&[("OHT_PIPELINE_MONITOR_INTERVAL", "-1s")]).contains("monitor-interval"));
        assert!(err(&[("OHT_PIPELINE_RETENTION", "soon")]).contains("oht.pipeline.retention"));
        assert!(err(&[("SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS", "many")]).contains("max-poll-records"));
    }

    #[test]
    fn short_quarantine_retention_is_allowed_when_quarantine_is_off() {
        let c = config(&[("OHT_PIPELINE_QUARANTINE_RETENTION", "6d"), ("OHT_PIPELINE_QUARANTINE_ENABLED", "false")]);
        assert!(c.is_ok());
        assert!(config(&[("OHT_PIPELINE_RETENTION", "PT1H"), ("OHT_PIPELINE_QUARANTINE_RETENTION", "1h")]).is_ok());
    }
}
