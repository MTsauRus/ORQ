//! Port of `pipeline/NoiseRules` and `NoiseFilter` (BUF-304): the ClickHouse expression that classifies a row
//! as none · periodic · repeat. Rules come from the same `noise-rules.json` as the Spring resource.

use std::collections::BTreeMap;

use regex::Regex;
use serde_json::Value;

use crate::json;

const SAMPLE: &str = include_str!("../resources/noise-rules.json");
pub const NONE: &str = "none";
pub const PERIODIC: &str = "periodic";
pub const REPEAT: &str = "repeat";

const PROMOTED_KEYS: [&str; 9] = ["mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name"];
const MAX_GAP_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoiseFilter {
    Include,
    Exclude,
    Only,
}

impl NoiseFilter {
    pub const ALL: [NoiseFilter; 3] = [NoiseFilter::Include, NoiseFilter::Exclude, NoiseFilter::Only];

    pub fn value(self) -> &'static str {
        match self {
            NoiseFilter::Include => "include",
            NoiseFilter::Exclude => "exclude",
            NoiseFilter::Only => "only",
        }
    }

    /// Case-sensitive include · exclude · only; anything else is `None`.
    pub fn from_value(v: &str) -> Option<NoiseFilter> {
        NoiseFilter::ALL.into_iter().find(|f| f.value() == v)
    }
}

/// `NoiseRules.filterCondition`.
pub fn filter_condition(filter: NoiseFilter, alias: &str) -> String {
    match filter {
        NoiseFilter::Include => String::new(),
        NoiseFilter::Exclude => format!(" AND {alias} = '{NONE}'"),
        NoiseFilter::Only => format!(" AND {alias} != '{NONE}'"),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub group: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Episode {
    pub key: String,
    pub max_gap_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub noise_class: String,
    pub level: String,
    pub events: Vec<Event>,
    /// Sorted by key (Java TreeMap).
    pub data: BTreeMap<String, String>,
    pub episode: Option<Episode>,
}

fn literal(s: &str) -> String {
    format!("'{s}'")
}

impl Rule {
    pub fn condition(&self, native_json: bool) -> String {
        let mut sb = format!("level = {} AND ", literal(&self.level));
        if self.events.len() == 1 {
            let e = &self.events[0];
            sb.push_str(&format!("event_group = {} AND event_name = {}", literal(&e.group), literal(&e.name)));
        } else {
            let list: Vec<String> =
                self.events.iter().map(|e| format!("({}, {})", literal(&e.group), literal(&e.name))).collect();
            sb.push_str(&format!("(event_group, event_name) IN ({})", list.join(", ")));
        }
        for (k, v) in &self.data {
            sb.push_str(" AND ");
            if native_json {
                sb.push_str(&format!("dynamicElement(data.`{k}`, 'String')"));
            } else {
                sb.push_str(&format!("JSONExtractString(failure_data, {})", literal(k)));
            }
            sb.push_str(&format!(" = {}", literal(v)));
        }
        sb
    }
}

#[derive(Clone, Debug)]
pub struct NoiseRules {
    pub version: String,
    pub rules: Vec<Rule>,
    class_expression: String,
    failure_class_expression: String,
}

fn invalid(message: impl AsRef<str>) -> String {
    format!("noise rules: {}", message.as_ref())
}

fn text(node: &Value, field: &str, pattern: Option<&Regex>, place: &str) -> Result<String, String> {
    match node.get(field) {
        Some(Value::String(s)) if pattern.is_none_or(|p| p.is_match(s)) => Ok(s.clone()),
        _ => Err(invalid(format!("{place}.{field} is missing or has unexpected characters"))),
    }
}

impl NoiseRules {
    /// The bundled `noise-rules.json`.
    pub fn load() -> Result<NoiseRules, String> {
        NoiseRules::parse(&oht_core::schema::read("noise-rules.json", SAMPLE))
    }

    pub fn parse(source: &str) -> Result<NoiseRules, String> {
        let version_re = Regex::new("^[a-z0-9][a-z0-9.-]{0,31}$").unwrap();
        let event_re = Regex::new("^([A-Z][A-Z0-9_]{0,63})/([A-Z][A-Z0-9_]{0,63})$").unwrap();
        let key_re = Regex::new("^[a-z][a-z0-9_]{0,63}$").unwrap();
        let value_re = Regex::new("^[A-Za-z0-9_.:-]{1,64}$").unwrap();
        let root = json::read_tree(source).ok_or_else(|| "noise rules: invalid JSON".to_string())?;
        let version = text(&root, "version", Some(&version_re), "version")?;
        let list = match root.get("rules") {
            Some(Value::Array(a)) if !a.is_empty() => a,
            _ => return Err(invalid("rules must be a non-empty array")),
        };
        let mut rules = Vec::new();
        for (i, node) in list.iter().enumerate() {
            let place = format!("rules[{i}]");
            if !node.is_object() {
                return Err(invalid(format!("{place} must be an object")));
            }
            let cls = text(node, "class", None, &place)?;
            if cls != PERIODIC && cls != REPEAT {
                return Err(invalid(format!("{place}.class must be one of [{PERIODIC}, {REPEAT}]")));
            }
            let level = text(node, "level", None, &place)?;
            if !["DEBUG", "INFO", "WARN"].contains(&level.as_str()) {
                return Err(invalid(format!("{place}.level must be one of [DEBUG, INFO, WARN]")));
            }
            let evs = match node.get("events") {
                Some(Value::Array(a)) if !a.is_empty() => a,
                _ => return Err(invalid(format!("{place}.events must be a non-empty array"))),
            };
            let mut events = Vec::new();
            for ev in evs {
                let caps = ev.as_str().and_then(|s| event_re.captures(s));
                let Some(m) = caps else {
                    return Err(invalid(format!("{place}.events must look like GRP/EV (A-Z, 0-9, _)")));
                };
                events.push(Event { group: m[1].to_string(), name: m[2].to_string() });
            }
            let mut data = BTreeMap::new();
            if let Some(d) = node.get("data") {
                let Value::Object(map) = d else { return Err(invalid(format!("{place}.data must be an object"))) };
                for key in map.keys() {
                    if !key_re.is_match(key) {
                        return Err(invalid(format!("{place}.data key must be snake_case")));
                    }
                    if PROMOTED_KEYS.contains(&key.as_str()) {
                        return Err(invalid(format!("{place}.data must use a native JSON key, not a promoted key")));
                    }
                    data.insert(key.clone(), text(d, key, Some(&value_re), &format!("{place}.data"))?);
                }
            }
            let mut episode = None;
            if let Some(ep) = node.get("episode") {
                let key = text(ep, "key", Some(&key_re), &format!("{place}.episode"))?;
                let gap = match ep.get("maxGapMs") {
                    Some(Value::Number(n)) if json::is_integral(n) => n.as_str().parse::<i64>().ok(),
                    Some(Value::Number(n)) => {
                        let d = json::as_double(n);
                        (d.is_finite() && d >= i64::MIN as f64 && d <= i64::MAX as f64).then(|| d.trunc() as i64)
                    }
                    _ => None,
                };
                match gap {
                    Some(g) if (1..=MAX_GAP_MS).contains(&g) => episode = Some(Episode { key, max_gap_ms: g }),
                    _ => return Err(invalid(format!("{place}.episode.maxGapMs must be 1..{MAX_GAP_MS}"))),
                }
            }
            rules.push(Rule { noise_class: cls, level, events, data, episode });
        }
        let build = |native: bool| {
            let mut sb = format!("multiIf(parse_status != 'VALID', {}", literal(NONE));
            for r in &rules {
                sb.push_str(&format!(", {}, {}", r.condition(native), literal(&r.noise_class)));
            }
            sb.push_str(&format!(", {})", literal(NONE)));
            sb
        };
        let class_expression = build(true);
        let failure_class_expression = build(false);
        Ok(NoiseRules { version, rules, class_expression, failure_class_expression })
    }

    pub fn class_expression(&self, native_json: bool) -> &str {
        if native_json {
            &self.class_expression
        } else {
            &self.failure_class_expression
        }
    }

    pub fn episode_rules(&self) -> impl Iterator<Item = &Rule> {
        self.rules.iter().filter(|r| r.episode.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundled_rules_noise_v1() {
        let rules = NoiseRules::load().unwrap();
        assert_eq!(rules.version, "noise-v1");
        assert_eq!(rules.rules.len(), 2);
        let periodic = &rules.rules[0];
        assert_eq!(periodic.noise_class, PERIODIC);
        assert_eq!(periodic.level, "DEBUG");
        assert_eq!(periodic.events.len(), 10);
        assert!(periodic.events.contains(&Event { group: "MOT".into(), name: "RUN_SAMPLE".into() }));
        assert!(periodic.episode.is_none());
        let repeat = &rules.rules[1];
        assert_eq!(repeat.data.get("gate").map(String::as_str), Some("blocked"));
        assert_eq!(repeat.episode, Some(Episode { key: "node".into(), max_gap_ms: 1000 }));
        assert_eq!(rules.episode_rules().count(), 1);
    }

    #[test]
    fn class_expression_order_and_failure_form() {
        let rules = NoiseRules::parse(
            r#"{"version": "t-1", "rules": [
              {"class": "periodic", "level": "DEBUG", "events": ["DEV/LOOP_STATS", "POS/TAG_READ"]},
              {"class": "repeat", "level": "WARN", "events": ["MOT/GATE_CHECK"],
               "data": {"gate": "blocked", "by": "speed"}}]}"#,
        )
        .unwrap();
        assert_eq!(
            rules.class_expression(true),
            "multiIf(parse_status != 'VALID', 'none', \
             level = 'DEBUG' AND (event_group, event_name) IN (('DEV', 'LOOP_STATS'), ('POS', 'TAG_READ')), 'periodic', \
             level = 'WARN' AND event_group = 'MOT' AND event_name = 'GATE_CHECK' \
             AND dynamicElement(data.`by`, 'String') = 'speed' \
             AND dynamicElement(data.`gate`, 'String') = 'blocked', 'repeat', 'none')"
        );
        let failure = rules.class_expression(false);
        assert!(failure.contains("JSONExtractString(failure_data, 'by') = 'speed'"));
        assert!(!failure.contains("dynamicElement"));
    }

    #[test]
    fn filter_conditions() {
        assert_eq!(filter_condition(NoiseFilter::Include, "nc"), "");
        assert_eq!(filter_condition(NoiseFilter::Exclude, "nc"), " AND nc = 'none'");
        assert_eq!(filter_condition(NoiseFilter::Only, "nc"), " AND nc != 'none'");
        assert_eq!(NoiseFilter::from_value("EXCLUDE"), None);
    }

    #[test]
    fn invalid_rules_fail_at_start() {
        for key in PROMOTED_KEYS {
            let json = format!(
                r#"{{"version":"t-1","rules":[{{"class":"repeat","level":"WARN","events":["MOT/GATE_CHECK"],"data":{{"{key}":"synthetic"}}}}]}}"#
            );
            assert!(NoiseRules::parse(&json).unwrap_err().contains("not a promoted key"));
        }
        for json in [
            r#"{"version":"t","rules":[{"class":"periodic","level":"ERROR","events":["DEV/LOOP_STATS"]}]}"#,
            r#"{"version":"t","rules":[{"class":"periodic","level":"FATAL","events":["DEV/LOOP_STATS"]}]}"#,
            r#"{"version":"t","rules":[{"class":"none","level":"DEBUG","events":["DEV/LOOP_STATS"]}]}"#,
            r#"{"version":"t","rules":[{"class":"periodic","level":"DEBUG","events":["DEV/LOOP_STATS') OR (1"]}]}"#,
            r#"{"version":"t","rules":[{"class":"repeat","level":"WARN","events":["MOT/GATE_CHECK"],"data":{"gate":"x' OR '1'='1"}}]}"#,
            r#"{"version":"t","rules":[{"class":"repeat","level":"WARN","events":["MOT/GATE_CHECK"],"data":{"Bad-Key":"blocked"}}]}"#,
            r#"{"version":"t","rules":[]}"#,
            r#"{"version":"T 1","rules":[{"class":"periodic","level":"DEBUG","events":["DEV/LOOP_STATS"]}]}"#,
            r#"{"version":"t","rules":[{"class":"periodic","level":"DEBUG","events":[]}]}"#,
            r#"{"version":"t","rules":[{"class":"periodic","level":"DEBUG","events":["dev/perf"]}]}"#,
            r#"{"version":"t","rules":[{"class":"repeat","level":"WARN","events":["MOT/GATE_CHECK"],"episode":{"key":"node","maxGapMs":0}}]}"#,
            r#"{"version":"t","rules":[{"class":"repeat","level":"WARN","events":["MOT/GATE_CHECK"],"episode":{"key":"node","maxGapMs":60001}}]}"#,
        ] {
            assert!(NoiseRules::parse(json).unwrap_err().starts_with("noise rules: "), "{json}");
        }
    }
}
