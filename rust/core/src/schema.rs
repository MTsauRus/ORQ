//! Log schema files. A file with the same name under `OHT_SCHEMA_DIR` (the real schema, kept outside the repository)
//! wins over the fabricated sample compiled into the binary. `names.json` maps the real event, field and value names of a
//! log to the sample names this code uses; the sample table is empty, so names are read as they are.

use std::collections::HashMap;
use std::path::Path;
use std::sync::LazyLock;

use serde_json::Value;

pub fn read(name: &str, sample: &'static str) -> String {
    let Some(dir) = std::env::var_os("OHT_SCHEMA_DIR").filter(|d| !d.is_empty()) else {
        return sample.to_string();
    };
    let file = Path::new(&dir).join(name);
    match std::fs::read_to_string(&file) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => sample.to_string(),
        Err(e) => panic!("schema file {}: {e}", file.display()),
    }
}

#[derive(Default)]
struct Names {
    /// real group -> real event name -> sample event name
    events: HashMap<String, HashMap<String, String>>,
    fields: HashMap<String, String>,
    values: HashMap<String, String>,
}

static NAMES: LazyLock<Names> = LazyLock::new(|| {
    let table: Value = serde_json::from_str(&read("names.json", include_str!("../resources/names.json"))).expect("names.json");
    let pairs = |key: &str| -> Vec<(String, String)> {
        table[key]
            .as_object()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.as_str().expect("names.json value").to_string())).collect())
            .unwrap_or_default()
    };
    let mut names = Names::default();
    for (sample, real) in pairs("events") {
        let (_, sample_name) = sample.split_once('/').expect("names.json event");
        let (group, real_name) = real.split_once('/').expect("names.json event");
        names.events.entry(group.to_string()).or_default().insert(real_name.to_string(), sample_name.to_string());
    }
    names.fields = pairs("fields").into_iter().collect();
    names.values = pairs("values").into_iter().collect();
    names
});

/// The event name this code uses for a log's `grp` · `ev` (no allocation: the ingest asks for every line).
pub fn event_name<'a>(group: &str, name: &'a str) -> &'a str {
    NAMES.events.get(group).and_then(|m| m.get(name)).map_or(name, String::as_str)
}

/// The name a log actually writes for a field this code calls `name`.
pub fn field(name: &str) -> &str {
    NAMES.fields.get(name).map_or(name, String::as_str)
}

pub fn value(name: &str) -> &str {
    NAMES.values.get(name).map_or(name, String::as_str)
}
