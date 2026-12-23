//! SRV-214 differential check (Rust side). Reads a corpus of JSON string literals (one raw line each) and prints,
//! per line, the JSON array the Java `CodecDifferentialTest` prints for the same input:
//! [parse_status, parse_error, event_time, level, group, name, data_json, shape, failure_reason].
//!
//!   codec_check <corpus.jsonl> <out.jsonl>

use std::io::{BufRead, BufReader, BufWriter, Write};

use oht_core::codec;
use oht_core::line;
use oht_core::record::LogEvent;
use oht_core::time::parse_instant;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (input, output) = (&args[1], &args[2]);
    let reader = BufReader::new(std::fs::File::open(input).expect("corpus"));
    let mut out = BufWriter::new(std::fs::File::create(output).expect("output"));
    let t = parse_instant("2030-01-01T00:00:00.007Z").unwrap();
    for line in reader.lines() {
        let line = line.expect("line");
        let raw: String = serde_json::from_str(&line).expect("corpus line is a JSON string");
        let p = line::parse(&raw);
        let event = LogEvent {
            schema_version: 1,
            device_id: "D".into(),
            source: "r/D/SideLogger/SIDEA_20300101_00.jsonl".into(),
            offset: 0,
            log_family: Some("SideLogger".into()),
            log_type: Some("SIDEA".into()),
            collected_at: t,
            received_at: t,
            event_time: p.event_time.unwrap_or(t),
            event_time_source: Some(if p.event_time.is_some() { "raw" } else { "collected_at" }.into()),
            level: Some(p.level.clone()),
            event_group: Some(p.group.clone()),
            event_name: Some(p.name.clone()),
            data_json: Some(p.data_json.to_string()),
            parse_status: Some(if p.valid { "VALID" } else { "INVALID" }.into()),
            parse_error: Some(p.parse_error.clone()),
            raw: raw.clone(),
        };
        let (shape, reason) = match codec::encode(&event) {
            Ok(e) => (e.shape, ""),
            Err(r) => (String::new(), r),
        };
        let row = serde_json::json!([
            if p.valid { "VALID" } else { "INVALID" },
            p.parse_error,
            p.event_time.map(|i| i.iso()).unwrap_or_default(),
            p.level,
            p.group,
            p.name,
            p.data_json,
            shape,
            reason
        ]);
        writeln!(out, "{row}").expect("write");
    }
}
