//! SRV-214 store-worker CPU breakdown without Kafka or ClickHouse. Builds Kafka v1 messages from a raw corpus
//! (JSON string per line, like the gateway would), then times each per-row stage of the store worker:
//! message decode (RecordDecoder), LogBodyCodec encode, promoted columns. Prints only counts and timings.
//!
//!   prep_bench <corpus.jsonl> [max_rows]

use std::io::{BufRead, BufReader};
use std::time::Instant as Clock;

use oht_core::columns::promoted;
use oht_core::record::{decode, Decoded};
use oht_core::{codec, line};

#[cfg(all(feature = "mimalloc", feature = "jemalloc"))]
compile_error!("Choose only one allocator feature: mimalloc or jemalloc");

#[cfg(all(feature = "mimalloc", not(feature = "jemalloc")))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let max: usize = args.get(2).and_then(|v| v.parse().ok()).unwrap_or(usize::MAX);
    let reader = BufReader::new(std::fs::File::open(&args[1]).expect("corpus"));
    let mut messages = Vec::new();
    for line_text in reader.lines().take(max) {
        let raw: String = serde_json::from_str(&line_text.expect("line")).expect("JSON string");
        let p = line::parse(&raw);
        let t = "2030-01-01T00:00:00.949004Z";
        let event_time = p.event_time.map(|i| i.iso()).unwrap_or_else(|| t.to_string());
        let msg = serde_json::json!({
            "schema_version": 1, "device_id": "OHT-0001", "source": "r/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl",
            "offset": messages.len(), "log_family": "SideLogger", "log_type": "SIDEA", "collected_at": t,
            "received_at": "2030-01-01T00:00:01.5Z", "event_time": event_time,
            "event_time_source": if p.event_time.is_some() { "raw" } else { "collected_at" },
            "level": p.level, "event_group": p.group, "event_name": p.name, "data_json": p.data_json,
            "parse_status": if p.valid { "VALID" } else { "INVALID" }, "parse_error": p.parse_error, "raw": raw,
        });
        messages.push(serde_json::to_vec(&msg).expect("message"));
    }
    let rows = messages.len();

    let start = Clock::now();
    let events: Vec<_> = messages
        .iter()
        .filter_map(|m| match decode(Some(m)) {
            Decoded::Valid(e) => Some(e),
            Decoded::Defect { .. } => None,
        })
        .collect();
    let decode_s = start.elapsed().as_secs_f64();

    let start = Clock::now();
    let encoded: Vec<_> = events.iter().map(codec::encode).collect();
    let encode_s = start.elapsed().as_secs_f64();

    let start = Clock::now();
    let mut search_bytes = 0usize;
    for (event, enc) in events.iter().zip(&encoded) {
        if let Ok(enc) = enc {
            search_bytes += promoted(event, &enc.data).search_text.len();
        }
    }
    let promoted_s = start.elapsed().as_secs_f64();

    let ok = encoded.iter().filter(|e| e.is_ok()).count();
    let per = |s: f64| (s / rows as f64 * 1e9).round() / 1e3;
    println!(
        "{}",
        serde_json::json!({
            "rows": rows, "decoded": events.len(), "normal": ok, "failures": encoded.len() - ok,
            "us_per_row": {"decode": per(decode_s), "encode": per(encode_s), "promoted": per(promoted_s),
                           "total": per(decode_s + encode_s + promoted_s)},
            "search_text_bytes": search_bytes
        })
    );
}
