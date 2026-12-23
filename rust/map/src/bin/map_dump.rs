//! Rail map xlsx -> RailMap JSON on stdout, for Java-vs-Rust differential runs. Writes nothing to disk.
//!
//! ```text
//! map_dump <file.xlsx> [--source] [--max-entry-bytes <size>] [--max-file-bytes <size>]
//! ```
//!
//! Default: the converter output exactly as Jackson writes `new Smat2022Converter().convert(path, max)`
//! (`"source":null`, compact, no trailing newline). `--source`: the API body through `MapService`, with
//! `source` filled (`loadedAt` is the current time). Sizes take Spring `DataSize` text (`256MB`, `1024`).
//! On failure the API error body `{"error":..,"message":..}` is printed and the exit code is 1.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use oht_map::config::{parse_data_size, MapProperties, DEFAULT_MAX_ENTRY_BYTES, DEFAULT_MAX_FILE_BYTES};
use oht_map::model::error_json;
use oht_map::{ConvertError, MapConverter, MapState, Smat2022Converter};

fn usage() -> ExitCode {
    eprintln!("usage: map_dump <file.xlsx> [--source] [--max-entry-bytes <size>] [--max-file-bytes <size>]");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let mut file: Option<PathBuf> = None;
    let mut with_source = false;
    let mut max_entry = DEFAULT_MAX_ENTRY_BYTES as i64;
    let mut max_file = DEFAULT_MAX_FILE_BYTES as i64;
    let mut args = std::env::args_os().skip(1);
    while let Some(a) = args.next() {
        match a.to_str() {
            Some("--source") => with_source = true,
            Some(flag @ ("--max-entry-bytes" | "--max-file-bytes")) => {
                let Some(v) = args.next().and_then(|v| v.into_string().ok()) else {
                    return usage();
                };
                let Ok(n) = parse_data_size(&v) else {
                    return usage();
                };
                if flag == "--max-entry-bytes" {
                    max_entry = n;
                } else {
                    max_file = n;
                }
            }
            Some(s) if s.starts_with("--") => return usage(),
            _ if file.is_none() => file = Some(PathBuf::from(a)),
            _ => return usage(),
        }
    }
    let Some(file) = file else {
        return usage();
    };
    if max_entry <= 0 || max_file <= 0 {
        return usage();
    }

    let (body, ok) = if with_source {
        let props = match MapProperties::new(Some(file), "smat2022", max_file, max_entry) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("{e}");
                return usage();
            }
        };
        let state = MapState::new(props).expect("smat2022 converter");
        match state.service().current() {
            Ok(loaded) => (String::from_utf8(loaded.json.to_vec()).expect("utf-8 json"), true),
            Err(e) => (error_json(e.code, &e.message), false),
        }
    } else {
        match Smat2022Converter.convert(&file, max_entry as u64) {
            Ok(map) => (map.to_json(), true),
            Err(ConvertError::Format(m)) => (error_json("MAP_INVALID", &m), false),
            Err(ConvertError::Io(_)) => (error_json("MAP_UNAVAILABLE", "rail map file is not readable"), false),
            Err(ConvertError::Runtime(_)) => (error_json("MAP_INVALID", "rail map file could not be converted"), false),
        }
    };
    let mut out = std::io::stdout().lock();
    if out.write_all(body.as_bytes()).and_then(|_| out.flush()).is_err() {
        return ExitCode::from(3);
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}
