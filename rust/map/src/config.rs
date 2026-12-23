//! `MapProperties` (`oht.map.*`). Read from the environment the way Spring Boot binds it:
//! `OHT_MAP_PATH`, `OHT_MAP_FORMAT`, `OHT_MAP_MAXFILEBYTES` / `OHT_MAP_MAX_FILE_BYTES`,
//! `OHT_MAP_MAXENTRYBYTES` / `OHT_MAP_MAX_ENTRY_BYTES` (the canonical dash-less name wins, like Boot).

use std::path::PathBuf;

use crate::smat2022;

#[derive(Clone, Debug, PartialEq)]
pub struct MapProperties {
    /// Map file. `None` (unset or blank) turns the map off: 404 MAP_NOT_CONFIGURED.
    pub path: Option<PathBuf>,
    /// Converter name (`MapConverter::format`), default `smat2022`.
    pub format: String,
    /// File size limit (over it: 503 MAP_UNAVAILABLE), default 32MB.
    pub max_file_bytes: u64,
    /// Inflated size limit of one part inside the file (zip bomb guard; over it: 503 MAP_INVALID), default 256MB.
    pub max_entry_bytes: u64,
}

pub const DEFAULT_MAX_FILE_BYTES: u64 = 32 << 20;
pub const DEFAULT_MAX_ENTRY_BYTES: u64 = 256 << 20;

impl Default for MapProperties {
    fn default() -> Self {
        MapProperties {
            path: None,
            format: smat2022::FORMAT.to_string(),
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_entry_bytes: DEFAULT_MAX_ENTRY_BYTES,
        }
    }
}

impl MapProperties {
    /// The record's compact constructor: a blank path is no path; both limits must be positive.
    pub fn new(path: Option<PathBuf>, format: &str, max_file_bytes: i64, max_entry_bytes: i64) -> Result<Self, String> {
        let path = path.filter(|p| !crate::java::is_blank(&p.as_os_str().to_string_lossy()));
        if max_file_bytes <= 0 || max_entry_bytes <= 0 {
            return Err("oht.map.max-file-bytes and max-entry-bytes must be positive".into());
        }
        Ok(MapProperties {
            path,
            format: format.to_string(),
            max_file_bytes: max_file_bytes as u64,
            max_entry_bytes: max_entry_bytes as u64,
        })
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Binding with any variable source (tests).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let first = |names: &[&str]| names.iter().find_map(|n| get(n));
        let path = first(&["OHT_MAP_PATH"]).map(PathBuf::from);
        let format = first(&["OHT_MAP_FORMAT"]).unwrap_or_else(|| smat2022::FORMAT.to_string());
        let max_file = match first(&["OHT_MAP_MAXFILEBYTES", "OHT_MAP_MAX_FILE_BYTES"]) {
            Some(v) => parse_data_size(&v).map_err(|e| format!("oht.map.max-file-bytes: {e}"))?,
            None => DEFAULT_MAX_FILE_BYTES as i64,
        };
        let max_entry = match first(&["OHT_MAP_MAXENTRYBYTES", "OHT_MAP_MAX_ENTRY_BYTES"]) {
            Some(v) => parse_data_size(&v).map_err(|e| format!("oht.map.max-entry-bytes: {e}"))?,
            None => DEFAULT_MAX_ENTRY_BYTES as i64,
        };
        Self::new(path, &format, max_file, max_entry)
    }
}

/// Spring `DataSize.parse` (no default-unit annotation, so bytes): `^([+-]?\d+)([a-zA-Z]{0,2})$` after trim,
/// suffix one of B, KB, MB, GB, TB (case-sensitive, powers of 1024).
pub fn parse_data_size(text: &str) -> Result<i64, String> {
    let t = text.trim();
    let digits_end = t
        .char_indices()
        .skip_while(|&(i, c)| i == 0 && (c == '+' || c == '-'))
        .find(|&(_, c)| !c.is_ascii_digit())
        .map_or(t.len(), |(i, _)| i);
    let (num, suffix) = t.split_at(digits_end);
    let digits = num.trim_start_matches(['+', '-']);
    if digits.is_empty()
        || num.len() - digits.len() > 1
        || suffix.len() > 2
        || !suffix.chars().all(|c| c.is_ascii_alphabetic())
    {
        return Err(format!("'{text}' is not a valid data size"));
    }
    let amount: i64 = num.parse().map_err(|_| format!("'{text}' is not a valid data size"))?;
    let unit: i64 = match suffix {
        "" | "B" => 1,
        "KB" => 1 << 10,
        "MB" => 1 << 20,
        "GB" => 1 << 30,
        "TB" => 1 << 40,
        _ => return Err(format!("Unknown data unit suffix '{suffix}'")),
    };
    amount.checked_mul(unit).ok_or_else(|| format!("'{text}' overflows a long"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_size() {
        assert_eq!(parse_data_size("32MB"), Ok(32 << 20));
        assert_eq!(parse_data_size(" 10 "), Ok(10));
        assert_eq!(parse_data_size("+1KB"), Ok(1024));
        assert_eq!(parse_data_size("-1"), Ok(-1));
        assert!(parse_data_size("1mb").is_err());
        assert!(parse_data_size("1 MB").is_err());
        assert!(parse_data_size("MB").is_err());
        assert!(parse_data_size("1.5MB").is_err());
    }

    #[test]
    fn env_binding() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
        };
        assert_eq!(MapProperties::from_lookup(env(&[])).unwrap(), MapProperties::default());
        let p = MapProperties::from_lookup(env(&[
            ("OHT_MAP_PATH", "/x/map.xlsx"),
            ("OHT_MAP_MAX_FILE_BYTES", "1KB"),
            ("OHT_MAP_MAXFILEBYTES", "2KB"),
            ("OHT_MAP_MAX_ENTRY_BYTES", "64"),
        ]))
        .unwrap();
        assert_eq!(p.path, Some(PathBuf::from("/x/map.xlsx")));
        assert_eq!(p.max_file_bytes, 2048);
        assert_eq!(p.max_entry_bytes, 64);
        assert_eq!(MapProperties::from_lookup(env(&[("OHT_MAP_PATH", "  ")])).unwrap().path, None);
        assert!(MapProperties::from_lookup(env(&[("OHT_MAP_MAX_ENTRY_BYTES", "0")])).is_err());
    }
}
