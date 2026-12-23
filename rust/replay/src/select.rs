//! Pure replay rules of `QuarantineReplayer` / `QuarantineHeaders`: what one quarantine record becomes, the start
//! position of each partition, when the run is finished, and the count-only result.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;

use crate::java::parse_long;

/// Defect reason code.
pub const REASON: &str = "oht.q.reason";
/// Original place: the replay target and the duplicate key.
pub const SOURCE_TOPIC: &str = "oht.q.source.topic";
pub const SOURCE_PARTITION: &str = "oht.q.source.partition";
pub const SOURCE_OFFSET: &str = "oht.q.source.offset";
pub const SOURCE_TIMESTAMP: &str = "oht.q.source.timestamp";
pub const SCHEMA_VERSION: &str = "oht.q.schema-version";
pub const QUARANTINED_AT: &str = "oht.q.quarantined-at";
pub const WORKER: &str = "oht.q.worker";
/// Replay count: +1 on every replay, carried over when the record is quarantined again.
pub const REPLAYS: &str = "oht.q.replays";
/// Added by the replay: the quarantine position the record came from (`topic-partition@offset`).
pub const REPLAYED_FROM: &str = "oht.q.replayed-from";

/// Headers the store worker sets when it quarantines (`QuarantineHeaders.SET_ON_QUARANTINE`).
pub const SET_ON_QUARANTINE: [&str; 8] =
    [REASON, SOURCE_TOPIC, SOURCE_PARTITION, SOURCE_OFFSET, SOURCE_TIMESTAMP, SCHEMA_VERSION, QUARANTINED_AT, WORKER];

/// One Kafka header. Keys are decoded like the Java client (malformed UTF-8 becomes U+FFFD); `None` = null value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hdr<'a> {
    pub key: Cow<'a, str>,
    pub value: Option<Cow<'a, [u8]>>,
}

impl<'a> Hdr<'a> {
    pub fn new(key: impl Into<Cow<'a, str>>, value: Option<&'a [u8]>) -> Hdr<'a> {
        Hdr { key: key.into(), value: value.map(Cow::Borrowed) }
    }

    fn owned(key: &str, value: String) -> Hdr<'a> {
        Hdr { key: Cow::Owned(key.to_string()), value: Some(Cow::Owned(value.into_bytes())) }
    }
}

/// `QuarantineHeaders.text`: last header with that key, decoded as UTF-8 (lossy); null value = absent.
pub fn text(headers: &[Hdr<'_>], key: &str) -> Option<String> {
    let h = headers.iter().rev().find(|h| h.key == key)?;
    h.value.as_deref().map(|v| String::from_utf8_lossy(v).into_owned())
}

/// `QuarantineHeaders.number`: `Long.parseLong` of the text, or `fallback` when absent or not a number.
pub fn number(headers: &[Hdr<'_>], key: &str, fallback: i64) -> i64 {
    text(headers, key).and_then(|s| parse_long(&s)).unwrap_or(fallback)
}

/// A quarantine record as the replay sees it (key and value are passed through untouched by the caller).
pub struct Quarantined<'h, 'a> {
    pub topic: &'h str,
    pub partition: i32,
    pub offset: i64,
    pub headers: &'h [Hdr<'a>],
}

/// What to send to the main topic for one quarantine record.
#[derive(Debug, PartialEq, Eq)]
pub struct Replay<'a> {
    pub topic: String,
    pub headers: Vec<Hdr<'a>>,
}

/// Counts only (no record content), like `QuarantineReplayer.Result`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub dry_run: bool,
    pub read: i64,
    pub replayed: i64,
    pub duplicates: i64,
    pub skipped_no_source: i64,
    pub skipped_foreign_topic: i64,
    pub expired_before_replay: i64,
    pub by_reason: BTreeMap<String, i64>,
    pub by_replays: BTreeMap<i64, i64>,
    pub from_offsets: BTreeMap<i32, i64>,
    pub to_offsets: BTreeMap<i32, i64>,
}

/// `QuarantineReplayer.handle`: counts the record and returns what to send, or None (no source, foreign, duplicate).
pub fn handle<'a>(
    r: &Quarantined<'_, 'a>,
    main_topic: &str,
    counts: &mut Outcome,
    seen: &mut HashSet<String>,
) -> Option<Replay<'a>> {
    let h = r.headers;
    counts.read += 1;
    let reason = text(h, REASON).unwrap_or_else(|| "UNKNOWN".to_string());
    *counts.by_reason.entry(reason).or_insert(0) += 1;
    let replays = number(h, REPLAYS, 0);
    *counts.by_replays.entry(replays).or_insert(0) += 1;

    let source_topic = text(h, SOURCE_TOPIC);
    let source_partition = number(h, SOURCE_PARTITION, -1);
    let source_offset = number(h, SOURCE_OFFSET, -1);
    let source_topic = match source_topic {
        Some(t) if source_partition >= 0 && source_offset >= 0 => t,
        _ => {
            counts.skipped_no_source += 1;
            return None;
        }
    };
    // Never write to whatever topic a header names: only back to the one main topic.
    if source_topic != main_topic {
        counts.skipped_foreign_topic += 1;
        return None;
    }
    if !seen.insert(format!("{source_topic}-{source_partition}@{source_offset}")) {
        counts.duplicates += 1;
        return None;
    }
    counts.replayed += 1;
    let mut out: Vec<Hdr<'a>> = h
        .iter()
        .filter(|x| !SET_ON_QUARANTINE.contains(&x.key.as_ref()) && x.key != REPLAYED_FROM)
        .cloned()
        .collect();
    put(&mut out, REPLAYS, (replays.wrapping_add(1)).to_string());
    put(&mut out, REPLAYED_FROM, format!("{}-{}@{}", r.topic, r.partition, r.offset));
    Some(Replay { topic: source_topic, headers: out })
}

/// `QuarantineHeaders.put`: remove every header with the key, then append it.
fn put<'a>(headers: &mut Vec<Hdr<'a>>, key: &str, value: String) {
    headers.retain(|h| h.key != key);
    headers.push(Hdr::owned(key, value));
}

/// Start of one partition: the replay group's commit (already replayed before it), never before the log start.
/// Returns `(from, expired)`, where `expired` counts records deleted by retention before they were replayed.
pub fn start_position(committed: Option<i64>, log_start: i64) -> (i64, i64) {
    match committed {
        Some(c) if c < log_start => (log_start, log_start - c),
        Some(c) => (c, 0),
        None => (log_start, 0),
    }
}

/// The loop runs while any partition is still before its end snapshot.
pub fn unfinished(next: &BTreeMap<i32, i64>, ends: &BTreeMap<i32, i64>) -> bool {
    next.iter().any(|(p, n)| *n < ends[p])
}

/// Position after a poll that returned records of a partition up to `last_offset`, capped at the end snapshot.
pub fn position_after(last_offset: i64, end: i64) -> i64 {
    (last_offset + 1).min(end)
}

/// `java.lang.String.compareTo` order (UTF-16 code units), as `TreeMap<String, Long>` prints it.
fn java_order<'a, V>(map: &'a BTreeMap<String, V>) -> Vec<(&'a String, &'a V)> {
    let mut entries: Vec<_> = map.iter().collect();
    entries.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
    entries
}

fn java_map<K: fmt::Display, V: fmt::Display>(entries: impl Iterator<Item = (K, V)>) -> String {
    let parts: Vec<String> = entries.map(|(k, v)| format!("{k}={v}")).collect();
    format!("{{{}}}", parts.join(", "))
}

/// Same text as the Java record's `toString()`, so the two jobs' log lines compare directly.
impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Result[dryRun={}, read={}, replayed={}, duplicates={}, skippedNoSource={}, skippedForeignTopic={}, \
             expiredBeforeReplay={}, byReason={}, byReplays={}, fromOffsets={}, toOffsets={}]",
            self.dry_run,
            self.read,
            self.replayed,
            self.duplicates,
            self.skipped_no_source,
            self.skipped_foreign_topic,
            self.expired_before_replay,
            java_map(java_order(&self.by_reason).into_iter()),
            java_map(self.by_replays.iter()),
            java_map(self.from_offsets.iter()),
            java_map(self.to_offsets.iter()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAIN: &str = "oht.logs.v1";
    const Q: &str = "oht.logs.quarantine.v1";

    fn h<'a>(key: &'a str, value: &'a str) -> Hdr<'a> {
        Hdr::new(key, Some(value.as_bytes()))
    }

    /// Headers as the store worker writes them for a record from `MAIN` partition/offset.
    fn quarantine_headers<'a>(partition: &'a str, offset: &'a str) -> Vec<Hdr<'a>> {
        vec![
            h("trace", "t-1"),
            h(REASON, "UNSUPPORTED_SCHEMA_VERSION"),
            h(SOURCE_TOPIC, MAIN),
            h(SOURCE_PARTITION, partition),
            h(SOURCE_OFFSET, offset),
            h(SOURCE_TIMESTAMP, "1767225600000"),
            h(SCHEMA_VERSION, "2"),
            h(QUARANTINED_AT, "2030-01-01T00:00:00Z"),
            h(WORKER, "host/worker-0"),
            h(REPLAYS, "0"),
        ]
    }

    fn run<'a>(offset: i64, headers: &[Hdr<'a>], counts: &mut Outcome, seen: &mut HashSet<String>) -> Option<Replay<'a>> {
        handle(&Quarantined { topic: Q, partition: 0, offset, headers }, MAIN, counts, seen)
    }

    fn keys(r: &Replay<'_>) -> Vec<String> {
        r.headers.iter().map(|h| h.key.to_string()).collect()
    }

    #[test]
    fn replayed_record_keeps_foreign_headers_strips_quarantine_ones_and_adds_replay_headers() {
        let headers = quarantine_headers("0", "1");
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        let out = run(7, &headers, &mut counts, &mut seen).expect("replayed");
        assert_eq!(out.topic, MAIN);
        assert_eq!(keys(&out), ["trace", REPLAYS, REPLAYED_FROM]);
        assert_eq!(text(&out.headers, REPLAYS).as_deref(), Some("1"));
        assert_eq!(text(&out.headers, REPLAYED_FROM).as_deref(), Some("oht.logs.quarantine.v1-0@7"));
        assert_eq!(text(&out.headers, "trace").as_deref(), Some("t-1"));
        assert_eq!((counts.read, counts.replayed), (1, 1));
        assert_eq!(counts.by_reason, BTreeMap::from([("UNSUPPORTED_SCHEMA_VERSION".to_string(), 1)]));
        assert_eq!(counts.by_replays, BTreeMap::from([(0, 1)]));
    }

    #[test]
    fn replay_count_uses_the_last_header_and_every_old_copy_is_removed() {
        // A record replayed twice before: stale replayed-from and two replays headers in the middle.
        let mut headers = vec![h(REPLAYS, "1"), Hdr::new("x-null", None), h(REPLAYED_FROM, "old-0@3"), h("x-empty", "")];
        headers.extend(quarantine_headers("2", "5"));
        headers.retain(|x| !(x.key == REPLAYS && x.value.as_deref() == Some(b"0".as_slice())));
        headers.push(h(REPLAYS, "2"));
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        let out = run(9, &headers, &mut counts, &mut seen).expect("replayed");
        assert_eq!(keys(&out), ["x-null", "x-empty", "trace", REPLAYS, REPLAYED_FROM]);
        assert_eq!(out.headers[0].value, None, "null header value stays null");
        assert_eq!(out.headers[1].value.as_deref(), Some(b"".as_slice()), "empty header value stays empty");
        assert_eq!(text(&out.headers, REPLAYS).as_deref(), Some("3"));
        assert_eq!(text(&out.headers, REPLAYED_FROM).as_deref(), Some("oht.logs.quarantine.v1-0@9"));
        assert_eq!(counts.by_replays, BTreeMap::from([(2, 1)]));
    }

    #[test]
    fn invalid_replay_count_counts_as_zero() {
        let mut headers = quarantine_headers("0", "1");
        headers.push(h(REPLAYS, "abc"));
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        let out = run(0, &headers, &mut counts, &mut seen).unwrap();
        assert_eq!(text(&out.headers, REPLAYS).as_deref(), Some("1"));
        assert_eq!(counts.by_replays, BTreeMap::from([(0, 1)]));
    }

    #[test]
    fn same_source_is_sent_once_and_compared_as_parsed_numbers() {
        // QuarantineFlowTest: the quarantine write retried, so the same source appears twice (here also "+0"/"５").
        let first = quarantine_headers("0", "5");
        let again = quarantine_headers("+0", "\u{FF15}");
        let other = quarantine_headers("0", "6");
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        assert!(run(0, &first, &mut counts, &mut seen).is_some());
        assert!(run(1, &again, &mut counts, &mut seen).is_none());
        assert!(run(2, &other, &mut counts, &mut seen).is_some());
        assert_eq!((counts.read, counts.replayed, counts.duplicates), (3, 2, 1));
        assert_eq!(counts.by_reason["UNSUPPORTED_SCHEMA_VERSION"], 3);
    }

    #[test]
    fn records_without_a_usable_source_are_skipped() {
        let cases: Vec<Vec<Hdr<'static>>> = vec![
            vec![h(REASON, "INVALID_JSON")],
            vec![h(SOURCE_TOPIC, MAIN), h(SOURCE_PARTITION, "0")],
            vec![h(SOURCE_TOPIC, MAIN), h(SOURCE_PARTITION, "-1"), h(SOURCE_OFFSET, "4")],
            vec![h(SOURCE_TOPIC, MAIN), h(SOURCE_PARTITION, "0"), h(SOURCE_OFFSET, "x")],
            vec![Hdr::new(SOURCE_TOPIC, None), h(SOURCE_PARTITION, "0"), h(SOURCE_OFFSET, "4")],
            // last header wins: a later null topic hides an earlier valid one
            vec![h(SOURCE_TOPIC, MAIN), Hdr::new(SOURCE_TOPIC, None), h(SOURCE_PARTITION, "0"), h(SOURCE_OFFSET, "4")],
        ];
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        for (i, headers) in cases.iter().enumerate() {
            assert!(run(i as i64, headers, &mut counts, &mut seen).is_none(), "case {i}");
        }
        assert_eq!((counts.read, counts.skipped_no_source, counts.replayed), (6, 6, 0));
        assert_eq!(counts.by_reason, BTreeMap::from([("INVALID_JSON".into(), 1), ("UNKNOWN".into(), 5)]));
    }

    #[test]
    fn foreign_source_topic_is_never_written() {
        let mut headers = quarantine_headers("0", "1");
        headers.push(h(SOURCE_TOPIC, "other.topic"));
        let (mut counts, mut seen) = (Outcome::default(), HashSet::new());
        assert!(run(0, &headers, &mut counts, &mut seen).is_none());
        assert_eq!((counts.skipped_foreign_topic, counts.replayed), (1, 0));
        // a foreign record does not mark its source as seen
        assert!(seen.is_empty());
    }

    #[test]
    fn start_is_the_commit_but_never_before_the_log_start() {
        assert_eq!(start_position(None, 0), (0, 0));
        assert_eq!(start_position(None, 12), (12, 0));
        assert_eq!(start_position(Some(5), 3), (5, 0));
        assert_eq!(start_position(Some(3), 3), (3, 0));
        // committed 2 but retention removed up to 10: 8 quarantined records were lost before replay
        assert_eq!(start_position(Some(2), 10), (10, 8));
    }

    #[test]
    fn run_ends_when_every_partition_reaches_its_start_snapshot() {
        let ends = BTreeMap::from([(0, 3), (1, 0), (2, 5)]);
        assert!(unfinished(&BTreeMap::from([(0, 0), (1, 0), (2, 5)]), &ends));
        assert!(unfinished(&BTreeMap::from([(0, 3), (1, 0), (2, 4)]), &ends));
        assert!(!unfinished(&BTreeMap::from([(0, 3), (1, 0), (2, 5)]), &ends));
        // commit beyond the end snapshot (e.g. a recreated topic) is already done
        assert!(!unfinished(&BTreeMap::from([(0, 9), (1, 0), (2, 5)]), &BTreeMap::from([(0, 3), (1, 0), (2, 5)])));
        // records written after the start are left for the next run
        assert_eq!(position_after(9, 5), 5);
        assert_eq!(position_after(3, 5), 4);
    }

    #[test]
    fn result_prints_like_the_java_record() {
        let mut o = Outcome { dry_run: true, read: 3, replayed: 2, duplicates: 1, ..Outcome::default() };
        o.by_reason.insert("UNSUPPORTED_SCHEMA_VERSION".into(), 3);
        o.by_replays.insert(0, 3);
        o.from_offsets.insert(0, 0);
        o.to_offsets.insert(0, 3);
        assert_eq!(
            o.to_string(),
            "Result[dryRun=true, read=3, replayed=2, duplicates=1, skippedNoSource=0, skippedForeignTopic=0, \
             expiredBeforeReplay=0, byReason={UNSUPPORTED_SCHEMA_VERSION=3}, byReplays={0=3}, fromOffsets={0=0}, \
             toOffsets={0=3}]"
        );
        let empty = Outcome::default().to_string();
        assert!(empty.ends_with("byReason={}, byReplays={}, fromOffsets={}, toOffsets={}]"), "{empty}");
    }

    #[test]
    fn reason_order_is_java_string_order() {
        let mut o = Outcome::default();
        for k in ["\u{FFFD}", "\u{1F600}", "B", "A"] {
            o.by_reason.insert(k.into(), 1);
        }
        assert!(o.to_string().contains("byReason={A=1, B=1, \u{1F600}=1, \u{FFFD}=1}"), "{o}");
    }
}
