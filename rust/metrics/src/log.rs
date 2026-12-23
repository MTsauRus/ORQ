//! `logback_events_total{level}` like Spring's LogbackMetrics: every line the role writes to stderr is counted by
//! level. Use the macros instead of `eprintln!` so the 06 dashboard's "경고 · 오류 로그" panel and the
//! `*.errors` signals see Rust too.

use std::sync::OnceLock;

use crate::{counter, Counter};

pub struct Levels {
    pub error: Counter,
    pub warn: Counter,
    pub info: Counter,
    pub debug: Counter,
    pub trace: Counter,
}

pub fn levels() -> &'static Levels {
    static L: OnceLock<Levels> = OnceLock::new();
    L.get_or_init(|| {
        let f = counter("logback_events", "Number of log events that were enabled by the effective log level", &["level"]);
        Levels {
            error: f.with(&["error"]),
            warn: f.with(&["warn"]),
            info: f.with(&["info"]),
            debug: f.with(&["debug"]),
            trace: f.with(&["trace"]),
        }
    })
}

/// Registers the five levels at 0 so `increase()` has a series from the start.
pub fn init() {
    levels();
}

#[doc(hidden)]
pub fn emit(level: &'static str, counter: &Counter, args: std::fmt::Arguments<'_>) {
    counter.inc();
    eprintln!("{level} {args}");
}

#[macro_export]
macro_rules! error {
    ($($arg:tt)*) => { $crate::log::emit("ERROR", &$crate::log::levels().error, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! warn {
    ($($arg:tt)*) => { $crate::log::emit("WARN", &$crate::log::levels().warn, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! info {
    ($($arg:tt)*) => { $crate::log::emit("INFO", &$crate::log::levels().info, format_args!($($arg)*)) };
}

#[cfg(test)]
mod tests {
    #[test]
    fn macros_count_by_level() {
        let before = super::levels().warn.get();
        crate::warn!("something {}", 1);
        crate::error!("bad");
        assert_eq!(super::levels().warn.get(), before + 1);
        assert!(super::levels().error.get() >= 1);
        assert!(crate::render().contains("logback_events_total{level=\"debug\"} 0"));
    }
}
