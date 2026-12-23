//! SRV-216 · Prometheus metrics for the Rust roles, named like the Spring Micrometer registry so the OPS-806
//! dashboards and `signals.py` read both implementations with the same PromQL.
//!
//! - One global registry; families are registered at creation and rendered in registration order.
//! - Counter → `<name>_total`, histogram → `<name>_bucket/_count/_sum`, summary → `<name>_count/_sum`,
//!   gauge → `<name>` (the caller puts the unit suffix in the name, e.g. `_seconds`, `_bytes`).
//! - Hot paths hold a child handle (atomics only); label lookup takes the family mutex and is meant for
//!   per-request / per-batch use.
//! - No external crate: the offline build (crate vendoring) stays as it is and the naming is under our control.

pub mod http;
pub mod log;
pub mod process;

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

type GaugeFn = Box<dyn Fn() -> f64 + Send + Sync>;

enum Kind {
    Counter,
    Gauge,
    Histogram(Arc<[f64]>),
    Summary,
}

enum Metric {
    Counter(AtomicU64),
    /// A monotonic value owned elsewhere (Micrometer `FunctionCounter`).
    CounterFn(Box<dyn Fn() -> u64 + Send + Sync>),
    /// f64 bits.
    Gauge(AtomicU64),
    GaugeFn(GaugeFn),
    Histogram { counts: Box<[AtomicU64]>, sum: AtomicU64, count: AtomicU64 },
    Summary { sum: AtomicU64, count: AtomicU64 },
}

struct Child {
    labels: Vec<String>,
    metric: Arc<Metric>,
}

struct Family {
    name: String,
    help: String,
    kind: Kind,
    label_names: Vec<&'static str>,
    children: Mutex<Vec<Child>>,
}

struct Registry {
    families: Mutex<Vec<Arc<Family>>>,
}

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| Registry { families: Mutex::new(Vec::new()) })
}

fn register(name: &str, help: &str, kind: Kind, label_names: &[&'static str]) -> Arc<Family> {
    let mut families = registry().families.lock().unwrap();
    if let Some(f) = families.iter().find(|f| f.name == name) {
        assert_eq!(f.label_names, label_names, "metric {name} registered twice with different labels");
        return f.clone();
    }
    let family = Arc::new(Family {
        name: name.to_string(),
        help: help.to_string(),
        kind,
        label_names: label_names.to_vec(),
        children: Mutex::new(Vec::new()),
    });
    families.push(family.clone());
    family
}

impl Family {
    fn child(&self, values: &[&str], make: impl FnOnce() -> Metric) -> Arc<Metric> {
        assert_eq!(values.len(), self.label_names.len(), "metric {}: label count", self.name);
        let mut children = self.children.lock().unwrap();
        if let Some(c) = children.iter().find(|c| c.labels.iter().zip(values).all(|(a, b)| a == b)) {
            return c.metric.clone();
        }
        let metric = Arc::new(make());
        children.push(Child { labels: values.iter().map(|v| v.to_string()).collect(), metric: metric.clone() });
        metric
    }
}

// ---------- public handles ----------

#[derive(Clone)]
pub struct CounterFamily(Arc<Family>);
#[derive(Clone)]
pub struct GaugeFamily(Arc<Family>);
#[derive(Clone)]
pub struct HistogramFamily(Arc<Family>);
#[derive(Clone)]
pub struct SummaryFamily(Arc<Family>);

#[derive(Clone)]
pub struct Counter(Arc<Metric>);
#[derive(Clone)]
pub struct Gauge(Arc<Metric>);
#[derive(Clone)]
pub struct Histogram(Arc<Metric>, Arc<[f64]>);
#[derive(Clone)]
pub struct Summary(Arc<Metric>);

/// Counter family; rendered as `<name>_total`.
pub fn counter(name: &str, help: &str, labels: &[&'static str]) -> CounterFamily {
    CounterFamily(register(name, help, Kind::Counter, labels))
}

/// Gauge family; `name` carries its own unit suffix.
pub fn gauge(name: &str, help: &str, labels: &[&'static str]) -> GaugeFamily {
    GaugeFamily(register(name, help, Kind::Gauge, labels))
}

/// Histogram family with fixed upper bounds (ascending, without +Inf); rendered with `_bucket/_count/_sum`.
pub fn histogram(name: &str, help: &str, labels: &[&'static str], buckets: &[f64]) -> HistogramFamily {
    let mut b = buckets.to_vec();
    b.sort_by(|x, y| x.partial_cmp(y).unwrap());
    HistogramFamily(register(name, help, Kind::Histogram(b.into()), labels))
}

/// Summary (Micrometer DistributionSummary without histogram): `_count/_sum`.
pub fn summary(name: &str, help: &str, labels: &[&'static str]) -> SummaryFamily {
    SummaryFamily(register(name, help, Kind::Summary, labels))
}

impl CounterFamily {
    pub fn with(&self, values: &[&str]) -> Counter {
        Counter(self.0.child(values, || Metric::Counter(AtomicU64::new(0))))
    }
    /// One-off increment by label values (locks the family; not for per-record paths).
    pub fn inc(&self, values: &[&str]) {
        self.with(values).inc();
    }
    /// A counter read from a monotonic value owned elsewhere (Micrometer `FunctionCounter`).
    pub fn with_fn(&self, values: &[&str], f: impl Fn() -> u64 + Send + Sync + 'static) {
        self.0.child(values, || Metric::CounterFn(Box::new(f)));
    }
}

impl GaugeFamily {
    pub fn with(&self, values: &[&str]) -> Gauge {
        Gauge(self.0.child(values, || Metric::Gauge(AtomicU64::new(0f64.to_bits()))))
    }
    /// A gauge computed at scrape time (Micrometer `Gauge.builder(name, obj, fn)`).
    pub fn with_fn(&self, values: &[&str], f: impl Fn() -> f64 + Send + Sync + 'static) {
        self.0.child(values, || Metric::GaugeFn(Box::new(f)));
    }
}

impl HistogramFamily {
    pub fn with(&self, values: &[&str]) -> Histogram {
        let Kind::Histogram(buckets) = &self.0.kind else { unreachable!() };
        let buckets = buckets.clone();
        let n = buckets.len();
        let metric = self.0.child(values, || Metric::Histogram {
            counts: (0..n).map(|_| AtomicU64::new(0)).collect(),
            sum: AtomicU64::new(0f64.to_bits()),
            count: AtomicU64::new(0),
        });
        Histogram(metric, buckets)
    }
}

impl SummaryFamily {
    pub fn with(&self, values: &[&str]) -> Summary {
        Summary(self.0.child(values, || Metric::Summary { sum: AtomicU64::new(0f64.to_bits()), count: AtomicU64::new(0) }))
    }
}

impl Counter {
    pub fn inc(&self) {
        self.add(1);
    }
    pub fn add(&self, n: u64) {
        if let Metric::Counter(v) = &*self.0 {
            v.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn get(&self) -> u64 {
        match &*self.0 {
            Metric::Counter(v) => v.load(Ordering::Relaxed),
            _ => 0,
        }
    }
}

impl Gauge {
    pub fn set(&self, v: f64) {
        if let Metric::Gauge(bits) = &*self.0 {
            bits.store(v.to_bits(), Ordering::Relaxed);
        }
    }
    pub fn get(&self) -> f64 {
        match &*self.0 {
            Metric::Gauge(bits) => f64::from_bits(bits.load(Ordering::Relaxed)),
            _ => f64::NAN,
        }
    }
}

fn add_f64(cell: &AtomicU64, v: f64) {
    let mut cur = cell.load(Ordering::Relaxed);
    loop {
        let next = (f64::from_bits(cur) + v).to_bits();
        match cell.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => cur = actual,
        }
    }
}

impl Histogram {
    pub fn observe(&self, v: f64) {
        if let Metric::Histogram { counts, sum, count } = &*self.0 {
            for (i, le) in self.1.iter().enumerate() {
                if v <= *le {
                    counts[i].fetch_add(1, Ordering::Relaxed);
                }
            }
            add_f64(sum, v);
            count.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn observe_duration(&self, d: std::time::Duration) {
        self.observe(d.as_secs_f64());
    }
}

impl Summary {
    pub fn record(&self, v: f64) {
        if let Metric::Summary { sum, count } = &*self.0 {
            add_f64(sum, v);
            count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Micrometer's http.server.requests / oht.store.insert buckets are generated (1 ms … max); these fixed bounds
/// cover the same range, and `histogram_quantile` interpolates inside a bucket either way.
pub const SECONDS_TO_30: [f64; 15] =
    [0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0];
pub const SECONDS_TO_60: [f64; 16] =
    [0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0];

// ---------- rendering ----------

fn fmt_f64(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        if v > 0.0 { "+Inf".into() } else { "-Inf".into() }
    } else {
        format!("{v}")
    }
}

fn escape_label(v: &str) -> String {
    let mut s = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => s.push_str("\\\\"),
            '"' => s.push_str("\\\""),
            '\n' => s.push_str("\\n"),
            c => s.push(c),
        }
    }
    s
}

fn labels_text(names: &[&str], values: &[String], extra: Option<(&str, &str)>) -> String {
    let mut parts: Vec<String> =
        names.iter().zip(values).map(|(n, v)| format!("{n}=\"{}\"", escape_label(v))).collect();
    if let Some((n, v)) = extra {
        parts.push(format!("{n}=\"{v}\""));
    }
    if parts.is_empty() { String::new() } else { format!("{{{}}}", parts.join(",")) }
}

/// The Prometheus text exposition of every registered family.
pub fn render() -> String {
    let families: Vec<Arc<Family>> = registry().families.lock().unwrap().clone();
    let mut out = String::with_capacity(16 * 1024);
    for f in families {
        let children = f.children.lock().unwrap();
        let (type_name, full) = match f.kind {
            Kind::Counter => ("counter", format!("{}_total", f.name)),
            Kind::Gauge => ("gauge", f.name.clone()),
            Kind::Histogram(_) => ("histogram", f.name.clone()),
            Kind::Summary => ("summary", f.name.clone()),
        };
        let _ = writeln!(out, "# HELP {full} {}", f.help.replace('\n', " "));
        let _ = writeln!(out, "# TYPE {full} {type_name}");
        for c in children.iter() {
            match (&f.kind, &*c.metric) {
                (Kind::Counter, Metric::Counter(v)) => {
                    let _ = writeln!(out, "{full}{} {}", labels_text(&f.label_names, &c.labels, None), v.load(Ordering::Relaxed));
                }
                (Kind::Counter, Metric::CounterFn(g)) => {
                    let _ = writeln!(out, "{full}{} {}", labels_text(&f.label_names, &c.labels, None), g());
                }
                (Kind::Gauge, Metric::Gauge(bits)) => {
                    let _ = writeln!(out, "{full}{} {}", labels_text(&f.label_names, &c.labels, None),
                                     fmt_f64(f64::from_bits(bits.load(Ordering::Relaxed))));
                }
                (Kind::Gauge, Metric::GaugeFn(g)) => {
                    let _ = writeln!(out, "{full}{} {}", labels_text(&f.label_names, &c.labels, None), fmt_f64(g()));
                }
                (Kind::Histogram(buckets), Metric::Histogram { counts, sum, count }) => {
                    for (i, le) in buckets.iter().enumerate() {
                        let _ = writeln!(out, "{full}_bucket{} {}", labels_text(&f.label_names, &c.labels, Some(("le", &fmt_f64(*le)))),
                                         counts[i].load(Ordering::Relaxed));
                    }
                    let n = count.load(Ordering::Relaxed);
                    let _ = writeln!(out, "{full}_bucket{} {n}", labels_text(&f.label_names, &c.labels, Some(("le", "+Inf"))));
                    let _ = writeln!(out, "{full}_count{} {n}", labels_text(&f.label_names, &c.labels, None));
                    let _ = writeln!(out, "{full}_sum{} {}", labels_text(&f.label_names, &c.labels, None),
                                     fmt_f64(f64::from_bits(sum.load(Ordering::Relaxed))));
                }
                (Kind::Summary, Metric::Summary { sum, count }) => {
                    let _ = writeln!(out, "{full}_count{} {}", labels_text(&f.label_names, &c.labels, None), count.load(Ordering::Relaxed));
                    let _ = writeln!(out, "{full}_sum{} {}", labels_text(&f.label_names, &c.labels, None),
                                     fmt_f64(f64::from_bits(sum.load(Ordering::Relaxed))));
                }
                _ => {}
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_counter_gauge_histogram_summary_like_micrometer() {
        let c = counter("t_requests", "requests", &["result"]);
        c.with(&["accepted"]).add(3);
        c.inc(&["rejected_4xx"]);
        let g = gauge("t_inflight_bytes", "bytes", &[]);
        g.with(&[]).set(42.0);
        gauge("t_lag", "lag", &[]).with_fn(&[], || f64::NAN);
        let h = histogram("t_insert_seconds", "insert", &["result"], &[0.1, 1.0]);
        let ok = h.with(&["ok"]);
        ok.observe(0.05);
        ok.observe(0.5);
        ok.observe(5.0);
        let s = summary("t_body_bytes", "body", &["encoding"]);
        s.with(&["gzip"]).record(100.0);
        s.with(&["gzip"]).record(300.0);

        let text = render();
        for line in [
            "# TYPE t_requests_total counter",
            "t_requests_total{result=\"accepted\"} 3",
            "t_requests_total{result=\"rejected_4xx\"} 1",
            "# TYPE t_inflight_bytes gauge",
            "t_inflight_bytes 42",
            "t_lag NaN",
            "# TYPE t_insert_seconds histogram",
            "t_insert_seconds_bucket{result=\"ok\",le=\"0.1\"} 1",
            "t_insert_seconds_bucket{result=\"ok\",le=\"1\"} 2",
            "t_insert_seconds_bucket{result=\"ok\",le=\"+Inf\"} 3",
            "t_insert_seconds_count{result=\"ok\"} 3",
            "t_insert_seconds_sum{result=\"ok\"} 5.55",
            "# TYPE t_body_bytes summary",
            "t_body_bytes_count{encoding=\"gzip\"} 2",
            "t_body_bytes_sum{encoding=\"gzip\"} 400",
        ] {
            assert!(text.lines().any(|l| l == line), "missing line {line:?} in\n{text}");
        }
    }

    #[test]
    fn same_labels_share_one_child_and_values_are_escaped() {
        let c = counter("t_shared", "x", &["k"]);
        c.with(&["a\"b"]).inc();
        c.with(&["a\"b"]).inc();
        let text = render();
        assert!(text.contains("t_shared_total{k=\"a\\\"b\"} 2"), "{text}");
        assert_eq!(text.matches("t_shared_total{").count(), 1);
    }

    #[test]
    #[should_panic(expected = "label count")]
    fn label_count_is_checked() {
        counter("t_bad", "x", &["k"]).with(&[]);
    }
}
