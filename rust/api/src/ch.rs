//! ClickHouse HTTP client: server-side parameters (`{name:Type}` + `param_name=`), RowBinaryWithNamesAndTypes
//! results, the per-query settings of the Spring readers and Java-like failure descriptions.
//!
//! The Spring api role reaches ClickHouse two ways. `LogReader` and the readers built on it use client-v2
//! (`Mode::Reader`: timeout, memory, threads, result-size settings). `LogSearchReader` (DSH-503) uses QueryDSL over
//! clickhouse-jdbc, whose only setting is the `SETTINGS max_execution_time` clause in the SQL (`Mode::Jdbc`), with a
//! Hikari pool of 10 connections and a 5 s wait. The health check is a bare client-v2 query (`Mode::Plain`).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use tokio::sync::Semaphore;

use crate::config::ChConfig;
use crate::java;

#[derive(Clone, Debug, PartialEq)]
pub enum Param {
    Str(String),
    I64(i64),
    F64(f64),
}

impl From<&str> for Param {
    fn from(v: &str) -> Self {
        Param::Str(v.to_string())
    }
}
impl From<String> for Param {
    fn from(v: String) -> Self {
        Param::Str(v)
    }
}
impl From<i64> for Param {
    fn from(v: i64) -> Self {
        Param::I64(v)
    }
}
impl From<i32> for Param {
    fn from(v: i32) -> Self {
        Param::I64(v as i64)
    }
}
impl From<f64> for Param {
    fn from(v: f64) -> Self {
        Param::F64(v)
    }
}

/// Ordered parameters with `Map.put` semantics (a second put replaces the value in place).
#[derive(Clone, Debug, Default)]
pub struct Params(pub Vec<(String, Param)>);

impl Params {
    pub fn new() -> Params {
        Params(Vec::new())
    }
    pub fn put(&mut self, key: impl Into<String>, value: impl Into<Param>) {
        let key = key.into();
        let value = value.into();
        match self.0.iter_mut().find(|(k, _)| *k == key) {
            Some(slot) => slot.1 = value,
            None => self.0.push((key, value)),
        }
    }
    pub fn get(&self, key: &str) -> Option<&Param> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// ClickHouse reads HTTP String parameters in the Escaped format. Same encoding as `LogReader.query`.
pub fn escape_param(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            c => out.push(c),
        }
    }
    out
}

fn param_text(p: &Param) -> String {
    match p {
        Param::Str(s) => escape_param(s),
        Param::I64(v) => v.to_string(),
        // Java client-v2 sends Double.toString(d).
        Param::F64(v) => java::double_to_string(*v),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Str(String),
    I(i64),
    U(u64),
    F(f64),
}

#[derive(Clone, Debug)]
pub struct Row {
    names: Arc<Vec<String>>,
    cells: Vec<Cell>,
}

impl Row {
    pub fn new(names: Vec<String>, cells: Vec<Cell>) -> Row {
        Row { names: Arc::new(names), cells }
    }
    fn index(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n == name)
    }
    pub fn cell(&self, name: &str) -> &Cell {
        self.index(name).map(|i| &self.cells[i]).unwrap_or(&Cell::Null)
    }
    pub fn at(&self, i: usize) -> &Cell {
        self.cells.get(i).unwrap_or(&Cell::Null)
    }
    /// `GenericRecord.getString`: null for SQL NULL.
    pub fn string(&self, name: &str) -> Option<String> {
        cell_string(self.cell(name))
    }
    /// `GenericRecord.getLong`.
    pub fn long(&self, name: &str) -> i64 {
        cell_long(self.cell(name))
    }
    /// `GenericRecord.getObject` of a Nullable integer column.
    pub fn opt_long(&self, name: &str) -> Option<i64> {
        match self.cell(name) {
            Cell::Null => None,
            c => Some(cell_long(c)),
        }
    }
}

pub fn cell_string(c: &Cell) -> Option<String> {
    match c {
        Cell::Null => None,
        Cell::Str(s) => Some(s.clone()),
        Cell::I(v) => Some(v.to_string()),
        Cell::U(v) => Some(v.to_string()),
        Cell::F(v) => Some(java::double_to_string(*v)),
    }
}

pub fn cell_long(c: &Cell) -> i64 {
    match c {
        Cell::I(v) => *v,
        Cell::U(v) => *v as i64,
        Cell::F(v) => *v as i64,
        Cell::Str(s) => s.parse().unwrap_or(0),
        Cell::Null => 0,
    }
}

/// A failed ClickHouse call, described the way `StoreException.describe` prints the Java exception chain.
#[derive(Clone, Debug, PartialEq)]
pub enum ChError {
    Server(i32),
    /// client-v2 gave up after retrying a retryable server error: `ClientException <- ServerException`.
    ServerRetried(i32),
    Connect,
    Timeout,
    Protocol,
    PoolTimeout,
}

impl ChError {
    /// client-v2 exception chain (`LogReader.query`, health).
    pub fn describe(&self) -> String {
        match self {
            ChError::Server(code) => format!("ServerException(code={code})"),
            ChError::ServerRetried(code) => format!("ClientException <- ServerException(code={code})"),
            ChError::Connect => "ClientException <- ConnectException".into(),
            ChError::Timeout => "ClientException <- SocketTimeoutException".into(),
            ChError::Protocol | ChError::PoolTimeout => "ClientException".into(),
        }
    }

    /// QueryDSL + clickhouse-jdbc chain (`LogSearchReader`): QueryException <- SQLException <- client cause.
    pub fn describe_jdbc(&self) -> String {
        match self {
            ChError::PoolTimeout => "QueryException <- SQLTransientConnectionException".into(),
            other => {
                let chain = format!("QueryException <- SQLException <- {}", other.describe());
                chain.split(" <- ").take(4).collect::<Vec<_>>().join(" <- ")
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// `LogReader.query`: query timeout, memory, threads, result-size limits.
    Reader,
    /// QueryDSL/JDBC: settings are only the SQL `SETTINGS` clause; pool of 10 with a 5 s wait.
    Jdbc,
    /// Health: no settings.
    Plain,
}

/// Server error codes client-v2 treats as retryable (ServerException.isRetryable): server-side timeouts,
/// memory pressure and transient network/overload errors.
fn retryable(code: i32) -> bool {
    matches!(code, 3 | 159 | 202 | 203 | 209 | 210 | 241)
}

pub struct Client {
    http: HyperClient<HttpConnector, Full<Bytes>>,
    cfg: ChConfig,
    socket_timeout: Duration,
    pool: Semaphore,
}

impl Client {
    pub fn new(cfg: ChConfig) -> Client {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(Duration::from_secs(5)));
        connector.set_nodelay(true);
        let http = HyperClient::builder(TokioExecutor::new()).pool_idle_timeout(Duration::from_secs(30)).build(connector);
        let socket_timeout = cfg.insert_timeout.max(cfg.query_timeout + Duration::from_secs(5));
        Client { http, cfg, socket_timeout, pool: Semaphore::new(10) }
    }

    pub fn config(&self) -> &ChConfig {
        &self.cfg
    }

    pub async fn query(&self, sql: &str, params: &Params, query_id: Option<&str>, mode: Mode) -> Result<Vec<Row>, ChError> {
        self.query_within(sql, params, query_id, mode, self.cfg.query_timeout).await
    }

    /// `LogReader.query(..., timeout)`: `timeout` is this one query's `max_execution_time` (`Mode::Reader`), rounded up
    /// to whole seconds and at least 1 s. A search with a whole-request deadline (DSH-508) passes the time left.
    pub async fn query_within(
        &self,
        sql: &str,
        params: &Params,
        query_id: Option<&str>,
        mode: Mode,
        timeout: Duration,
    ) -> Result<Vec<Row>, ChError> {
        let _slot = if mode == Mode::Jdbc {
            Some(
                tokio::time::timeout(Duration::from_secs(5), self.pool.acquire())
                    .await
                    .map_err(|_| ChError::PoolTimeout)?
                    .expect("pool open"),
            )
        } else {
            None
        };
        let uri = self.uri(params, query_id, mode, timeout);
        let mut attempt = 0;
        loop {
            match self.send(&uri, sql).await {
                // client-v2 retries (setMaxRetries) a request that could not reach the server.
                Err(ChError::Connect) if attempt < self.cfg.query_max_retries => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                // client-v2 also retries retryable server errors and then wraps the last one in a ClientException.
                // Observed against the Java API: TIMEOUT_EXCEEDED (159) and MEMORY_LIMIT_EXCEEDED (241) take
                // (retries + 1) attempts and answer `ClientException <- ServerException(code=N)`.
                Err(ChError::Server(code)) if mode != Mode::Jdbc && retryable(code) => {
                    if attempt >= self.cfg.query_max_retries {
                        return Err(ChError::ServerRetried(code));
                    }
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    fn uri(&self, params: &Params, query_id: Option<&str>, mode: Mode, timeout: Duration) -> String {
        let mut q = form_urlencoded::Serializer::new(String::new());
        q.append_pair("database", &self.cfg.database);
        q.append_pair("default_format", "RowBinaryWithNamesAndTypes");
        if let Some(id) = query_id {
            q.append_pair("query_id", id);
        }
        if mode == Mode::Reader {
            let c = &self.cfg;
            let seconds = timeout.as_millis().div_ceil(1000).max(1);
            q.append_pair("max_execution_time", &seconds.to_string());
            q.append_pair("max_memory_usage", &c.query_max_memory_bytes.to_string());
            q.append_pair("max_threads", &c.query_max_threads.to_string());
            q.append_pair("max_result_bytes", "8388608");
            q.append_pair("result_overflow_mode", "throw");
            q.append_pair("optimize_move_to_prewhere_if_final", "0");
            q.append_pair("output_format_json_quote_64bit_integers", "0");
        }
        for (k, v) in &params.0 {
            q.append_pair(&format!("param_{k}"), &param_text(v));
        }
        format!("{}/?{}", self.cfg.url.trim_end_matches('/'), q.finish())
    }

    async fn send(&self, uri: &str, sql: &str) -> Result<Vec<Row>, ChError> {
        let req = hyper::Request::post(uri)
            .header("X-ClickHouse-User", &self.cfg.user)
            .header("X-ClickHouse-Key", &self.cfg.password)
            .header("Content-Type", "text/plain; charset=UTF-8")
            .body(Full::new(Bytes::copy_from_slice(sql.as_bytes())))
            .map_err(|_| ChError::Protocol)?;
        let work = async {
            let resp = self.http.request(req).await.map_err(|e| if e.is_connect() { ChError::Connect } else { ChError::Protocol })?;
            let status = resp.status();
            let code_header = resp
                .headers()
                .get("X-ClickHouse-Exception-Code")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<i32>().ok());
            let body = resp.into_body().collect().await.map_err(|_| ChError::Protocol)?.to_bytes();
            if !status.is_success() {
                return Err(ChError::Server(code_header.or_else(|| exception_code(&body)).unwrap_or(1000)));
            }
            parse_row_binary(&body).ok_or_else(|| exception_code(&body).map(ChError::Server).unwrap_or(ChError::Protocol))
        };
        tokio::time::timeout(self.socket_timeout, work).await.map_err(|_| ChError::Timeout)?
    }
}

/// `Code: 159. DB::Exception: ...` (status line or an exception written into a streamed body).
fn exception_code(body: &[u8]) -> Option<i32> {
    let text = String::from_utf8_lossy(body);
    let at = text.rfind("Code: ")?;
    let digits: String = text[at + 6..].chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

struct Reader<'a> {
    b: &'a [u8],
    i: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let s = self.b.get(self.i..self.i.checked_add(n)?)?;
        self.i += n;
        Some(s)
    }
    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *self.take(1)?.first()?;
            v |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }
    fn string(&mut self) -> Option<String> {
        let n = self.varint()? as usize;
        Some(String::from_utf8_lossy(self.take(n)?).into_owned())
    }
    fn fixed<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }
}

#[derive(Clone, Debug)]
enum Kind {
    Str,
    Int(usize, bool),
    Float(usize),
    Bool,
    Nullable(Box<Kind>),
}

fn kind(t: &str) -> Option<Kind> {
    let t = t.trim();
    if let Some(inner) = t.strip_prefix("LowCardinality(").and_then(|r| r.strip_suffix(')')) {
        return kind(inner);
    }
    if let Some(inner) = t.strip_prefix("Nullable(").and_then(|r| r.strip_suffix(')')) {
        return Some(Kind::Nullable(Box::new(kind(inner)?)));
    }
    Some(match t {
        "String" => Kind::Str,
        "Int8" => Kind::Int(1, true),
        "Int16" => Kind::Int(2, true),
        "Int32" => Kind::Int(4, true),
        "Int64" => Kind::Int(8, true),
        "UInt8" => Kind::Int(1, false),
        "UInt16" => Kind::Int(2, false),
        "UInt32" => Kind::Int(4, false),
        "UInt64" => Kind::Int(8, false),
        "Float32" => Kind::Float(4),
        "Float64" => Kind::Float(8),
        "Bool" => Kind::Bool,
        _ => return None,
    })
}

fn read_cell(r: &mut Reader, k: &Kind) -> Option<Cell> {
    Some(match k {
        Kind::Str => Cell::Str(r.string()?),
        Kind::Bool => Cell::I(r.fixed::<1>()?[0] as i64),
        Kind::Float(4) => Cell::F(f32::from_le_bytes(r.fixed()?) as f64),
        Kind::Float(_) => Cell::F(f64::from_le_bytes(r.fixed()?)),
        Kind::Int(n, signed) => {
            let mut buf = [0u8; 8];
            buf[..*n].copy_from_slice(r.take(*n)?);
            let raw = u64::from_le_bytes(buf);
            if *signed {
                let shift = 64 - 8 * *n as u32;
                Cell::I(((raw << shift) as i64) >> shift)
            } else {
                Cell::U(raw)
            }
        }
        Kind::Nullable(inner) => {
            if r.fixed::<1>()?[0] != 0 {
                Cell::Null
            } else {
                read_cell(r, inner)?
            }
        }
    })
}

/// RowBinaryWithNamesAndTypes. `None` when the body is not a complete result (e.g. a streamed exception).
pub fn parse_row_binary(body: &[u8]) -> Option<Vec<Row>> {
    let mut r = Reader { b: body, i: 0 };
    if body.is_empty() {
        return Some(Vec::new());
    }
    let n = r.varint()? as usize;
    let names: Vec<String> = (0..n).map(|_| r.string()).collect::<Option<_>>()?;
    let kinds: Vec<Kind> = (0..n).map(|_| r.string().and_then(|t| kind(&t))).collect::<Option<_>>()?;
    let names = Arc::new(names);
    let mut rows = Vec::new();
    while r.i < body.len() {
        let cells: Vec<Cell> = kinds.iter().map(|k| read_cell(&mut r, k)).collect::<Option<_>>()?;
        rows.push(Row { names: names.clone(), cells });
    }
    Some(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(out: &mut Vec<u8>, v: &str) {
        out.push(v.len() as u8);
        out.extend_from_slice(v.as_bytes());
    }

    #[test]
    fn row_binary_with_names_and_types() {
        let mut b = vec![4];
        for n in ["a", "b", "c", "d"] {
            s(&mut b, n);
        }
        for t in ["LowCardinality(Nullable(String))", "Int64", "Nullable(Int32)", "UInt8"] {
            s(&mut b, t);
        }
        b.push(0);
        s(&mut b, "x");
        b.extend_from_slice(&(-5i64).to_le_bytes());
        b.push(1);
        b.push(7);
        b.push(1);
        b.extend_from_slice(&9i64.to_le_bytes());
        b.push(0);
        b.extend_from_slice(&(-2i32).to_le_bytes());
        b.push(0);
        let rows = parse_row_binary(&b).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].string("a").as_deref(), Some("x"));
        assert_eq!(rows[0].long("b"), -5);
        assert_eq!(rows[0].opt_long("c"), None);
        assert_eq!(rows[0].long("d"), 7);
        assert_eq!(rows[1].string("a"), None);
        assert_eq!(rows[1].opt_long("c"), Some(-2));
        b.pop();
        assert!(parse_row_binary(&b).is_none());
    }

    #[test]
    fn string_parameters_use_the_escaped_format() {
        assert_eq!(escape_param("a\\b\t\n\r\0'%"), "a\\\\b\\t\\n\\r\\0'%");
        assert_eq!(exception_code(b"Code: 159. DB::Exception: Timeout exceeded"), Some(159));
    }

    #[test]
    fn exception_chains() {
        assert_eq!(ChError::Server(60).describe(), "ServerException(code=60)");
        assert_eq!(ChError::Connect.describe_jdbc(), "QueryException <- SQLException <- ClientException <- ConnectException");
    }
}
