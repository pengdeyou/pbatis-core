//! 方言层：不同数据库各实现一个 `Dialect`，上层只认 dsn + SQL + 参数。
//!
//! 方言自己决定“怎么把结果变成 JSON”：
//!
//! * 自序列化方言（SQLite / PostgreSQL / MySQL）：逐行取值，用共享写器输出；
//! * 直通方言（ClickHouse / DuckDB COPY / PG json_agg）：让服务端序列化，原样转发字节。

use crate::bind::Bind;
use crate::error::Result;

/// 输出格式。`Json` 是对象数组，`NdJson` 是每行一个对象。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fmt {
    Json,
    NdJson,
}

impl Fmt {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "json" => Ok(Fmt::Json),
            "ndjson" => Ok(Fmt::NdJson),
            other => Err(crate::error::CoreError(format!(
                "unknown fmt {other:?}, expected \"json\" or \"ndjson\""
            ))),
        }
    }
}

/// 方言能力，供上层判断能否走快通道。
#[derive(Debug, Clone, Copy)]
pub struct Caps {
    /// 服务端能直接吐 JSON（直通，不需要逐行序列化）
    pub server_json: bool,
    /// 能吐 Arrow IPC
    pub arrow: bool,
    /// 支持命名参数
    pub named_params: bool,
    /// 连接是进程内文件（sqlite/duckdb），不需要网络池
    pub embedded: bool,
}

/// 一次查询的执行结果。
pub struct QueryOut {
    pub body: Vec<u8>,
    pub rows: usize,
}

/// 一条活的连接。池里拿出来的就是它。
pub trait Conn: Send {
    /// 在这条连接上执行查询并按 `fmt` 序列化。
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut>;

    /// 健康检查：连接已死（服务端断开、文件被换掉等）返回 Err。
    fn ping(&mut self) -> Result<()>;
}

pub trait Dialect: Send + Sync {
    fn name(&self) -> &'static str;
    fn caps(&self) -> Caps;

    /// 新建一条连接。池化时由 `Pool` 调用，也用于无池路径。
    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>>;

    /// 在只读/读写模式下执行查询，结果按 `fmt` 序列化。
    fn query_json(&self, dsn: &str, sql: &str, bind: Bind, fmt: Fmt, readonly: bool)
        -> Result<QueryOut>;
}

/// 按 dsn 前缀选择方言。未编译进来的方言给出明确报错。
pub fn for_dsn(dsn: &str) -> Result<&'static dyn Dialect> {
    let lower = dsn.to_ascii_lowercase();
    if lower.starts_with("sqlite:") || lower.starts_with("file:") || !lower.contains("://") {
        return Ok(&super::dialects::sqlite::SQLITE);
    }
    if lower.starts_with("postgres:") || lower.starts_with("postgresql:") {
        return Ok(&super::dialects::unsupported::POSTGRES);
    }
    if lower.starts_with("clickhouse:") {
        return Ok(&super::dialects::unsupported::CLICKHOUSE);
    }
    if lower.starts_with("mysql:") {
        return Ok(&super::dialects::unsupported::MYSQL);
    }
    if lower.starts_with("duckdb:") {
        return Ok(&super::dialects::unsupported::DUCKDB);
    }
    Err(crate::error::CoreError(format!(
        "unknown dsn {dsn:?}: expected sqlite:/, postgres:/, clickhouse:/, mysql:/, duckdb:/"
    )))
}

/// sqlite dsn 里取文件路径：`sqlite:///tmp/x.db` / `sqlite://x.db` / `/tmp/x.db`
pub fn sqlite_path(dsn: &str) -> String {
    let s = dsn.strip_prefix("sqlite:").unwrap_or(dsn);
    let s = s.strip_prefix("//").unwrap_or(s);
    let body = s.trim_start_matches('/');
    if body.is_empty() || body == ":memory:" {
        ":memory:".to_string()
    } else if s.starts_with('/') {
        // 绝对路径：`sqlite:///a.db`、`sqlite:////a.db` 都归一成 `/a.db`
        format!("/{body}")
    } else {
        body.to_string()
    }
}
