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
    /// 在这条连接上执行查询，每攒够 `chunk` 字节就交给 `sink`，返回行数。
    ///
    /// 这是唯一的查询实现：一次性取回整块 body 的 `query_json` 就是它加一个
    /// ``usize::MAX`` 的阈值，两条路不会走散。真正的流式在驱动层——结果集是多少
    /// 行，内存里就只压着不到 `chunk` 字节。
    fn query_json_chunks(
        &mut self,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize>;

    /// 在这条连接上执行查询并按 `fmt` 序列化，一次返回整块 body。
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let mut body: Vec<u8> = Vec::with_capacity(1 << 16);
        let rows = self.query_json_chunks(sql, bind, fmt, usize::MAX, &mut |bytes| {
            body.extend_from_slice(bytes);
            Ok(())
        })?;
        Ok(QueryOut { body, rows })
    }

    /// 在这条连接上执行查询并输出 Arrow IPC。
    ///
    /// 默认实现报错：不是每个方言都接好了 Arrow。
    fn query_arrow(&mut self, _sql: &str, _bind: Bind) -> Result<QueryOut> {
        Err(crate::error::CoreError(
            "这个方言的快通道还没有 Arrow 输出".to_string(),
        ))
    }

    /// 执行一条写语句，返回影响行数。DDL 返回 0。
    ///
    /// 默认实现报错：不是每个方言都能写（ClickHouse 的 HTTP 接口没有会话状态）。
    fn execute(&mut self, _sql: &str, _bind: Bind) -> Result<usize> {
        Err(crate::error::CoreError(
            "这个方言的快通道不支持写入".to_string(),
        ))
    }

    /// 执行一条 INSERT 并带回自增主键。
    ///
    /// 默认实现只执行、不给 id：拿不到就别瞎猜。SQLite / MySQL 由驱动直接给；
    /// PostgreSQL 没有这个东西，要走 ``RETURNING``（由上层补）。
    fn execute_id(&mut self, sql: &str, bind: Bind) -> Result<(usize, Option<i64>)> {
        let n = self.execute(sql, bind)?;
        Ok((n, None))
    }

    /// 开事务。已经有事务在跑就报错。
    fn begin(&mut self) -> Result<()> {
        Err(crate::error::CoreError(
            "这个方言的快通道不支持事务".to_string(),
        ))
    }

    fn commit(&mut self) -> Result<()> {
        Err(crate::error::CoreError(
            "这个方言的快通道不支持事务".to_string(),
        ))
    }

    fn rollback(&mut self) -> Result<()> {
        Err(crate::error::CoreError(
            "这个方言的快通道不支持事务".to_string(),
        ))
    }

    /// 当前是否在事务里。收尾时用来决定要不要回滚。
    fn in_transaction(&self) -> bool {
        false
    }

    /// 健康检查：连接已死（服务端断开、文件被换掉等）返回 Err。
    fn ping(&mut self) -> Result<()>;
}

pub trait Dialect: Send + Sync {
    fn name(&self) -> &'static str;
    fn caps(&self) -> Caps;

    /// 新建一条连接。池化时由 `Pool` 调用，也用于无池路径。
    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>>;

    /// 在只读/读写模式下执行查询，结果按 `fmt` 序列化。
    ///
    /// 默认实现就是 `stream_json` 不限阈值：两条路只有一处实现，不会走散。
    fn query_json(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        readonly: bool,
    ) -> Result<QueryOut> {
        let mut body: Vec<u8> = Vec::with_capacity(1 << 16);
        let rows = self.stream_json(dsn, sql, bind, fmt, usize::MAX, readonly, &mut |bytes| {
            body.extend_from_slice(bytes);
            Ok(())
        })?;
        Ok(QueryOut { body, rows })
    }

    /// 拿一条新连接执行查询，边取边交给 `sink`。
    ///
    /// 默认实现走连接的分块查询；方言不需要为流式单独实现。
    fn stream_json(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        chunk: usize,
        readonly: bool,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_json_chunks(sql, bind, fmt, chunk, sink)
    }

    /// 拿一条新连接执行查询，输出 Arrow IPC。
    ///
    /// 默认实现报错：只有接了 Arrow 的方言才给。
    fn query_arrow(
        &self,
        _dsn: &str,
        _sql: &str,
        _bind: Bind,
        _readonly: bool,
    ) -> Result<QueryOut> {
        Err(crate::error::CoreError(
            "这个方言的快通道还没有 Arrow 输出".to_string(),
        ))
    }
}

/// 把 pbatis / SQLAlchemy 风格的 URL 收成 core 认的形式：
///
/// * 去掉驱动后缀：`postgresql+psycopg://` → `postgresql://`，`sqlite+pysqlite://` → `sqlite://`
/// * 别名归一：`postgresql` → `postgres`，`mariadb` → `mysql`
///
/// 其余（用户名、密码、主机、库名、参数）原样保留，不做任何解析。
pub fn normalize_dsn(dsn: &str) -> String {
    let trimmed = dsn.trim();
    let Some(colon) = trimmed.find(':') else {
        return trimmed.to_string();
    };
    let scheme = &trimmed[..colon];
    if scheme.is_empty() || scheme.contains('/') {
        return trimmed.to_string();
    }
    let base = scheme.split('+').next().unwrap_or(scheme);
    let base = match base.to_ascii_lowercase().as_str() {
        "postgresql" => "postgres",
        "mariadb" => "mysql",
        _ => base,
    };
    let rest = &trimmed[colon + 1..];
    format!("{base}:{rest}")
}

/// 按 dsn 前缀选择方言。未编译进来的方言给出明确报错。
pub fn for_dsn(dsn: &str) -> Result<&'static dyn Dialect> {
    let lower = normalize_dsn(dsn).to_ascii_lowercase();
    if lower.starts_with("sqlite:") || lower.starts_with("file:") || !lower.contains("://") {
        return Ok(&super::dialects::sqlite::SQLITE);
    }
    if lower.starts_with("postgres:") || lower.starts_with("postgresql:") {
        return Ok(&super::dialects::postgres::POSTGRES);
    }
    if lower.starts_with("clickhouse:") {
        return Ok(&super::dialects::clickhouse::CLICKHOUSE);
    }
    if lower.starts_with("mysql:") {
        return Ok(&super::dialects::mysql::MYSQL);
    }
    if lower.starts_with("duckdb:") {
        return Ok(&super::dialects::removed::DUCKDB);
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
