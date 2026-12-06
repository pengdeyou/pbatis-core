//! DuckDB 方言：进程内分析库，逐行取值直接写 JSON。
//!
//! 与 SQLite 同属「嵌入式 + 自序列化」，区别是 DuckDB 的类型系统更宽：
//! LIST / STRUCT / MAP / ARRAY 这些嵌套类型不需要 CAST 就能直接输出 JSON
//! （PostgreSQL 那边遇到数组是明确报错的）。

use duckdb::types::{TimeUnit, Value as Dv};
use duckdb::{AccessMode, Config, Connection};

use crate::bind::{Bind, Val};
use crate::cell::Cell;
use crate::dialect::{Caps, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};
use crate::json;

pub static DUCKDB: DuckDb = DuckDb;

pub struct DuckDb;

impl Dialect for DuckDb {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn caps(&self) -> Caps {
        Caps {
            server_json: false,
            arrow: false,
            named_params: false,
            embedded: true,
        }
    }

    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>> {
        Ok(Box::new(DuckConn {
            conn: open(dsn, readonly)?,
        }))
    }

    fn query_json(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        readonly: bool,
    ) -> Result<QueryOut> {
        let mut conn = DuckConn {
            conn: open(dsn, readonly)?,
        };
        conn.query_json(sql, bind, fmt)
    }
}

/// 会返回结果集的语句。
fn returns_rows(sql: &str) -> bool {
    let head: String = sql
        .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(
        head.as_str(),
        "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "FROM" | "VALUES" | "SUMMARIZE"
    )
}

/// `duckdb:///abs/x.db` / `duckdb:x.db` / `duckdb::memory:`
fn db_path(dsn: &str) -> String {
    let s = dsn.strip_prefix("duckdb:").unwrap_or(dsn);
    let s = s.strip_prefix("//").unwrap_or(s);
    let body = s.trim_start_matches('/');
    if body.is_empty() || body == ":memory:" {
        ":memory:".to_string()
    } else if s.starts_with('/') {
        format!("/{body}")
    } else {
        body.to_string()
    }
}

fn open(dsn: &str, readonly: bool) -> Result<Connection> {
    let path = db_path(dsn);
    if path == ":memory:" {
        return Connection::open_in_memory().map_err(|e| CoreError(format!("duckdb: {e}")));
    }
    let mode = if readonly {
        AccessMode::ReadOnly
    } else {
        AccessMode::ReadWrite
    };
    let cfg = Config::default()
        .access_mode(mode)
        .map_err(|e| CoreError(format!("duckdb: {e}")))?;
    Connection::open_with_flags(&path, cfg).map_err(|e| CoreError(format!("duckdb {path}: {e}")))
}

pub struct DuckConn {
    conn: Connection,
}

impl Conn for DuckConn {
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let params: Vec<Val> = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(v) => v,
            Bind::Named(_) => {
                return Err(CoreError(
                    "duckdb 目前只支持位置参数（?），请用 list/tuple 传参".into(),
                ))
            }
        };
        // DDL / INSERT 没有结果集：duckdb 的 column_names() 对未执行的语句会 panic，
        // 所以先按语句类型分流，非查询直接 execute_batch。
        if !returns_rows(sql) {
            self.conn
                .execute_batch(sql)
                .map_err(|e| CoreError(format!("duckdb exec: {e}")))?;
            return Ok(QueryOut {
                body: match fmt {
                    Fmt::Json => b"[]".to_vec(),
                    Fmt::NdJson => Vec::new(),
                },
                rows: 0,
            });
        }
        let mut stmt = self
            .conn
            .prepare(sql)
            .map_err(|e| CoreError(format!("duckdb prepare: {e}")))?;
        let mut out: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut ib = itoa::Buffer::new();
        let mut fb = ryu::Buffer::new();
        if fmt == Fmt::Json {
            json::begin(&mut out);
        }

        let refs: Vec<&dyn duckdb::ToSql> = params.iter().map(|p| p as &dyn duckdb::ToSql).collect();
        let mut rows = stmt
            .query(refs.as_slice())
            .map_err(|e| CoreError(format!("duckdb query: {e}")))?;
        // 列名必须等语句执行过才能取（column_names 对未执行的语句会 panic）；
        // Rows 持有的是 &Statement，所以这里读名字不冲突。
        let names: Vec<String> = rows
            .as_ref()
            .map(|s| s.column_names())
            .unwrap_or_default();
        let heads = json::heads(&names);

        let mut n = 0usize;
        while let Some(row) = rows
            .next()
            .map_err(|e| CoreError(format!("duckdb row: {e}")))?
        {
            if fmt == Fmt::NdJson && n > 0 {
                out.push(b'\n');
            }
            json::push_row_begin(&mut out, n == 0 || fmt == Fmt::NdJson);
            for i in 0..heads.len() {
                // heads 里已经带了前导逗号，这里只拼接
                out.extend_from_slice(&heads[i]);
                let v: Dv = row
                    .get(i)
                    .map_err(|e| CoreError(format!("duckdb col {i}: {e}")))?;
                push_dval(&mut out, &v, &mut ib, &mut fb)?;
            }
            json::push_row_end(&mut out);
            n += 1;
        }
        if fmt == Fmt::Json {
            json::end(&mut out);
        }
        Ok(QueryOut { body: out, rows: n })
    }

    fn ping(&mut self) -> Result<()> {
        self.conn
            .execute_batch("select 1")
            .map_err(|e| CoreError(format!("duckdb ping: {e}")))
    }
}

fn push_dval(out: &mut Vec<u8>, v: &Dv, ib: &mut itoa::Buffer, fb: &mut ryu::Buffer) -> Result<()> {
    match v {
        Dv::Null => json::push_cell(out, Cell::Null, ib, fb),
        Dv::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Dv::TinyInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::SmallInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::Int(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::BigInt(i) => json::push_cell(out, Cell::Int(*i), ib, fb),
        Dv::UTinyInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::USmallInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::UInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::UBigInt(i) => json::push_cell(out, Cell::Int(*i as i64), ib, fb),
        Dv::HugeInt(i) => out.extend_from_slice(ib.format(*i).as_bytes()),
        Dv::UHugeInt(i) => out.extend_from_slice(ib.format(*i as i128).as_bytes()),
        Dv::Float(f) => json::push_cell(out, Cell::Float(*f as f64), ib, fb),
        Dv::Double(f) => json::push_cell(out, Cell::Float(*f), ib, fb),
        Dv::Decimal(d) => push_decimal(out, d.value(), d.scale()),
        Dv::Text(s) => json::push_cell(out, Cell::Text(s), ib, fb),
        Dv::Blob(b) | Dv::Geometry(b) => json::push_cell(out, Cell::Bytes(b), ib, fb),
        Dv::Enum(s) => json::push_cell(out, Cell::Text(s), ib, fb),
        Dv::Date32(days) => match chrono::NaiveDate::from_num_days_from_ce_opt(*days + 719_163) {
            Some(d) => json::push_text(out, &d.format("%Y-%m-%d").to_string()),
            None => out.extend_from_slice(b"null"),
        },
        Dv::Time64(unit, v) => json::push_text(out, &fmt_time(*unit, *v)),
        Dv::Timestamp(unit, v) => match fmt_ts(*unit, *v) {
            Some(s) => json::push_text(out, &s),
            None => out.extend_from_slice(b"null"),
        },
        Dv::List(items) | Dv::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                push_dval(out, item, ib, fb)?;
            }
            out.push(b']');
        }
        Dv::Struct(map) => {
            out.push(b'{');
            for (i, (k, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                json::push_text(out, k);
                out.push(b':');
                push_dval(out, item, ib, fb)?;
            }
            out.push(b'}');
        }
        Dv::Map(map) => {
            // DuckDB 的 MAP 是键值对数组，JSON 只有对象一种形式 → 键转字符串
            out.push(b'{');
            for (i, (k, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                match k {
                    Dv::Text(s) | Dv::Enum(s) => json::push_text(out, s),
                    Dv::Null => out.extend_from_slice(b"\"null\""),
                    other => {
                        let mut kb: Vec<u8> = Vec::new();
                        push_dval(&mut kb, other, ib, fb)?;
                        out.push(b'"');
                        out.extend_from_slice(&kb);
                        out.push(b'"');
                    }
                }
                out.push(b':');
                push_dval(out, item, ib, fb)?;
            }
            out.push(b'}');
        }
        Dv::Union(inner) => push_dval(out, inner, ib, fb)?,
        Dv::Interval {
            months,
            days,
            nanos,
        } => json::push_text(out, &format!("{months} months {days} days {nanos} ns")),
        other => {
            return Err(CoreError(format!(
                "duckdb: 暂不支持的类型 {other:?}；可以在 SQL 里 CAST 成文本"
            )))
        }
    }
    Ok(())
}

fn push_decimal(out: &mut Vec<u8>, value: i128, scale: u8) {
    let neg = value < 0;
    let mut digits = value.unsigned_abs().to_string();
    if scale == 0 {
        if neg {
            out.push(b'-');
        }
        out.extend_from_slice(digits.as_bytes());
        return;
    }
    let scale = scale as usize;
    if digits.len() <= scale {
        let pad = scale - digits.len() + 1;
        let mut s = String::with_capacity(digits.len() + pad);
        s.push_str(&"0".repeat(pad));
        s.push_str(&digits);
        digits = s;
    }
    let split = digits.len() - scale;
    if neg {
        out.push(b'-');
    }
    out.extend_from_slice(digits[..split].as_bytes());
    out.push(b'.');
    out.extend_from_slice(digits[split..].as_bytes());
}

fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

fn fmt_time(unit: TimeUnit, v: i64) -> String {
    let per = per_second(unit);
    let secs = v.div_euclid(per);
    let frac = v.rem_euclid(per);
    let frac_str = match unit {
        TimeUnit::Second => String::new(),
        TimeUnit::Millisecond => format!(".{frac:03}"),
        TimeUnit::Microsecond => format!(".{frac:06}"),
        TimeUnit::Nanosecond => format!(".{frac:09}"),
    };
    format!(
        "{:02}:{:02}:{:02}{frac_str}",
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    )
}

fn fmt_ts(unit: TimeUnit, v: i64) -> Option<String> {
    let (secs, nanos) = match unit {
        TimeUnit::Second => (v, 0u32),
        TimeUnit::Millisecond => (
            v.div_euclid(1_000),
            (v.rem_euclid(1_000) * 1_000_000) as u32,
        ),
        TimeUnit::Microsecond => (
            v.div_euclid(1_000_000),
            (v.rem_euclid(1_000_000) * 1_000) as u32,
        ),
        TimeUnit::Nanosecond => (
            v.div_euclid(1_000_000_000),
            v.rem_euclid(1_000_000_000) as u32,
        ),
    };
    let dt = chrono::DateTime::from_timestamp(secs, nanos)?;
    let s = match unit {
        TimeUnit::Second => dt.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        TimeUnit::Millisecond => dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        TimeUnit::Microsecond => dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
        TimeUnit::Nanosecond => dt.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string(),
    };
    Some(s)
}

impl duckdb::ToSql for Val {
    fn to_sql(&self) -> duckdb::Result<duckdb::types::ToSqlOutput<'_>> {
        use duckdb::types::{ToSqlOutput, Value as D, ValueRef};
        Ok(match self {
            Val::Null => ToSqlOutput::Owned(D::Null),
            Val::Int(i) => ToSqlOutput::Owned(D::BigInt(*i)),
            Val::Float(f) => ToSqlOutput::Owned(D::Double(*f)),
            Val::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
            Val::Bytes(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
        })
    }
}