//! MySQL 方言：rust-mysql-simple（纯 Rust 协议实现，不引 C 库）直连，
//! 二进制协议逐行取值，用共享写器输出 JSON。
//!
//! 要点：
//!
//! * DECIMAL / JSON 在协议里都是字节串：DECIMAL 校验成合法数字后原样写，
//!   JSON 列原样透传（服务端已是 JSON 文本），其余字节串按 UTF-8 文本输出，
//!   非 UTF-8（BLOB）走 base64。
//! * MySQL 只认位置参数 `?`，命名参数在 prepare 之前明确报错。
//! * 只读连接用 `SET SESSION TRANSACTION READ ONLY`（5.6+；MariaDB 老版本不支持时忽略）。

use std::fmt::Write as _;

use mysql::consts::ColumnType;
use mysql::prelude::Queryable;
use mysql::{Conn as My, Opts, OptsBuilder, Params, Value};

use crate::arrow_out;
use crate::bind::{Bind, Val};
use crate::cell::Cell;
use crate::dialect::{Caps, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};
use crate::json;

pub static MYSQL: Mysql = Mysql;

pub struct Mysql;

impl Dialect for Mysql {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn caps(&self) -> Caps {
        Caps {
            server_json: false,
            arrow: true,
            named_params: false,
            embedded: false,
        }
    }

    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>> {
        let mut conn = My::new(opts_from_dsn(dsn)?).map_err(conn_err)?;
        if readonly {
            // 老 MariaDB / MySQL 5.5 没有这个语句：失败不致命，查询也还是只读的语义。
            let _ = conn.query_drop("SET SESSION TRANSACTION READ ONLY");
        }
        Ok(Box::new(MyConn { conn, in_tx: false }))
    }

    fn query_json(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        readonly: bool,
    ) -> Result<QueryOut> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_json(sql, bind, fmt)
    }

    fn query_arrow(&self, dsn: &str, sql: &str, bind: Bind, readonly: bool) -> Result<QueryOut> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_arrow(sql, bind)
    }
}

pub struct MyConn {
    conn: My,
    /// 事务由我们自己发 START TRANSACTION / COMMIT 管，驱动不知道。
    in_tx: bool,
}

impl Conn for MyConn {
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let mut res = match bind {
            Bind::None => self.conn.exec_iter(sql, ()).map_err(sql_err)?,
            Bind::Positional(vals) => {
                let params: Vec<Value> = vals.iter().map(to_value).collect();
                self.conn
                    .exec_iter(sql, Params::Positional(params))
                    .map_err(sql_err)?
            }
            Bind::Named(_) => {
                return Err(CoreError(
                    "mysql: named params are not supported; use positional ? placeholders".into(),
                ))
            }
        };

        let columns: Vec<String> = {
            let cols = res.columns();
            let cols: &[mysql::Column] = cols.as_ref();
            cols.iter().map(|c| c.name_str().to_string()).collect()
        };
        let types: Vec<ColumnType> = {
            let cols = res.columns();
            let cols: &[mysql::Column] = cols.as_ref();
            cols.iter().map(|c| c.column_type()).collect()
        };
        let heads = json::heads(&columns);

        let mut out: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut ib = itoa::Buffer::new();
        let mut fb = ryu::Buffer::new();
        let mut num = String::new();
        if fmt == Fmt::Json {
            json::begin(&mut out);
        }

        let mut n = 0usize;
        for row in res.by_ref() {
            let row = row.map_err(sql_err)?;
            let vals: Vec<Value> = row.unwrap();
            if fmt == Fmt::NdJson && n > 0 {
                out.push(b'\n');
            }
            json::push_row_begin(&mut out, n == 0 || fmt == Fmt::NdJson);
            for (i, v) in vals.iter().enumerate() {
                out.extend_from_slice(&heads[i]);
                let cell = map_cell(v, types.get(i).copied(), &mut num, i)?;
                json::push_cell(&mut out, cell, &mut ib, &mut fb);
            }
            json::push_row_end(&mut out);
            n += 1;
        }

        if fmt == Fmt::Json {
            json::end(&mut out);
        }
        Ok(QueryOut { body: out, rows: n })
    }

    fn query_arrow(&mut self, sql: &str, bind: Bind) -> Result<QueryOut> {
        let mut res = match bind {
            Bind::None => self.conn.exec_iter(sql, ()).map_err(sql_err)?,
            Bind::Positional(vals) => {
                let params: Vec<Value> = vals.iter().map(to_value).collect();
                self.conn
                    .exec_iter(sql, Params::Positional(params))
                    .map_err(sql_err)?
            }
            Bind::Named(_) => {
                return Err(CoreError(
                    "mysql: named params are not supported; use positional ? placeholders".into(),
                ))
            }
        };

        let (names, types) = {
            let cols = res.columns();
            let cols: &[mysql::Column] = cols.as_ref();
            (
                cols.iter()
                    .map(|c| c.name_str().to_string())
                    .collect::<Vec<_>>(),
                cols.iter().map(|c| c.column_type()).collect::<Vec<_>>(),
            )
        };
        let ncols = names.len();
        let mut cols: Vec<Vec<arrow_out::Val>> = vec![Vec::new(); ncols];
        let mut num = String::new();
        let mut n = 0usize;

        for row in res.by_ref() {
            let row = row.map_err(sql_err)?;
            let vals: Vec<Value> = row.unwrap();
            for (i, v) in vals.iter().enumerate() {
                let cell = map_cell(v, types.get(i).copied(), &mut num, i)?;
                cols[i].push(arrow_out::from_cell(cell));
            }
            n += 1;
        }

        let body = arrow_out::write_stream(&names, &cols)?;
        Ok(QueryOut { body, rows: n })
    }

    fn ping(&mut self) -> Result<()> {
        self.conn.query_drop("select 1").map_err(sql_err)
    }

    fn execute(&mut self, sql: &str, bind: Bind) -> Result<usize> {
        match bind {
            Bind::None => self.conn.exec_drop(sql, ()).map_err(sql_err)?,
            Bind::Positional(vals) => {
                let params: Vec<Value> = vals.iter().map(to_value).collect();
                self.conn
                    .exec_drop(sql, Params::Positional(params))
                    .map_err(sql_err)?
            }
            Bind::Named(_) => {
                return Err(CoreError(
                    "mysql: named params are not supported; use positional ? placeholders".into(),
                ))
            }
        }
        Ok(self.conn.affected_rows() as usize)
    }

    fn execute_id(&mut self, sql: &str, bind: Bind) -> Result<(usize, Option<i64>)> {
        let n = self.execute(sql, bind)?;
        let id = self.conn.last_insert_id();
        // MySQL 不给自增列时回 0，那不是有效 id，别当成有值
        Ok((n, if id == 0 { None } else { Some(id as i64) }))
    }

    fn begin(&mut self) -> Result<()> {
        if self.in_tx {
            return Err(CoreError("mysql: 已经有事务在跑，不能嵌套".into()));
        }
        self.conn.query_drop("START TRANSACTION").map_err(sql_err)?;
        self.in_tx = true;
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        if self.in_tx {
            self.conn.query_drop("COMMIT").map_err(sql_err)?;
            self.in_tx = false;
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        if self.in_tx {
            self.conn.query_drop("ROLLBACK").map_err(sql_err)?;
            self.in_tx = false;
        }
        Ok(())
    }

    fn in_transaction(&self) -> bool {
        self.in_tx
    }
}

/// 单个 MySQL 值 → 中性 cell。`num` 是复用的十进制/时间缓冲。
fn map_cell<'a>(
    v: &'a Value,
    ty: Option<ColumnType>,
    num: &'a mut String,
    idx: usize,
) -> Result<Cell<'a>> {
    Ok(match v {
        Value::NULL => Cell::Null,
        Value::Int(i) => Cell::Int(*i),
        Value::UInt(u) => match i64::try_from(*u) {
            Ok(i) => Cell::Int(i),
            Err(_) => {
                num.clear();
                let _ = write!(num, "{u}");
                Cell::Num(num.as_str())
            }
        },
        Value::Float(f) => Cell::Float(*f as f64),
        Value::Double(d) => Cell::Float(*d),
        Value::Bytes(b) => match ty {
            // DECIMAL：服务端给的就是十进制文本，校验后当成 JSON 数字写进去
            Some(ColumnType::MYSQL_TYPE_NEWDECIMAL) | Some(ColumnType::MYSQL_TYPE_DECIMAL) => {
                let s = std::str::from_utf8(b)
                    .map_err(|e| CoreError(format!("column {idx} decimal is not utf-8: {e}")))?;
                if !is_decimal(s) {
                    return Err(CoreError(format!(
                        "column {idx} looks like a broken decimal: {s:?}"
                    )));
                }
                num.clear();
                num.push_str(s);
                Cell::Num(num.as_str())
            }
            // JSON 列：服务端存的就是 JSON 文本，原样透传
            Some(ColumnType::MYSQL_TYPE_JSON) => {
                let s = std::str::from_utf8(b)
                    .map_err(|e| CoreError(format!("column {idx} json is not utf-8: {e}")))?;
                num.clear();
                num.push_str(s);
                Cell::Num(num.as_str())
            }
            // BIT(1..=64)：按大端整数解释
            Some(ColumnType::MYSQL_TYPE_BIT) if b.len() <= 8 => {
                let mut acc: u64 = 0;
                for &x in b {
                    acc = (acc << 8) | x as u64;
                }
                Cell::Int(acc as i64)
            }
            _ => match std::str::from_utf8(b) {
                Ok(s) => Cell::Text(s),
                Err(_) => Cell::Bytes(b),
            },
        },
        Value::Date(y, mo, d, h, mi, s, us) => {
            num.clear();
            let date_only = matches!(ty, Some(ColumnType::MYSQL_TYPE_DATE));
            if date_only {
                let _ = write!(num, "{y:04}-{mo:02}-{d:02}");
            } else if *us > 0 {
                let _ = write!(num, "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}");
            } else {
                let _ = write!(num, "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}");
            }
            Cell::Text(num.as_str())
        }
        Value::Time(neg, days, h, mi, s, us) => {
            num.clear();
            if *neg {
                num.push('-');
            }
            let hours = days * 24 + *h as u32;
            if *us > 0 {
                let _ = write!(num, "{hours:02}:{mi:02}:{s:02}.{us:06}");
            } else {
                let _ = write!(num, "{hours:02}:{mi:02}:{s:02}");
            }
            Cell::Text(num.as_str())
        }
    })
}

fn is_decimal(s: &str) -> bool {
    let body = s.strip_prefix('-').unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    let mut seen_dot = false;
    let mut seen_digit = false;
    for b in body.bytes() {
        match b {
            b'0'..=b'9' => seen_digit = true,
            b'.' if !seen_dot => seen_dot = true,
            _ => return false,
        }
    }
    seen_digit
}

fn to_value(v: &Val) -> Value {
    match v {
        Val::Null => Value::NULL,
        Val::Int(i) => Value::Int(*i),
        Val::Float(f) => Value::Double(*f),
        Val::Text(s) => Value::Bytes(s.as_bytes().to_vec()),
        Val::Bytes(b) => Value::Bytes(b.clone()),
    }
}

/// `mysql://user:pass@host:port/db` → `Opts`。不认的查询串参数直接忽略。
fn opts_from_dsn(dsn: &str) -> Result<Opts> {
    let body = dsn
        .strip_prefix("mysql://")
        .ok_or_else(|| CoreError(format!("mysql dsn must start with mysql://, got {dsn:?}")))?;

    let (rest, _query) = match body.split_once('?') {
        Some((a, b)) => (a, Some(b)),
        None => (body, None),
    };
    let (authority, db) = match rest.split_once('/') {
        Some((a, b)) => (a, b),
        None => (rest, ""),
    };
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };

    let (user, pass) = match userinfo {
        Some(u) => match u.split_once(':') {
            Some((a, b)) => (pct(a), Some(pct(b))),
            None => (pct(u), None),
        },
        None => (String::new(), None),
    };

    // IPv6 写成 [::1]:3306
    let (host, port) = if let Some(inner) = hostport.strip_prefix('[') {
        match inner.split_once(']') {
            Some((h, tail)) => (
                h.to_string(),
                tail.strip_prefix(':').and_then(|p| p.parse::<u16>().ok()),
            ),
            None => (hostport.to_string(), None),
        }
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) && !p.is_empty() => {
                (h.to_string(), p.parse::<u16>().ok())
            }
            _ => (hostport.to_string(), None),
        }
    };

    let mut b = OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .prefer_socket(false)
        .user(Some(user))
        .init(vec!["SET NAMES utf8mb4".to_string()]);
    if let Some(p) = port {
        b = b.tcp_port(p);
    }
    if let Some(p) = pass {
        b = b.pass(Some(p));
    }
    if !db.is_empty() {
        b = b.db_name(Some(pct(db)));
    }
    Ok(Opts::from(b))
}

/// 极简百分号解码：只处理 `%XX`，`+` 不当作空格（DSN 里少见）。
fn pct(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn conn_err(e: mysql::Error) -> CoreError {
    CoreError(format!("mysql: {e}"))
}

fn sql_err(e: mysql::Error) -> CoreError {
    match e {
        mysql::Error::MySqlError(e) => CoreError(format!(
            "mysql error {} ({}): {}",
            e.code, e.state, e.message
        )),
        other => CoreError(format!("mysql: {other}")),
    }
}
