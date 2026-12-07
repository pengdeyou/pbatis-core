//! PostgreSQL 方言：rust-postgres 二进制协议，逐行取值后直接写 JSON。
//!
//! 参数只支持位置参数（`$1, $2 …`）：PG 本身没有命名参数，上层应传 list/tuple。
//! 只读连接在会话层设置 `default_transaction_read_only=on`，写语句会被服务端拒绝。

use std::collections::HashMap;
use std::time::Duration;

use bytes::BytesMut;
use fallible_iterator::FallibleIterator;
use postgres::{Client, Config, NoTls, Row, Statement};
use postgres_types::Kind;
use postgres_types::{to_sql_checked, FromSql, IsNull, ToSql, Type};

use crate::arrow_out;
use crate::bind::{Bind, Val};
use crate::cell::Cell;
use crate::dialect::{Caps, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};
use crate::json;

pub static POSTGRES: Pg = Pg;

pub struct Pg;

impl Dialect for Pg {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn caps(&self) -> Caps {
        Caps {
            // 服务端能直接吐 JSON，后续可以走 json_agg 直通；当前走自序列化
            server_json: true,
            arrow: true,
            named_params: false,
            embedded: false,
        }
    }

    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>> {
        let mut cfg: Config = dsn
            .parse()
            .map_err(|e| CoreError(format!("bad postgres dsn {dsn:?}: {e}")))?;
        if cfg.get_connect_timeout().is_none() {
            cfg.connect_timeout(Duration::from_secs(10));
        }
        if readonly {
            cfg.options("-c default_transaction_read_only=on");
        }
        let client = cfg.connect(NoTls).map_err(pg_err)?;
        Ok(Box::new(PgConn {
            stmts: HashMap::new(),
            client,
            in_tx: false,
        }))
    }

    fn query_arrow(&self, dsn: &str, sql: &str, bind: Bind, readonly: bool) -> Result<QueryOut> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_arrow(sql, bind)
    }
}

pub struct PgConn {
    /// 已解析的语句。PG 的 `prepare` 是一次 Parse+Describe 往返，
    /// 远程库上就是多一个 RTT，缓存下来同一条 SQL 只付一次。
    ///
    /// 必须声明在 `client` 前面：Rust 按声明顺序析构，语句引用了客户端内部
    /// 的语句表，先丢客户端再丢语句会踩到已释放内存。
    stmts: HashMap<String, Statement>,
    client: Client,
    /// 事务由我们自己发 BEGIN/COMMIT 管，驱动不知道，得在这儿记账。
    in_tx: bool,
}

/// 一条连接上最多记多少条语句。满了整表清空：真实应用里 SQL 形态很少，
/// 能走到这里说明是动态拼 SQL，清掉比逐条淘汰更省事，也不会漏内存。
const STMT_CACHE_CAP: usize = 128;

impl PgConn {
    fn prepared(&mut self, sql: &str) -> Result<Statement> {
        if let Some(stmt) = self.stmts.get(sql) {
            return Ok(stmt.clone());
        }
        let stmt = self.client.prepare(sql).map_err(pg_err)?;
        if self.stmts.len() >= STMT_CACHE_CAP {
            self.stmts.clear();
        }
        self.stmts.insert(sql.to_string(), stmt.clone());
        Ok(stmt)
    }
}

impl Conn for PgConn {
    fn query_json_chunks(
        &mut self,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let params: Vec<PgParam> = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(vals) => vals.into_iter().map(PgParam).collect(),
            Bind::Named(_) => {
                return Err(CoreError(
                    "postgres 只支持位置参数（$1, $2 …），请用 list/tuple 传参".into(),
                ))
            }
        };
        let stmt = self.prepared(sql)?;
        let columns = stmt.columns();
        let names: Vec<String> = columns.iter().map(|c| c.name().to_string()).collect();
        let types: Vec<Type> = columns.iter().map(|c| c.type_().clone()).collect();
        let heads = json::heads(&names);

        let mut out: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut ib = itoa::Buffer::new();
        let mut fb = ryu::Buffer::new();
        let mut scratch = String::new();
        if fmt == Fmt::Json {
            json::begin(&mut out);
        }

        // 流式取行：边取边写，避免把整个结果集先塞进 Vec<Row>
        // 取消令牌要在借用 client 之前取：它自己就是一条独立短连，断开时用它让
        // 服务端停下这条查询（drop 才不会一直等结果灌完）
        let cancel = self.client.cancel_token();
        let mut rows = self
            .client
            .query_raw(&stmt, params.iter().map(|p| p as &(dyn ToSql + Sync)))
            .map_err(pg_err)?;
        let mut n = 0usize;
        while let Some(row) = rows.next().map_err(pg_err)? {
            if fmt == Fmt::NdJson && n > 0 {
                out.push(b'\n');
            }
            json::push_row_begin(&mut out, n == 0 || fmt == Fmt::NdJson);
            for (i, ty) in types.iter().enumerate() {
                out.extend_from_slice(&heads[i]);
                let cell = cell_at(&row, i, ty, &mut scratch)?;
                json::push_cell(&mut out, cell, &mut ib, &mut fb);
            }
            json::push_row_end(&mut out);
            n += 1;
            if out.len() >= chunk {
                if let Err(e) = sink(&out) {
                    // 消费端不要了：先把服务端的查询取消掉，再往上抛
                    let _ = cancel.cancel_query(NoTls);
                    return Err(e);
                }
                out.clear();
            }
        }

        if fmt == Fmt::Json {
            json::end(&mut out);
        }
        if !out.is_empty() {
            if let Err(e) = sink(&out) {
                let _ = cancel.cancel_query(NoTls);
                return Err(e);
            }
        }
        Ok(n)
    }

    fn query_arrow(&mut self, sql: &str, bind: Bind) -> Result<QueryOut> {
        let params: Vec<PgParam> = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(vals) => vals.into_iter().map(PgParam).collect(),
            Bind::Named(_) => {
                return Err(CoreError(
                    "postgres 只支持位置参数（$1, $2 …），请用 list/tuple 传参".into(),
                ))
            }
        };
        let stmt = self.prepared(sql)?;
        let columns = stmt.columns();
        let names: Vec<String> = columns.iter().map(|c| c.name().to_string()).collect();
        let types: Vec<Type> = columns.iter().map(|c| c.type_().clone()).collect();
        let ncols = names.len();
        let mut cols: Vec<Vec<arrow_out::Val>> = vec![Vec::new(); ncols];
        let mut scratch = String::new();
        let mut n = 0usize;

        let mut rows = self
            .client
            .query_raw(&stmt, params.iter().map(|p| p as &(dyn ToSql + Sync)))
            .map_err(pg_err)?;
        while let Some(row) = rows.next().map_err(pg_err)? {
            for (i, ty) in types.iter().enumerate() {
                let cell = cell_at(&row, i, ty, &mut scratch)?;
                cols[i].push(arrow_out::from_cell(cell));
            }
            n += 1;
        }

        let body = arrow_out::write_stream(&names, &cols)?;
        Ok(QueryOut { body, rows: n })
    }

    fn ping(&mut self) -> Result<()> {
        self.client.simple_query("").map(|_| ()).map_err(pg_err)
    }

    fn execute(&mut self, sql: &str, bind: Bind) -> Result<usize> {
        let params: Vec<PgParam> = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(vals) => vals.into_iter().map(PgParam).collect(),
            Bind::Named(_) => {
                return Err(CoreError(
                    "postgres 只支持位置参数（$1, $2 …），请用 list/tuple 传参".into(),
                ))
            }
        };
        let stmt = self.prepared(sql)?;
        let refs: Vec<&(dyn ToSql + Sync)> =
            params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
        let n = self.client.execute(&stmt, &refs).map_err(pg_err)?;
        Ok(n as usize)
    }

    fn begin(&mut self) -> Result<()> {
        if self.in_tx {
            return Err(CoreError("postgres: 已经有事务在跑，不能嵌套".into()));
        }
        self.client.batch_execute("BEGIN").map_err(pg_err)?;
        self.in_tx = true;
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        if self.in_tx {
            self.client.batch_execute("COMMIT").map_err(pg_err)?;
            self.in_tx = false;
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        if self.in_tx {
            self.client.batch_execute("ROLLBACK").map_err(pg_err)?;
            self.in_tx = false;
        }
        Ok(())
    }

    fn in_transaction(&self) -> bool {
        self.in_tx
    }
}

fn pg_err(e: postgres::Error) -> CoreError {
    if let Some(db) = e.as_db_error() {
        let mut msg = format!("postgres: {} ({})", db.message(), db.code().code());
        if let Some(detail) = db.detail() {
            msg.push_str(&format!("; detail: {detail}"));
        }
        if let Some(hint) = db.hint() {
            msg.push_str(&format!("; hint: {hint}"));
        }
        return CoreError(msg);
    }
    CoreError(format!("postgres: {e}"))
}

/// 按列类型把一个值取成 `Cell`；JSON 和 Arrow 两条出口共用这一份映射。
///
/// `scratch` 用来放日期、十进制、json 这类需要先格式化成文本的值。
fn cell_at<'a>(row: &'a Row, i: usize, ty: &Type, scratch: &'a mut String) -> Result<Cell<'a>> {
    macro_rules! get {
        ($t:ty) => {
            row.try_get::<usize, Option<$t>>(i).map_err(pg_err)?
        };
    }
    macro_rules! text_of {
        ($v:expr) => {{
            scratch.clear();
            scratch.push_str(&$v.to_string());
            Cell::Text(scratch.as_str())
        }};
    }
    macro_rules! num_of {
        ($v:expr) => {{
            scratch.clear();
            scratch.push_str(&$v);
            Cell::Num(scratch.as_str())
        }};
    }

    Ok(match ty.name() {
        "bool" => match get!(bool) {
            Some(v) => Cell::Bool(v),
            None => Cell::Null,
        },
        "int2" => match get!(i16) {
            Some(v) => Cell::Int(v as i64),
            None => Cell::Null,
        },
        "int4" | "oid" | "xid" => match get!(i32) {
            Some(v) => Cell::Int(v as i64),
            None => Cell::Null,
        },
        "int8" => match get!(i64) {
            Some(v) => Cell::Int(v),
            None => Cell::Null,
        },
        "float4" => match get!(f32) {
            Some(v) => Cell::Float(v as f64),
            None => Cell::Null,
        },
        "float8" => match get!(f64) {
            Some(v) => Cell::Float(v),
            None => Cell::Null,
        },
        "text" | "varchar" | "bpchar" | "name" | "citext" | "unknown" => match get!(&str) {
            Some(v) => Cell::Text(v),
            None => Cell::Null,
        },
        "bytea" => match get!(&[u8]) {
            Some(v) => Cell::Bytes(v),
            None => Cell::Null,
        },
        "uuid" => match get!(PgUuid) {
            Some(v) => text_of!(v.0),
            None => Cell::Null,
        },
        "numeric" => match get!(PgNumeric) {
            Some(v) => num_of!(v.0),
            None => Cell::Null,
        },
        "date" => match get!(chrono::NaiveDate) {
            Some(v) => text_of!(v.format("%Y-%m-%d")),
            None => Cell::Null,
        },
        "time" => match get!(chrono::NaiveTime) {
            Some(v) => text_of!(v.format("%H:%M:%S%.f")),
            None => Cell::Null,
        },
        "timestamp" => match get!(chrono::NaiveDateTime) {
            Some(v) => text_of!(v.format("%Y-%m-%dT%H:%M:%S%.f")),
            None => Cell::Null,
        },
        "timestamptz" => match get!(chrono::DateTime<chrono::Utc>) {
            Some(v) => text_of!(v.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
            None => Cell::Null,
        },
        "json" | "jsonb" => match get!(serde_json::Value) {
            Some(v) => {
                // json/jsonb 要原样嵌进结果（不是转成一个字符串），
                // 所以走 Num 那条「已经合法就裸写」的路
                let text = serde_json::to_string(&v)
                    .map_err(|e| CoreError(format!("json encode failed: {e}")))?;
                num_of!(text)
            }
            None => Cell::Null,
        },
        other => {
            let kind = match ty.kind() {
                Kind::Array(inner) => format!("array of {}", inner.name()),
                Kind::Enum(_) => "enum".to_string(),
                _ => "other".to_string(),
            };
            return Err(CoreError(format!(
                "postgres 列 {other}（{kind}, oid {}）暂不支持直接序列化；\
                 请在 SQL 里 CAST 成 text / numeric / json 后再查",
                ty.oid()
            )));
        }
    })
}

/// 参数包装：按语句推断出的参数类型编码，避免 i64 绑 int4 时报类型不匹配。
#[derive(Debug)]
struct PgParam(Val);

impl ToSql for PgParam {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match (&self.0, ty.name()) {
            (Val::Null, _) => Ok(IsNull::Yes),
            (Val::Int(v), "int2") => (*v as i16).to_sql(ty, out),
            (Val::Int(v), "int4") => (*v as i32).to_sql(ty, out),
            (Val::Int(v), "int8") => v.to_sql(ty, out),
            (Val::Int(v), "float4") => (*v as f32).to_sql(ty, out),
            (Val::Int(v), "float8") => (*v as f64).to_sql(ty, out),
            (Val::Float(v), "float4") => (*v as f32).to_sql(ty, out),
            (Val::Float(v), "float8") => v.to_sql(ty, out),
            // 定点数：驱动层不带 decimal 支持，这里按 numeric 的二进制格式自己编码，
            // 调用方不必为了一个金额参数去改 SQL。
            (Val::Int(v), "numeric") => {
                out.extend_from_slice(&encode_numeric(&v.to_string())?);
                Ok(IsNull::No)
            }
            (Val::Float(v), "numeric") => {
                out.extend_from_slice(&encode_numeric(&v.to_string())?);
                Ok(IsNull::No)
            }
            (Val::Text(s), "numeric") => {
                out.extend_from_slice(&encode_numeric(s)?);
                Ok(IsNull::No)
            }
            (Val::Text(s), "text")
            | (Val::Text(s), "varchar")
            | (Val::Text(s), "bpchar")
            | (Val::Text(s), "name")
            | (Val::Text(s), "json")
            | (Val::Text(s), "jsonb") => s.as_str().to_sql(ty, out),
            (Val::Text(s), "date") => s.parse::<chrono::NaiveDate>()?.to_sql(ty, out),
            (Val::Text(s), "timestamp") => parse_ts(s)?.to_sql(ty, out),
            (Val::Text(s), "timestamptz") => parse_tstz(s)?.to_sql(ty, out),
            (Val::Bytes(b), "bytea") => b.as_slice().to_sql(ty, out),
            (val, ty_name) => {
                Err(format!("postgres 参数类型不匹配：{:?} 不能绑到 {ty_name}", val).into())
            }
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    to_sql_checked!();
}
/// 时间文本 → `NaiveDateTime`，`T` 与空格两种分隔符都收，微秒可有可无。
///
/// chrono 的 `FromStr` 只认 `%Y-%m-%dT%H:%M:%S%.f`，而参数层现在统一发 SQL 写法
/// （`2026-01-03 10:30:00.000000`，与 SQLite 的存储格式一致），所以自己试两种。
fn parse_ts(s: &str) -> Result<chrono::NaiveDateTime> {
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(v) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(v);
        }
    }
    // 只有日期也行，PG 的 timestamp 接受当天的零点
    if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).expect("00:00:00 是合法时间"));
    }
    Err(CoreError(format!("postgres: 看不懂这个时间参数：{s}")))
}

/// 带时区的时间文本 → UTC；认 RFC3339，也认不带时区的 SQL 写法（按 UTC 算）。
fn parse_tstz(s: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    if let Ok(v) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(v.with_timezone(&chrono::Utc));
    }
    Ok(parse_ts(s)?.and_utc())
}

// ---------------------------------------------------------------------------
// 两个不用额外 crate 的类型：postgres-types 没有 bigdecimal 特性，uuid 特性只认 0.8，
// 这里按二进制格式自己解码，省掉两个依赖。
// ---------------------------------------------------------------------------

/// 十进制文本 → `numeric` 的二进制（`PgNumeric` 的逆向）。
///
/// 定点数在驱动层没有现成支持（`postgres-types` 不带 decimal），与其让调用方在每条
/// SQL 里写 `$1::text::numeric`，不如在这儿把编码补上。任何十进制写法都收：整数、
/// 小数、带符号、带指数（`1e-7` 这种 Rust 给浮点数用的写法）。
pub fn encode_numeric(
    text: &str,
) -> std::result::Result<Vec<u8>, Box<dyn std::error::Error + Sync + Send>> {
    let s = text.trim();
    let (neg, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if body.eq_ignore_ascii_case("nan") {
        // NaN：ndigits=0, weight=0, sign=0xC000, dscale=0
        return Ok(vec![0, 0, 0, 0, 0xC0, 0, 0, 0]);
    }

    // 拆指数；PG 的 numeric 不带指数，得先摊平成定点写法
    let (mantissa, exp) = match body.find(['e', 'E']) {
        Some(i) => (body[..i].to_string(), body[i + 1..].parse::<i32>()?),
        None => (body.to_string(), 0),
    };
    let (int_part, frac_part) = match mantissa.find('.') {
        Some(i) => (&mantissa[..i], &mantissa[i + 1..]),
        None => (mantissa.as_str(), ""),
    };
    let digits: String = format!("{int_part}{frac_part}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("不是合法的定点数: {text:?}").into());
    }
    // 小数点在 digits 里的位置（可能 <=0 或 >=len）
    let point = int_part.len() as i32 + exp;
    let len = digits.len() as i32;
    let (whole, frac) = if point <= 0 {
        (
            "".to_string(),
            format!("{}{}", "0".repeat((-point) as usize), digits),
        )
    } else if point >= len {
        (
            format!("{}{}", digits, "0".repeat((point - len) as usize)),
            String::new(),
        )
    } else {
        (
            digits[..point as usize].to_string(),
            digits[point as usize..].to_string(),
        )
    };

    let dscale = frac.len().min(16383);
    let mut groups: Vec<i16> = Vec::new();
    let mut weight: i32 = -1;
    if !whole.is_empty() {
        let pad = (4 - whole.len() % 4) % 4;
        let padded = format!("{}{}", "0".repeat(pad), whole);
        weight = (padded.len() / 4) as i32 - 1;
        for chunk in padded.as_bytes().chunks(4) {
            groups.push(std::str::from_utf8(chunk)?.parse::<i16>()?);
        }
    }
    if !frac.is_empty() {
        let pad = (4 - frac.len() % 4) % 4;
        let padded = format!("{}{}", frac, "0".repeat(pad));
        for chunk in padded.as_bytes().chunks(4) {
            groups.push(std::str::from_utf8(chunk)?.parse::<i16>()?);
        }
    }
    // 去掉首尾的零组：PG 里 0000 既不该占 ndigits，也不该撑 weight
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    let sign: u16 = if groups.is_empty() || !neg { 0 } else { 0x4000 };

    let mut out = Vec::with_capacity(8 + groups.len() * 2);
    out.extend_from_slice(&(groups.len() as i16).to_be_bytes());
    out.extend_from_slice(&(weight as i16).to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&(dscale as i16).to_be_bytes());
    for g in groups {
        out.extend_from_slice(&g.to_be_bytes());
    }
    Ok(out)
}

/// `numeric` 的二进制格式：ndigits/weight/sign/dscale + 若干 base-10000 的 int16 位。
pub struct PgNumeric(pub String);

impl<'a> FromSql<'a> for PgNumeric {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() < 8 {
            return Err("numeric value too short".into());
        }
        let ndigits = i16::from_be_bytes([raw[0], raw[1]]) as usize;
        let weight = i16::from_be_bytes([raw[2], raw[3]]);
        let sign = u16::from_be_bytes([raw[4], raw[5]]);
        let dscale = u16::from_be_bytes([raw[6], raw[7]]) as usize;

        if sign == 0xC000 {
            return Ok(PgNumeric("NaN".into()));
        }
        let mut digits = Vec::with_capacity(ndigits);
        for i in 0..ndigits {
            let off = 8 + i * 2;
            if off + 1 >= raw.len() {
                return Err("numeric digits truncated".into());
            }
            digits.push(i16::from_be_bytes([raw[off], raw[off + 1]]));
        }

        let mut out = String::new();
        if sign == 0x4000 {
            out.push('-');
        }
        if weight < 0 {
            out.push('0');
        } else {
            for j in 0..=weight {
                let d = digits.get(j as usize).copied().unwrap_or(0);
                if j == 0 {
                    out.push_str(&d.to_string());
                } else {
                    out.push_str(&format!("{d:04}"));
                }
            }
        }
        if dscale > 0 {
            out.push('.');
            let mut produced = 0usize;
            let mut j = weight + 1;
            while produced < dscale {
                let d = if j >= 0 {
                    digits.get(j as usize).copied().unwrap_or(0)
                } else {
                    0
                };
                let chunk = format!("{d:04}");
                let take = (dscale - produced).min(4);
                out.push_str(&chunk[..take]);
                produced += take;
                j += 1;
            }
        }
        Ok(PgNumeric(out))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

/// `uuid` 的二进制格式就是 16 字节大端。
pub struct PgUuid(pub String);

impl<'a> FromSql<'a> for PgUuid {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() != 16 {
            return Err("uuid must be 16 bytes".into());
        }
        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        Ok(PgUuid(format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        )))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_roundtrip() {
        // 用解码器当参照物：编码 → 解码，文本必须回到等价写法
        let cases = [
            ("0", "0"),
            ("1", "1"),
            ("-1", "-1"),
            ("1234.5678", "1234.5678"),
            ("-1234.5678", "-1234.5678"),
            ("0.5", "0.5"),
            ("-0.5", "-0.5"),
            ("10000", "10000"),
            ("0.0001", "0.0001"),
            ("1e-7", "0.0000001"),
            ("1.5e3", "1500"),
            ("12345678901234567890.1234", "12345678901234567890.1234"),
        ];
        for (text, want) in cases {
            let bytes = encode_numeric(text).unwrap();
            let back = PgNumeric::from_sql(&Type::NUMERIC, &bytes).unwrap();
            assert_eq!(back.0, want, "encode({text}) → {}", back.0);
        }
    }

    #[test]
    fn numeric_nan() {
        let bytes = encode_numeric("NaN").unwrap();
        assert_eq!(
            PgNumeric::from_sql(&Type::NUMERIC, &bytes).unwrap().0,
            "NaN"
        );
    }
}
