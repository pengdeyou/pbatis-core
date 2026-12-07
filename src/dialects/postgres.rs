//! PostgreSQL 方言：rust-postgres 二进制协议，逐行取值后直接写 JSON。
//!
//! 参数只支持位置参数（`$1, $2 …`）：PG 本身没有命名参数，上层应传 list/tuple。
//! 只读连接在会话层设置 `default_transaction_read_only=on`，写语句会被服务端拒绝。

use std::time::Duration;

use bytes::BytesMut;
use fallible_iterator::FallibleIterator;
use postgres::{Client, Config, NoTls, Row};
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
            client,
            in_tx: false,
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
        let mut conn = self.open(dsn, readonly)?;
        conn.query_json(sql, bind, fmt)
    }

    fn query_arrow(&self, dsn: &str, sql: &str, bind: Bind, readonly: bool) -> Result<QueryOut> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_arrow(sql, bind)
    }
}

pub struct PgConn {
    client: Client,
    /// 事务由我们自己发 BEGIN/COMMIT 管，驱动不知道，得在这儿记账。
    in_tx: bool,
}

impl Conn for PgConn {
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let params: Vec<PgParam> = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(vals) => vals.into_iter().map(PgParam).collect(),
            Bind::Named(_) => {
                return Err(CoreError(
                    "postgres 只支持位置参数（$1, $2 …），请用 list/tuple 传参".into(),
                ))
            }
        };
        let stmt = self.client.prepare(sql).map_err(pg_err)?;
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
        }

        if fmt == Fmt::Json {
            json::end(&mut out);
        }
        Ok(QueryOut { body: out, rows: n })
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
        let stmt = self.client.prepare(sql).map_err(pg_err)?;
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
        let stmt = self.client.prepare(sql).map_err(pg_err)?;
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
            (Val::Float(_) | Val::Int(_), "numeric") => {
                Err("numeric 参数请以字符串传入，并在 SQL 里 CAST（如 $1::text::numeric）".into())
            }
            (Val::Text(s), "text")
            | (Val::Text(s), "varchar")
            | (Val::Text(s), "bpchar")
            | (Val::Text(s), "name")
            | (Val::Text(s), "json")
            | (Val::Text(s), "jsonb") => s.as_str().to_sql(ty, out),
            (Val::Text(s), "date") => s.parse::<chrono::NaiveDate>()?.to_sql(ty, out),
            (Val::Text(s), "timestamp") => s.parse::<chrono::NaiveDateTime>()?.to_sql(ty, out),
            (Val::Text(s), "timestamptz") => {
                s.parse::<chrono::DateTime<chrono::Utc>>()?.to_sql(ty, out)
            }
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
// ---------------------------------------------------------------------------
// 两个不用额外 crate 的类型：postgres-types 没有 bigdecimal 特性，uuid 特性只认 0.8，
// 这里按二进制格式自己解码，省掉两个依赖。
// ---------------------------------------------------------------------------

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
