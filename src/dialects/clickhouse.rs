//! ClickHouse 直通方言：让服务端用 `FORMAT JSONEachRow` 序列化，原样转发字节。
//!
//! 这一层不解析结果，也不构造任何值：SQL 里没有写 `FORMAT` 时自动补上，
//! 响应体按行拼成 JSON 数组（`fmt=json`）或直接原样返回（`fmt=ndjson`）。

use std::io::Read;
use std::time::Duration;

use crate::bind::{Bind, Val};
use crate::dialect::{Caps, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};

pub static CLICKHOUSE: ClickHouse = ClickHouse;

pub struct ClickHouse;

impl Dialect for ClickHouse {
    fn name(&self) -> &'static str {
        "clickhouse"
    }

    fn caps(&self) -> Caps {
        Caps {
            server_json: true,
            arrow: true,
            // 服务端参数是 `{name:Type}` 形式，落在这里算“命名参数”
            named_params: true,
            embedded: false,
        }
    }

    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>> {
        Ok(Box::new(ChConn::new(dsn, readonly)?))
    }

    fn query_json(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        readonly: bool,
    ) -> Result<QueryOut> {
        let mut conn = ChConn::new(dsn, readonly)?;
        conn.query_json(sql, bind, fmt)
    }

    fn query_arrow(
        &self,
        dsn: &str,
        sql: &str,
        bind: Bind,
        readonly: bool,
    ) -> Result<QueryOut> {
        let mut conn = ChConn::new(dsn, readonly)?;
        conn.query_arrow(sql, bind)
    }
}

/// `clickhouse://user:pass@host:8123/db?setting=value`
struct Target {
    base: String,
    auth: Option<String>,
    params: Vec<(String, String)>,
}

impl Target {
    fn parse(dsn: &str, readonly: bool) -> Result<Self> {
        let body = dsn
            .strip_prefix("clickhouse://")
            .or_else(|| dsn.strip_prefix("clickhouse:"))
            .ok_or_else(|| CoreError(format!("bad clickhouse dsn {dsn:?}")))?;
        let body = body.trim_start_matches("//");

        let (rest, query) = match body.split_once('?') {
            Some((a, b)) => (a, b),
            None => (body, ""),
        };
        let (authority, database) = match rest.split_once('/') {
            Some((a, b)) => (a, b),
            None => (rest, ""),
        };
        let (auth, host) = match authority.rsplit_once('@') {
            Some((a, h)) => (Some(a.to_string()), h),
            None => (None, authority),
        };
        if host.is_empty() {
            return Err(CoreError("clickhouse dsn 缺少主机".into()));
        }
        let host = if host.contains(':') {
            host.to_string()
        } else {
            format!("{host}:8123")
        };

        let mut params: Vec<(String, String)> = Vec::new();
        for pair in query.split('&').filter(|s| !s.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            params.push((pct_decode(k), pct_decode(v)));
        }
        // 让 64 位整数与 decimal 保持裸数字，和其它方言的输出对齐
        for (k, v) in [
            ("output_format_json_quote_64bit_integers", "0"),
            ("output_format_json_quote_decimals", "0"),
        ] {
            if !params.iter().any(|(kk, _)| kk == k) {
                params.push((k.to_string(), v.to_string()));
            }
        }
        if readonly && !params.iter().any(|(k, _)| k == "readonly") {
            params.push(("readonly".into(), "1".into()));
        }
        let base = if database.is_empty() {
            format!("http://{host}/")
        } else {
            format!("http://{host}/?database={}", pct_encode(database))
        };
        Ok(Target { base, auth, params })
    }

    fn url(&self, extra: &[(String, String)]) -> String {
        let mut out = String::with_capacity(self.base.len() + 64);
        out.push_str(&self.base);
        let mut first = !self.base.contains('?');
        for (k, v) in self.params.iter().chain(extra.iter()) {
            out.push(if first { '?' } else { '&' });
            first = false;
            out.push_str(&pct_encode(k));
            out.push('=');
            out.push_str(&pct_encode(v));
        }
        out
    }
}

pub struct ChConn {
    target: Target,
    agent: ureq::Agent,
}

impl ChConn {
    fn new(dsn: &str, readonly: bool) -> Result<Self> {
        let target = Target::parse(dsn, readonly)?;
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            // 大结果集可能读很久，读超时交给调用方之外的上层控制
            .timeout_read(Duration::from_secs(600))
            .build();
        Ok(ChConn { target, agent })
    }

    fn post(&self, sql: &str, extra: &[(String, String)]) -> Result<Vec<u8>> {
        self.post_meta(sql, extra).map(|(body, _)| body)
    }

    /// 同 `post`，另外把 `X-ClickHouse-Summary` 带回来（Arrow 出口用它拿行数）。
    fn post_meta(
        &self,
        sql: &str,
        extra: &[(String, String)],
    ) -> Result<(Vec<u8>, Option<String>)> {
        let url = self.target.url(extra);
        let mut req = self.agent.post(&url);
        if let Some(auth) = &self.target.auth {
            // 直接给 Authorization: Basic，避免 ureq 自己再拼一次
            let enc = crate::json::b64(auth.as_bytes());
            req = req.set("Authorization", &format!("Basic {enc}"));
        }
        let resp = req.send_bytes(sql.as_bytes()).map_err(|e| match e {
            ureq::Error::Status(code, resp) => {
                let mut body = String::new();
                let _ = resp.into_reader().take(2048).read_to_string(&mut body);
                CoreError(format!("clickhouse {code}: {}", body.trim()))
            }
            other => CoreError(format!("clickhouse: {other}")),
        })?;
        let summary = resp.header("X-ClickHouse-Summary").map(str::to_string);
        let mut body = Vec::new();
        resp.into_reader()
            .read_to_end(&mut body)
            .map_err(|e| CoreError(format!("clickhouse read: {e}")))?;
        Ok((body, summary))
    }
}

/// 会返回结果集的语句：只有这些才需要补 `FORMAT`。DDL / INSERT 各自有输入格式，补了反而报错。
fn returns_rows(sql: &str) -> bool {
    let head: String = sql
        .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(
        head.as_str(),
        "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "DESC" | "EXISTS" | "EXPLAIN"
    )
}

/// SQL 里已有 FORMAT 就尊重用户的写法。
fn has_format(sql: &str) -> bool {
    let up = sql.to_ascii_uppercase();
    up.contains(" FORMAT ")
}

impl Conn for ChConn {
    fn query_json(&mut self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let extra = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(_) => {
                return Err(CoreError(
                    "clickhouse 用服务端参数 `{name:Type}` 传值，不支持位置参数；\
                     例如 `select * from t where id = {id:UInt64}` 配 params={\"id\": 1}"
                        .into(),
                ))
            }
            Bind::Named(map) => {
                let mut v = Vec::with_capacity(map.len());
                for (k, val) in map {
                    v.push((format!("param_{k}"), param_text(&val)));
                }
                v
            }
        };

        // DDL / INSERT 不补 FORMAT：它们自己的输入格式会和尾部 FORMAT 冲突
        if !returns_rows(sql) && !has_format(sql) {
            self.post(sql, &extra)?;
            return Ok(QueryOut {
                body: match fmt {
                    Fmt::Json => b"[]".to_vec(),
                    Fmt::NdJson => Vec::new(),
                },
                rows: 0,
            });
        }
        // 用户自己写了 FORMAT：尊重它，原样返回，不再包装
        if has_format(sql) {
            let body = self.post(sql, &extra)?;
            let rows = body.iter().filter(|b| **b == b'\n').count()
                + usize::from(!body.is_empty() && !body.ends_with(b"\n"));
            return Ok(QueryOut { body, rows });
        }
        let sql = format!(
            "{} FORMAT JSONEachRow",
            sql.trim_end_matches(';').trim_end()
        );
        let body = self.post(&sql, &extra)?;

        match fmt {
            // JSONEachRow 本身就是 ndjson，直通不解析
            Fmt::NdJson => {
                let rows = body.iter().filter(|b| **b == b'\n').count()
                    + usize::from(!body.is_empty() && !body.ends_with(b"\n"));
                Ok(QueryOut { body, rows })
            }
            Fmt::Json => {
                let mut out = Vec::with_capacity(body.len() + 2 + body.len() / 16);
                out.push(b'[');
                let mut rows = 0usize;
                for line in body.split(|b| *b == b'\n') {
                    let line = trim_cr(line);
                    if line.is_empty() {
                        continue;
                    }
                    if rows > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(line);
                    rows += 1;
                }
                out.push(b']');
                Ok(QueryOut { body: out, rows })
            }
        }
    }

    fn query_arrow(&mut self, sql: &str, bind: Bind) -> Result<QueryOut> {
        if has_format(sql) {
            return Err(CoreError(
                "clickhouse 的 Arrow 出口自己补 FORMAT ArrowStream，\
                 请不要在 SQL 里写 FORMAT（要自定义格式请用 query_json）"
                    .into(),
            ));
        }
        let extra = match bind {
            Bind::None => Vec::new(),
            Bind::Positional(_) => {
                return Err(CoreError(
                    "clickhouse 用服务端参数 `{name:Type}` 传值，不支持位置参数；\
                     例如 `select * from t where id = {id:UInt64}` 配 params={\"id\": 1}"
                        .into(),
                ))
            }
            Bind::Named(map) => {
                let mut v = Vec::with_capacity(map.len());
                for (k, val) in map {
                    v.push((format!("param_{k}"), param_text(&val)));
                }
                v
            }
        };
        if !returns_rows(sql) {
            return Err(CoreError(
                "这条语句不会返回结果集，Arrow 出口没有东西可给".into(),
            ));
        }
        // 服务端自己序列化成 Arrow IPC stream，这边一个字节都不解析
        let sql = format!("{} FORMAT ArrowStream", sql.trim_end_matches(';').trim_end());
        let (body, summary) = self.post_meta(&sql, &extra)?;
        let rows = summary
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .and_then(|v| v.get("read_rows").and_then(|x| x.as_str().map(str::to_string)))
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);
        Ok(QueryOut { body, rows })
    }

    fn ping(&mut self) -> Result<()> {
        self.post("SELECT 1 FORMAT JSONEachRow", &[])?;
        Ok(())
    }

    fn execute(&mut self, _sql: &str, _bind: Bind) -> Result<usize> {
        Err(CoreError(
            "clickhouse: 写入只认 INSERT ... VALUES 的批量体，快通道暂不提供；\
             写入请走 pbatis 的 session，或直接用 query_json 发 DDL/INSERT"
                .into(),
        ))
    }

    fn begin(&mut self) -> Result<()> {
        Err(CoreError(
            "clickhouse 没有事务（HTTP 接口也无会话状态），不要在这里开事务".into(),
        ))
    }
}

fn trim_cr(mut line: &[u8]) -> &[u8] {
    while let Some((&b'\r', rest)) = line.split_last() {
        line = rest;
    }
    line
}

/// 参数按 ClickHouse 的文本字面量传：字符串原样、数字裸写、NULL 用 `\N`。
fn param_text(val: &Val) -> String {
    match val {
        Val::Null => "\\N".to_string(),
        Val::Int(i) => i.to_string(),
        Val::Float(f) => f.to_string(),
        Val::Text(t) => t.clone(),
        Val::Bytes(b) => String::from_utf8_lossy(b).to_string(),
    }
}

fn pct_encode(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 15) as usize] as char);
            }
        }
    }
    out
}

fn pct_decode(s: &str) -> String {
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
    String::from_utf8_lossy(&out).to_string()
}
