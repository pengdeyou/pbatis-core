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

    fn query_arrow(&self, dsn: &str, sql: &str, bind: Bind, readonly: bool) -> Result<QueryOut> {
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

/// `Bind` → HTTP 查询串里的 `param_xxx`。CH 只认命名参数。
fn named_extra(bind: &Bind) -> Result<Vec<(String, String)>> {
    match bind {
        Bind::None => Ok(Vec::new()),
        Bind::Positional(_) => Err(CoreError(
            "clickhouse 用服务端参数 `{name:Type}` 传值，不支持位置参数；\
             例如 `select * from t where id = {id:UInt64}` 配 params={\"id\": 1}"
                .into(),
        )),
        Bind::Named(map) => Ok(map
            .iter()
            .map(|(k, val)| (format!("param_{k}"), param_text(val)))
            .collect()),
    }
}

impl ChConn {
    /// 发出去，按换行切行喂给 `on_line`。返回行数。
    fn stream_lines(
        &self,
        sql: &str,
        extra: &[(String, String)],
        on_line: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let mut reader = self.post_reader(sql, extra)?;
        let mut buf: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut rows = 0usize;
        loop {
            buf.clear();
            let n = read_line(&mut reader, &mut buf)?;
            if n == 0 {
                break;
            }
            on_line(&buf)?;
            rows += 1;
        }
        Ok(rows)
    }

    /// 发出去，原样把响应的每一块字节转发给 `sink`（用户自带 FORMAT 时走这里）。
    fn stream_post(
        &self,
        sql: &str,
        extra: &[(String, String)],
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let mut reader = self.post_reader(sql, extra)?;
        let mut buf = vec![0u8; chunk.clamp(1 << 12, 1 << 20)];
        let mut rows = 0usize;
        let mut pending_newline = true;
        loop {
            let n = reader
                .read(&mut buf)
                .map_err(|e| CoreError(format!("clickhouse read: {e}")))?;
            if n == 0 {
                break;
            }
            let bytes = &buf[..n];
            rows += bytes.iter().filter(|b| **b == b'\n').count();
            pending_newline = bytes.last() == Some(&b'\n');
            sink(bytes)?;
        }
        if !pending_newline {
            rows += 1;
        }
        Ok(rows)
    }

    /// 发出去，把响应流交出去（不读 body）。
    fn post_reader(&self, sql: &str, extra: &[(String, String)]) -> Result<Box<dyn Read + Send>> {
        let url = self.target.url(extra);
        let mut req = self.agent.post(&url);
        if let Some(auth) = &self.target.auth {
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
        Ok(Box::new(resp.into_reader()))
    }
}

/// 读到换行（含）为止；返回读到的字节数，0 表示读完了。
fn read_line(reader: &mut Box<dyn Read + Send>, out: &mut Vec<u8>) -> Result<usize> {
    let mut byte = [0u8; 1];
    let mut n = 0usize;
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(n),
            Ok(_) => {
                out.push(byte[0]);
                n += 1;
                if byte[0] == b'\n' {
                    return Ok(n);
                }
            }
            Err(e) => return Err(CoreError(format!("clickhouse read: {e}"))),
        }
    }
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
    fn query_json_chunks(
        &mut self,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let extra = named_extra(&bind)?;

        // DDL / INSERT 不补 FORMAT：它们自己的输入格式会和尾部 FORMAT 冲突
        if !returns_rows(sql) && !has_format(sql) {
            self.post(sql, &extra)?;
            match fmt {
                Fmt::Json => sink(b"[]")?,
                Fmt::NdJson => {}
            }
            return Ok(0);
        }
        // 用户自己写了 FORMAT：尊重它，原样转发字节，按行数报
        if has_format(sql) {
            let rows = self.stream_post(sql, &extra, chunk, &mut |bytes| sink(bytes))?;
            return Ok(rows);
        }
        let sql = format!(
            "{} FORMAT JSONEachRow",
            sql.trim_end_matches(';').trim_end()
        );

        // 边读边发：CH 的 JSONEachRow 一行一个对象，读到换行就整行走。JSON 数组
        // 要自己补逗号与方括号，所以这里按行拼，攒够 chunk 就交出去。
        let open_array = fmt == Fmt::Json;
        if open_array {
            sink(b"[")?;
        }
        let mut out: Vec<u8> = Vec::with_capacity(chunk.min(1 << 20).max(1 << 12));
        let mut rows = 0usize;
        let mut on_line = |line: &[u8]| -> Result<()> {
            let line = trim_eol(line);
            if line.is_empty() {
                return Ok(());
            }
            if open_array {
                if rows > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(line);
            } else {
                if rows > 0 {
                    out.push(b'\n');
                }
                out.extend_from_slice(line);
            }
            rows += 1;
            if out.len() >= chunk {
                sink(&out)?;
                out.clear();
            }
            Ok(())
        };
        self.stream_lines(&sql, &extra, &mut on_line)?;
        if open_array {
            out.push(b']');
        }
        if !out.is_empty() {
            sink(&out)?;
        }
        Ok(rows)
    }

    fn query_arrow(&mut self, sql: &str, bind: Bind) -> Result<QueryOut> {
        if has_format(sql) {
            return Err(CoreError(
                "clickhouse 的 Arrow 出口自己补 FORMAT ArrowStream，\
                 请不要在 SQL 里写 FORMAT（要自定义格式请用 query_json）"
                    .into(),
            ));
        }
        let extra = named_extra(&bind)?;
        if !returns_rows(sql) {
            return Err(CoreError(
                "这条语句不会返回结果集，Arrow 出口没有东西可给".into(),
            ));
        }
        // 服务端自己序列化成 Arrow IPC stream，这边一个字节都不解析
        let sql = format!(
            "{} FORMAT ArrowStream",
            sql.trim_end_matches(';').trim_end()
        );
        let (body, summary) = self.post_meta(&sql, &extra)?;
        let rows = summary
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .and_then(|v| {
                v.get("read_rows")
                    .and_then(|x| x.as_str().map(str::to_string))
            })
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);
        Ok(QueryOut { body, rows })
    }

    fn ping(&mut self) -> Result<()> {
        self.post("SELECT 1 FORMAT JSONEachRow", &[])?;
        Ok(())
    }

    fn execute(&mut self, sql: &str, bind: Bind) -> Result<usize> {
        // CH 没有事务也没有 last_insert_id，能给的只有「这条语句写了几行」：
        // 从 X-ClickHouse-Summary 的 written_rows 读，读不到就当 0。
        let extra = named_extra(&bind)?;
        let (_body, summary) = self.post_meta(sql, &extra)?;
        Ok(summary
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .and_then(|v| {
                v.get("written_rows")
                    .and_then(|x| x.as_str().map(str::to_string))
            })
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0))
    }

    fn begin(&mut self) -> Result<()> {
        Err(CoreError(
            "clickhouse 没有事务（HTTP 接口也无会话状态），不要在这里开事务".into(),
        ))
    }
}

/// 去掉行尾的换行（``read_line`` 会把分隔符一起带回来）。
fn trim_eol(mut line: &[u8]) -> &[u8] {
    while let [rest @ .., last] = line {
        if *last == b'\n' || *last == b'\r' {
            line = rest;
        } else {
            break;
        }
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
