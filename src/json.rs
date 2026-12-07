//! JSON 输出：直接写 `Vec<u8>`，不构造 `Value`、不逐列分配字符串。

use crate::cell::Cell;

const HEX: &[u8; 16] = b"0123456789abcdef";

/// 列名头一次性转义好，形如 `,"name":`，行内只做 memcpy。
pub fn heads(columns: &[String]) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(columns.len());
    for (i, name) in columns.iter().enumerate() {
        let mut h = Vec::with_capacity(name.len() + 4);
        if i > 0 {
            h.push(b',');
        }
        push_text(&mut h, name);
        h.push(b':');
        out.push(h);
    }
    out
}

pub fn begin(buf: &mut Vec<u8>) {
    buf.push(b'[');
}

pub fn end(buf: &mut Vec<u8>) {
    buf.push(b']');
}

pub fn push_row_begin(buf: &mut Vec<u8>, first: bool) {
    if !first {
        buf.push(b',');
    }
    buf.push(b'{');
}

pub fn push_row_end(buf: &mut Vec<u8>) {
    buf.push(b'}');
}

pub fn push_cell(buf: &mut Vec<u8>, cell: Cell<'_>, ib: &mut itoa::Buffer, fb: &mut ryu::Buffer) {
    match cell {
        Cell::Null => buf.extend_from_slice(b"null"),
        Cell::Int(v) => buf.extend_from_slice(ib.format(v).as_bytes()),
        Cell::Float(v) => {
            if v.is_finite() {
                buf.extend_from_slice(fb.format_finite(v).as_bytes())
            } else {
                // JSON 没有 inf/nan；按 null 处理，与 pbatis 的 NULL 语义一致。
                buf.extend_from_slice(b"null")
            }
        }
        Cell::Text(s) => push_text(buf, s),
        // bytes 不能被 JSON 直接表达，统一编码成 base64 字符串。
        Cell::Bytes(b) => push_b64(buf, b),
        // 十进制已经是合法 JSON 数字，原样写
        Cell::Num(s) => buf.extend_from_slice(s.as_bytes()),
        Cell::Bool(b) => buf.extend_from_slice(if b { b"true" } else { b"false" }),
    }
}

/// 写一个 JSON 字符串；UTF-8 原样透传，只转义必然会破坏 JSON 的字节。
pub fn push_text(buf: &mut Vec<u8>, s: &str) {
    buf.push(b'"');
    for &b in s.as_bytes() {
        match b {
            b'"' => buf.extend_from_slice(b"\\\""),
            b'\\' => buf.extend_from_slice(b"\\\\"),
            b'\n' => buf.extend_from_slice(b"\\n"),
            b'\r' => buf.extend_from_slice(b"\\r"),
            b'\t' => buf.extend_from_slice(b"\\t"),
            0x08 => buf.extend_from_slice(b"\\b"),
            0x0c => buf.extend_from_slice(b"\\f"),
            0x00..=0x1f => {
                buf.extend_from_slice(b"\\u00");
                buf.push(HEX[(b >> 4) as usize]);
                buf.push(HEX[(b & 0x0f) as usize]);
            }
            _ => buf.push(b),
        }
    }
    buf.push(b'"');
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// 取 base64 文本（不带引号），给 HTTP Basic 认证这类地方用。
pub fn b64(data: &[u8]) -> String {
    let mut buf = Vec::with_capacity(data.len() * 4 / 3 + 4);
    push_b64(&mut buf, data);
    buf[1..buf.len() - 1]
        .to_vec()
        .into_iter()
        .map(|b| b as char)
        .collect()
}

/// 写一个 base64 字符串（RFC 4648，带 `=` 填充），不额外引依赖。
pub fn push_b64(buf: &mut Vec<u8>, data: &[u8]) {
    buf.push(b'"');
    let mut i = 0usize;
    while i + 3 <= data.len() {
        let n = ((data[i] as u32) << 16) | ((data[i + 1] as u32) << 8) | (data[i + 2] as u32);
        buf.push(B64[((n >> 18) & 63) as usize]);
        buf.push(B64[((n >> 12) & 63) as usize]);
        buf.push(B64[((n >> 6) & 63) as usize]);
        buf.push(B64[(n & 63) as usize]);
        i += 3;
    }
    match data.len() - i {
        1 => {
            let n = (data[i] as u32) << 16;
            buf.push(B64[((n >> 18) & 63) as usize]);
            buf.push(B64[((n >> 12) & 63) as usize]);
            buf.extend_from_slice(b"==");
        }
        2 => {
            let n = ((data[i] as u32) << 16) | ((data[i + 1] as u32) << 8);
            buf.push(B64[((n >> 18) & 63) as usize]);
            buf.push(B64[((n >> 12) & 63) as usize]);
            buf.push(B64[((n >> 6) & 63) as usize]);
            buf.push(b'=');
        }
        _ => {}
    }
    buf.push(b'"');
}
