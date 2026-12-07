//! SQL 参数：Python 值 → 中性的绑定表示，各方言自己转成驱动的参数类型。

use crate::error::{CoreError, Result};

/// 与驱动无关的参数值。
///
/// SQLite 侧把它转成 `rusqlite` 的绑定值，PostgreSQL 侧按语句推断出的参数类型
/// 编码成二进制参数。
#[derive(Debug, Clone)]
pub enum Val {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
}

pub enum Bind {
    None,
    Positional(Vec<Val>),
    Named(Vec<(String, Val)>),
}

impl Bind {
    pub fn is_empty(&self) -> bool {
        matches!(self, Bind::None)
    }
}

/// 解析 Python 侧的 list / tuple / dict。
pub fn from_py(params: Option<&pyo3::Bound<'_, pyo3::PyAny>>) -> Result<Bind> {
    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PyList, PyTuple};

    let Some(obj) = params else {
        return Ok(Bind::None);
    };
    if obj.is_none() {
        return Ok(Bind::None);
    }
    if let Ok(list) = obj.downcast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(value_from_py(&item)?);
        }
        return Ok(Bind::Positional(out));
    }
    if let Ok(tup) = obj.downcast::<PyTuple>() {
        let mut out = Vec::with_capacity(tup.len());
        for item in tup.iter() {
            out.push(value_from_py(&item)?);
        }
        return Ok(Bind::Positional(out));
    }
    if let Ok(dict) = obj.downcast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key: String = k
                .extract()
                .map_err(|_| CoreError("named param key must be str".into()))?;
            out.push((key, value_from_py(&v)?));
        }
        return Ok(Bind::Named(out));
    }
    Err(CoreError("params must be list, tuple or dict".into()))
}

pub fn value_from_py(v: &pyo3::Bound<'_, pyo3::PyAny>) -> Result<Val> {
    use pyo3::prelude::*;

    if v.is_none() {
        return Ok(Val::Null);
    }
    // bool 必须早于 int 判断：Python 里 bool 是 int 的子类
    if let Ok(b) = v.downcast::<pyo3::types::PyBool>() {
        return Ok(Val::Int(if b.is_true() { 1 } else { 0 }));
    }
    // 日期与定点数没有内建的 extract，但都能给出稳定的文本形式；必须早于下面的
    // 数值提取——Decimal 实现了 __float__，否则会先被当成浮点收走、丢掉精度。
    // 文本交给方言按语句推断出的类型再解析（PostgreSQL 的 timestamp/date/numeric
    // 分支就是拿文本解析的）。
    if let Some(text) = textual_param(v)? {
        return Ok(Val::Text(text));
    }
    if let Ok(i) = v.extract::<i64>() {
        return Ok(Val::Int(i));
    }
    if let Ok(f) = v.extract::<f64>() {
        return Ok(Val::Float(f));
    }
    if let Ok(s) = v.extract::<String>() {
        return Ok(Val::Text(s));
    }
    if let Ok(b) = v.extract::<Vec<u8>>() {
        return Ok(Val::Bytes(b));
    }
    Err(CoreError(format!(
        "unsupported param type: {}",
        v.get_type()
            .name()
            .map(|n| n.to_string())
            .unwrap_or_default()
    )))
}

/// ``datetime`` / ``date`` / ``time`` / ``Decimal`` / ``UUID`` → 文本形式。
///
/// 先看类型名，只有在撞上这几个名字时才去读 ``__module__``，免得每个参数都多一次
/// 属性访问。
fn textual_param(v: &pyo3::Bound<'_, pyo3::PyAny>) -> Result<Option<String>> {
    use pyo3::prelude::*;

    let ty = v.get_type();
    let name = ty.name().map(|n| n.to_string()).unwrap_or_default();
    if !matches!(
        name.as_str(),
        "datetime" | "date" | "time" | "Decimal" | "UUID"
    ) {
        return Ok(None);
    }
    let module = ty.module().map(|m| m.to_string()).unwrap_or_default();
    let text = match (module.as_str(), name.as_str()) {
        // 用 SQL 的写法而不是 isoformat()：``2026-01-03 10:30:00.000000``。
        // SQLite 里 SQLAlchemy 就是这么存的，用 ``T`` 分隔会让字符串比较得出的
        // ``>=`` / ``<`` 结论与真值不符（空格 0x20 < 'T' 0x54）；PG / MySQL 两种
        // 分隔符都认。
        ("datetime", "datetime") => v
            .call_method1("strftime", ("%Y-%m-%d %H:%M:%S.%f",))
            .and_then(|x| x.extract::<String>())
            .ok(),
        ("datetime", "date") => v
            .call_method1("strftime", ("%Y-%m-%d",))
            .and_then(|x| x.extract::<String>())
            .ok(),
        ("datetime", "time") => v
            .call_method1("strftime", ("%H:%M:%S.%f",))
            .and_then(|x| x.extract::<String>())
            .ok(),
        ("decimal", "Decimal") | ("uuid", "UUID") => {
            v.str().and_then(|x| x.extract::<String>()).ok()
        }
        _ => None,
    };
    Ok(text)
}

impl rusqlite::ToSql for Val {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, ValueRef};
        Ok(match self {
            Val::Null => ToSqlOutput::Borrowed(ValueRef::Null),
            Val::Int(i) => ToSqlOutput::Borrowed(ValueRef::Integer(*i)),
            Val::Float(f) => ToSqlOutput::Borrowed(ValueRef::Real(*f)),
            Val::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
            Val::Bytes(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
        })
    }
}
