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
