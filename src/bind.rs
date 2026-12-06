//! SQL 参数：Python 值 → 中性绑定表示，各方言自己转成驱动的参数类型。

use rusqlite::types::Value;

use crate::error::{CoreError, Result};

pub enum Bind {
    None,
    Positional(Vec<Value>),
    Named(Vec<(String, Value)>),
}

impl Bind {
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        matches!(self, Bind::None)
    }
}

/// 解析 Python 侧的 list / tuple / dict。
pub fn from_py(params: Option<&pyo3::Bound<'_, pyo3::PyAny>>) -> Result<Bind> {
    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PyList, PyTuple};

    let Some(obj) = params else { return Ok(Bind::None) };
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

pub fn value_from_py(v: &pyo3::Bound<'_, pyo3::PyAny>) -> Result<Value> {
    use pyo3::prelude::*;

    if v.is_none() {
        return Ok(Value::Null);
    }
    if let Ok(i) = v.extract::<i64>() {
        return Ok(Value::Integer(i));
    }
    if let Ok(f) = v.extract::<f64>() {
        return Ok(Value::Real(f));
    }
    if let Ok(s) = v.extract::<String>() {
        return Ok(Value::Text(s));
    }
    if let Ok(b) = v.extract::<Vec<u8>>() {
        return Ok(Value::Blob(b));
    }
    Err(CoreError(format!(
        "unsupported param type: {}",
        v.get_type().name().map(|n| n.to_string()).unwrap_or_default()
    )))
}
