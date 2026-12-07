//! pbatis 的原生快通道，按方言分发。
//!
//! 契约：
//!
//! * SQL 由上层编译好传下来，这里不做编译；
//! * 结果直接写成 JSON bytes，尽量不构造 Python 对象；
//! * 每个数据库一个方言（`dialects/`），上层只认 dsn；
//! * 语义以 Python 路径为 reference。

mod arrow_out;
mod bind;
mod cell;
mod dialect;
mod dialects;
mod error;
mod json;
mod pool;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

use dialect::Fmt;
use error::CoreError;

pub(crate) fn to_py(e: CoreError) -> PyErr {
    pyo3::exceptions::PyRuntimeError::new_err(e.0)
}

/// 执行查询并返回 JSON bytes。
#[pyfunction]
#[pyo3(signature = (dsn, sql, params=None, *, fmt="json", readonly=true))]
fn query_json(
    py: Python<'_>,
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    fmt: &str,
    readonly: bool,
) -> PyResult<Py<PyBytes>> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let fmt = Fmt::parse(fmt).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let dsn_owned = dsn.clone();
    let sql_owned = sql.to_string();
    let out = py
        .allow_threads(move || dial.query_json(&dsn_owned, &sql_owned, bind, fmt, readonly))
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &out.body).unbind())
}

/// 执行查询并只返回行数（自检与压测用）。
#[pyfunction]
#[pyo3(signature = (dsn, sql, params=None, *, readonly=true))]
fn query_count(
    py: Python<'_>,
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    readonly: bool,
) -> PyResult<usize> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let dsn_owned = dsn.clone();
    let sql_owned = sql.to_string();
    py.allow_threads(move || dial.query_json(&dsn_owned, &sql_owned, bind, Fmt::Json, readonly))
        .map(|o| o.rows)
        .map_err(to_py)
}

/// 执行查询并返回 Arrow IPC stream bytes。
#[pyfunction]
#[pyo3(signature = (dsn, sql, params=None, *, readonly=true))]
fn query_arrow(
    py: Python<'_>,
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    readonly: bool,
) -> PyResult<Py<PyBytes>> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let dsn_owned = dsn.clone();
    let sql_owned = sql.to_string();
    let out = py
        .allow_threads(move || dial.query_arrow(&dsn_owned, &sql_owned, bind, readonly))
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &out.body).unbind())
}

/// 单次写（不经过池）：执行一条写语句，返回影响行数。
#[pyfunction]
#[pyo3(signature = (dsn, sql, params=None))]
fn execute(
    py: Python<'_>,
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
) -> PyResult<usize> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let dsn_owned = dsn.clone();
    let sql_owned = sql.to_string();
    py.allow_threads(move || {
        let mut conn = dial.open(&dsn_owned, false)?;
        conn.execute(&sql_owned, bind)
    })
    .map_err(to_py)
}

/// 执行一条 INSERT，返回 ``(影响行数, 自增主键)``。
///
/// 自增主键只有 SQLite / MySQL 的驱动会直接给；PostgreSQL 没有这个概念，
/// 第二项是 None，要 id 得自己写 ``RETURNING``。
#[pyfunction]
fn execute_id(
    py: Python<'_>,
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
) -> PyResult<(usize, Option<i64>)> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let dsn_owned = dsn.clone();
    let sql_owned = sql.to_string();
    py.allow_threads(move || {
        let mut conn = dial.open(&dsn_owned, false)?;
        conn.execute_id(&sql_owned, bind)
    })
    .map_err(to_py)
}

/// 这个 dsn 背后的方言能不能输出 Arrow（只查能力位，不连库）。
#[pyfunction]
fn supports_arrow(dsn: &str) -> PyResult<bool> {
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    Ok(dial.caps().arrow)
}

/// 已编译进来的方言列表；第二个布尔值是“本方言可用”。
#[pyfunction]
#[pyo3(name = "dialects")]
fn dialect_list(py: Python<'_>) -> PyResult<Py<PyList>> {
    let items = vec![
        ("sqlite", true),
        ("postgres", true),
        ("clickhouse", true),
        ("mysql", true),
        ("duckdb", false),
    ];
    PyList::new(py, items).map(|l| l.unbind())
}

#[pymodule]
fn pbatis_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__protocol__", 2)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("__sqlite_version__", rusqlite::version())?;
    m.add_class::<pool::Pool>()?;
    m.add_class::<pool::Transaction>()?;
    m.add_function(wrap_pyfunction!(query_json, m)?)?;
    m.add_function(wrap_pyfunction!(query_count, m)?)?;
    m.add_function(wrap_pyfunction!(query_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(execute, m)?)?;
    m.add_function(wrap_pyfunction!(execute_id, m)?)?;
    m.add_function(wrap_pyfunction!(supports_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(dialect_list, m)?)?;
    Ok(())
}
