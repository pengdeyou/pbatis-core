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

/// 一条正在流的分块查询。生产端跑在专用线程上，消费端每 ``__next__`` 取一块。
///
/// 为什么用线程 + 有界通道：查询要在「连接持有者」那个栈上跑，跑完才能把连接交回
/// 池；用 `async` 或自引用结构都会把语句的借用期拉长成 `unsafe`。线程里那块连接
/// 的生命周期是清楚的，客户端断开时通道发送失败，生产端立刻停手、连接照常归还。
#[pyclass]
struct JsonStream {
    // Receiver 只能独占拥有：包一层 Mutex + Arc 才能既满足 pyclass 的 Sync 要求，
    // 又能把「等下一块」这件事放到 allow_threads 里做。
    // Option 是为了 cancel：close() 里把它 take 掉、直接丢，卡在 send 上的生产端
    // 立刻收到 SendError 退出，那条连接才会被关掉（否则查询会一直挂在服务端）。
    rx: std::sync::Arc<
        std::sync::Mutex<
            Option<std::sync::mpsc::Receiver<std::result::Result<Vec<u8>, CoreError>>>,
        >,
    >,
    // 取消位：消费端（客户端断开了）置真，生产端下一次要发的时候就知道。
    // 不能靠「丢掉接收端」来取消——接收端正被阻塞在 recv 里，drop 要先拿到锁，
    // 那一下就死锁了。
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl JsonStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// 取消这条流：置取消位，并丢掉接收端。
    ///
    /// 两步都要：置位让「还卡在 send 里」的生产端在发出去之后立刻发现，
    /// 丢接收端让「正卡在 send 里」的生产端马上拿到 SendError。少了第二步，
    /// 有界通道满的时候生产端会一直挂着，连接也就一直挂在数据库上。
    fn close(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Release);
        if let Ok(mut guard) = self.rx.lock() {
            guard.take();
        }
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        // 阻塞等下一块：这段时间把 GIL 放开，别的线程照常干活。用带超时的 recv
        // 是为了让 close() 能在 20ms 内生效，而不是一直卡在 recv 上。
        let rx = self.rx.clone();
        let cancelled = self.cancelled.clone();
        let next: Option<std::result::Result<Vec<u8>, CoreError>> =
            py.allow_threads(move || guard_recv(&rx, &cancelled));
        match next {
            Some(Ok(bytes)) => Ok(Some(PyBytes::new(py, &bytes).unbind())),
            Some(Err(e)) => Err(to_py(e)),
            None => Ok(None),
        }
    }

    fn __repr__(&self) -> &'static str {
        "<pbatis.JsonStream>"
    }
}

/// 分块执行查询：每攒够 ``chunk`` 字节就吐一块，不用等整个结果集。
///
/// ``fmt="ndjson"`` 时每行一个对象，块边界可能落在一行中间，按行拼要自己处理；
/// ``fmt="json"`` 时第一块是 ``[``、最后一块带 ``]``，中途的块是数组片段。
#[pyfunction]
#[pyo3(signature = (dsn, sql, params=None, *, fmt="ndjson", chunk=65536, readonly=true))]
fn stream_json(
    dsn: &str,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    fmt: &str,
    chunk: usize,
    readonly: bool,
) -> PyResult<JsonStream> {
    let bind = bind::from_py(params).map_err(to_py)?;
    let fmt = Fmt::parse(fmt).map_err(to_py)?;
    let dsn = dialect::normalize_dsn(dsn);
    let dial = dialect::for_dsn(&dsn).map_err(to_py)?;
    let sql_owned = sql.to_string();
    let chunk = chunk.max(1024);

    // 有界通道：消费端慢下来时生产端就停在被阻塞的 send 上，不会被一个慢客户端
    // 把内存喂爆；客户端断开后通道关闭，send 失败，查询提前收尾。
    let (tx, rx) = std::sync::mpsc::sync_channel::<std::result::Result<Vec<u8>, CoreError>>(4);
    let rx = std::sync::Arc::new(std::sync::Mutex::new(Some(rx)));
    let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancel_flag = cancelled.clone();
    std::thread::Builder::new()
        .name("pbatis-stream".to_string())
        .spawn(move || {
            let mut sink = |bytes: &[u8]| -> crate::error::Result<()> {
                if cancel_flag.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(CoreError("stream 已被消费端取消".to_string()));
                }
                tx.send(Ok(bytes.to_vec()))
                    .map_err(|_| CoreError("stream 已被消费端关闭".to_string()))
            };
            if std::env::var_os("PBATIS_STREAM_DEBUG").is_some() {
                eprintln!("[stream] producer start");
            }
            let result = dial.stream_json(&dsn, &sql_owned, bind, fmt, chunk, readonly, &mut sink);
            if std::env::var_os("PBATIS_STREAM_DEBUG").is_some() {
                eprintln!(
                    "[stream] producer end: {:?}",
                    result.as_ref().err().map(|e| e.0.clone())
                );
            }
            if let Err(e) = result {
                let _ = tx.send(Err(e));
            }
        })
        .map_err(|e| to_py(CoreError(format!("起流式线程失败: {e}"))))?;

    Ok(JsonStream { rx, cancelled })
}

/// 取下一块：通道关了（生产端结束）或被取消都返回 None。
///
/// 用带超时的 ``recv_timeout`` 而不是 ``recv``：``close()`` 只是置一个标志位，
/// 阻塞在 ``recv`` 上的调用只有等生产端发来东西才会醒；20ms 的轮询让取消能及时
/// 生效，代价是一次几乎不耗 CPU 的唤醒。
fn guard_recv(
    rx: &std::sync::Arc<
        std::sync::Mutex<
            Option<std::sync::mpsc::Receiver<std::result::Result<Vec<u8>, CoreError>>>,
        >,
    >,
    cancelled: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Option<std::result::Result<Vec<u8>, CoreError>> {
    let timeout = std::time::Duration::from_millis(20);
    loop {
        if cancelled.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        let mut guard = rx.lock().ok()?;
        let Some(chan) = guard.as_ref() else {
            return None;
        };
        match chan.recv_timeout(timeout) {
            Ok(item) => return Some(item),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return None,
        }
    }
}

#[pymodule]
fn pbatis_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__protocol__", 2)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("__sqlite_version__", rusqlite::version())?;
    m.add_class::<pool::Pool>()?;
    m.add_class::<pool::Transaction>()?;
    m.add_class::<JsonStream>()?;
    m.add_function(wrap_pyfunction!(query_json, m)?)?;
    m.add_function(wrap_pyfunction!(query_count, m)?)?;
    m.add_function(wrap_pyfunction!(query_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(stream_json, m)?)?;
    m.add_function(wrap_pyfunction!(execute, m)?)?;
    m.add_function(wrap_pyfunction!(execute_id, m)?)?;
    m.add_function(wrap_pyfunction!(supports_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(dialect_list, m)?)?;
    Ok(())
}
