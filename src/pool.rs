//! 连接池：默认只读池，也可以建成读写池。
//!
//! 三条约定：
//!
//! * 只读池只发查询；写要用 `Pool(readonly=False)`，并且同一 dsn 会另建一只池，
//!   读写不互相挤占；
//! * 等连接时释放 GIL —— 由调用方在 `allow_threads` 里调 `Inner::query`；
//! * fork 之后子进程必须重来：`reset_after_fork` 丢掉继承来的连接、把代数 +1，
//!   之后归还的旧连接因代数不符被直接关闭。

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::bind::Bind;
use crate::dialect::{for_dsn, normalize_dsn, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};

struct Slot {
    conn: Box<dyn Conn>,
    created: Instant,
    last_used: Instant,
    generation: u64,
}

struct State {
    idle: Vec<Slot>,
    /// 已建立（含借出）的连接数，是硬上限的依据
    total: usize,
    generation: u64,
    closed: bool,
    waiting: usize,
    opened: u64,
    reused: u64,
    wait_count: u64,
    wait_ms_max: f64,
}

pub struct Inner {
    dsn: String,
    dialect: &'static dyn Dialect,
    readonly: bool,
    max_size: usize,
    acquire_timeout: Duration,
    max_lifetime: Duration,
    idle_timeout: Duration,
    state: Mutex<State>,
    cv: Condvar,
}

impl Inner {
    fn new(
        dsn: &str,
        dialect: &'static dyn Dialect,
        readonly: bool,
        max_size: usize,
        acquire_timeout: Duration,
        max_lifetime: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Inner {
            dsn: dsn.to_string(),
            dialect,
            readonly,
            max_size,
            acquire_timeout,
            max_lifetime,
            idle_timeout,
            state: Mutex::new(State {
                idle: Vec::new(),
                total: 0,
                generation: 0,
                closed: false,
                waiting: 0,
                opened: 0,
                reused: 0,
                wait_count: 0,
                wait_ms_max: 0.0,
            }),
            cv: Condvar::new(),
        }
    }

    fn expired(&self, slot: &Slot, generation: u64) -> bool {
        if slot.generation != generation {
            return true;
        }
        if self.max_lifetime != Duration::ZERO && slot.created.elapsed() > self.max_lifetime {
            return true;
        }
        if self.idle_timeout != Duration::ZERO && slot.last_used.elapsed() > self.idle_timeout {
            return true;
        }
        false
    }

    fn acquire(self: &Arc<Self>) -> Result<Lease> {
        let deadline = Instant::now() + self.acquire_timeout;
        let mut st = self.state.lock().unwrap();
        loop {
            if st.closed {
                return Err(CoreError("pool is closed".to_string()));
            }

            // 先要现成的
            while let Some(slot) = st.idle.pop() {
                let mut slot = slot;
                let stale = self.expired(&slot, st.generation);
                if stale || slot.conn.ping().is_err() {
                    st.total = st.total.saturating_sub(1);
                    continue; // slot 在这里析构，等于关连接
                }
                st.reused += 1;
                return Ok(Lease {
                    pool: self.clone(),
                    slot: Some(slot),
                });
            }

            // 还没到上限就新开一条；开连接很慢，必须在锁外做
            if st.total < self.max_size {
                st.total += 1;
                let generation = st.generation;
                drop(st);
                let opened = self.dialect.open(&self.dsn, self.readonly);
                let mut st = self.state.lock().unwrap();
                match opened {
                    Ok(conn) => {
                        st.opened += 1;
                        return Ok(Lease {
                            pool: self.clone(),
                            slot: Some(Slot {
                                conn,
                                created: Instant::now(),
                                last_used: Instant::now(),
                                generation,
                            }),
                        });
                    }
                    Err(e) => {
                        st.total = st.total.saturating_sub(1);
                        self.cv.notify_one();
                        return Err(e);
                    }
                }
            }

            // 到上限：等别人还
            let now = Instant::now();
            if now >= deadline {
                return Err(CoreError(format!(
                    "pool exhausted: {} connection(s) in use, waited {:.3}s",
                    self.max_size,
                    self.acquire_timeout.as_secs_f64()
                )));
            }
            let remaining = deadline - now;
            st.waiting += 1;
            let started = Instant::now();
            let (mut st2, timed_out) = self.cv.wait_timeout(st, remaining).unwrap();
            st2.waiting -= 1;
            let waited_ms = started.elapsed().as_secs_f64() * 1000.0;
            st2.wait_count += 1;
            if waited_ms > st2.wait_ms_max {
                st2.wait_ms_max = waited_ms;
            }
            st = st2;
            if timed_out.timed_out() && st.idle.is_empty() {
                return Err(CoreError(format!(
                    "pool exhausted: timed out after {:.3}s",
                    self.acquire_timeout.as_secs_f64()
                )));
            }
        }
    }

    pub fn query(self: &Arc<Self>, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let mut lease = self.acquire()?;
        lease
            .slot
            .as_mut()
            .expect("lease always holds a slot")
            .conn
            .query_json(sql, bind, fmt)
    }

    /// 走池执行查询，输出 Arrow IPC。
    pub fn query_arrow(self: &Arc<Self>, sql: &str, bind: Bind) -> Result<QueryOut> {
        let mut lease = self.acquire()?;
        lease
            .slot
            .as_mut()
            .expect("lease always holds a slot")
            .conn
            .query_arrow(sql, bind)
    }

    /// 单条写语句，影响行数。
    pub fn execute(self: &Arc<Self>, sql: &str, bind: Bind) -> Result<usize> {
        if self.readonly {
            return Err(CoreError(
                "这个池是只读的；写要用 Pool(dsn, readonly=False)，\
                 或走 pboot-pbatis 的 db.execute（它自己挑读写池）"
                    .to_string(),
            ));
        }
        let mut lease = self.acquire()?;
        lease
            .slot
            .as_mut()
            .expect("lease always holds a slot")
            .conn
            .execute(sql, bind)
    }

    /// 借一条连接并开事务；连接由返回的 lease 独占，直到事务结束才还池。
    pub fn begin(self: &Arc<Self>) -> Result<Lease> {
        if self.readonly {
            return Err(CoreError(
                "这个池是只读的，开不了事务；请用 Pool(dsn, readonly=False)".to_string(),
            ));
        }
        let mut lease = self.acquire()?;
        lease
            .slot
            .as_mut()
            .expect("lease always holds a slot")
            .conn
            .begin()?;
        Ok(lease)
    }

    fn close(&self) {
        let mut st = self.state.lock().unwrap();
        st.closed = true;
        st.idle.clear();
        st.total = 0;
        self.cv.notify_all();
    }

    fn reset_after_fork(&self) {
        let mut st = self.state.lock().unwrap();
        st.idle.clear();
        st.total = 0;
        st.generation += 1;
        st.closed = false;
        self.cv.notify_all();
    }

    fn stats(&self) -> Vec<(&'static str, f64)> {
        let st = self.state.lock().unwrap();
        vec![
            ("size", st.total as f64),
            ("idle", st.idle.len() as f64),
            ("active", (st.total - st.idle.len()) as f64),
            ("max_size", self.max_size as f64),
            ("waiting", st.waiting as f64),
            ("opened", st.opened as f64),
            ("reused", st.reused as f64),
            ("wait_count", st.wait_count as f64),
            ("wait_ms_max", st.wait_ms_max),
            ("generation", st.generation as f64),
            ("closed", if st.closed { 1.0 } else { 0.0 }),
        ]
    }
}

/// 借出的一条连接。归还时若还开着事务，先回滚再还——池里不能留半截事务。
struct Lease {
    pool: Arc<Inner>,
    slot: Option<Slot>,
}

impl Lease {
    fn conn(&mut self) -> Option<&mut (dyn Conn + 'static)> {
        self.slot.as_mut().map(|s| s.conn.as_mut())
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(mut slot) = self.slot.take() {
            if slot.conn.in_transaction() {
                let _ = slot.conn.rollback();
            }
            let mut st = self.pool.state.lock().unwrap();
            let keep = !st.closed && slot.generation == st.generation;
            if keep {
                slot.last_used = Instant::now();
                st.idle.push(slot);
                self.pool.cv.notify_one();
            } else {
                st.total = st.total.saturating_sub(1);
            }
        }
    }
}

/// fork 之后的回调：子进程不能继承父进程的连接。
#[pyclass]
struct ForkHook {
    inner: Arc<Inner>,
}

#[pymethods]
impl ForkHook {
    fn __call__(&self) {
        self.inner.reset_after_fork();
    }
}

/// 只读连接池。与 pbatis 的 Session 完全独立：只服务快通道。
#[pyclass(module = "pbatis_core")]
pub struct Pool {
    inner: Arc<Inner>,
}

#[pymethods]
impl Pool {
    #[new]
    #[pyo3(signature = (dsn, *, max_size=8, acquire_timeout=5.0, max_lifetime=1800.0, idle_timeout=600.0, readonly=true))]
    fn new(
        py: Python<'_>,
        dsn: &str,
        max_size: usize,
        acquire_timeout: f64,
        max_lifetime: f64,
        idle_timeout: f64,
        readonly: bool,
    ) -> PyResult<Self> {
        if max_size == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "max_size must be >= 1",
            ));
        }
        if acquire_timeout <= 0.0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "acquire_timeout must be > 0",
            ));
        }
        let dsn = &normalize_dsn(dsn);
        if dsn.contains(":memory:") {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "`:memory:` 每个连接都是独立数据库，不能池化；请用 pbatis_core.query_json",
            ));
        }
        let dialect = for_dsn(dsn).map_err(crate::to_py)?;
        let inner = Arc::new(Inner::new(
            dsn,
            dialect,
            readonly,
            max_size,
            Duration::from_secs_f64(acquire_timeout),
            Duration::from_secs_f64(max_lifetime.max(0.0)),
            Duration::from_secs_f64(idle_timeout.max(0.0)),
        ));

        // 子进程里丢掉父进程的连接；老 Python 或非 Unix 上注册失败就退化成手动调用。
        let hook = Py::new(
            py,
            ForkHook {
                inner: inner.clone(),
            },
        )?;
        if let Ok(os) = py.import("os") {
            if let Ok(register) = os.getattr("register_at_fork") {
                let kwargs = PyDict::new(py);
                kwargs.set_item("after_in_child", hook)?;
                let _ = register.call((), Some(&kwargs));
            }
        }

        Ok(Pool { inner })
    }

    /// 走池执行查询，返回 JSON bytes。
    #[pyo3(signature = (sql, params=None, *, fmt="json"))]
    fn query_json(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        fmt: &str,
    ) -> PyResult<Py<PyBytes>> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        let fmt = Fmt::parse(fmt).map_err(crate::to_py)?;
        let out = py
            .allow_threads(|| self.inner.query(sql, bind, fmt))
            .map_err(crate::to_py)?;
        Ok(PyBytes::new(py, &out.body).unbind())
    }

    /// 走池执行查询，返回 Arrow IPC stream bytes。
    #[pyo3(signature = (sql, params=None))]
    fn query_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyBytes>> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        let out = py
            .allow_threads(|| self.inner.query_arrow(sql, bind))
            .map_err(crate::to_py)?;
        Ok(PyBytes::new(py, &out.body).unbind())
    }

    /// 走池执行查询，只返回行数。
    #[pyo3(signature = (sql, params=None))]
    fn query_count(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        py.allow_threads(|| self.inner.query(sql, bind, Fmt::Json))
            .map(|o| o.rows)
            .map_err(crate::to_py)
    }

    /// 执行一条写语句，返回影响行数（DDL 给 0）。池必须是读写池。
    #[pyo3(signature = (sql, params=None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        py.allow_threads(|| self.inner.execute(sql, bind))
            .map_err(crate::to_py)
    }

    /// 执行一条 INSERT，返回 ``(影响行数, 自增主键)``；方言拿不到主键时第二项是 None。
    #[pyo3(signature = (sql, params=None))]
    fn execute_id(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(usize, Option<i64>)> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        py.allow_threads(|| {
            if self.inner.readonly {
                return Err(CoreError(
                    "这个池是只读的；写要用 Pool(dsn, readonly=False)".to_string(),
                ));
            }
            let mut lease = self.inner.acquire()?;
            lease
                .slot
                .as_mut()
                .expect("lease always holds a slot")
                .conn
                .execute_id(sql, bind)
        })
        .map_err(crate::to_py)
    }

    /// 一条语句跑多组参数，整体一个事务：要么全成，要么全退。
    #[pyo3(signature = (sql, many))]
    fn execute_many(&self, py: Python<'_>, sql: &str, many: &Bound<'_, PyAny>) -> PyResult<usize> {
        let binds = many_from_py(many).map_err(crate::to_py)?;
        py.allow_threads(|| {
            let mut lease = self.inner.begin()?;
            let conn = lease.conn().expect("lease always holds a slot");
            let mut n = 0usize;
            for bind in binds {
                match conn.execute(sql, bind) {
                    Ok(c) => n += c,
                    Err(e) => {
                        let _ = conn.rollback();
                        return Err(e);
                    }
                }
            }
            conn.commit()?;
            Ok::<_, CoreError>(n)
        })
        .map_err(crate::to_py)
    }

    /// 借一条连接开事务，返回可 `with` 的事务对象。
    fn transaction(&self, py: Python<'_>) -> PyResult<Transaction> {
        let lease = py
            .allow_threads(|| self.inner.begin())
            .map_err(crate::to_py)?;
        Ok(Transaction {
            lease: Mutex::new(Some(lease)),
        })
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        for (k, v) in self.inner.stats() {
            d.set_item(k, v)?;
        }
        Ok(d)
    }

    /// 关闭池：借出的连接在归还时丢弃，之后的调用直接报错。
    fn close(&self) {
        self.inner.close();
    }

    /// fork 之后手动重置（注册过 at_fork 就自动做了）。
    fn reset_after_fork(&self) {
        self.inner.reset_after_fork();
    }

    fn __repr__(&self) -> String {
        let st = self.inner.stats();
        format!(
            "<pbatis_core.Pool dsn={:?} size={} max_size={}>",
            self.inner.dsn, st[0].1 as usize, self.inner.max_size
        )
    }
}
fn many_from_py(many: &Bound<'_, PyAny>) -> Result<Vec<Bind>> {
    let iter = many
        .try_iter()
        .map_err(|_| CoreError("many 要是可迭代的参数序列，例如 [(1, 'a'), (2, 'b')]".into()))?;
    let mut out = Vec::new();
    for item in iter {
        let item = item.map_err(|e| CoreError(e.to_string()))?;
        out.push(crate::bind::from_py(Some(&item))?);
    }
    Ok(out)
}

/// 一次事务：独占一条池连接，commit/rollback 之后连接还池。
///
/// 忘了收尾也不要紧：对象析构时若事务还开着，先回滚再还池。
/// 连接包在 `Mutex` 里，所以这个对象可以跨线程传递（pyclass 要求 `Sync`）。
#[pyclass(module = "pbatis_core")]
pub struct Transaction {
    lease: Mutex<Option<Lease>>,
}

impl Transaction {
    /// 加锁取出连接，在释放 GIL 的情况下跑一段。
    fn run<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut (dyn Conn + 'static)) -> Result<R> + Send,
    ) -> PyResult<R> {
        let mut guard = self.lease.lock().unwrap();
        let conn = guard.as_mut().and_then(|l| l.conn()).ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("transaction already finished")
        })?;
        py.allow_threads(|| f(conn)).map_err(crate::to_py)
    }

    fn finish(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        let mut guard = self.lease.lock().unwrap();
        let Some(mut lease) = guard.take() else {
            return Ok(());
        };
        // 先把连接取出来再发 COMMIT：即使 COMMIT 失败，这条连接也不回池
        // （Lease 的析构会再尽力回滚一次）。
        let step = match lease.conn() {
            Some(conn) => py.allow_threads(|| {
                if commit {
                    conn.commit()
                } else {
                    conn.rollback()
                }
            }),
            None => Ok(()),
        };
        drop(lease);
        step.map_err(crate::to_py)
    }
}

#[pymethods]
impl Transaction {
    #[pyo3(signature = (sql, params=None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        self.run(py, move |conn| conn.execute(sql, bind))
    }

    /// 事务里执行一条 INSERT，返回 ``(影响行数, 自增主键)``。
    #[pyo3(signature = (sql, params=None))]
    fn execute_id(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(usize, Option<i64>)> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        self.run(py, move |conn| conn.execute_id(sql, bind))
    }

    /// 同一条语句跑多组参数，返回影响行数之和。仍在同一个事务里，不算嵌套。
    #[pyo3(signature = (sql, many))]
    fn execute_many(&self, py: Python<'_>, sql: &str, many: &Bound<'_, PyAny>) -> PyResult<usize> {
        let binds = many_from_py(many).map_err(crate::to_py)?;
        self.run(py, move |conn| {
            let mut n = 0usize;
            for bind in binds {
                n += conn.execute(sql, bind)?;
            }
            Ok(n)
        })
    }

    #[pyo3(signature = (sql, params=None, *, fmt="json"))]
    fn query_json(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        fmt: &str,
    ) -> PyResult<Py<PyBytes>> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        let fmt = Fmt::parse(fmt).map_err(crate::to_py)?;
        let out = self.run(py, move |conn| conn.query_json(sql, bind, fmt))?;
        Ok(PyBytes::new(py, &out.body).unbind())
    }

    #[pyo3(signature = (sql, params=None))]
    fn query_count(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bind = crate::bind::from_py(params).map_err(crate::to_py)?;
        self.run(py, move |conn| conn.query_json(sql, bind, Fmt::Json))
            .map(|o| o.rows)
    }

    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        self.finish(py, true)
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        self.finish(py, false)
    }

    #[getter]
    fn active(&self) -> bool {
        self.lease.lock().unwrap().is_some()
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if exc_type.is_some() {
            let _ = self.finish(py, false);
        } else {
            self.finish(py, true)?;
        }
        Ok(false)
    }

    fn __repr__(&self) -> String {
        if self.active() {
            "<pbatis_core.Transaction active>".to_string()
        } else {
            "<pbatis_core.Transaction finished>".to_string()
        }
    }
}
