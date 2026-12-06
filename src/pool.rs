//! 只读连接池。
//!
//! 三条约定：
//!
//! * 池里只有只读连接，写路径永不经过这里（写仍归 pbatis 的 DBAPI 连接）；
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

    fn acquire(&self) -> Result<Lease<'_>> {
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
                    pool: self,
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
                            pool: self,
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

    pub fn query(&self, sql: &str, bind: Bind, fmt: Fmt) -> Result<QueryOut> {
        let mut lease = self.acquire()?;
        lease
            .slot
            .as_mut()
            .expect("lease always holds a slot")
            .conn
            .query_json(sql, bind, fmt)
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

struct Lease<'a> {
    pool: &'a Inner,
    slot: Option<Slot>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(mut slot) = self.slot.take() {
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