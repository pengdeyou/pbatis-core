//! 已移出原生通道的方言：保留 dsn 解析，给一句明确的替代方案。
//!
//! DuckDB 从 0.7.0 起不再编进 pbatis-core：bundled libduckdb 会把
//! `pbatis_core.abi3.so` 从 ~5 MB 顶到 63 MB，还会拖慢每一次跨平台构建。
//! 需要走 DuckDB 的地方直接用 `duckdb` 这个 Python 包即可。

use crate::bind::Bind;
use crate::dialect::{Caps, Conn, Dialect, Fmt};
use crate::error::{CoreError, Result};

pub struct Stub {
    pub name: &'static str,
    pub hint: &'static str,
}

impl Dialect for Stub {
    fn name(&self) -> &'static str {
        self.name
    }

    fn caps(&self) -> Caps {
        Caps {
            server_json: false,
            arrow: false,
            named_params: false,
            embedded: true,
        }
    }

    fn open(&self, _dsn: &str, _readonly: bool) -> Result<Box<dyn Conn>> {
        Err(self.missing())
    }

    fn stream_json(
        &self,
        _dsn: &str,
        _sql: &str,
        _bind: Bind,
        _fmt: Fmt,
        _chunk: usize,
        _readonly: bool,
        _sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        Err(self.missing())
    }
}

impl Stub {
    fn missing(&self) -> CoreError {
        CoreError(format!(
            "dialect {:?} is not compiled in; {}",
            self.name, self.hint
        ))
    }
}

pub static DUCKDB: Stub = Stub {
    name: "duckdb",
    hint: "DuckDB 从 0.7.0 起不再编进 pbatis-core（bundled libduckdb 让 .so 从 5 MB 涨到 63 MB）；\
请直接用 duckdb 这个 Python 包：conn.sql(sql).fetchall()，或用 pbatis.core.query_json 的 Python 回退"
};
