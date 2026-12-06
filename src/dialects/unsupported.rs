//! 尚未实现的方言：保留占位，让 dsn 解析和上层能力探测先跑通。

use crate::bind::Bind;
use crate::dialect::{Caps, Conn, Dialect, Fmt, QueryOut};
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
            named_params: true,
            embedded: false,
        }
    }

    fn open(&self, _dsn: &str, _readonly: bool) -> Result<Box<dyn Conn>> {
        Err(self.missing())
    }

    fn query_json(
        &self,
        _dsn: &str,
        _sql: &str,
        _bind: Bind,
        _fmt: Fmt,
        _readonly: bool,
    ) -> Result<QueryOut> {
        Err(self.missing())
    }
}

impl Stub {
    fn missing(&self) -> CoreError {
        CoreError(format!(
            "dialect {:?} is not compiled in yet; {}",
            self.name, self.hint
        ))
    }
}

pub static POSTGRES: Stub = Stub {
    name: "postgres",
    hint: "planned in M1.5, will use the rust-postgres binary protocol",
};
pub static CLICKHOUSE: Stub = Stub {
    name: "clickhouse",
    hint: "planned in M2, will pass FORMAT JSONEachRow through without parsing",
};
pub static MYSQL: Stub = Stub {
    name: "mysql",
    hint: "planned in M3",
};
pub static DUCKDB: Stub = Stub {
    name: "duckdb",
    hint: "planned with the arrow passthrough work",
};
