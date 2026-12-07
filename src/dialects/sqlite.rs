//! SQLite 方言：rusqlite 直连，逐行取值后用共享写器输出 JSON。

use std::path::Path;

use rusqlite::types::ValueRef;
use rusqlite::{CachedStatement, Connection, OpenFlags, Params, Row};

use crate::arrow_out::{self, Val};
use crate::bind::Bind;
use crate::cell::Cell;
use crate::dialect::{sqlite_path, Caps, Conn, Dialect, Fmt, QueryOut};
use crate::error::{CoreError, Result};
use crate::json;

pub static SQLITE: Sqlite = Sqlite;

pub struct Sqlite;

impl Dialect for Sqlite {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn caps(&self) -> Caps {
        Caps {
            server_json: false,
            arrow: true,
            named_params: true,
            embedded: true,
        }
    }

    fn open(&self, dsn: &str, readonly: bool) -> Result<Box<dyn Conn>> {
        let path = sqlite_path(dsn);
        let flags = if readonly && path != ":memory:" {
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
        };
        let conn = Connection::open_with_flags(Path::new(&path), flags)?;
        // 多连接同时读写同一个文件时，不加等待会直接 SQLITE_BUSY；
        // 5 秒是常见的容忍上限，超了仍然是错误，不无限等。
        let _ = conn.busy_timeout(std::time::Duration::from_secs(5));
        Ok(Box::new(SqliteConn { conn }))
    }

    fn query_arrow(&self, dsn: &str, sql: &str, bind: Bind, readonly: bool) -> Result<QueryOut> {
        let mut conn = self.open(dsn, readonly)?;
        conn.query_arrow(sql, bind)
    }
}

/// 一条 SQLite 连接：池化后重复使用，语句走 rusqlite 的连接级缓存。
///
/// `prepare_cached` 按 SQL 文本缓存已编译的语句，同一连接上重复的查询不再解析一次。
pub struct SqliteConn {
    conn: Connection,
}

impl Conn for SqliteConn {
    fn query_json_chunks(
        &mut self,
        sql: &str,
        bind: Bind,
        fmt: Fmt,
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let stmt = self.conn.prepare_cached(sql)?;
        let columns: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
        let mut ch = StmtChannel {
            stmt,
            columns,
            bind,
        };
        ch.render(fmt, chunk, sink)
    }

    fn query_arrow(&mut self, sql: &str, bind: Bind) -> Result<QueryOut> {
        let stmt = self.conn.prepare_cached(sql)?;
        let columns: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
        let ncols = columns.len();
        let mut cols: Vec<Vec<Val>> = vec![Vec::new(); ncols];
        let rows = {
            let mut stmt = stmt;
            let mut sink = |row: &Row<'_>, _idx: usize| -> Result<()> {
                for i in 0..ncols {
                    let v = match row.get_ref(i)? {
                        ValueRef::Null => Val::Null,
                        ValueRef::Integer(v) => Val::Int(v),
                        ValueRef::Real(v) => Val::Float(v),
                        ValueRef::Text(t) => Val::Text(
                            std::str::from_utf8(t)
                                .map_err(|e| CoreError(format!("column {i} is not utf-8: {e}")))?
                                .to_string(),
                        ),
                        ValueRef::Blob(b) => Val::Bytes(b.to_vec()),
                    };
                    cols[i].push(v);
                }
                Ok(())
            };
            match bind {
                Bind::None => run(&mut stmt, [], &mut sink)?,
                Bind::Positional(vals) => run(
                    &mut stmt,
                    rusqlite::params_from_iter(vals.iter()),
                    &mut sink,
                )?,
                Bind::Named(vals) => {
                    let keys = named_keys(&vals);
                    let refs: Vec<(&str, &dyn rusqlite::ToSql)> = keys
                        .iter()
                        .zip(vals.iter())
                        .map(|(k, (_, v))| (k.as_str(), v as &dyn rusqlite::ToSql))
                        .collect();
                    run(&mut stmt, refs.as_slice(), &mut sink)?
                }
            }
        };
        let body = arrow_out::write_stream(&columns, &cols)?;
        Ok(QueryOut { body, rows })
    }

    fn ping(&mut self) -> Result<()> {
        self.conn.query_row("select 1", [], |_| Ok(()))?;
        Ok(())
    }

    fn execute(&mut self, sql: &str, bind: Bind) -> Result<usize> {
        // `Connection::execute` 只接单条写语句：查到行会直接报错，正好把
        // 「把 select 丢给 execute」这种情况挡在这里。
        let n = match bind {
            Bind::None => self.conn.execute(sql, [])?,
            Bind::Positional(vals) => self
                .conn
                .execute(sql, rusqlite::params_from_iter(vals.iter()))?,
            Bind::Named(vals) => {
                let keys = named_keys(&vals);
                let refs: Vec<(&str, &dyn rusqlite::ToSql)> = keys
                    .iter()
                    .zip(vals.iter())
                    .map(|(k, (_, v))| (k.as_str(), v as &dyn rusqlite::ToSql))
                    .collect();
                self.conn.execute(sql, refs.as_slice())?
            }
        };
        Ok(n)
    }

    fn execute_id(&mut self, sql: &str, bind: Bind) -> Result<(usize, Option<i64>)> {
        let n = self.execute(sql, bind)?;
        Ok((n, Some(self.conn.last_insert_rowid())))
    }

    fn begin(&mut self) -> Result<()> {
        if self.conn.is_autocommit() {
            self.conn.execute_batch("BEGIN")?;
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        if !self.conn.is_autocommit() {
            self.conn.execute_batch("COMMIT")?;
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        if !self.conn.is_autocommit() {
            self.conn.execute_batch("ROLLBACK")?;
        }
        Ok(())
    }

    fn in_transaction(&self) -> bool {
        !self.conn.is_autocommit()
    }
}

/// rusqlite 要求命名参数带前缀，上层的键可能没有 `:`。
fn named_keys(vals: &[(String, crate::bind::Val)]) -> Vec<String> {
    vals.iter()
        .map(|(k, _)| {
            if k.starts_with(':') || k.starts_with('@') || k.starts_with('$') {
                k.clone()
            } else {
                format!(":{k}")
            }
        })
        .collect()
}

struct StmtChannel<'c> {
    stmt: CachedStatement<'c>,
    columns: Vec<String>,
    bind: Bind,
}

impl StmtChannel<'_> {
    fn render(
        &mut self,
        fmt: Fmt,
        chunk: usize,
        sink: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        let heads = json::heads(&self.columns);
        let ncols = self.columns.len();
        let mut out: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut ib = itoa::Buffer::new();
        let mut fb = ryu::Buffer::new();
        if fmt == Fmt::Json {
            json::begin(&mut out);
        }

        let emit = |out: &mut Vec<u8>,
                    ib: &mut itoa::Buffer,
                    fb: &mut ryu::Buffer,
                    row: &Row<'_>,
                    idx: usize,
                    sink: &mut dyn FnMut(&[u8]) -> Result<()>|
         -> Result<()> {
            if fmt == Fmt::NdJson && idx > 0 {
                out.push(b'\n');
            }
            json::push_row_begin(out, idx == 0 || fmt == Fmt::NdJson);
            for i in 0..ncols {
                out.extend_from_slice(&heads[i]);
                let cell = match row.get_ref(i)? {
                    ValueRef::Null => Cell::Null,
                    ValueRef::Integer(v) => Cell::Int(v),
                    ValueRef::Real(v) => Cell::Float(v),
                    ValueRef::Text(t) => Cell::Text(
                        std::str::from_utf8(t)
                            .map_err(|e| CoreError(format!("column {i} is not utf-8: {e}")))?,
                    ),
                    ValueRef::Blob(b) => Cell::Bytes(b),
                };
                json::push_cell(out, cell, ib, fb);
            }
            json::push_row_end(out);
            if out.len() >= chunk {
                sink(out)?;
                out.clear();
            }
            Ok(())
        };

        let bind = std::mem::replace(&mut self.bind, Bind::None);
        let rows = match bind {
            Bind::None => run(&mut self.stmt, [], &mut |row, idx| {
                emit(&mut out, &mut ib, &mut fb, row, idx, sink)
            })?,
            Bind::Positional(vals) => run(
                &mut self.stmt,
                rusqlite::params_from_iter(vals.iter()),
                &mut |row, idx| emit(&mut out, &mut ib, &mut fb, row, idx, sink),
            )?,
            Bind::Named(vals) => {
                // rusqlite 要求命名参数带前缀，上层的键可能没有 `:`。
                let keys: Vec<String> = vals
                    .iter()
                    .map(|(k, _)| {
                        if k.starts_with(':') || k.starts_with('@') || k.starts_with('$') {
                            k.clone()
                        } else {
                            format!(":{k}")
                        }
                    })
                    .collect();
                let refs: Vec<(&str, &dyn rusqlite::ToSql)> = keys
                    .iter()
                    .zip(vals.iter())
                    .map(|(k, (_, v))| (k.as_str(), v as &dyn rusqlite::ToSql))
                    .collect();
                run(&mut self.stmt, refs.as_slice(), &mut |row, idx| {
                    emit(&mut out, &mut ib, &mut fb, row, idx, sink)
                })?
            }
        };

        if fmt == Fmt::Json {
            json::end(&mut out);
        }
        if !out.is_empty() {
            sink(&out)?;
        }
        Ok(rows)
    }
}

fn run<P: Params>(
    stmt: &mut rusqlite::Statement<'_>,
    params: P,
    f: &mut dyn FnMut(&Row<'_>, usize) -> Result<()>,
) -> Result<usize> {
    let mut rows = stmt.query(params)?;
    let mut n = 0usize;
    while let Some(row) = rows.next()? {
        f(row, n)?;
        n += 1;
    }
    Ok(n)
}
