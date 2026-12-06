//! 各数据库驱动共用的取值表示。
//!
//! 驱动只要把每一列映射成 `Cell`，JSON 输出就完全共用一套代码。新增 PostgreSQL /
//! MySQL 时不需要重写序列化。

#[derive(Debug, Clone, Copy)]
pub enum Cell<'a> {
    Null,
    Int(i64),
    Float(f64),
    Text(&'a str),
    Bytes(&'a [u8]),
}

