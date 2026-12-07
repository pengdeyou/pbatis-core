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
    /// 已经是合法 JSON 数字文本（numeric / decimal），原样写、不加引号
    Num(&'a str),
    /// 真正的布尔列（PostgreSQL 的 bool）：JSON 里写 true/false，Arrow 里给 Boolean
    Bool(bool),
}
