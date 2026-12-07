//! Arrow IPC 输出：把结果攒成列再写成 stream。
//!
//! JSON 是逐行写出的，Arrow 必须先把一列攒齐（列式布局的代价），所以这条路径
//! 会占住整个结果集的内存；换来的是前端/下游不用再逐行解析。默认不走这里，
//! 由上层显式要 `format=arrow` 时才用。

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Float64Array, Int64Array, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

use crate::cell::Cell;
use crate::error::{CoreError, Result};

/// 列里的一格。JSON 那边是借用 `&str` 的 `Cell`，这里要攒到整列，
/// 所以是拥有所有权的版本。
#[derive(Debug, Clone)]
pub enum Val {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
}

/// 借用的 `Cell` 转成拥有所有权的 `Val`（攒列时用）。
///
/// 十进制（`Cell::Num`）落成字符串：Arrow 没有对应的十进制类型，转 f64 会
/// 悄悄丢精度，宁可让前端拿到文本。
pub fn from_cell(cell: Cell<'_>) -> Val {
    match cell {
        Cell::Null => Val::Null,
        Cell::Int(v) => Val::Int(v),
        Cell::Float(v) => Val::Float(v),
        Cell::Bool(v) => Val::Bool(v),
        Cell::Text(s) => Val::Text(s.to_string()),
        Cell::Num(s) => Val::Text(s.to_string()),
        Cell::Bytes(b) => Val::Bytes(b.to_vec()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int,
    Float,
    Bool,
    Text,
    Bytes,
    Empty,
}

fn kind_of(col: &[Val]) -> Kind {
    let mut int_v = false;
    let mut float_v = false;
    let mut bool_v = false;
    let mut text_v = false;
    let mut bytes_v = false;
    for v in col {
        match v {
            Val::Null => {}
            Val::Int(_) => int_v = true,
            Val::Float(_) => float_v = true,
            Val::Bool(_) => bool_v = true,
            Val::Text(_) => text_v = true,
            Val::Bytes(_) => bytes_v = true,
        }
    }
    // 混合类型统一退到字符串：宁可让前端拿到文本，也不要丢数据。
    if bytes_v {
        return if int_v || float_v || bool_v || text_v {
            Kind::Text
        } else {
            Kind::Bytes
        };
    }
    if text_v {
        return Kind::Text;
    }
    if bool_v {
        return if int_v || float_v {
            Kind::Text
        } else {
            Kind::Bool
        };
    }
    if float_v {
        return Kind::Float;
    }
    if int_v {
        return Kind::Int;
    }
    Kind::Empty
}

fn as_text(v: &Val) -> Option<String> {
    match v {
        Val::Null => None,
        Val::Int(n) => Some(n.to_string()),
        Val::Float(f) => Some(f.to_string()),
        Val::Bool(b) => Some(b.to_string()),
        Val::Text(s) => Some(s.clone()),
        Val::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
    }
}

fn as_bytes(v: &Val) -> Option<&[u8]> {
    if let Val::Bytes(b) = v {
        Some(b.as_slice())
    } else {
        None
    }
}

fn build_array(kind: Kind, col: &[Val]) -> ArrayRef {
    match kind {
        Kind::Int => {
            let mut b = Int64Array::builder(col.len());
            for v in col {
                match v {
                    Val::Int(n) => b.append_value(*n),
                    // 整数列里混进浮点：截断会丢精度，改成 null 也不对，
                    // 所以上层已经统一成 Float 了，走到这里只剩 Null。
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Float => {
            let mut b = Float64Array::builder(col.len());
            for v in col {
                match v {
                    Val::Float(f) => b.append_value(*f),
                    Val::Int(n) => b.append_value(*n as f64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Bool => {
            let mut b = BooleanBuilder::with_capacity(col.len());
            for v in col {
                match v {
                    Val::Bool(x) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Bytes => {
            let mut b = BinaryBuilder::with_capacity(col.len(), col.len() * 8);
            for v in col {
                match as_bytes(v) {
                    Some(bytes) => b.append_value(bytes),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Text | Kind::Empty => {
            let mut b = StringBuilder::with_capacity(col.len(), col.len() * 8);
            for v in col {
                match as_text(v) {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

fn data_type(kind: Kind) -> DataType {
    match kind {
        Kind::Int => DataType::Int64,
        Kind::Float => DataType::Float64,
        Kind::Bool => DataType::Boolean,
        Kind::Bytes => DataType::Binary,
        Kind::Text | Kind::Empty => DataType::Utf8,
    }
}

/// 把列写成 Arrow IPC stream（含 schema），返回完整字节。
pub fn write_stream(names: &[String], cols: &[Vec<Val>]) -> Result<Vec<u8>> {
    if names.len() != cols.len() {
        return Err(CoreError(format!(
            "arrow: 列名 {} 个、列 {} 个，对不上",
            names.len(),
            cols.len()
        )));
    }
    let mut fields = Vec::with_capacity(names.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(names.len());
    for (name, col) in names.iter().zip(cols.iter()) {
        let kind = kind_of(col);
        fields.push(Field::new(name.as_str(), data_type(kind), true));
        arrays.push(build_array(kind, col));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|e| CoreError(format!("arrow: 组装 RecordBatch 失败：{e}")))?;

    let mut buf: Vec<u8> = Vec::with_capacity(1 << 16);
    {
        let mut writer = StreamWriter::try_new(&mut buf, &schema)
            .map_err(|e| CoreError(format!("arrow: 建 stream writer 失败：{e}")))?;
        if batch.num_rows() > 0 {
            writer
                .write(&batch)
                .map_err(|e| CoreError(format!("arrow: 写 batch 失败：{e}")))?;
        }
        writer
            .finish()
            .map_err(|e| CoreError(format!("arrow: 收尾失败：{e}")))?;
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_int_float_becomes_float() {
        let col = vec![Val::Int(1), Val::Float(1.5), Val::Null];
        assert_eq!(kind_of(&col), Kind::Float);
    }

    #[test]
    fn bytes_and_text_fall_back_to_text() {
        let col = vec![Val::Bytes(vec![1, 2]), Val::Text("a".into())];
        assert_eq!(kind_of(&col), Kind::Text);
    }

    #[test]
    fn cell_conversion_keeps_types() {
        assert!(matches!(from_cell(Cell::Int(3)), Val::Int(3)));
        assert!(matches!(from_cell(Cell::Float(1.5)), Val::Float(f) if f == 1.5));
        assert!(matches!(from_cell(Cell::Bool(true)), Val::Bool(true)));
        assert!(matches!(from_cell(Cell::Null), Val::Null));
        // 十进制落成文本，不转 f64 丢精度
        match from_cell(Cell::Num("1.2300")) {
            Val::Text(s) => assert_eq!(s, "1.2300"),
            other => panic!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn bool_column_writes_boolean() {
        let names = vec!["ok".to_string()];
        let cols = vec![vec![Val::Bool(true), Val::Null, Val::Bool(false)]];
        let out = write_stream(&names, &cols).unwrap();
        assert!(!out.is_empty());
    }

    #[test]
    fn writes_schema_and_rows() {
        let names = vec!["id".to_string(), "name".to_string()];
        let cols = vec![
            vec![Val::Int(1), Val::Int(2)],
            vec![Val::Text("a".into()), Val::Null],
        ];
        let out = write_stream(&names, &cols).unwrap();
        assert!(out.len() > 8);
        assert_eq!(&out[..4], b"\xff\xff\xff\xff"); // stream 的首个消息长度前缀
    }
}
