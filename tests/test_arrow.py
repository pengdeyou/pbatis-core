"""Arrow IPC 输出：schema、类型推断与 NULL。"""

import sqlite3

import pbatis_core
import pytest  # noqa: F401  # 用例里的 skip 依赖它在场

try:  # pyarrow 只在需要解读时用，不是运行时依赖
    import pyarrow as pa
    import pyarrow.ipc as ipc
except ImportError:  # pragma: no cover
    pa = None
    ipc = None


def _db(tmp_path):
    path = tmp_path / "a.db"
    con = sqlite3.connect(path)
    con.execute("create table t (id integer, name text, price real, blob blob)")
    con.executemany(
        "insert into t values (?,?,?,?)",
        [(1, "中文", 1.5, b"\x00\x01"), (2, None, 2, None)],
    )
    con.commit()
    con.close()
    return f"sqlite:///{path}"


def test_arrow_stream_has_magic(tmp_path):
    raw = pbatis_core.query_arrow(
        _db(tmp_path), "select id, name from t order by id"
    )
    assert raw[:6] == b"ARROW1" or raw[:4] == b"\xff\xff\xff\xff"


def test_arrow_roundtrip(tmp_path):
    if pa is None:
        pytest.skip("pyarrow 未安装")
    raw = pbatis_core.query_arrow(
        _db(tmp_path), "select id, name, price from t order by id"
    )
    table = ipc.open_stream(pa.BufferReader(raw)).read_all()
    assert table.column_names == ["id", "name", "price"]
    assert table.column("id").to_pylist() == [1, 2]
    assert table.column("name").to_pylist() == ["中文", None]
    assert table.column("price").to_pylist() == [1.5, 2.0]
    assert str(table.schema.field("id").type) == "int64"
    assert str(table.schema.field("price").type) == "double"


def test_arrow_params_and_empty(tmp_path):
    raw = pbatis_core.query_arrow(
        _db(tmp_path), "select id from t where id > ?", [10]
    )
    assert raw[:4] == b"\xff\xff\xff\xff"
