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


def test_supports_arrow_per_dialect():
    """能力位只回答「这个方言接没接」，不连库。"""
    assert pbatis_core.supports_arrow("sqlite:///tmp/x.db") is True
    assert pbatis_core.supports_arrow("postgresql://u:p@localhost/db") is True
    assert pbatis_core.supports_arrow("mysql://u:p@localhost/db") is True
    assert pbatis_core.supports_arrow("clickhouse://localhost:8123/db") is False


def test_arrow_decimal_like_text_stays_text(tmp_path):
    """SQLite 的 numeric 落成实数；文本列不会因为看起来像数字被转走。"""
    if pa is None:
        pytest.skip("pyarrow 未安装")
    path = tmp_path / "b.db"
    con = sqlite3.connect(path)
    con.execute("create table t (code text)")
    con.execute("insert into t values ('00123')")
    con.commit()
    con.close()
    raw = pbatis_core.query_arrow(f"sqlite:///{path}", "select code from t")
    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    assert table.column("code").to_pylist() == ["00123"]
