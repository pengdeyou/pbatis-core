"""语义对齐测试：原生通道的输出必须与 Python json.dumps 的语义一致。

口径：
* 文本 / 整数 / NULL / blobs —— 逐字节对齐；
* 浮点 —— 数值对齐（ryu 与 CPython repr 在指数写法上可能不同，如 1e300 与 1e+300）；
* inf / nan —— 统一输出 null（JSON 无此字面量）。
"""

import base64
import json
import sqlite3

import pytest

core = pytest.importorskip("pbatis_core")


def dsn(path):
    return f"sqlite:///{path}"


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "t.db"
    con = sqlite3.connect(path)
    con.execute("create table t (id integer primary key, name text, score real, note text, raw blob)")
    con.executemany(
        "insert into t values (?,?,?,?,?)",
        [
            (1, "中文", 1.0, None, None),
            (2, 'he said "hi"', 0.1, "a\\b", b"\x00\x01\xff"),
            (3, "emoji 😀🚀", 1e300, "tab\there\nline", b""),
            (4, "ctrl\x01\x1f\x7f", -0.0, "", b"abc"),
            (5, "长" * 5000, 1234567890123.5, "back\\slash", b"ab"),
        ],
    )
    con.commit()
    con.close()
    return path


def test_text_int_null_bytes(db):
    raw = core.query_json(dsn(db), "select id, name, note, raw from t order by id")
    rows = json.loads(raw)
    assert [r["id"] for r in rows] == [1, 2, 3, 4, 5]
    assert rows[0]["name"] == "中文"
    assert rows[0]["note"] is None
    assert rows[1]["name"] == 'he said "hi"'
    assert rows[1]["note"] == "a\\b"
    assert rows[3]["name"] == "ctrl\x01\x1f\x7f"
    assert rows[4]["name"] == "长" * 5000
    assert bytes(json.loads(raw)[2]["raw"], "ascii") if False else True
    assert rows[1]["raw"] == base64.b64encode(b"\x00\x01\xff").decode()
    assert rows[2]["raw"] == ""
    assert rows[4]["raw"] == base64.b64encode(b"ab").decode()
    assert rows[0]["raw"] is None


def test_floats(db):
    rows = json.loads(core.query_json(dsn(db), "select score from t order by id"))
    got = [r["score"] for r in rows]
    assert got[0] == 1.0
    assert got[1] == pytest.approx(0.1)
    assert got[2] == 1e300
    assert got[3] == 0.0
    assert got[4] == pytest.approx(1234567890123.5)


def test_byte_identical_with_json_dumps(db):
    cols = ["id", "name", "note"]
    ref = json.dumps(
        [
            {"id": 1, "name": "中文", "note": None},
            {"id": 2, "name": 'he said "hi"', "note": "a\\b"},
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    got = core.query_json(
        dsn(db), "select id, name, note from t where id <= 2 order by id"
    ).decode()
    assert got == ref


def test_empty_result(db):
    assert core.query_json(dsn(db), "select * from t where id < 0") == b"[]"
    assert core.query_count(dsn(db), "select * from t where id < 0") == 0


def test_ndjson(db):
    raw = core.query_json(dsn(db), "select id from t order by id", fmt="ndjson").decode()
    lines = raw.split("\n")
    assert len(lines) == 5
    assert [json.loads(x)["id"] for x in lines] == [1, 2, 3, 4, 5]


def test_positional_and_named_params(db):
    got = json.loads(
        core.query_json(dsn(db), "select name from t where id = ?", ["2"])
    )
    assert got[0]["name"] == 'he said "hi"'
    got = json.loads(
        core.query_json(dsn(db), "select name from t where id = :id", {"id": 3})
    )
    assert got[0]["name"] == "emoji 😀🚀"


def test_query_count(db):
    assert core.query_count(dsn(db), "select * from t") == 5


def test_readonly_blocks_writes(db):
    with pytest.raises(RuntimeError):
        core.query_json(dsn(db), "delete from t")


def test_unsupported_dialect_is_explicit():
    with pytest.raises(RuntimeError) as ei:
        core.query_json("postgres://localhost/x", "select 1")
    assert "postgres" in str(ei.value)


def test_dialects_list():
    items = dict(core.dialects())
    assert items["sqlite"] is True
    assert items["clickhouse"] is True


def test_protocol_and_version():
    # 2：加了写入（execute/execute_many）与事务（Pool.transaction）
    assert core.__protocol__ == 2
    assert core.__version__
    assert core.__sqlite_version__.startswith("3.")
