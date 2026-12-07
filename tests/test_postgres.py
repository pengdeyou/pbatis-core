"""PostgreSQL 方言：类型解码、参数、只读、池化。

需要一个可用的 PG；默认连本机 docker 容器，可用 PBCORE_PG_DSN 覆盖。
没有服务时整体 skip。
"""

import json
import os
from decimal import Decimal

import pytest

core = pytest.importorskip("pbatis_core")

DSN = os.environ.get(
    "PBCORE_PG_DSN", "postgres://postgres:secret@127.0.0.1:55432/testdb"
)


@pytest.fixture(scope="module")
def pg():
    try:
        core.query_json(DSN, "select 1")
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"postgres 不可用: {exc}")
    return DSN


@pytest.fixture(scope="module")
def seeded(pg):
    core.query_json(pg, "drop table if exists t_types", readonly=False)
    core.query_json(
        pg,
        """
        create table t_types (
            id serial primary key,
            i2 smallint, i4 integer, i8 bigint,
            f4 real, f8 double precision,
            b boolean, s text, v varchar(10),
            raw bytea, u uuid, n numeric(20,4),
            d date, tm time, ts timestamp, tz timestamptz,
            j json, jb jsonb, nul text
        );
        """,
        readonly=False,
    )
    core.query_json(
        pg,
        r"""
        insert into t_types (i2,i4,i8,f4,f8,b,s,v,raw,u,n,d,tm,ts,tz,j,jb,nul)
        values (-32768, 2147483647, 9223372036854775807, 1.5, 2.25, true,
                '中文😀', 'x', '\x0001ff'::bytea,
                '11111111-2222-3333-4444-555555555555', 1234567890123.4567,
                '2026-12-06', '08:30:00', '2026-12-06 08:30:00.123456',
                '2026-12-06 08:30:00+00', '{"a":[1,2]}', '{"b":{"c":null}}', null)
        """,
        readonly=False,
    )
    return pg


def test_types(seeded):
    raw = core.query_json(seeded, "select * from t_types where id = 1")
    row = json.loads(raw, parse_float=Decimal)[0]
    assert row["i2"] == -32768
    assert row["i4"] == 2147483647
    assert row["i8"] == 9223372036854775807
    assert row["f4"] == Decimal("1.5")
    assert row["f8"] == Decimal("2.25")
    assert row["b"] is True
    assert row["s"] == "中文😀"
    assert row["v"] == "x"
    assert row["raw"] == "AAH/"          # base64 of 00 01 ff
    assert row["u"] == "11111111-2222-3333-4444-555555555555"
    assert row["n"] == Decimal("1234567890123.4567")
    assert row["d"] == "2026-12-06"
    assert row["tm"] == "08:30:00"
    assert row["ts"] == "2026-12-06T08:30:00.123456"
    assert row["tz"] == "2026-12-06T08:30:00Z"
    assert row["j"] == {"a": [1, 2]}
    assert row["jb"] == {"b": {"c": None}}
    assert row["nul"] is None


def test_numeric_keeps_precision(seeded):
    raw = core.query_json(seeded, "select 0.1::numeric + 0.2::numeric as v")
    # 走十进制文本，不会退化成 0.30000000000000004
    assert raw.decode() == '[{"v":0.3}]'


def test_positional_params(seeded):
    rows = json.loads(
        core.query_json(seeded, "select i4 from t_types where i4 = $1", [2147483647])
    )
    assert rows == [{"i4": 2147483647}]
    rows = json.loads(
        core.query_json(seeded, "select s from t_types where s = $1", ["中文😀"])
    )
    assert rows == [{"s": "中文😀"}]


def test_datetime_and_decimal_params(seeded):
    """日期转文本由方言解析；定点数按 numeric 的二进制格式直接绑。"""
    import datetime
    from decimal import Decimal

    rows = json.loads(
        core.query_json(
            seeded,
            "select $1::timestamp as ts, $2::numeric as n",
            [datetime.datetime(2026, 1, 3, 10, 30), Decimal("12.34")],
        )
    )
    assert rows == [{"ts": "2026-01-03T10:30:00", "n": 12.34}]


def test_numeric_params_accept_numbers(seeded):
    """int / float / str 绑到 numeric 也能走，不必在 SQL 里转一手 text。"""
    rows = json.loads(
        core.query_json(
            seeded,
            "select $1::numeric as a, $2::numeric as b, $3::numeric as c",
            [10000, 0.5, "1.50"],
        )
    )
    assert rows == [{"a": 10000, "b": 0.5, "c": 1.5}]


def test_named_params_rejected(seeded):
    with pytest.raises(RuntimeError) as ei:
        core.query_json(seeded, "select 1 where 1 = :x", {"x": 1})
    assert "位置参数" in str(ei.value)


def test_readonly_enforced(seeded):
    with pytest.raises(RuntimeError):
        core.query_json(
            seeded, "insert into t_types (s) values ('should fail')", readonly=True
        )
    with pytest.raises(RuntimeError):
        core.Pool(seeded).query_json("delete from t_types")


def test_unsupported_type_is_explicit(seeded):
    with pytest.raises(RuntimeError) as ei:
        core.query_json(seeded, "select array[1,2] as arr")
    assert "CAST" in str(ei.value)


def test_ndjson(seeded):
    raw = core.query_json(
        seeded, "select i4 from t_types order by id", fmt="ndjson"
    ).decode()
    assert json.loads(raw.split("\n")[0]) == {"i4": 2147483647}


def test_pool_reuses_connection(seeded):
    pool = core.Pool(seeded, max_size=4)
    try:
        for _ in range(5):
            assert pool.query_count("select * from t_types") == 1
        st = pool.stats()
        assert st["opened"] == 1
        assert st["reused"] == 4
    finally:
        pool.close()


def test_large_result(seeded):
    raw = core.query_json(
        seeded,
        "select g as id, 'n' || g::text as name from generate_series(1, 20000) g",
    )
    rows = json.loads(raw)
    assert len(rows) == 20000
    assert rows[-1] == {"id": 20000, "name": "n20000"}

def test_arrow_types(seeded):
    """Arrow 出口在 PG 上：类型、NULL 与 JSON 列都要对得上 JSON 那条路。"""
    pa = pytest.importorskip("pyarrow")
    ipc = pytest.importorskip("pyarrow.ipc")
    raw = core.query_arrow(
        seeded, "select i4, f8, b, s, n, ts from t_types order by id"
    )
    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    assert table.num_rows == 1
    schema = dict(zip(table.column_names, table.schema.types, strict=True))
    assert schema["i4"] == pa.int64()
    assert schema["f8"] == pa.float64()
    assert schema["b"] == pa.bool_()
    assert schema["s"] == pa.string()
    # numeric(20,4) 落成字符串：转 f64 会丢精度
    assert schema["n"] == pa.string()
    assert table.column("b").to_pylist() == [True]
    assert table.column("n").to_pylist() == ["1234567890123.4567"]
    assert table.column("s").to_pylist() == ["中文😀"]


def test_arrow_matches_json(seeded):
    pa = pytest.importorskip("pyarrow")
    ipc = pytest.importorskip("pyarrow.ipc")
    sql = "select i2, i8, f4 from t_types order by id"
    table = ipc.open_stream(
        pa.py_buffer(core.query_arrow(seeded, sql))
    ).read_all()
    row = json.loads(core.query_json(seeded, sql), parse_float=Decimal)[0]
    assert table.to_pylist()[0]["i2"] == row["i2"]
    assert table.to_pylist()[0]["i8"] == row["i8"]
    assert float(table.to_pylist()[0]["f4"]) == float(row["f4"])
