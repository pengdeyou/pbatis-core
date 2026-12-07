"""MySQL 方言：类型解码、参数、只读、池化。

需要一个可用的 MySQL；默认连本机 docker 容器，可用 PBCORE_MYSQL_DSN 覆盖。
没有服务时整体 skip。
"""

import json
import os
from decimal import Decimal

import pytest

core = pytest.importorskip("pbatis_core")

DSN = os.environ.get(
    "PBCORE_MYSQL_DSN", "mysql://root:secret@127.0.0.1:53306/testdb"
)


@pytest.fixture(scope="module")
def my():
    try:
        core.query_json(DSN, "select 1")
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"mysql 不可用: {exc}")
    return DSN


@pytest.fixture(scope="module")
def seeded(my):
    core.query_json(my, "drop table if exists t_types", readonly=False)
    core.query_json(
        my,
        """
        create table t_types (
            id int auto_increment primary key,
            i1 tinyint, i2 smallint, i4 int, i8 bigint,
            u8 bigint unsigned,
            f4 float, f8 double,
            b tinyint(1), s text, v varchar(10) charset utf8mb4,
            raw blob, n decimal(20,4),
            d date, tm time, dt datetime(6), ts timestamp(6) null,
            j json, nul text
        ) engine=InnoDB default charset=utf8mb4
        """,
        readonly=False,
    )
    core.query_json(
        my,
        """
        insert into t_types (i1,i2,i4,i8,u8,f4,f8,b,s,v,raw,n,d,tm,dt,ts,j,nul)
        values (-128, -32768, 2147483647, 9223372036854775807, 18446744073709551615,
                1.5, 2.25, 1, '中文😀', 'x', x'0001ff',
                1234567890123.4567, '2026-12-06', '08:30:00',
                '2026-12-06 08:30:00.123456', '2026-12-06 08:30:00.123456',
                '{"a":[1,2]}', null)
        """,
        readonly=False,
    )
    return my


def test_types(seeded):
    raw = core.query_json(seeded, "select * from t_types where id = 1")
    row = json.loads(raw, parse_float=Decimal)[0]
    assert row["i1"] == -128
    assert row["i2"] == -32768
    assert row["i4"] == 2147483647
    assert row["i8"] == 9223372036854775807
    # 超出 i64 的无符号整数按十进制文本写出去，不丢精度
    assert row["u8"] == 18446744073709551615
    assert row["f4"] == Decimal("1.5")
    assert row["f8"] == Decimal("2.25")
    assert row["b"] == 1
    assert row["s"] == "中文😀"
    assert row["v"] == "x"
    assert row["raw"] == "AAH/"          # base64 of 00 01 ff
    assert row["n"] == Decimal("1234567890123.4567")
    assert row["d"] == "2026-12-06"
    assert row["tm"] == "08:30:00"
    assert row["dt"] == "2026-12-06 08:30:00.123456"
    assert row["ts"] == "2026-12-06 08:30:00.123456"
    assert row["j"] == {"a": [1, 2]}
    assert row["nul"] is None


def test_decimal_keeps_precision(seeded):
    raw = core.query_json(seeded, "select cast(0.1 as decimal(10,2)) + cast(0.2 as decimal(10,2)) as v")
    assert raw.decode() == '[{"v":0.30}]'


def test_positional_params(seeded):
    rows = json.loads(
        core.query_json(seeded, "select i4 from t_types where i4 = ?", [2147483647])
    )
    assert rows == [{"i4": 2147483647}]
    rows = json.loads(
        core.query_json(seeded, "select s from t_types where s = ?", ["中文😀"])
    )
    assert rows == [{"s": "中文😀"}]


def test_datetime_and_decimal_params(seeded):
    import datetime
    from decimal import Decimal

    rows = json.loads(
        core.query_json(
            seeded,
            "select cast(? as datetime) as ts, cast(? as decimal(10,2)) as n",
            [datetime.datetime(2026, 1, 3, 10, 30), Decimal("12.34")],
        )
    )
    assert rows == [{"ts": "2026-01-03 10:30:00", "n": 12.34}]


def test_named_params_rejected(seeded):
    with pytest.raises(RuntimeError) as ei:
        core.query_json(seeded, "select 1 where 1 = :x", {"x": 1})
    assert "named params" in str(ei.value)


def test_readonly_enforced(seeded):
    with pytest.raises(RuntimeError):
        core.query_json(
            seeded, "insert into t_types (s) values ('should fail')", readonly=True
        )
    with pytest.raises(RuntimeError):
        core.Pool(seeded).query_json("delete from t_types")


def test_ddl_returns_empty(seeded):
    core.query_json(seeded, "drop table if exists t_tmp_ddl", readonly=False)
    raw = core.query_json(seeded, "create table t_tmp_ddl (a int)", readonly=False)
    assert raw == b"[]"
    assert core.query_count(seeded, "select * from t_tmp_ddl") == 0
    core.query_json(seeded, "drop table t_tmp_ddl", readonly=False)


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
    # MySQL 的递归 CTE 默认只允许 1000 次，这里用 0..9 交叉连接造 1 万行
    digits = "select 0 as d union all " + " union all ".join(
        f"select {i}" for i in range(1, 10)
    )
    n = "a.d + b.d*10 + c.d*100 + e.d*1000 + 1"
    raw = core.query_json(
        seeded,
        f"""
        select {n} as id, concat('n', {n}) as name
        from ({digits}) a cross join ({digits}) b
        cross join ({digits}) c cross join ({digits}) e
        order by id
        """,
    )
    rows = json.loads(raw)
    assert len(rows) == 10000
    assert rows[-1] == {"id": 10000, "name": "n10000"}


def test_dsn_driver_suffix_and_alias(seeded):
    # pbatis 的 URL 形状：mysql+pymysql://，MariaDB 前缀也要认
    alt = DSN.replace("mysql://", "mysql+pymysql://", 1)
    assert json.loads(core.query_json(alt, "select 1 as a")) == [{"a": 1}]
    alt = DSN.replace("mysql://", "mariadb://", 1)
    assert json.loads(core.query_json(alt, "select 1 as a")) == [{"a": 1}]

def test_arrow_types(seeded):
    """MySQL 的 Arrow 出口：整数/浮点/十进制/DATETIME 各自落到对的列类型。"""
    pa = pytest.importorskip("pyarrow")
    ipc = pytest.importorskip("pyarrow.ipc")
    raw = core.query_arrow(
        seeded, "select i4, f8, s, dt from t_types order by id"
    )
    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    schema = dict(zip(table.column_names, table.schema.types, strict=True))
    assert schema["i4"] == pa.int64()
    assert schema["f8"] == pa.float64()
    assert schema["s"] == pa.string()
    assert table.num_rows >= 1


def test_arrow_decimal_becomes_text(seeded):
    """DECIMAL 在服务端是十进制文本，Arrow 侧落成字符串，不转 double。"""
    pa = pytest.importorskip("pyarrow")
    ipc = pytest.importorskip("pyarrow.ipc")
    raw = core.query_arrow(seeded, "select n as deci from t_types order by id limit 1")
    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    assert table.schema.field("deci").type == pa.string()
