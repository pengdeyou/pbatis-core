import json
import os

import pytest

import pbatis_core as core

DSN = os.environ.get(
    "PBCORE_CH_DSN", "clickhouse://default:secret@127.0.0.1:58123/default"
)


def available() -> bool:
    try:
        core.query_json(DSN, "select 1 as ok")
        return True
    except Exception:
        return False


CH = pytest.mark.skipif(not available(), reason="clickhouse 不可用（设置 PBCORE_CH_DSN）")
TABLE = "t_pbcore"


@pytest.fixture(scope="module", autouse=True)
def seed():
    if not available():
        return
    core.query_json(
        DSN,
        f"create table if not exists {TABLE}"
        "(id UInt64, name String, score Float64, tag Nullable(String), ts DateTime)"
        " engine=MergeTree order by id",
        readonly=False,
    )
    core.query_json(DSN, f"truncate table {TABLE}", readonly=False)
    core.query_json(
        DSN,
        f"insert into {TABLE} values"
        " (1,'甲',1.5,'x','2026-12-06 08:30:00'),"
        " (2,'乙',2.25,null,'2026-12-06 09:00:00'),"
        " (3,'丙',0.1,null,'2026-12-06 10:00:00')",
        readonly=False,
    )


@CH
def test_types_json():
    raw = core.query_json(DSN, f"select id,name,score,tag,ts from {TABLE} order by id")
    rows = json.loads(raw)
    assert [r["id"] for r in rows] == [1, 2, 3]
    assert rows[0]["name"] == "甲"
    assert rows[0]["score"] == 1.5
    assert rows[1]["tag"] is None          # Nullable 的 null 原样保留
    assert rows[0]["ts"].startswith("2026-12-06 08:30:00")


@CH
def test_ndjson_lines():
    raw = core.query_json(DSN, f"select id,name from {TABLE} order by id", fmt="ndjson")
    lines = [json.loads(x) for x in raw.decode().splitlines()]
    assert lines == [{"id": 1, "name": "甲"}, {"id": 2, "name": "乙"}, {"id": 3, "name": "丙"}]


@CH
def test_object_shape():
    raw = core.query_json(DSN, f"select id,name from {TABLE} order by id limit 2")
    assert raw.startswith(b'[{"id":1,"name":"')
    assert raw.endswith(b"}]")


@CH
def test_named_params():
    raw = core.query_json(
        DSN, f"select id,name from {TABLE} where id = {{id:UInt64}}", {"id": 2}
    )
    assert json.loads(raw) == [{"id": 2, "name": "乙"}]


@CH
def test_positional_rejected():
    with pytest.raises(Exception) as e:
        core.query_json(DSN, f"select id from {TABLE} where id = ?", [2])
    assert "命名" in str(e.value) or "name" in str(e.value)


@CH
def test_readonly_blocks_insert():
    with pytest.raises(Exception) as e:
        core.query_json(DSN, f"insert into {TABLE} values (9,'x',0,'t','2026-12-06 00:00:00')")
    assert "readonly" in str(e.value).lower() or "read only" in str(e.value).lower()


@CH
def test_array_and_tuple_passthrough():
    # 直通方言不需要认识类型：数组、元组、Map 由服务端自己序列化
    raw = core.query_json(
        DSN, "select [1,2,3] as arr, tuple(1,'a') as tup, map('k',1) as m"
    )
    assert json.loads(raw) == [{"arr": [1, 2, 3], "tup": [1, "a"], "m": {"k": 1}}]


@CH
def test_user_format_kept():
    # 自己写了 FORMAT 就原样返回，不再包装成数组
    raw = core.query_json(DSN, f"select id from {TABLE} order by id FORMAT JSONEachRow")
    assert raw.decode().startswith('{"id":1}')
    assert len(raw.decode().splitlines()) == 3


@CH
def test_ddl_returns_empty():
    core.query_json(DSN, f"drop table if exists t_pbcore_tmp", readonly=False)
    assert core.query_json(DSN, f"drop table if exists t_pbcore_tmp", readonly=False) == b"[]"


@CH
def test_pool_reuse():
    pool = core.Pool(DSN, max_size=2)
    try:
        for _ in range(20):
            pool.query_json(f"select 1 as a")
        st = pool.stats()
        assert st["opened"] == 1
        assert st["reused"] >= 19
    finally:
        pool.close()


@CH
def test_big_result():
    raw = core.query_json(
        DSN, "select number as id, toString(number) as s from system.numbers limit 20000"
    )
    rows = json.loads(raw)
    assert len(rows) == 20000
    assert rows[-1] == {"id": 19999, "s": "19999"}

@CH
def test_arrow_raw_stream():
    """服务端自己出 Arrow，客户端零解析——先确认字节就是 IPC stream。"""
    raw = core.query_arrow(DSN, f"select id,name,score,tag from {TABLE} order by id")
    assert raw[:4] == b"\xff\xff\xff\xff"      # continuation + schema message
    pa = pytest.importorskip("pyarrow")
    import pyarrow.ipc as ipc

    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    assert table.num_rows == 3
    assert table.to_pylist()[0]["name"] == "甲"
    assert table.to_pylist()[1]["tag"] is None


@CH
def test_arrow_types():
    pa = pytest.importorskip("pyarrow")
    import pyarrow.ipc as ipc

    raw = core.query_arrow(DSN, f"select id,name,score,tag,ts from {TABLE} order by id")
    table = ipc.open_stream(pa.py_buffer(raw)).read_all()
    t = table.schema.field("id").type
    assert pa.types.is_unsigned_integer(t) or pa.types.is_integer(t)
    assert pa.types.is_string(table.schema.field("name").type)
    assert pa.types.is_floating(table.schema.field("score").type)
    # ClickHouse 自己把 DateTime 映射成 uint32 秒，不给 timestamp 语义
    assert table.schema.field("ts").type in (pa.uint32(), pa.timestamp("s"))
    assert table.column("score").to_pylist() == [1.5, 2.25, 0.1]


@CH
def test_arrow_no_limit_and_pool():
    """没有 limit 的大结果集也能直出，池化路径同样走通。"""
    pool = core.Pool(DSN, max_size=1)
    try:
        raw = pool.query_arrow(
            "select number as id from system.numbers limit 50000"
        )
    finally:
        pool.close()
    pa = pytest.importorskip("pyarrow")
    import pyarrow.ipc as ipc

    assert ipc.open_stream(pa.py_buffer(raw)).read_all().num_rows == 50000


@CH
def test_arrow_rejects_own_format():
    with pytest.raises(Exception) as e:
        core.query_arrow(DSN, f"select id from {TABLE} FORMAT JSONEachRow")
    assert "FORMAT" in str(e.value)


@CH
def test_arrow_named_param():
    pa = pytest.importorskip("pyarrow")
    import pyarrow.ipc as ipc

    raw = core.query_arrow(
        DSN,
        f"select id,name from {TABLE} where id = {{id:UInt64}}",
        params={"id": 2},
    )
    rows = ipc.open_stream(pa.py_buffer(raw)).read_all().to_pylist()
    assert rows == [{"id": 2, "name": "乙"}]
