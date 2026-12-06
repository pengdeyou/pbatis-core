"""DuckDB 方言：嵌入式分析库，逐行取值直接写 JSON。"""

import json

import pytest

import pbatis_core as core


@pytest.fixture(scope="module")
def dsn(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("duck") / "d.db")
    url = f"duckdb://{path}"
    core.query_json(
        url,
        "create table t(id integer, name varchar, score double, tag varchar, ts timestamp)",
        readonly=False,
    )
    core.query_json(
        url,
        "insert into t values (1,'甲',1.5,'x',TIMESTAMP '2026-12-06 08:30:00'),"
        " (2,'乙',2.25,NULL,NULL)",
        readonly=False,
    )
    return url


def test_types_json(dsn):
    raw = core.query_json(dsn, "select id,name,score,tag,ts from t order by id")
    assert raw == (
        b'[{"id":1,"name":"\xe7\x94\xb2","score":1.5,"tag":"x",'
        b'"ts":"2026-12-06T08:30:00.000000Z"},'
        b'{"id":2,"name":"\xe4\xb9\x99","score":2.25,"tag":null,"ts":null}]'
    )


def test_ndjson(dsn):
    raw = core.query_json(dsn, "select id from t order by id", fmt="ndjson")
    assert raw == b'{"id":1}\n{"id":2}'


def test_positional_params(dsn):
    raw = core.query_json(dsn, "select id,name from t where id = ?", [2])
    assert json.loads(raw) == [{"id": 2, "name": "乙"}]


def test_named_params_rejected(dsn):
    with pytest.raises(Exception) as e:
        core.query_json(dsn, "select id from t where id = :id", {"id": 2})
    assert "位置参数" in str(e.value)


def test_nested_types(dsn):
    raw = core.query_json(
        dsn,
        "select [1,2,3] as l, {'a':1,'b':'x'} as s, map([1,2],['a','b']) as m",
    )
    assert json.loads(raw) == [{"l": [1, 2, 3], "s": {"a": 1, "b": "x"}, "m": {"1": "a", "2": "b"}}]


def test_decimal_precision(dsn):
    raw = core.query_json(dsn, "select 1234567890123.4567::DECIMAL(20,4) as d, "
                               "0.1::DECIMAL(4,1) as e")
    assert json.loads(raw) == [{"d": 1234567890123.4567, "e": 0.1}]
    assert b'"d":1234567890123.4567' in raw


def test_blob_base64(dsn):
    raw = core.query_json(dsn, "select from_hex('0001ff') as b")
    assert raw == b'[{"b":"AAH/"}]'


def test_uuid(dsn):
    raw = core.query_json(dsn, "select '00000000-0000-0000-0000-000000000001'::UUID as u")
    assert json.loads(raw) == [{"u": "00000000-0000-0000-0000-000000000001"}]


def test_readonly_blocks_write(dsn):
    with pytest.raises(Exception):
        core.query_json(dsn, "insert into t values (9,'x',0,'t',NULL)")


def test_write_allowed_when_flag_off(dsn):
    core.query_json(dsn, "create table if not exists t2(a int)", readonly=False)
    core.query_json(dsn, "insert into t2 values (1)", readonly=False)
    assert core.query_json(dsn, "select a from t2") == b'[{"a":1}]'


def test_pool(dsn):
    pool = core.Pool(dsn, max_size=2)
    try:
        for _ in range(20):
            pool.query_json("select 1 as a")
        st = pool.stats()
        assert st["opened"] == 1 and st["reused"] >= 19
    finally:
        pool.close()


def test_big_result(dsn):
    raw = core.query_json(dsn, "select range as id from range(20000)")
    assert len(json.loads(raw)) == 20000
    assert core.query_count(dsn, "select range from range(20000)") == 20000


def test_parquet_roundtrip(dsn, tmp_path):
    path = str(tmp_path / "x.parquet")
    core.query_json(
        dsn, f"copy (select 1 as a, 'b' as b union all select 2, 'c') to '{path}' (format parquet)",
        readonly=False,
    )
    raw = core.query_json(dsn, f"select * from read_parquet('{path}') order by a")
    assert json.loads(raw) == [{"a": 1, "b": "b"}, {"a": 2, "b": "c"}]