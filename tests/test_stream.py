"""分块查询：``stream_json`` 的语义要点。

三条不能破的规矩：

1. 拼起来必须和一次性取回的结果逐字节一致（不能为了分流把逗号/换行搞错）；
2. 块必须按阈值切开，不能攒到最后再给一块（那叫假流式）；
3. 消费端提前丢下不管时，生产端要能自己停下（否则连接和线程一起漏）。
"""

import json
import os
import sqlite3

import pytest

core = pytest.importorskip("pbatis_core")

PG = os.environ.get("PBCORE_PG_DSN", "")
CH = os.environ.get("PBCORE_CH_DSN", "")


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "t.db"
    con = sqlite3.connect(path)
    con.execute("create table t (id integer primary key, name text)")
    con.executemany("insert into t(name) values (?)", [(f"row{i}",) for i in range(5000)])
    con.commit()
    con.close()
    return f"sqlite:///{path}"


def test_stream_ndjson_matches_query_json(db):
    whole = core.query_json(db, "select * from t order by id", None, fmt="ndjson")
    parts = list(core.stream_json(db, "select * from t order by id", None, fmt="ndjson"))
    assert b"".join(parts) == whole
    assert len(parts) >= 2, "5000 行按 64KB 切不该只有一块"


def test_stream_json_array_parses(db):
    parts = list(core.stream_json(db, "select * from t order by id", None, fmt="json"))
    rows = json.loads(b"".join(parts))
    assert len(rows) == 5000
    # 方括号可能和第一行同块（攒够阈值才发），只要求第一块以它开头
    assert parts[0].startswith(b"[")
    assert parts[-1].endswith(b"]")


def test_stream_chunk_boundaries(db):
    parts = list(
        core.stream_json(db, "select * from t order by id", None, fmt="ndjson", chunk=1024)
    )
    assert all(len(p) >= 1024 for p in parts[:-1])
    assert max(len(p) for p in parts) < 4096, "块不该远超阈值"


def test_stream_stops_when_consumer_leaves(db):
    it = core.stream_json(db, "select * from t order by id", None, fmt="ndjson", chunk=4096)
    next(iter(it))
    del it  # 生产端写不进去就该停；这里只验不挂、不报错


def test_close_stops_immediately(db):
    """``close()`` 之后迭代立刻结束，不再吐数据、也不挂在阻塞里。"""
    it = core.stream_json(db, "select * from t order by id", None, fmt="ndjson", chunk=1024)
    walk = iter(it)
    first = next(walk)
    assert first
    it.close()
    with pytest.raises(StopIteration):
        next(walk)
    it.close()  # 重复关不炸


@pytest.mark.skipif(not PG, reason="没有 PBCORE_PG_DSN")
def test_close_cancels_server_side_query():
    """客户端走了，服务端那条查询也要停：不能「断开一个客户端 = 让库里跑完」。"""
    sql = "/* pbatis_cancel_probe */ select g, repeat('c', 200) from generate_series(1, 2000000) g"
    it = core.stream_json(PG, sql, None, fmt="ndjson", chunk=65536)
    walk = iter(it)
    next(walk)
    it.close()

    import time

    deadline = time.time() + 5
    while time.time() < deadline:
        # 用一条新连接查 activity：这条查询要么没了、要么已经不在 active
        rows = core.query_json(
            PG,
            "select count(*) as n from pg_stat_activity"
            " where query like '%pbatis_cancel_probe%' and state = 'active'"
            # 轮询自己那条 SQL 里也带着这个标记，得把它自己排掉
            " and pid <> pg_backend_pid()",
            None,
        )
        if json.loads(rows)[0]["n"] == 0:
            return
        time.sleep(0.2)
    raise AssertionError("close() 之后服务端查询还在跑")


def test_stream_reports_error(db):
    with pytest.raises(RuntimeError):
        list(core.stream_json(db, "select * from nope", None))


@pytest.mark.skipif(not PG, reason="没有 PBCORE_PG_DSN")
def test_stream_pg_matches():
    whole = core.query_json(PG, "select g as n from generate_series(1, 3000) g", None, fmt="ndjson")
    parts = list(
        core.stream_json(
            PG,
            "select g as n from generate_series(1, 3000) g",
            None,
            fmt="ndjson",
            chunk=4096,
        )
    )
    assert b"".join(parts) == whole
    assert len(parts) >= 2


@pytest.mark.skipif(not CH, reason="没有 PBCORE_CH_DSN")
def test_stream_clickhouse_matches():
    sql = "select number as n from numbers_mt(20000)"
    whole = core.query_json(CH, sql, None, fmt="ndjson")
    parts = list(core.stream_json(CH, sql, None, fmt="ndjson"))
    assert b"".join(parts) == whole
    assert len(parts) >= 2
    arr = b"".join(list(core.stream_json(CH, sql, None, fmt="json")))
    assert len(json.loads(arr)) == 20000
