"""连接池：复用、上限、超时、关闭、fork。

口径同别处：只读连接池；写路径不经过这里。
"""

import json
import os
import sqlite3
import threading
import time

import pytest

core = pytest.importorskip("pbatis_core")

SLOW = (
    "with recursive cnt(x) as (select 1 union all select x+1 from cnt where x < 30000000) "
    "select count(*) as n from cnt"
)


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "p.db"
    con = sqlite3.connect(path)
    con.execute("create table t (id integer primary key, name text)")
    con.executemany("insert into t values (?,?)", [(i, f"n{i}") for i in range(1, 51)])
    con.commit()
    con.close()
    return path


def dsn(path):
    return f"sqlite:///{path}"


def test_reuse_keeps_one_connection(db):
    pool = core.Pool(dsn(db), max_size=4)
    for _ in range(20):
        assert len(json.loads(pool.query_json("select id from t"))) == 50
    st = pool.stats()
    assert st["size"] == 1          # 复用到一条
    assert st["opened"] == 1
    assert st["reused"] == 19
    assert st["active"] == 0
    pool.close()


def test_concurrency_caps_size(db):
    pool = core.Pool(dsn(db), max_size=4, acquire_timeout=10.0)
    errors = []

    def work():
        try:
            for _ in range(20):
                assert pool.query_count("select id from t") == 50
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=work) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    st = pool.stats()
    assert st["size"] <= 4
    assert st["wait_count"] > 0     # 确实等过
    pool.close()


def test_acquire_timeout(db):
    pool = core.Pool(dsn(db), max_size=1, acquire_timeout=0.05)
    started = threading.Event()

    def slow():
        started.set()
        pool.query_count(SLOW)

    t = threading.Thread(target=slow)
    t.start()
    started.wait(2)
    time.sleep(0.05)
    with pytest.raises(RuntimeError) as ei:
        pool.query_count("select 1")
    assert "exhausted" in str(ei.value)
    t.join()
    pool.close()


def test_close_blocks_further_calls(db):
    pool = core.Pool(dsn(db))
    assert pool.query_count("select 1") == 1
    pool.close()
    with pytest.raises(RuntimeError):
        pool.query_json("select 1")
    assert pool.stats()["closed"] == 1.0


def test_memory_dsn_is_rejected():
    with pytest.raises(ValueError):
        core.Pool("sqlite:///:memory:")


def test_max_size_must_be_positive(db):
    with pytest.raises(ValueError):
        core.Pool(dsn(db), max_size=0)


def test_max_lifetime_recycles(db):
    pool = core.Pool(dsn(db), max_size=2, max_lifetime=0.05)
    pool.query_count("select 1")
    time.sleep(0.1)
    pool.query_count("select 1")
    st = pool.stats()
    assert st["opened"] == 2        # 第二条是新建的，旧的已过期
    pool.close()


def test_ndjson_and_params_through_pool(db):
    pool = core.Pool(dsn(db))
    raw = pool.query_json(
        "select id from t where id <= ? order by id", [3], fmt="ndjson"
    ).decode()
    assert [json.loads(x)["id"] for x in raw.split("\n")] == [1, 2, 3]
    pool.close()


def test_readonly_still_enforced(db):
    pool = core.Pool(dsn(db))
    with pytest.raises(RuntimeError):
        pool.query_json("delete from t")
    pool.close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="需要 fork")
def test_child_process_rebuilds_pool(db):
    pool = core.Pool(dsn(db), max_size=2)
    assert pool.query_count("select 1") == 1      # 父进程先建连

    pid = os.fork()
    if pid == 0:  # pragma: no cover - 子进程
        try:
            st = pool.stats()
            # 子进程里应该已经清空：没有继承来的连接，代数 +1
            if st["size"] != 0 or st["generation"] != 1:
                os._exit(4)
            n = pool.query_count("select id from t")
            os._exit(0 if n == 50 else 2)
        except BaseException:
            os._exit(3)

    _, status = os.waitpid(pid, 0)
    assert os.WEXITSTATUS(status) == 0
    # 父进程不受影响，连接照旧可用
    assert pool.stats()["generation"] == 0
    assert pool.query_count("select id from t") == 50
    pool.close()