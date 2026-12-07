"""写入与事务：影响行数、整批回滚、事务提交/回滚、忘记收尾也能回滚。

口径：写只用 `Pool(readonly=False)`；只读池和只读连接必须挡住写。
"""

import json
import os
import sqlite3

import pytest

core = pytest.importorskip("pbatis_core")

PG = os.environ.get("PBCORE_PG_DSN")
MYSQL = os.environ.get("PBCORE_MYSQL_DSN")
CH = os.environ.get("PBCORE_CH_DSN")


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "w.db"
    con = sqlite3.connect(path)
    con.execute("create table t (id integer primary key, name text)")
    con.executemany("insert into t values (?, ?)", [(1, "a"), (2, "b")])
    con.commit()
    con.close()
    return path


def dsn(path):
    return f"sqlite:///{path}"


def test_execute_counts_rows(db):
    pool = core.Pool(dsn(db), readonly=False)
    assert pool.execute("insert into t (name) values (?)", ["c"]) == 1
    assert pool.execute("update t set name = 'x'") == 3
    assert pool.execute("delete from t where id > 1") == 2
    assert pool.query_count("select * from t") == 1
    pool.close()


def test_execute_ddl_returns_zero(db):
    pool = core.Pool(dsn(db), readonly=False)
    assert pool.execute("create table if not exists u (n int)") == 0
    pool.close()


def test_execute_refuses_select(db):
    """把查询丢给 execute 要报错，别静默当 0 行。"""
    pool = core.Pool(dsn(db), readonly=False)
    with pytest.raises(RuntimeError):
        pool.execute("select * from t")
    pool.close()


def test_execute_many_all_or_nothing(db):
    pool = core.Pool(dsn(db), readonly=False)
    with pytest.raises(RuntimeError):
        pool.execute_many(
            "insert into t (id, name) values (?, ?)", [(10, "x"), (11, "y"), (1, "dup")]
        )
    # 前两条随着失败一起回滚
    assert pool.query_count("select * from t") == 2
    pool.close()


def test_transaction_commit(db):
    pool = core.Pool(dsn(db), readonly=False)
    with pool.transaction() as tx:
        assert tx.execute("insert into t (name) values (?)", ["tx"]) == 1
        assert tx.query_count("select * from t") == 3   # 自己没提交的也看得见
    assert pool.query_count("select * from t") == 3
    assert not tx.active
    pool.close()


def test_transaction_rollback_by_exception(db):
    pool = core.Pool(dsn(db), readonly=False)
    with pytest.raises(ValueError):
        with pool.transaction() as tx:
            tx.execute("insert into t (name) values (?)", ["gone"])
            raise ValueError("boom")
    assert pool.query_count("select * from t") == 2
    pool.close()


def test_transaction_manual_rollback(db):
    pool = core.Pool(dsn(db), readonly=False)
    tx = pool.transaction()
    tx.execute("insert into t (name) values (?)", ["manual"])
    assert tx.active
    tx.rollback()
    assert not tx.active
    assert pool.query_count("select * from t") == 2
    # 收尾之后再用就该报错，而不是悄悄开新事务
    with pytest.raises(RuntimeError, match="finished"):
        tx.execute("insert into t (name) values (?)", ["late"])
    pool.close()


def test_transaction_dropped_without_commit_rolls_back(db):
    """忘了 commit 的常见事故：对象一释放就得回滚，池里不能留半截事务。"""
    pool = core.Pool(dsn(db), readonly=False)
    tx = pool.transaction()
    tx.execute("insert into t (name) values (?)", ["lost"])
    del tx
    import gc

    gc.collect()
    assert pool.query_count("select * from t") == 2
    pool.close()


def test_transaction_returns_connection_to_pool(db):
    pool = core.Pool(dsn(db), max_size=1, acquire_timeout=2.0, readonly=False)
    for _ in range(5):
        with pool.transaction() as tx:
            tx.query_count("select * from t")
    st = pool.stats()
    assert st["size"] == 1 and st["active"] == 0
    pool.close()


def test_readonly_pool_rejects_write(db):
    pool = core.Pool(dsn(db))
    with pytest.raises(RuntimeError, match="只读"):
        pool.execute("delete from t")
    with pytest.raises(RuntimeError, match="只读"):
        pool.transaction()
    pool.close()


def test_unpooled_execute(db):
    """`core.execute` 一次一连接，不开池。"""
    assert core.execute(dsn(db), "insert into t (name) values (?)", ["raw"]) == 1
    assert len(json.loads(core.query_json(dsn(db), "select * from t"))) == 3


@pytest.mark.skipif(not PG, reason="没配 PBCORE_PG_DSN")
def test_postgres_write_and_transaction():
    pool = core.Pool(PG, readonly=False)
    pool.execute("drop table if exists w_tx")
    pool.execute("create table w_tx (id serial primary key, name text)")
    assert pool.execute("insert into w_tx (name) values ($1)", ["a"]) == 1
    assert pool.execute_many("insert into w_tx (name) values ($1)", [["b"], ["c"]]) == 2
    with pytest.raises(RuntimeError):
        with pool.transaction() as tx:
            tx.execute("insert into w_tx (name) values ($1)", ["d"])
            raise RuntimeError("rollback me")
    assert pool.query_count("select * from w_tx") == 3
    pool.close()


@pytest.mark.skipif(not MYSQL, reason="没配 PBCORE_MYSQL_DSN")
def test_mysql_write_and_transaction():
    pool = core.Pool(MYSQL, readonly=False)
    pool.execute("drop table if exists w_tx")
    pool.execute("create table w_tx (id int auto_increment primary key, name varchar(50))")
    assert pool.execute("insert into w_tx (name) values (?)", ["a"]) == 1
    assert pool.execute_many("insert into w_tx (name) values (?)", [["b"], ["c"]]) == 2
    with pytest.raises(RuntimeError):
        with pool.transaction() as tx:
            tx.execute("insert into w_tx (name) values (?)", ["d"])
            raise RuntimeError("rollback me")
    assert pool.query_count("select * from w_tx") == 3
    pool.close()


@pytest.mark.skipif(not CH, reason="没配 PBCORE_CH_DSN")
def test_clickhouse_has_no_transactions():
    pool = core.Pool(CH, readonly=False)
    with pytest.raises(RuntimeError, match="事务"):
        pool.transaction()
    with pytest.raises(RuntimeError, match="clickhouse"):
        pool.execute("select 1")
    pool.close()

def test_datetime_param_compares_like_stored_text(db):
    """日期参数按 SQL 写法绑定，`>=` 边界那一行不能漏。

    SQLite 里 SQLAlchemy 存的是 ``2026-04-01 09:00:00.000000``；参数若是
    ``2026-04-01T09:00:00``（isoformat），字符串比较时空格小于 ``T``，边界行会被
    排掉——不报错，只是静默少数据。
    """
    import datetime

    con = sqlite3.connect(db)
    con.execute("create table ev (id integer primary key, at timestamp)")
    con.executemany(
        "insert into ev values (?, ?)",
        [(1, "2026-04-01 09:00:00.000000"), (2, "2026-04-01 10:00:00.000000")],
    )
    con.commit()
    con.close()

    pool = core.Pool(dsn(db), readonly=False)
    got = pool.query_json(
        "select id from ev where at >= :at order by id",
        {"at": datetime.datetime(2026, 4, 1, 9, 0)},
    )
    assert json.loads(got) == [{"id": 1}, {"id": 2}]


def test_execute_id_sqlite(db):
    """SQLite 的 last_insert_rowid 直接给：插一行拿到真 id。"""
    pool = core.Pool(dsn(db), readonly=False)
    rows, new_id = pool.execute_id("insert into t (name) values (?)", ["c"])
    assert (rows, new_id) == (1, 3)
    rows, new_id = pool.execute_id("insert into t (name) values (?)", ["d"])
    assert new_id == 4
    pool.close()


def test_execute_id_does_not_leak_between_connections(db):
    """两条连接各插一行，各自拿到自己的 id，不串。"""
    pool = core.Pool(dsn(db), readonly=False)
    assert pool.execute_id("insert into t (name) values ('e')")[1] == 3
    pool.close()
    pool = core.Pool(dsn(db), readonly=False)
    assert pool.execute_id("insert into t (name) values ('f')")[1] == 4
    pool.close()


def test_execute_id_in_transaction(db):
    pool = core.Pool(dsn(db), readonly=False)
    with pool.transaction() as tx:
        _, new_id = tx.execute_id("insert into t (name) values ('g')")
        assert new_id == 3
        tx.rollback()
    assert pool.query_count("select * from t") == 2
    pool.close()


@pytest.mark.skipif(not MYSQL, reason="没有 PBCORE_MYSQL_DSN")
def test_execute_id_mysql():
    pool = core.Pool(MYSQL, readonly=False)
    pool.execute("drop table if exists t_id")
    pool.execute("create table t_id (id bigint primary key auto_increment, name varchar(20))")
    assert pool.execute_id("insert into t_id (name) values ('a')") == (1, 1)
    assert pool.execute_id("insert into t_id (name) values ('b')") == (1, 2)
    # 显式给 id 时 MySQL 在 OK 包里回的就是这个 id（不是 0，也不是编出来的）
    assert pool.execute_id("insert into t_id (id, name) values (100, 'c')")[1] == 100
    pool.execute("drop table t_id")
    pool.close()


@pytest.mark.skipif(not PG, reason="没有 PBCORE_PG_DSN")
def test_execute_id_postgres_has_none():
    """PG 没有 last_insert_id：第二项必须是 None，别编一个出来。"""
    pool = core.Pool(PG, readonly=False)
    pool.execute("drop table if exists t_id")
    pool.execute("create table t_id (id serial primary key, name varchar(20))")
    rows, new_id = pool.execute_id("insert into t_id (name) values ('a')")
    assert rows == 1 and new_id is None
    pool.execute("drop table t_id")
    pool.close()
