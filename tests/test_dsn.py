"""dsn 归一：pbatis / SQLAlchemy 风格的 URL 直接能用，不用手剥 `+driver`。"""

import os
import tempfile

import pytest

import pbatis_core as core


@pytest.fixture()
def db_path(tmp_path):
    path = str(tmp_path / "d.db")
    core.query_json(
        f"sqlite://{path}",
        "create table t(id integer, name text)",
        readonly=False,
    )
    core.query_json(
        f"sqlite://{path}", "insert into t values (1,'a'),(2,'b')", readonly=False
    )
    return path


def test_sqlite_plain(db_path):
    raw = core.query_json(f"sqlite://{db_path}", "select id,name from t order by id")
    assert raw == b'[{"id":1,"name":"a"},{"id":2,"name":"b"}]'


def test_sqlite_with_driver(db_path):
    # pbatis 里常见的是 sqlite+pysqlite:///...
    raw = core.query_json(f"sqlite+pysqlite://{db_path}", "select id from t order by id")
    assert raw == b'[{"id":1},{"id":2}]'


def test_sqlite_four_slashes(db_path):
    raw = core.query_json(f"sqlite:////{db_path.lstrip('/')}", "select id from t order by id")
    assert raw == b'[{"id":1},{"id":2}]'


def test_sqlite_driver_url_in_pool(db_path):
    pool = core.Pool(f"sqlite+pysqlite://{db_path}", max_size=2)
    try:
        assert pool.query_json("select count(*) as n from t") == b'[{"n":2}]'
    finally:
        pool.close()


def test_postgresql_alias_is_known():
    # 别名归一后应当落到 postgres 方言：报的是连接错误，而不是 unknown dsn
    with pytest.raises(Exception) as e:
        core.query_json("postgresql+psycopg://u:p@127.0.0.1:1/db", "select 1")
    msg = str(e.value)
    assert "unknown dsn" not in msg
    assert "postgres" in msg.lower()


def test_unknown_scheme_still_errors():
    with pytest.raises(Exception) as e:
        core.query_json("oracle://u:p@h/db", "select 1")
    assert "unknown dsn" in str(e.value)


def test_whitespace_trimmed(db_path):
    raw = core.query_json(f"  sqlite://{db_path}  ", "select id from t order by id")
    assert raw == b'[{"id":1},{"id":2}]'