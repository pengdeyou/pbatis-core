"""已移出原生通道的方言：必须给明确报错，不能静默降级。"""

import pytest

core = pytest.importorskip("pbatis_core")


def test_dialects_reports_duckdb_unavailable():
    table = dict(core.dialects())
    assert table["duckdb"] is False
    assert table["sqlite"] and table["postgres"] and table["clickhouse"] and table["mysql"]


def test_duckdb_dsn_fails_loudly(tmp_path):
    db = tmp_path / "x.duckdb"
    with pytest.raises(RuntimeError) as ei:
        core.query_json(f"duckdb://{db}", "select 1", readonly=False)
    msg = str(ei.value)
    assert "duckdb" in msg
    assert "0.7.0" in msg          # 说清从哪个版本开始移除
    assert "Python 包" in msg       # 给出替代路径


def test_duckdb_pool_also_fails(tmp_path):
    # 池是懒连接的：构造不报错，第一次查询才报
    pool = core.Pool(f"duckdb://{tmp_path / 'y.duckdb'}")
    try:
        with pytest.raises(RuntimeError):
            pool.query_json("select 1")
    finally:
        pool.close()
