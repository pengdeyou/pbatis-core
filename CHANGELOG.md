# Changelog

## [0.2.0] - 2026-12-06

### Added
- `pbatis_core.Pool`：只读连接池。`max_size` / `acquire_timeout` /
  `max_lifetime` / `idle_timeout` 全部可配，`stats()` 暴露 size/idle/active/
  opened/reused/wait_count/wait_ms_max。
- fork 安全：构造时注册 `os.register_at_fork(after_in_child=…)`，子进程丢弃父进程
  连接并把代数 +1；旧连接归还时按代数丢弃。也可手动 `reset_after_fork()`。
- 等连接在 `allow_threads` 内完成，池满不阻塞解释器。
- `Dialect` 新增 `open()`，`Conn` trait 提供 `query_json` / `ping`，为后续 PG、
  MySQL 复用同一套池。
- `tests/test_pool.py`：复用、并发上限、获取超时、生命周期回收、关闭、fork、只读拦截。

### Changed
- SQLite 方言拆出 `SqliteConn`：无池路径改为「开一条连接 → 执行 → 释放」，
  与池化路径共用同一段执行代码。
- `:memory:` 被池拒绝（每条连接是独立数据库）。

### Measured
- 6 万行库 `limit 50`（7 次取最小）：无池 0.358 ms → 池 0.060 ms（5.9×）。
- 一个请求 5 条查询：1.29 ms → 0.29 ms。

## [0.1.0] - 2026-12-06

### Added
- SQLite 方言：rusqlite 直连、只读打开、逐行取值直接写 JSON bytes，不构造 Python 对象。
- 方言层 `Dialect` + `Caps` + `Fmt(json|ndjson)`，按 dsn 分发；未接入方言明确报错。
- 位置参数与命名参数；blob → base64；inf/nan → null。
- `tests/test_consistency.py`：文本/整数/NULL 与 `json.dumps` 逐字节对齐。
