# Changelog

## [0.11.0] - 2026-12-08

### Added
- **`stream_json()`：分块查询**。`stream_json(dsn, sql, params, fmt=…, chunk=65536)`
  返回可迭代对象，每攒够 `chunk` 字节就交一块，拼起来与 `query_json` 逐字节一致。
  SQLite / PostgreSQL / MySQL 在取行循环里就地 flush；ClickHouse 走
  `FORMAT JSONEachRow` 边读边切。
- **`JsonStream.close()`：显式取消**。客户端断开时调它，生产端 20ms 内收手。
  不能靠丢掉接收端取消——接收端正阻塞在 `recv` 里，drop 要先拿锁，那一下就死锁，
  所以用「取消位 + `recv_timeout(20ms)` 轮询 + 关掉时丢掉接收端」三步。
- **PostgreSQL 取消会真的停到服务端**：`sink` 报错时发 `CancelRequest`。不发的话，
  断开一个客户端等于让数据库把整条查询跑完——`tokio-postgres` 的 `drop` 要等服务端
  确认关闭才返回，而服务端正忙着往这条连接灌结果。实测 110 万行查询断连后，服务端
  backend 从「一直 active」变成立刻消失。
- **`Conn::query_json_chunks`**，`query_json` 变成它的 `usize::MAX` 包装（一次性
  行为完全等价）。

### Changed
- 方言的 `query_json` 默认实现改为走 `stream_json`；`Dialect::stream_json` 默认实现
  是「开一条连接 + 分块取」。

## [0.10.0] - 2026-12-07

### Added
- **`execute_id()`：插入并带回自增主键**。`Pool.execute_id` / `Transaction.execute_id` /
  模块级 `execute_id(dsn, sql, params)` 返回 `(影响行数, 主键或 None)`。SQLite 取
  `last_insert_rowid()`，MySQL 取 OK 包里的 `last_insert_id`，PostgreSQL 没有这个机制，
  第二项固定 `None`（要 id 得走 `RETURNING`，由 pboot-pbatis 的 `db.insert` 补）。

### Changed
- **PostgreSQL 每条连接缓存已解析语句**（上限 128 条，满了整表清空）。PG 的
  `prepare` 是一次 Parse+Describe 往返，远程库上等于每次查询多一个 RTT。本机端口
  转发环境下 `select 1` 从 11.6ms 降到 11.1ms（该环境 RTT 被放大了，按真实 0.5ms
  RTT 估算约省一次往返）。
- **SQLite 改用 `prepare_cached`**：同一连接上重复的 SQL 不再逐次解析。`select 1`
  14.7µs → 14.4µs，收益不大但没代价。

### Notes
- 语句缓存挂在连接上，连接还回池里缓存仍在；`close()` 之后随连接一起释放。
- 缓存不感知 DDL：`ALTER TABLE` 之后同一条 SQL 若已缓存，可能用到旧的列布局。改表结构
  后请重建池（`close_pools()` 或重启进程），和 MySQL 驱动的语句缓存是同一类取舍。

## [0.9.4] - 2026-12-07

### Fixed
- **日期参数的文本形式改成 SQL 写法**：`datetime` / `date` / `time` 以前用
  `isoformat()`，日期与时间之间是 `T`（`2026-01-03T10:30:00`）。SQLite 里 SQLAlchemy
  存的是空格分隔且带微秒（`2026-01-03 10:30:00.000000`），两者做字符串比较时
  空格（0x20）小于 `T`（0x54），于是 `WHERE ts >= :t` 会把边界那一行漏掉——静默
  少数据。现在统一按 `%Y-%m-%d %H:%M:%S.%f` 输出，与 SQLite 一致；PG / MySQL 两种
  分隔符都接受，行为不变。

## [0.9.3] - 2026-12-07

### Added
- **参数支持日期与定点数**：`datetime` / `date` / `time` 按 `isoformat()` 转文本，
  `Decimal` / `UUID` 按 `str()` 转文本，方言再按语句推断出的类型解析。以前这几种值
  会直接报 `unsupported param type`，逼着调用方自己 `str()`。
- **PostgreSQL 的 `numeric` 参数可以直绑**：驱动层（`postgres-types` 0.2）不带 decimal
  支持，这里按 numeric 的二进制格式（ndigits/weight/sign/dscale + base-10000 位）自己
  编码，`int` / `float` / `Decimal` / 字符串都能绑，不必再在 SQL 里写 `$1::text::numeric`。

### Notes
- `Decimal` 在 `bind` 层就转成文本，所以不会再被 `__float__` 悄悄当浮点收走丢精度。

## [0.9.2] - 2026-12-07

### Added
- **Arrow 扩到 ClickHouse**：这条路不解析任何数据——SQL 尾部补 `FORMAT ArrowStream`，
  让 ClickHouse 自己把结果序列化成 Arrow IPC stream，Rust 侧把响应体原样交出去。
  代价只有一次 HTTP，省掉了 JSONEachRow 的字符串化与反解析。
- `QueryOut.rows` 从 `X-ClickHouse-Summary` 头的 `read_rows` 取，不解包 body 也能给出
  真实行数。

### Notes
- SQL 里自己写了 `FORMAT` 会直接报错（Arrow 出口需要自己决定格式）；要自定义格式请走
  `query_json`。
- ClickHouse 的 `DateTime` 在它自己的 Arrow 输出里是 `uint32` 秒，没有 timestamp 语义，
  这是服务端的选择，客户端不做转换。
- 到 0.9.2 为止 Arrow 覆盖 sqlite / postgres / mysql / clickhouse 四个方言。

## [0.9.1] - 2026-12-07

### Added
- **Arrow 扩到 PostgreSQL / MySQL**：`query_arrow` 不再只有 SQLite。三个方言共用
  同一套 `Cell → Val` 映射（`arrow_out::from_cell`），十进制（numeric / DECIMAL）
  落成字符串而不是 f64，避免悄悄丢精度。
- `pbatis_core.supports_arrow(dsn)`：只查方言能力位、不连库，给上层做能力探测用。
- `Val::Bool` / `Arrow Boolean`：PostgreSQL 的 `bool` 列现在出真正的布尔列，不再是
  0/1 或文本。

### Notes
- ClickHouse 当时仍是 JSON 直通，没有 Arrow（0.9.2 用服务端 `FORMAT ArrowStream` 补上了）。

## [0.9.0] - 2026-12-07

### Added
- **Arrow 输出**：`pbatis_core.query_arrow(dsn, sql, params)` 与 `Pool.query_arrow(sql, params)`
  返回 Arrow IPC stream（含 schema）。目前接好的是 SQLite（`Caps.arrow = true`），
  PostgreSQL / MySQL / ClickHouse 会抛「还没有 Arrow 输出」，不会静默退化。
- 类型按列推断：全整数 → `int64`；混入浮点 → `double`；文本/混合 → `string`；
  二进制 → `binary`；NULL 全程保留为 null。

### Notes
- 实测（sqlite，5 列，1 万行）：JSON 16.8ms / 874KB，Arrow 22.3ms / 613KB。
  服务端多花 ~33% 时间（要先把整列攒齐），换来体积 -30%，客户端解码由 JSON
  解析变成按列取值。只为「大结果集 + 前端表格」这类场景做准备，不是默认路径。

## [0.8.0] - 2026-12-07

### Added
- **写入**：`Pool.execute(sql, params)` 返回影响行数；`Pool.execute_many(sql, many)` 一条语句跑多组参数，整批一个事务，失败全回滚；`pbatis_core.execute(dsn, sql, params)` 供不开池的单次写。SQLite / PostgreSQL / MySQL 三种方言都实现了，ClickHouse 明确报错。
- **事务**：`Pool.transaction()` 借一条连接开事务，返回可 `with` 的 `Transaction`（`execute` / `execute_many` / `query_json` / `query_count` / `commit` / `rollback` / `active`）。`with` 正常退出提交、抛异常回滚；对象析构时若事务还开着会自动回滚，连接不会带着半截事务回池。
- `Pool(dsn, readonly=False)` 建读写池；只读池上调用 `execute` / `transaction` 直接报「只读」而不是把驱动错误透出来。
- SQLite 连接加 `busy_timeout=5s`：多连接同时读写同一个文件时先等一会儿，别直接 `SQLITE_BUSY`。
- `__protocol__` 抬到 2。

### Notes
- 事务的连接在 `Mutex` 里，`Transaction` 可跨线程传递（pyclass 需要 `Sync`）。
- 测试：新增 `tests/test_write.py`（14 例，含 sqlite/pg/mysql 的提交与回滚、drop 回滚、只读拒绝），全量 **75 passed**（sqlite + postgres + mysql + clickhouse）。

## [0.7.0] - 2026-12-06

### Removed
- **DuckDB 方言移出原生通道（不兼容变更）**。`pbatis_core.abi3.so` 从 63 MB 回到 7.4 MB，wheel 从 42 MB 回到 ~5 MB；`duckdb`/`libduckdb-sys`/arrow 60.x 一并删除，CI 不再装 cmake，四个 wheel job 各快约 20–30 分钟。
- `duckdb:` dsn 仍然能解析，但查询时明确报错并给出替代路径（`src/dialects/removed.rs`），不会静默降级；`dialects()` 里 duckdb 变为 false。

### Migration
- 需要原生 DuckDB：锁 `pbatis-core==0.6.*`。
- 或者直接用 `duckdb` Python 包：`conn.sql(sql).fetchall()` + `json.dumps`，实测约比原生通道慢 3×（6 万行 295–313 ms vs 109–132 ms）。
- `pbatis.core.query_json("duckdb://…")`（pbatis 1.2.4 起）会自动回退到上面这条 Python 路径，上层代码不用改。

### Notes
- 测试：删掉 `tests/test_duckdb.py`（13 例），新增 `tests/test_removed.py`（3 例，校验报错文案与 `dialects()` 状态），全量 **61 passed**。

## [0.6.0] - 2026-12-06

### Added
- MySQL 方言（`mysql://`、`mysql+pymysql://`、`mariadb://`）：`mysql` crate（纯 Rust，rustls + rustls-tls-ring，无 C 依赖），二进制协议 `exec_iter` 流式取行、共享写器直出 JSON。
- 类型：整数/浮点/`DECIMAL`（校验后按十进制文本写，保 scale）/`JSON`（原样透传）/`BIT`（大端整数）/`DATE`、`TIME`、`DATETIME`、`TIMESTAMP`（微秒按需）/非 UTF-8 `BLOB` → base64；超出 `i64` 的无符号整数按十进制文本输出。
- dsn 解析：`user:pass@host:port/db`、IPv6 `[::1]:3306`、百分号转义；连接时 `SET NAMES utf8mb4`。
- 测试 `tests/test_mysql.py` 10 例；CI 加 `services.mysql`（mysql:8.4）+ `PBCORE_MYSQL_DSN`。

### Changed
- `dialects()` 里 mysql 变为可用；`src/dialects/unsupported.rs` 占位删除。
- 只读连接用 `SET SESSION TRANSACTION READ ONLY`（5.6+；老 MariaDB 不支持时忽略）。

### Notes
- MySQL 协议没有命名参数：`params` 传字典会在 prepare 前明确报错，只接受 `?` 位置参数。
- 实测 6 万行 × 4 列（7 次取最小）：PyMySQL 复用连接 + tuple + `json.dumps` 1290 ms、DictCursor 1901 ms、`core.query_json` 444 ms、`core.Pool.query_json` **290 ms（4.4× / 6.6×）**。
- CI：aarch64 改用原生 `ubuntu-24.04-arm` runner（manylinux 交叉 g++ 7.5 编不了 bundled libduckdb）；macOS 显式 `MACOSX_DEPLOYMENT_TARGET=10.13`（libduckdb 用 aligned deallocation）。

## [0.5.0] - 2026-12-06

### Added
- DuckDB 方言（`duckdb:///abs/x.db`）：duckdb crate（bundled），逐行取值直接写 JSON。
- 嵌套类型直出：`LIST` / `ARRAY` → 数组，`STRUCT` / `MAP` → 对象，无需 CAST。
- DECIMAL 按 scale 精确拼接（不经过浮点）；DATE / TIME / TIMESTAMP（秒~纳秒）/ UUID / INTERVAL / GEOMETRY 都有对应输出。
- 只读用 `AccessMode::ReadOnly`；DDL/INSERT 走 `execute_batch`，返回 `[]`。
- dsn 归一：`postgresql+psycopg://` → `postgres://`、`sqlite+pysqlite://` → `sqlite://`、`mariadb` → `mysql`，pbatis 的 `engine.url` 可以原样传。
- `tests/test_duckdb.py`：13 例；`tests/test_dsn.py`：7 例。

### Notes
- bundled libduckdb 让 `pbatis_core.abi3.so` 从 ~4 MB 涨到 60 MB，wheel 明显变大。
- duckdb crate 的 `column_names()` 对未执行语句会 panic，列名改为 `query()` 之后从 `Rows::as_ref()` 取。

### Measured
- 6 万行 × 4 列：duckdb dict + json.dumps 436–490 ms；`Pool.query_json` 109–132 ms（3.3–4.5×）。

## [0.4.0] - 2026-12-06

### Added
- ClickHouse 直通方言（`clickhouse://user:pass@host:8123/db`）：HTTP 接口 + 服务端
  `FORMAT JSONEachRow`，响应体原样转发，不解析、不建行对象。
- 服务端参数 `{name:Type}` + URL `param_<name>`；位置参数明确报错并给示例。
- `readonly=1` 设置实现只读；DDL/INSERT 不追加 `FORMAT`（各自有输入格式），返回 `[]`。
- 用户自带 `FORMAT` 时原样返回，不再包装成数组。
- 默认 `output_format_json_quote_64bit_integers=0`、`quote_decimals=0`，与其它方言输出对齐。
- `tests/test_clickhouse.py`：11 例（`PBCORE_CH_DSN`，连不上自动 skip）。

### Measured
- 6 万行 × 4 列：clickhouse-connect dict + json.dumps 340–430 ms；
  `Pool.query_json` 260–281 ms（1.3–1.5×）；峰值 RSS 61.8 MB → 23.6 MB。

## [0.3.0] - 2026-12-06

### Added
- PostgreSQL 方言（`postgres://`）：rust-postgres 二进制协议，逐行取值直接写 JSON。
- 只读靠服务端：`options=-c default_transaction_read_only=on`，写语句被数据库拒绝。
- 类型覆盖 int2/int4/int8、float4/float8、text/varchar/bpchar/name、json/jsonb、
  bool、bytea（base64）、date/time/timetz/timestamp/timestamptz（RFC 3339）、
  numeric（base-10000 自解码，保精度）、uuid（8-4-4-4-12）。
- 位置参数 `$1…`；传命名参数在 `prepare` 前报错。
- 不支持的类型（数组等）报错并提示 `CAST`。
- `query_raw` 流式取行，不再把结果集 materialize 成 `Vec<Row>`。
- `tests/test_postgres.py`：9 例，靠 `PBCORE_PG_DSN` 指定库，连不上自动 skip。

### Changed
- PostgreSQL 从 `dialects/unsupported.rs` 的 stub 移到 `dialects/postgres.rs`。
- `pg_err` 展开 `as_db_error()` 的 message/code/detail/hint，不再是笼统的 db error。

### Measured
- 6 万行 × 4 列，8 次取最小：psycopg3 复用连接 + fetchall + json.dumps 333–347 ms；
  `Pool.query_json` 203–232 ms（1.4–1.6×）；`query_json` 每次开连接 247–299 ms。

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
