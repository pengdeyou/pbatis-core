# pbatis-core

pbatis 的原生快通道：**查询结果在 Rust 里直接写成 JSON bytes**，不构造 Python 对象。

它不是驱动替换，也不接管事务——SQL 仍由 pbatis 编译，写路径仍走 pbatis 的 DBAPI 连接；这里只负责"只读查询 → JSON"这一段，把 CPython 侧最贵的对象创建和序列化整段下沉。

```python
import json
import pbatis_core as core

raw = core.query_json("sqlite:////var/data/app.db", "select id, name from user limit 100")
rows = json.loads(raw)          # [{'id': 1, 'name': '...'}, ...]
```

## 为什么需要它

在 CPython 上，Rust 做"逐行建对象"没有意义——对象必须由 CPython 创建，实测只有 1.05×。有量级收益的只有一种做法：**连接、取值、序列化全在 Rust 里完成，Python 只拿到一段 bytes**。

6 万行 × 4 列 SQLite，5 次取最小值：

| 路径 | 耗时 |
| --- | --- |
| ORM 实体 `scalars().all()` | 868–1153 ms |
| `session.dtos(stmt, Dto)`（pbatis 快路径） | 176–207 ms |
| `fetchall()` + `json.dumps(元组列表)` | ≈ 272 ms |
| **`pbatis_core.query_json()`** | **43.5 ms** |

对同样"取完再序列化"的 Python 路径约 **6×**；对逐行构造 dict 再 dumps 的写法约 56×（dict 构造本身才是大头）。

## 语义契约

- 输出对齐 `json.dumps(rows, ensure_ascii=False, separators=(",", ":"))`；文本、整数、NULL 逐字节一致。
- 浮点用 ryu，数值一致但指数写法可能不同（`1e300` vs Python 的 `1e+300`）。
- `inf` / `nan` 输出 `null`（JSON 无此字面量）。
- `BLOB` 输出 base64 字符串（RFC 4648）；`NULL` 输出 `null`。
- 默认 `readonly=True`：SQLite 以 `READ_ONLY` 打开，写语句直接失败。需要读临时表时显式传 `readonly=False`。

## 方言

| 方言 | 状态 | 通道 |
| --- | --- | --- |
| SQLite | 可用 | 自序列化（rusqlite bundled） |
| PostgreSQL | 可用（0.3） | 自序列化（rust-postgres 二进制协议，流式取行） |
| ClickHouse | 可用（0.4） | 直通 `FORMAT JSONEachRow`（HTTP，不解析） |
| MySQL | 可用（0.6） | 自序列化（rust-mysql-simple 二进制协议） |
| DuckDB | 0.7.0 起移出原生通道 | 走 `duckdb` Python 包（见下文） |

`core.dialects()` 返回当前编译进来的方言及可用状态；未接入的方言会给出明确报错，不会静默降级。

## 连接池

小查询的开销大头是「每次按 dsn 开一条连接」。池化后：

```python
pool = core.Pool("sqlite:////var/data/app.db", max_size=8)
pool.query_json("select id, name from user limit 50")
pool.stats()   # {'size':1,'idle':1,'active':0,'opened':1,'reused':7,…}
pool.close()
```

6 万行库上的 `limit 50` 查询，7 次取最小：

| | 每次耗时 |
| --- | --- |
| 无池 `query_json` | 0.358 ms |
| `Pool.query_json` | **0.060 ms**（5.9×） |
| 一个请求 5 条查询（无池 → 池） | 1.29 ms → 0.29 ms |

三条约束写在实现里：

- **只读**。池里的连接永远是只读的，写路径仍归 pbatis 的 DBAPI 连接，两套池互不共享。
- **fork 安全**。构造时用 `os.register_at_fork(after_in_child=…)` 注册：子进程一启动就丢掉继承来的连接、代数 +1，旧连接归还时因代数不符被直接关闭。也可以手动 `pool.reset_after_fork()`。
- **等连接不持 GIL**。获取连接与执行查询都在 `allow_threads` 里，池满时阻塞的是 Rust 线程，不卡解释器。

另外：`:memory:` 会被拒绝（每条连接是独立数据库，池化会串味）；`max_lifetime` / `idle_timeout` 到期主动重建，避免被服务端的 `wait_timeout` 先断掉。

## PostgreSQL

```python
raw = core.query_json("postgres://user:pw@127.0.0.1:5432/app", "select id, name from t where id > $1", [10])
pool = core.Pool("postgres://user:pw@127.0.0.1:5432/app", max_size=4)
```

和 SQLite 的差别：

- **只读靠服务端**。连接带 `options=-c default_transaction_read_only=on`，写语句由 PostgreSQL 拒绝，不是本地拦截。
- **只有位置参数**（`$1, $2 …`）。传字典会在 `prepare` 之前直接报错，不会悄悄忽略。
- **numeric / uuid 自解码**。`postgres-types` 没有可用的 bigdecimal 特性、uuid 只认 0.8，所以按二进制格式自己解：numeric 走 `ndigits/weight/sign/dscale` 的 base-10000 十进制串（保精度，不经过 f64），uuid 输出 `8-4-4-4-12`。
- **不支持的类型明确报错**并提示 `CAST`，例如数组列：`select tags::text from t`。
- **流式取行**：`query_raw` 边取边写 JSON，不把结果集先攒成 `Vec<Row>`。

6 万行 × 4 列（`int/text/float8/text`），8 次取最小：

| 路径 | 耗时 |
| --- | --- |
| psycopg3 复用连接 + `fetchall()` + `json.dumps` | 333–347 ms |
| psycopg3 每次新建连接 | 399 ms |
| **`core.query_json()`（每次开连接）** | **247–299 ms**（1.1–1.4×） |
| **`core.Pool.query_json()`** | **203–232 ms**（1.4–1.6×） |

PostgreSQL 的收益远小于 SQLite（SQLite 是 6×），原因是网络往返和结果集传输占了绝大部分时间，而 psycopg3 本身已是 C 实现、`fetchall` 返回的是 tuple 而非 dict。这里的收益主要来自省掉「tuple 列表 + `json.dumps` 两趟内存」；大结果集上内存峰值也更低（不攒 `Vec<Row>`，边读边写）。

## ClickHouse

```python
raw = core.query_json("clickhouse://default:pw@127.0.0.1:8123/default",
                      "select id, name from t where id = {id:UInt64}", {"id": 10})
```

这是一条**直通**通道：SQL 里没有 `FORMAT` 就自动补 `FORMAT JSONEachRow`，响应体原样转发——不解析、不建行对象，`fmt=json` 时只在外面加一层 `[` `]` 和逗号。

- **参数是服务端参数**。ClickHouse 只认 `{name:Type}` 形式，所以传字典；传位置参数会直接报错并给出示例。值走 URL 的 `param_name`，不拼 SQL。
- **只读**用 `readonly=1` 设置（CH 的只读档），写语句由服务端拒绝；要写就显式 `readonly=False`。
- **不做类型表**。数组、元组、Map、Nullable、Decimal、DateTime 全部由服务端自己序列化——这正是直通的好处，不需要像 SQLite/PG 那样为每种类型写解码。
- **NULL 保留为 `null`**（CH 24.8 的 `JSONEachRow` 默认行为），和其它方言一致。
- **DDL / INSERT 不补 `FORMAT`**：它们自带输入格式，硬加会报错；这类语句返回 `[]`、`rows=0`。
- **自己写了 `FORMAT` 就原样返回**，不再包装成数组（例如 `FORMAT JSONCompactEachRow`）。
- 时间输出用 CH 的格式（`2026-12-06 08:30:00`，不带 `T`/`Z`），与 PG 的 RFC 3339 不同；要统一可在 SQL 里 `formatDateTime(ts, '%Y-%m-%dT%H:%i:%SZ')`。

6 万行 × 4 列（`UInt64/String/Float64/String`），7 次取最小：

| 路径 | 耗时 | 输出 |
| --- | --- | --- |
| clickhouse-connect（tuple）+ `json.dumps` | 275–300 ms | 2.2 MB |
| clickhouse-connect（dict）+ `json.dumps` | 340–430 ms | 3.8 MB |
| **`core.Pool.query_json()`（对象形状）** | **260–281 ms** | 3.7 MB |

同样输出"每行一个对象"时约 **1.3–1.5×**。时间收益不如 SQLite，因为这里的瓶颈是 CH 服务端把结果集序列化成 JSON + HTTP 传输，Python 侧本来就没多少活；真正的差别在内存——同一份 6 万行结果，`clickhouse-connect` 峰值 RSS 61.8 MB，这条通道 23.6 MB（不建 6 万个 tuple、不建中间 list）。

## DuckDB 怎么办（0.7.0 起）

不再编进原生通道。理由只有一条：bundled libduckdb 会把 `pbatis_core.abi3.so` 从 7 MB 顶到 **63 MB**，wheel 从 ~5 MB 涨到 42 MB，还让每次跨平台构建多花半小时以上。用 SQLite/PG/MySQL 的人不该替它付这个代价。

直接走 `duckdb` 这个 Python 包：

```python
import duckdb, json
conn = duckdb.connect("/var/data/analytics.db", read_only=True)
rows = conn.sql("select * from read_parquet('s3://…/*.parquet')").fetchall()
cols = [d[0] for d in conn.description]
raw = json.dumps([dict(zip(cols, r)) for r in rows],
                 ensure_ascii=False, separators=(",", ":")).encode()
```

- **慢一点**：6 万行 × 4 列实测 295–313 ms（原生通道是 109–132 ms），约 3×。数据量不大、或不是接口热路径时无所谓。
- **既快又小的做法**：`conn.sql(sql).fetch_arrow_table()` 直接拿 Arrow，交给 pyarrow / polars 继续算，别绕回 JSON。
- **兼容路径**：`pbatis.core.query_json` 碰到 `duckdb://` 会自动回退到上面这条 Python 路径（pbatis 1.2.4），上层代码不用改，代价是这条 dsn 不再享受池化和零对象构造。
- **真要原生速度**：锁 `pbatis-core==0.6.*`，那版还带 DuckDB 方言。

## API

```python
query_json(dsn, sql, params=None, *, fmt="json", readonly=True) -> bytes   # dsn: sqlite:// postgres://
query_count(dsn, sql, params=None, *, readonly=True) -> int
execute(dsn, sql, params=None) -> int                                      # 单次写，开一条连接用完就关
dialects() -> list[tuple[str, bool]]

Pool(dsn, *, max_size=8, acquire_timeout=5.0, max_lifetime=1800.0,
     idle_timeout=600.0, readonly=True)
pool.query_json(sql, params=None, *, fmt="json") -> bytes
pool.query_count(sql, params=None) -> int
pool.execute(sql, params=None) -> int
pool.execute_many(sql, many) -> int          # 整批一个事务，失败全回滚
with pool.transaction() as tx:               # 独占一条连接
    tx.execute(sql, params=None) -> int
    tx.execute_many(sql, many) -> int
    tx.query_json(sql, params=None, *, fmt="json") -> bytes
    tx.query_count(sql, params=None) -> int
    tx.commit() / tx.rollback()
pool.stats() -> dict
pool.close()
pool.reset_after_fork()
```

`params` 可以是序列（位置参数）或字典（命名参数，仅 SQLite）；`fmt` 取 `"json"` 或 `"ndjson"`（每行一个对象，便于流式落盘）。

## 写与事务

查询走只读池，写要另建一只读写池（`readonly=False`）：两类连接分开，读写不会互相挤占。
`execute` 返回影响行数，DDL 给 0；把 `select` 丢给 `execute` 会明确报错。

```python
pool = core.Pool("sqlite:////var/data/app.db", readonly=False, max_size=4)
pool.execute("create table if not exists todo (id integer primary key, title text)")
pool.execute("insert into todo (title) values (?)", ["写一条"])
pool.execute_many("insert into todo (title) values (?)", [["a"], ["b"], ["c"]])
```

事务借一条连接、结束后才还池；`with` 正常退出提交、抛异常回滚：

```python
with pool.transaction() as tx:
    tx.execute("update account set balance = balance - ? where id = ?", [100, 1])
    tx.execute("update account set balance = balance + ? where id = ?", [100, 2])
    tx.query_json("select balance from account where id = ?", [1])
```

几条硬约定：

- 事务里可以写也可以查，看到的是自己未提交的数据；`tx` 收尾后再用直接报错，不会悄悄重开。
- 忘了 `commit` 也不会污染池：连接归还时若事务还开着，先尽力回滚。
- 每条连接由 `Mutex` 独占，`transaction()` 出来的对象可以跨线程传，但同一时刻只有一个线程在用它。
- ClickHouse 没有事务（HTTP 接口也无会话状态），`transaction()` / `execute()` 都会明确报错；写请直接用 `query_json` 发 `INSERT`/DDL。

## 开发

```bash
maturin develop --release
python -m pytest tests -q
```

测试以"Python 路径为 reference"：文本/整数/NULL 逐字节比对，浮点数值比对（见 `tests/test_consistency.py`）。

## 路线图

- 0.1 SQLite 自序列化 + 语义对齐测试
- 0.2 连接池（只读、fork 安全、等连接不持 GIL）
- 0.3 PostgreSQL（M1.5）
- 0.4 ClickHouse 直通（HTTP + `FORMAT JSONEachRow`）
- 0.5 DuckDB（嵌套类型 + 分析库）
- 0.6 MySQL（自序列化 + dsn 归一）
- 0.7 DuckDB 移出原生通道（.so 63 MB → 7.4 MB，wheel 42 MB → 5 MB）← 当前

## License

MIT
