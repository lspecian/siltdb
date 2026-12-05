# siltdb

A single-node, vectorized OLAP SQL engine that speaks the PostgreSQL wire
protocol and stores data as Parquet, on local disk or in object storage
(S3 and compatible stores, Google Cloud Storage, Azure Blob Storage). It is built on [Apache DataFusion](https://datafusion.apache.org) and
Apache Arrow.

Point it at Parquet files, or create tables in it, and query them from `psql`
or any PostgreSQL driver.

```sql
CREATE EXTERNAL TABLE events STORED AS PARQUET LOCATION 's3://lake/events/';

SELECT country, count(*) AS sessions, avg(duration_ms) AS avg_ms
FROM events
WHERE day >= DATE '2024-01-01'
GROUP BY country
ORDER BY sessions DESC
LIMIT 10;
```

## Status

siltdb is young. The pieces below work and are covered by tests, but it has
not run production workloads, and it is a single process on a single machine:
there is no replication, no clustering and no distributed execution.

If you are choosing an analytical database today:

- **ClickHouse** is far more mature, has its own storage engine with
  background merges, replication and sharding, and a much larger SQL and
  function surface. siltdb does not compete with that.
- siltdb is aimed at the smaller case: one binary and one config file,
  PostgreSQL clients, open formats (your data stays ordinary Parquet that
  other tools can read), and compute decoupled from storage on S3.

On raw speed, siltdb is about level with ClickHouse on small data, behind it
on larger data, behind DuckDB, and ahead of a single Trino node. On siltdb's
own star-schema benchmark, with every engine in a container under the same
CPU and memory limits, siltdb's total over the twelve queries equalled
ClickHouse's at 10 million rows and was 1.2 times ClickHouse's at 50
million. It was 1.4 times DuckDB's reading the same Parquet files, 2.6 to
2.9 times DuckDB's on its own storage, and under a quarter of Trino's.
ClickHouse was faster on ten of the twelve queries; siltdb's standing in the
total comes from its parallel sort. The method, per-query numbers and
caveats are in [docs/benchmark-comparison.md](docs/benchmark-comparison.md).

## Features

- **SQL over Parquet**, wherever it lives: local files and directories,
  S3-compatible object stores (verified against SeaweedFS), Google Cloud
  Storage (`gs://`) and Azure Blob Storage (`az://`), both verified against
  their emulators. Hive-style partition directories are detected.
- **Apache Iceberg tables**, read from the same places: `CREATE EXTERNAL
  TABLE t STORED AS ICEBERG LOCATION '<table directory>'`, or every table of
  an Iceberg REST catalog (`[[iceberg_catalog]]`, with OAuth2 or a token;
  checked against Apache's REST catalog image). Each query reads
  the current snapshot, so commits made by other engines show up at once;
  earlier snapshots can be read too. Rows removed by position deletes, as
  Trino and Spark write them for `DELETE` and `UPDATE`, by format v3
  deletion vectors and by equality deletes, as Flink writes them, are
  skipped. Columns are found by field id, so renamed columns read right.
  Files whose column bounds in the manifests rule out a query's filters are
  not opened at all. Checked against tables written by pyiceberg (format v1
  and v2, partitioned) and by Trino (position deletes, deletion vectors),
  and against Trino's answers for a table with equality deletes, locally
  and on SeaweedFS.
- **PostgreSQL wire protocol**: simple and extended query protocol, prepared
  statements with bind parameters, text and binary results, query
  cancellation, and bulk loading and export with `COPY ... FROM STDIN` (text,
  CSV or binary) and `COPY ... TO STDOUT` (`psql`'s `\copy`), and
  server-side cursors (`DECLARE`, `FETCH`, `CLOSE`; forward only). Checked with
  `psql`, the PostgreSQL JDBC driver, `tokio-postgres`, psycopg 3 (Python),
  node-postgres and pgx (Go), including pgx's `CopyFrom`. Unaliased result
  columns get PostgreSQL's names (`count`, `sum`, `?column?`), so code that
  reads results by column name works unchanged.
- **Catalog browsing**: enough of `pg_catalog` for `psql`'s `\d`, `\dt`,
  `\dv`, `\dn` and `\l`, and for JDBC metadata calls (schemas, tables,
  columns), so tools can list and describe your tables.
- **Authentication and TLS**: optional SCRAM-SHA-256 password login and TLS,
  which can be made mandatory. Passwords can be kept as hashes in
  PostgreSQL's own format, and users can be limited to reading.
- **Query log**: optionally one line per statement with user, duration,
  outcome and SQL text.
- **Activity**: `SELECT * FROM running_queries()` shows what is running now,
  by whom and for how long; `query_history()` keeps the last 1,000 finished
  statements with their duration, outcome, rows and error.
- **Metrics**: an optional Prometheus endpoint with connections, statements
  by outcome, a statement duration histogram, rows sent, query memory and
  cache counters.
- **Persistent tables**: with a data directory, `CREATE TABLE` and
  `INSERT` write Parquet-backed tables, and tables, views and schemas survive
  a restart. `UPDATE`, `DELETE` and `TRUNCATE` work on them. Small files left
  by inserts are compacted in the background.
- **Bounded memory**: queries draw on a fixed memory pool; sorts and
  aggregations that outgrow their share spill to disk instead of failing.
- **Object store cache**: a read-through block cache with a memory tier and
  an optional NVMe disk tier, so repeated queries over remote data do not go
  back to S3. Counters are queryable with `SELECT * FROM cache_stats()`.
- **Tuned scans**: predicate pushdown into the Parquet reader, row-group,
  page-index and bloom-filter pruning, and parallel execution across all
  cores. `EXPLAIN` and `EXPLAIN ANALYZE` show what happened.
- **Parallel sorts**: the last step of a large `ORDER BY`, merging the sorted
  partitions, runs on every core instead of one. On the benchmark's sort of
  a whole table that more than halves the time.
- **Several `COUNT(DISTINCT ...)` at once**: when a query has few groups,
  integer, date and timestamp values are counted in one pass by an
  operator of siltdb's own, which sorts each (group, value) pair by hash
  into sets shared by every core; other types are counted one column at a
  time and joined. The engine decides from the input's statistics; on 50M
  rows the benchmark's query takes 27% less time and a third of the
  memory than with DataFusion's plan, and queries with many small groups
  are left as they were.
- **Anti joins against a key set**: `NOT EXISTS` on one integer key reads
  the other side, on every core, into a set of its distinct keys, and
  streams the kept side through it without repartitioning either; on 50M
  rows the benchmark's anti join takes 19% less time and 38% less memory,
  and one against every sale 43% less time.
- **Group by one integer key**: counts, sums, minimums and maximums grouped
  by an integer, date or timestamp column run in one pass on every core,
  with each group's key and aggregates side by side in one hash table slot,
  instead of two stages joined by a repartition of every row. Groups are
  gathered per core while few, and otherwise go straight to tables shared
  by every core. The engine uses it where the statistics bound the number
  of groups to what fits in memory; on 50M rows and 8 cores the benchmark's
  top-customers query takes a third less time, for about a quarter more
  memory, and its per-category ranking 32% less.
- **Built-in benchmark**: a star-schema data generator and query suite.

## Quick start

Requires a recent stable Rust toolchain (1.95 or newer), a C compiler and
CMake.

```sh
cargo build --release

# Query a Parquet file directly
./target/release/siltdb query -t trips=./trips.parquet \
    "SELECT count(*) FROM trips"

# Serve the PostgreSQL protocol on 127.0.0.1:5432
./target/release/siltdb serve
psql -h 127.0.0.1 -p 5432
```

With Docker:

```sh
docker build -t siltdb .
docker run -p 5432:5432 -v siltdb-data:/var/lib/siltdb siltdb
```

The image listens on all interfaces and, like a default install, accepts
clients without a password. Configure users before exposing it.

## Configuration

Everything is optional. Pass a TOML file with `--config`; see
[siltdb.example.toml](siltdb.example.toml) for every key with comments.

```toml
[engine]
memory_limit_mb = 8192            # default: 75% of RAM (or the cgroup limit)
spill_dir = "/mnt/nvme/spill"

[storage]
data_dir = "/var/lib/siltdb"      # persistent tables and catalog
sync_writes = true                # fsync before a write returns (default)

[server]
host = "0.0.0.0"
port = 5432
tls_cert = "/etc/siltdb/server.crt"
tls_key = "/etc/siltdb/server.key"
tls_required = true
log_queries = true                # one stderr line per statement
statement_timeout_secs = 300      # stop statements that run longer
metrics_port = 9187               # Prometheus scrapes http://host:9187/metrics

[[server.user]]
name = "analyst"
password_hash = "SCRAM-SHA-256$4096:..."  # from `siltdb hash-password`
read_only = true                  # queries only; no DDL, writes or COPY

[cache]
memory_mb = 1024
disk_dir = "/mnt/nvme/siltdb-cache"
disk_mb = 51200

[[object_store]]
url = "s3://lake"
region = "eu-west-1"              # credentials default to the AWS_* variables

[[table]]
name = "events"
location = "s3://lake/events/"

[[iceberg_catalog]]
name = "iceberg"                  # SELECT * FROM iceberg.<namespace>.<table>
uri = "https://catalog.example.com"
credential = "client_id:client_secret"   # OAuth2; or token = "..."
```

Any DataFusion option can be set under `[datafusion]`, or per connection with
`SET datafusion.<option> = <value>`.

A session can change its own statement timeout with PostgreSQL's
`SET statement_timeout = '30s'` (or a number of milliseconds; `0` turns it
off). A statement is also stopped, within about a second, when its client
closes the connection.

The metrics endpoint is plain HTTP without authentication and listens on the
same address as `server.host`; `GET /health` on it answers `ok` for
container health checks.

Large sorts are merged on every core, which holds the sorted rows in memory
while they are merged (in the benchmark's 10M-row sort, about 40% more query
memory at the peak). When the memory pool is short of room the merge runs on
one core in bounded memory, as it does with `engine.parallel_merge = false`.

One default worth knowing about: siltdb evaluates filters inside the Parquet
reader (`execution.parquet.pushdown_filters`). On 20M rows that made
selective filters over wide rows 2 to 16 times faster, and filters that keep
a large share of the rows 16 to 36% slower. If your queries are mostly the
second kind, turn it off.

siltdb also stops pre-aggregating within each partition sooner than
DataFusion does: once a partition's partial aggregation keeps more than half
its rows (`execution.skip_partial_aggregation_probe_ratio_threshold = 0.5`,
DataFusion's default is 0.8). On 50M rows that made `COUNT(DISTINCT)` 12%
faster and a ranking window 15% faster, with the other queries unchanged.

## Tables

| Statement | What you get |
|---|---|
| `CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '...'` | A table over Parquet you already have. The files are not modified or moved. |
| `CREATE EXTERNAL TABLE t STORED AS ICEBERG LOCATION '...'` | An Apache Iceberg table, read-only. The location is the table's directory (the one holding `metadata/`), or one of its metadata files to pin a version. `OPTIONS ('snapshot_id' '...')` reads an earlier snapshot. |
| `[[iceberg_catalog]]` in the config | Every table of an Iceberg REST catalog, read-only, as `<catalog>.<namespace>.<table>`; nested namespaces are joined with dots (`iceberg."db.nested".t`). Each query asks the catalog for the table's current version. |
| `CREATE TABLE t (...)` / `CREATE TABLE t AS SELECT ...` | With `storage.data_dir`: a Parquet-backed table that siltdb owns. Without it: an in-memory table. |
| `INSERT INTO t ...` | Appends new Parquet files to the table. |
| `COPY t [(columns)] FROM STDIN [WITH (FORMAT csv, HEADER, ...)]` | Loads rows the client sends, in PostgreSQL's text or CSV format. All of them are inserted, or none. Into a table siltdb stores, the rows are written to disk as they arrive, so a load can be larger than memory. |
| `UPDATE t SET ... WHERE ...` / `DELETE FROM t WHERE ...` | Rewrites the files that hold matching rows; the others are left as they are. |
| `TRUNCATE TABLE t` | Removes every row. |
| `CREATE INDEX name ON t (a, b DESC)` / `DROP INDEX name` | Gives the table a sort key: its rows are rewritten in that order, and compaction keeps them so. See below. |
| `COPY (SELECT ...) TO STDOUT [WITH (FORMAT csv, HEADER, ...)]` | Sends a result to the client as text or CSV. `COPY t TO STDOUT` sends a table. |
| `COPY (SELECT ...) TO '...' STORED AS PARQUET` | Exports a result to a file on the server. |

Each `INSERT` adds files. Once a table has 16 small files (configurable with
`storage.compact_after_files`), siltdb merges them into one in the
background, without blocking queries. Batch loads are still cheaper than many
single-row inserts.

Before a statement that writes reports success, the files it wrote are
flushed to disk (`fsync`), so they survive a power failure. That costs a
fixed amount per statement, whatever its size: about 25 ms on the macOS
laptop used for the numbers here, where a flush empties the drive's cache,
against 1 ms without (not measured on Linux, where it is usually much
cheaper). It is one more reason to load in batches. `storage.sync_writes =
false` turns the flushing off and leaves durability to the operating system.

siltdb has no B-tree indexes. Parquet files record the smallest and
largest value of every column in each group of rows, and a scan skips the
groups whose range cannot match its filter; that only works when similar
values sit together. `CREATE INDEX` therefore declares the order a table
keeps its rows in: the table is rewritten sorted by those columns, and from
then on compaction sorts what it merges. Rows inserted since the last
compaction are in arrival order. A table has one such order at a time, and
`UNIQUE` and indexes on expressions are refused. On 50M rows, a filter on a
narrow range of customer ids went from 125 ms to 4 ms after
`CREATE INDEX ... (customer_id)`, which took 3.4 s.

Table files are compressed with LZ4 (`storage.compression`), which decodes
faster than the ZSTD most Parquet writers default to. On the benchmark's 50M
rows, the eleven queries other than the full sort took 2.28 s in total on
LZ4 tables against 2.65 s on ZSTD: ten took between 8% and 42% less and
`count_distinct` was unchanged. The files took 1.13 GiB instead of 0.77 GiB. `zstd(3)`,
`snappy` and `uncompressed` are the other usual choices. A change applies to
files written afterwards; existing files keep their codec until compaction
or an `UPDATE` rewrites them. Exports with `COPY ... TO` use DataFusion's
own setting, ZSTD unless changed in `[datafusion]`.

`UPDATE` and `DELETE` are meant for corrections and for removing data, not
for a steady stream of single-row changes: Parquet files are not edited in
place, so each statement rewrites every file that holds a row it changes
(about 0.4 s for a statement touching all of a 10M-row, 150 MiB table on a
laptop). A statement either takes effect completely or not at all, queries
running at the time keep reading the rows as they were, and inserts wait
for it. The `WHERE` clause may use subqueries. `UPDATE ... FROM` and changing
several tables in one statement are not supported, and neither statement
works on external tables.

## Benchmark

```sh
siltdb bench generate --dir ./bench-data --scale 5   # 5M fact rows
siltdb bench run --dir ./bench-data
siltdb bench list
```

The generator writes a `sales` fact table and four dimension tables. The
suite runs twelve queries (filtered scans, low- and high-cardinality
grouping, star joins, top-N, `COUNT(DISTINCT)`, window functions, an
anti-join and a full sort) and reports cold and warm latency, rows, and peak
memory per query.

Scale 5 (5M fact rows, 102 MiB of Parquet) on an arm64 macOS laptop, release
build, default configuration, median of the warm runs:

| Query | Median | Peak query memory |
|---|---|---|
| `date_range_pruned` | 2.4 ms | under 0.1 MiB |
| `scan_filter_agg` | 10 ms | under 0.1 MiB |
| `star_join_rollup` | 27 ms | 66 MiB |
| `group_by_high_card` | 32 ms | 459 MiB |
| `count_distinct` | 56 ms | 146 MiB |
| `full_sort` (returns 5M rows) | 122 ms | 390 MiB |
| whole suite | 340 ms | 459 MiB |

These are local-disk numbers with a warm OS page cache. Run it on your own
hardware and data shapes before drawing conclusions.

For a comparison with ClickHouse, DuckDB and Trino on the same data and
queries, see [docs/benchmark-comparison.md](docs/benchmark-comparison.md);
`scripts/compare-engines.sh` reproduces it.

## Limitations

- Single node. No replication, high availability or distributed queries.
- No transactions (`BEGIN`/`COMMIT` are accepted and ignored). Indexes are
  sort orders, one per table, applied when the table is rewritten; they do
  not appear in `pg_catalog`.
- `UPDATE` and `DELETE` rewrite whole files, have no `FROM`/`USING` or
  `RETURNING`, and cannot be run through `EXPLAIN` or a `PREPARE`/`EXECUTE`
  written in SQL (prepared statements sent by a driver work). An in-memory
  table has no `TRUNCATE`.
- `COPY ... FROM STDIN` into an in-memory or external table holds the whole
  load in memory until it is inserted. Into a table siltdb stores it streams
  to disk, and becomes one Parquet file however large it is. `COPY ... FROM
  STDIN` reads the text, CSV and binary formats; `COPY ... TO STDOUT` writes
  text and CSV, not binary. Both must be sent as a statement of their own.
- Memory limits cover what DataFusion tracks; the cache's memory tier and
  result encoding are extra. Leave headroom.
- Spilling has a floor. A sort spread over several partitions merges each
  partition's spilled runs and then the partitions, and those merges hold
  memory that cannot be spilled. With a very small pool the query can fail
  with a resources-exhausted error instead: a 1M-row sort over two
  partitions in a 32 MiB pool failed about once in forty runs on Linux.
- The cache's disk tier is emptied on start, and a data or cache directory
  can be used by one process at a time.
- PostgreSQL compatibility is partial. The SQL dialect is DataFusion's, not
  PostgreSQL's. `pg_catalog` covers what `psql` and JDBC metadata calls ask
  for; objects the engine does not have (indexes, constraints, roles) appear
  empty. `COLLATE` is accepted and ignored. Where PostgreSQL would give two
  result columns the same name (`SELECT count(a), count(b)`), the second
  keeps DataFusion's name (`count(t.b)`). `CREATE TABLE ... AS` and views
  name their columns DataFusion's way; alias them to choose. Lists are sent as text in
  PostgreSQL's array form (`{a,b}`), not as typed arrays. DBeaver and BI
  tools have not been tested directly.
- To satisfy clients that parse it, `version()` reports a PostgreSQL version
  string over the wire.
- A server with a certificate still accepts plain connections unless
  `server.tls_required = true`.
- Permissions stop at read-only users: there are no roles, no `GRANT`, and
  no per-table or per-schema access. Every user can read every table, and
  every user who is not read-only can see every user's statements in
  `running_queries()` and `query_history()`. The history is kept in memory
  and starts empty after a restart.
- Only Parquet is supported for tables. Tables siltdb stores live on local
  disk; object stores hold external tables and `COPY ... TO` exports. With
  `anonymous = true`, Google Cloud Storage can be read but not written.
- Iceberg tables are read-only, and only some can be read. Tables with
  data files in ORC or Avro are refused, and so are tables that renamed a
  field inside a struct column (renamed top-level columns are found by field id
  and read fine). Equality-delete values are held in memory while a query
  runs. REST catalogs are supported; Glue and Hive metastores are not. A
  table found by its location rather than through a catalog is at the
  newest metadata file there, which is right unless a commit failed after
  writing its file: name a metadata file to be exact. Credentials a REST
  catalog vends with a table are not used: its files are read with the
  `[[object_store]]` settings.

## Development

```sh
cargo test                                  # unit and integration tests
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The code is organised by concern:

| Module | Role |
|---|---|
| `src/engine.rs` | Session setup, tuning, memory pool, statement execution |
| `src/storage.rs` | Managed tables and the persistent catalog |
| `src/iceberg.rs`, `src/iceberg/` | Reading Iceberg tables: metadata, manifests, skipping files by their bounds, deletes, the table provider, REST catalogs |
| `src/cache.rs` | Object store block cache |
| `src/server.rs`, `src/server/` | PostgreSQL wire protocol, type encoding, auth, TLS, cancellation, `pg_catalog` |
| `src/bench.rs` | Data generator and benchmark suite |
| `src/config.rs` | Configuration file |

## License

Apache-2.0. See [LICENSE](LICENSE).
