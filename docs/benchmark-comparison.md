# siltdb, ClickHouse, DuckDB and Trino on siltdb's star-schema benchmark

Measured on 2026-12-02 with siltdb 0.1.0, ClickHouse 26.11.7.10, DuckDB 2.0.1
and Trino 484. ClickHouse is the reference point.

> **Update, later the same day.** siltdb now merges large sorts on every
> core, which changes its `full_sort` and with it the totals. The
> [section below](#update-with-the-parallel-merge) re-measures siltdb,
> ClickHouse and DuckDB after that change. Everything from "Summary" on
> describes the measurements made before it.

## Update: with the parallel merge

One run of `scripts/compare-engines.sh` with `ENGINES="siltdb clickhouse
duckdb"`, on the same machine, with the same versions, limits and method as
the rest of this document. Trino was left out: it is far behind, and takes
most of the script's time. These are single runs, where the tables further
down are the median of three, so read differences under about 15% as not
established. Every query's full result again matched siltdb's on every
configuration.

**Scale 10, warm: median of 15 runs, one run of the script**

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet |
|---|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 29.8 | 23.1 | 29.9 | **4.3** | 18.1 |
| `date_range_pruned` | 3.6 | 2.5 | 2.8 | **0.5** | 4.0 |
| `group_by_low_card` | 26.6 | 20.3 | 27.8 | **6.2** | 16.5 |
| `group_by_high_card` | 99.6 | 87.4 | 93.4 | **65.4** | 113 |
| `top_customers` | 69.6 | **46.7** | 53.5 | 50.5 | 85.9 |
| `star_join_rollup` | 104 | 135 | 89.9 | **29.2** | 67.6 |
| `selective_dim_filters` | 31.0 | 24.9 | 51.1 | **7.1** | 21.7 |
| `count_distinct` | 168 | **86.8** | 109 | 88.4 | 124 |
| `window_top_products` | 88.9 | 60.2 | 62.5 | **39.8** | 68.9 |
| `window_moving_avg` | 22.8 | 19.4 | 17.1 | **6.0** | 17.0 |
| `anti_join_inactive` | 22.2 | **16.9** | 20.1 | 20.1 | 29.4 |
| `full_sort` | 353 | 492 | 495 | **79.3** | 164 |
| sum | 1,019 | 1,015 | 1,052 | 397 | 730 |
| siltdb's sum relative to it | 1.00 | 1.00 | 0.97 | 2.57 | 1.39 |

**Scale 50, warm: median of 15 runs, one run of the script**

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet |
|---|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 128 | 105 | 151 | **11.3** | 114 |
| `date_range_pruned` | 6.8 | 4.3 | 4.4 | **0.9** | 12.4 |
| `group_by_low_card` | 110 | 85.7 | 115 | **20.7** | 72.7 |
| `group_by_high_card` | 527 | 432 | 429 | **327** | 609 |
| `top_customers` | 421 | 211 | **207** | 225 | 419 |
| `star_join_rollup` | 531 | 542 | 452 | **116** | 369 |
| `selective_dim_filters` | 116 | 86.8 | 197 | **19.6** | 81.3 |
| `count_distinct` | 943 | **393** | 512 | 475 | 692 |
| `window_top_products` | 318 | 205 | 195 | **124** | 284 |
| `window_moving_avg` | 83.6 | 74.5 | 69.5 | **15.4** | 73.4 |
| `anti_join_inactive` | 73.5 | **34.1** | 85.2 | 60.9 | 94.0 |
| `full_sort` | 2,080 | 2,366 | 2,378 | **418** | 985 |
| sum | 5,337 | 4,540 | 4,797 | 1,816 | 3,806 |
| siltdb's sum relative to it | 1.00 | 1.18 | 1.11 | 2.94 | 1.40 |

- **Against ClickHouse:** the totals are level at 10 million rows (it was
  1.19 times as long as MergeTree), and siltdb takes 1.18 times as long at
  50 million (it was 1.35). siltdb is now ahead on `full_sort` at both
  scales (353 against 492 ms, and 2,080 against 2,366 ms) and on
  `star_join_rollup` at 10 million rows; ClickHouse MergeTree is ahead on
  the other ten queries, by the same margins as before.
- **Against DuckDB:** over the same Parquet files siltdb takes 1.4 times as
  long at both scales (it was 1.65 and 1.79), and against DuckDB's own
  storage 2.6 and 2.9 times as long. DuckDB is still about twice as fast on
  `full_sort` over Parquet, and four to five times on its own storage.
- **What it costs:** `full_sort` is the only query that changed. siltdb's
  peak query memory for it rose from 722 to 997 MiB at 10 million rows and
  from 3,583 to 5,082 MiB at 50 million, against 0.3 to 2.2 GiB for the
  other engines. It was already the highest; it is now by a wide margin.
- **Unchanged:** leaving `full_sort` out, siltdb takes 1.3 and 1.5 times as
  long as ClickHouse MergeTree, as before. `count_distinct` (1.9 and 2.4
  times) and `top_customers` (1.5 and 2.0 times) remain the largest gaps.

## Summary

On this benchmark siltdb is slower than DuckDB and ClickHouse, and faster
than Trino. It is not the fastest configuration on any of the twelve queries.

Warm totals over the twelve queries, in milliseconds:

| Fact rows | DuckDB native | DuckDB Parquet | ClickHouse MergeTree | ClickHouse Parquet | siltdb | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|
| 10 million | 403 | 709 | 980 | 1,022 | 1,167 | 4,927 |
| 50 million | 1,765 | 3,467 | 4,597 | 4,743 | 6,221 | 24,414 |

- **Against ClickHouse:** siltdb takes 1.19 times as long as ClickHouse on
  MergeTree at 10 million rows and 1.35 times at 50 million. Against
  ClickHouse reading the same Parquet files it takes 1.14 and 1.31 times as
  long. ClickHouse MergeTree is ahead on eleven of the twelve queries at 10
  million rows and on all twelve at 50 million.
- **Against DuckDB:** over the same Parquet files siltdb takes 1.65 and 1.79
  times as long as DuckDB, and DuckDB is ahead on nine and ten of the twelve
  queries. Against DuckDB on its own storage siltdb takes 2.9 and 3.5 times
  as long. DuckDB native is the fastest configuration on nine of the twelve
  queries at both scales; ClickHouse MergeTree is fastest on the other three.
  DuckDB's figure for the full sort carries a reservation, described after
  the results; with the more conservative figure siltdb takes 1.41 and 1.55
  times as long as DuckDB over Parquet.
- **Against Trino:** siltdb takes about a quarter of the time (0.24 and
  0.25). A single Trino node is the slowest configuration on every query
  here, warm and cold.
- **Where siltdb stands per query:** fourth or fifth of the six on eleven of
  the twelve queries at each scale, and third on the remaining one (the
  anti-join). The largest gaps are `COUNT(DISTINCT)` (1.9 to 2.8 times as
  long as ClickHouse MergeTree), the top-N join (1.5 to 2.2 times), and the
  scan-and-aggregate queries and the full sort against DuckDB native (4 to
  12 times).
- **Cold queries:** at 10 million rows siltdb's cold total is level with
  ClickHouse's (1,368 ms against 1,364 and 1,450). At 50 million siltdb takes
  1.25 and 1.16 times as long. DuckDB is ahead of both at both scales, and
  Trino's cold total is 13 and 6 times siltdb's, most of it the JVM.
- **Memory:** siltdb reserves more than any other engine for the
  high-cardinality grouping and the full sort (about 3.5 GiB each at 50
  million rows, against 1.2 to 3.2 GiB), and the least for the top-N join.
- **Trend:** from 10 to 50 million rows the gap to ClickHouse and to DuckDB
  widens.

This is one machine, a synthetic dataset that fits in memory, a single node,
and a query suite written by siltdb's authors; see [Caveats](#caveats)
before generalising. In particular it says little about Trino, which is
designed for clusters and much larger data.

## What was measured

### Environment

| | |
|---|---|
| Host | Apple M4 Max (12 performance and 4 efficiency cores), 128 GB RAM, macOS 26.5.2 |
| Containers | OrbStack 2.2.5 (Docker engine 29.8.2), Linux arm64 VM with 16 CPUs and 94 GiB |
| Limits, every engine | `--cpuset-cpus 0-7 --memory 16g`; data in Docker volumes on the VM's disk |
| siltdb | 0.1.0 (DataFusion 56.0.0), release build from this repository's `Dockerfile`, default configuration: 8 partitions, 12 GiB query memory pool |
| ClickHouse | `clickhouse/clickhouse-server:26.11`, version 26.11.7.10, official arm64 build, default configuration: `max_threads` 8, server memory limit 0.9 of the container's (14.4 GiB) |
| DuckDB | `duckdb/duckdb:2.0.1`, version 2.0.1 (8d78114e90), official arm64 build of the command-line shell, `threads = 8` and `memory_limit = '12.8GiB'` (0.8 of the container's, which is also its default), otherwise default |
| Trino | `trinodb/trino:484`, version 484 on OpenJDK 25.0.5 (Corretto), one node acting as coordinator and worker, the image's default configuration: JVM heap 0.8 of the container's memory (12.8 GiB) |

siltdb and ClickHouse detected the 8 CPUs and the 16 GiB limit themselves,
DuckDB was given them, and Trino's JVM sizes its heap from the container's
limit. The engines were run one at a time, with nothing else heavy running on
the machine, and all the numbers in this document come from one session.

### Data

`siltdb bench generate` writes a `sales` fact table and four dimensions
(`customers`, `products`, `stores`, `dates`) as zstd-compressed Parquet. The
fact table is in date order, in files of 250,000 to about 390,000 rows.

| Scale | Fact rows | Customers | Products | Parquet files | Size |
|---:|---:|---:|---:|---:|---:|
| 10 | 10,000,000 | 1,000,000 | 200,000 | 44 | 214 MiB |
| 50 | 50,000,000 | 5,000,000 | 200,000 | 132 | 1,075 MiB |

### Six configurations

Four of the six read the generated Parquet files in place, which is the
like-for-like comparison. Two load them into the engine's own storage first,
which is that engine's best case.

| Configuration | Storage | Set-up |
|---|---|---|
| **siltdb** | the Parquet files | none |
| **ClickHouse MergeTree** | native MergeTree tables | Loaded from the Parquet files. Column types are those of the files, low-cardinality strings are `LowCardinality(String)`, the fact table is `ORDER BY (date_key, store_id, product_id, customer_id)` and each dimension is ordered by its key. Each table was merged to one part with `OPTIMIZE ... FINAL` before timing. |
| **ClickHouse Parquet** | the Parquet files | `File(Parquet, ...)` tables. |
| **DuckDB native** | a DuckDB database file | `CREATE TABLE ... AS SELECT * FROM read_parquet(...)` for each table, in the files' order, so the fact table stays clustered by date. Opened read-only for timing. |
| **DuckDB Parquet** | the Parquet files | Views over `read_parquet(...)`, in an in-memory database. |
| **Trino Parquet** | the Parquet files | External tables in the Hive connector with a file metastore, declared with the files' column types, then `ANALYZE` on each table so the cost-based optimizer has statistics. Trino has no storage of its own, so there is no native configuration. |

ClickHouse is the reference point throughout: the relative tables below
divide by ClickHouse MergeTree.

### Queries

The twelve queries of `siltdb bench list`, taken from `src/bench.rs` by the
script, so every engine starts from the same text. These changes were needed:

- **ClickHouse, `window_top_products`:** the inner `SELECT` lists
  `p.category, p.product_id, p.name, r.revenue`. Because `product_id` exists
  on both sides of the join, ClickHouse names those output columns
  `p.category`, `p.product_id` and so on, and the outer `SELECT` cannot find
  them. Each got an explicit alias (`p.category AS category`, ...).
- **Trino, `group_by_low_card` and `window_moving_avg`:** Trino rounds the
  average of a `decimal(p, 2)` to two decimal places, where the other engines
  return six places or a double. The averaged value is cast to double
  (`avg(CAST(amount AS double))`, `avg(CAST(revenue AS double))`) so the
  results agree to the tolerance of the check below. The sums in the same
  queries stay decimal.
- **DuckDB:** none. All twelve ran as written.

Everything else ran unmodified on every engine, including the correlated
`NOT EXISTS`.

### Equivalence check

Before timing, every query's full result was exported as CSV from every
configuration and compared with siltdb's row by row, in order: 60 comparisons
per scale, including the 10- and 50-million-row output of `full_sort`. Cells
had to match exactly, or, for numbers, to within a relative 10⁻⁶ (averages
come back as a decimal from siltdb and a float from the others). All
comparisons passed at both scales in every run.

### Timing

- **What is timed:** execution inside the engine, without sending rows to a
  client, using each engine's own clock.
  - *siltdb:* `bench run` streams and counts result rows in process.
  - *ClickHouse:* each query runs with `FORMAT Null` over HTTP, and the time
    is the server's `elapsed_ns` from the `X-ClickHouse-Summary` header.
  - *DuckDB:* each query runs as `EXPLAIN (ANALYZE, FORMAT JSON)` in the
    shell, which executes it and discards the rows inside the engine; the
    time is `total_time` from the profile it returns.
  - *Trino:* each query is submitted to the REST API and the time is the
    coordinator's `elapsedTimeMillis` for it, at millisecond resolution. The
    eleven queries that return at most 1,096 rows run as they are and the
    client reads the rows. `full_sort` runs as `EXPLAIN ANALYZE`, which
    discards its rows on the server.
- **Cold:** the first run of a query in a freshly started process, after the
  Linux page cache was dropped. Each query got its own fresh process: a new
  `siltdb` or `duckdb` process, a restarted ClickHouse server, a restarted
  Trino JVM. Start-up work is not included (registering tables for siltdb,
  loading parts for ClickHouse, creating views for DuckDB over Parquet,
  starting the server for Trino).
- **Warm:** the median of 15 back-to-back runs. For siltdb, ClickHouse and
  DuckDB these are the 15 runs that follow the cold one in the same process.
  For Trino they are taken from one long-lived server; see below.
- **Reported numbers:** the whole procedure was run three times in a row.
  Each cell is the median of the three runs.

Several details of the method were decided after measuring their effect, each
time in favour of the engine concerned:

- **ClickHouse, back-to-back runs.** Runs are issued over one connection.
  With a pause between runs (starting a new client process for each is
  enough), its short queries measured several milliseconds slower.
- **ClickHouse, fifteen warm runs, not five.** It compiles expressions after
  a query's third execution.
- **DuckDB, `EXPLAIN ANALYZE` instead of a plain run.** The DuckDB shell
  collects a query's whole result in memory before doing anything with it.
  For `full_sort` that made the plain run 1.6 to 2.4 times as long (over
  Parquet at scale 10: 273 ms plain, 155 ms under `EXPLAIN ANALYZE`). The
  other engines are timed without holding the result, so DuckDB is too, and
  the plain figures are reported separately after the results. For queries
  with small results the two methods agreed (110 against 112 ms for
  `group_by_high_card` in a trial).
- **Trino, warm runs from a warmed-up server.** A JVM that has just started
  is still compiling. Timed like the other engines, with 15 runs of one query
  in a fresh JVM, Trino's medians for short queries were two to three times
  higher than on a server that had been running for a while (at scale 10, 61
  against 19 ms for `date_range_pruned` and 121 against 48 ms for
  `scan_filter_agg`); its long queries were about the same. So Trino's warm
  numbers come from a second phase: one server that first runs the whole
  suite 15 times untimed (180 queries) and then runs each query 15 times for
  the median. Its cold numbers are still the first run of each query in a
  fresh JVM.
- **Trino, plain runs instead of `EXPLAIN ANALYZE`.** In a trial,
  `EXPLAIN ANALYZE` added about 100 ms to every Trino query (138 against
  about 15 ms for `date_range_pruned` on a warm server), so it is used only
  for `full_sort`, where reading 10 or 50 million rows through the client
  would dominate, and where 100 ms is under 5% of the query.
- **Trino, statistics.** `ANALYZE` was run on every table. Without it Trino
  plans joins over external files with no row counts.

## Results

Times are in milliseconds. In the latency tables the fastest configuration in
each row is in bold.

### Scale 10 (10 million fact rows)

**Warm: median of 15 runs**

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 29.8 | 22.5 | 29.7 | **4.0** | 18.4 | 48.0 |
| `date_range_pruned` | 1 | 3.4 | 2.5 | 2.7 | **0.5** | 3.3 | 19.0 |
| `group_by_low_card` | 4 | 26.7 | 19.4 | 27.9 | **6.4** | 16.5 | 63.0 |
| `group_by_high_card` | 1 | 99.6 | 84.9 | 87.8 | **64.2** | 116 | 445 |
| `top_customers` | 20 | 69.1 | **45.2** | 50.3 | 47.5 | 85.5 | 293 |
| `star_join_rollup` | 150 | 105 | 127 | 88.3 | **27.6** | 64.8 | 500 |
| `selective_dim_filters` | 12 | 30.9 | 25.2 | 50.7 | **7.3** | 21.0 | 123 |
| `count_distinct` | 12 | 169 | **87.6** | 109 | 91.0 | 119 | 742 |
| `window_top_products` | 30 | 81.7 | 59.5 | 62.2 | **45.0** | 66.4 | 200 |
| `window_moving_avg` | 1,096 | 22.4 | 17.2 | 17.8 | **6.4** | 16.8 | 55.0 |
| `anti_join_inactive` | 4 | 21.4 | **11.0** | 18.8 | 22.1 | 26.5 | 123 |
| `full_sort` | 10,000,000 | 508 | 478 | 477 | **80.9** | 155 | 2,316 |
| sum | | 1,167 | 980 | 1,022 | **403** | 709 | 4,927 |

**Cold: first run in a fresh process**

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 61.0 | 42.9 | 52.9 | **14.4** | 29.3 | 783 |
| `date_range_pruned` | 1 | 7.0 | 11.6 | 15.0 | **2.5** | 5.4 | 421 |
| `group_by_low_card` | 4 | 43.6 | 41.9 | 49.2 | **16.1** | 33.9 | 646 |
| `group_by_high_card` | 1 | 130 | 132 | 133 | **107** | 140 | 1,928 |
| `top_customers` | 20 | 88.0 | **77.3** | 93.2 | 78.5 | 105 | 1,699 |
| `star_join_rollup` | 150 | 117 | 164 | 125 | **41.9** | 82.8 | 1,965 |
| `selective_dim_filters` | 12 | 47.0 | 59.5 | 81.6 | **15.1** | 32.5 | 990 |
| `count_distinct` | 12 | 193 | 118 | 159 | **117** | 132 | 2,343 |
| `window_top_products` | 30 | 99.0 | 88.4 | 94.0 | **66.8** | 80.6 | 1,471 |
| `window_moving_avg` | 1,096 | 30.4 | 35.0 | 37.2 | **13.8** | 21.8 | 713 |
| `anti_join_inactive` | 4 | **29.3** | 36.3 | 44.5 | 35.5 | 39.5 | 1,009 |
| `full_sort` | 10,000,000 | 522 | 557 | 566 | **123** | 180 | 3,870 |
| sum | | 1,368 | 1,364 | 1,450 | **632** | 884 | 17,838 |

**Warm, relative to ClickHouse MergeTree** (1.00 is the same time; above is slower, below is faster)

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1.33 | 1.00 | 1.32 | 0.18 | 0.82 | 2.14 |
| `date_range_pruned` | 1.32 | 1.00 | 1.06 | 0.18 | 1.29 | 7.48 |
| `group_by_low_card` | 1.38 | 1.00 | 1.44 | 0.33 | 0.85 | 3.24 |
| `group_by_high_card` | 1.17 | 1.00 | 1.03 | 0.76 | 1.36 | 5.24 |
| `top_customers` | 1.53 | 1.00 | 1.11 | 1.05 | 1.89 | 6.49 |
| `star_join_rollup` | 0.82 | 1.00 | 0.69 | 0.22 | 0.51 | 3.93 |
| `selective_dim_filters` | 1.22 | 1.00 | 2.01 | 0.29 | 0.83 | 4.87 |
| `count_distinct` | 1.93 | 1.00 | 1.24 | 1.04 | 1.35 | 8.47 |
| `window_top_products` | 1.37 | 1.00 | 1.04 | 0.76 | 1.12 | 3.36 |
| `window_moving_avg` | 1.30 | 1.00 | 1.04 | 0.37 | 0.98 | 3.20 |
| `anti_join_inactive` | 1.96 | 1.00 | 1.72 | 2.01 | 2.42 | 11.22 |
| `full_sort` | 1.06 | 1.00 | 1.00 | 0.17 | 0.32 | 4.84 |
| sum of all twelve | 1.19 | 1.00 | 1.04 | 0.41 | 0.72 | 5.03 |
| sum without `full_sort` | 1.31 | 1.00 | 1.09 | 0.64 | 1.10 | 5.20 |

### Scale 50 (50 million fact rows)

**Warm: median of 15 runs**

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 133 | 101 | 122 | **11.5** | 80.0 | 186 |
| `date_range_pruned` | 1 | 6.4 | 3.8 | 5.4 | **1.1** | 9.8 | 25.0 |
| `group_by_low_card` | 4 | 111 | 88.0 | 116 | **19.3** | 72.1 | 200 |
| `group_by_high_card` | 1 | 598 | 517 | 432 | **311** | 559 | 2,348 |
| `top_customers` | 20 | 440 | **198** | 210 | 220 | 384 | 1,404 |
| `star_join_rollup` | 150 | 600 | 551 | 404 | **118** | 347 | 1,721 |
| `selective_dim_filters` | 12 | 125 | 86.8 | 198 | **18.3** | 81.3 | 264 |
| `count_distinct` | 12 | 1,011 | **358** | 514 | 470 | 638 | 4,233 |
| `window_top_products` | 30 | 347 | 202 | 199 | **122** | 263 | 630 |
| `window_moving_avg` | 1,096 | 94.6 | 74.0 | 71.0 | **15.2** | 67.8 | 216 |
| `anti_join_inactive` | 4 | 71.0 | **33.9** | 82.9 | 64.0 | 89.2 | 764 |
| `full_sort` | 50,000,000 | 2,684 | 2,384 | 2,390 | **396** | 875 | 12,423 |
| sum | | 6,221 | 4,597 | 4,743 | **1,765** | 3,467 | 24,414 |

**Cold: first run in a fresh process**

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 177 | 130 | 156 | **64.6** | 91.4 | 1,244 |
| `date_range_pruned` | 1 | 10.1 | 20.6 | 22.5 | **4.4** | 14.3 | 638 |
| `group_by_low_card` | 4 | 144 | 119 | 162 | **60.2** | 135 | 1,058 |
| `group_by_high_card` | 1 | 798 | 536 | 546 | **413** | 618 | 4,322 |
| `top_customers` | 20 | 420 | **253** | 319 | 273 | 400 | 3,566 |
| `star_join_rollup` | 150 | 504 | 576 | 469 | **139** | 362 | 3,205 |
| `selective_dim_filters` | 12 | 175 | 123 | 252 | **45.2** | 130 | 1,435 |
| `count_distinct` | 12 | 987 | **428** | 612 | 585 | 654 | 6,178 |
| `window_top_products` | 30 | 349 | 254 | 280 | **166** | 282 | 2,172 |
| `window_moving_avg` | 1,096 | 133 | 104 | 88.0 | **50.1** | 77.2 | 1,053 |
| `anti_join_inactive` | 4 | 87.8 | **73.0** | 125 | 95.0 | 118 | 1,981 |
| `full_sort` | 50,000,000 | 2,919 | 2,741 | 2,760 | **480** | 857 | 14,597 |
| sum | | 6,705 | 5,357 | 5,793 | **2,376** | 3,739 | 41,449 |

**Warm, relative to ClickHouse MergeTree** (1.00 is the same time; above is slower, below is faster)

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 1.32 | 1.00 | 1.21 | 0.11 | 0.79 | 1.85 |
| `date_range_pruned` | 1.70 | 1.00 | 1.44 | 0.30 | 2.58 | 6.60 |
| `group_by_low_card` | 1.26 | 1.00 | 1.32 | 0.22 | 0.82 | 2.27 |
| `group_by_high_card` | 1.16 | 1.00 | 0.83 | 0.60 | 1.08 | 4.54 |
| `top_customers` | 2.23 | 1.00 | 1.06 | 1.11 | 1.94 | 7.10 |
| `star_join_rollup` | 1.09 | 1.00 | 0.73 | 0.21 | 0.63 | 3.12 |
| `selective_dim_filters` | 1.44 | 1.00 | 2.28 | 0.21 | 0.94 | 3.04 |
| `count_distinct` | 2.82 | 1.00 | 1.43 | 1.31 | 1.78 | 11.82 |
| `window_top_products` | 1.72 | 1.00 | 0.98 | 0.61 | 1.31 | 3.12 |
| `window_moving_avg` | 1.28 | 1.00 | 0.96 | 0.20 | 0.92 | 2.92 |
| `anti_join_inactive` | 2.09 | 1.00 | 2.44 | 1.89 | 2.63 | 22.54 |
| `full_sort` | 1.13 | 1.00 | 1.00 | 0.17 | 0.37 | 5.21 |
| sum of all twelve | 1.35 | 1.00 | 1.03 | 0.38 | 0.75 | 5.31 |
| sum without `full_sort` | 1.60 | 1.00 | 1.06 | 0.62 | 1.17 | 5.42 |

### Peak query memory, MiB

**Scale 10**

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 0 | 10 | 19 | 36 | 15 | 60 |
| `date_range_pruned` | 0 | 6 | 11 | 2 | 4 | 6 |
| `group_by_low_card` | 21 | 12 | 45 | 39 | 18 | 62 |
| `group_by_high_card` | 907 | 379 | 350 | 556 | 703 | 409 |
| `top_customers` | 99 | 285 | 432 | 575 | 727 | 231 |
| `star_join_rollup` | 40 | 80 | 144 | 112 | 73 | 451 |
| `selective_dim_filters` | 44 | 17 | 51 | 64 | 84 | 12 |
| `count_distinct` | 506 | 377 | 633 | 441 | 537 | 541 |
| `window_top_products` | 115 | 203 | 234 | 272 | 308 | 74 |
| `window_moving_avg` | 30 | 13 | 26 | 47 | 17 | 68 |
| `anti_join_inactive` | 43 | 55 | 125 | 124 | 119 | 17 |
| `full_sort` | 722 | 270 | 268 | 395 | 444 | 466 |

**Scale 50**

| Query | siltdb | ClickHouse MergeTree | ClickHouse Parquet | DuckDB native | DuckDB Parquet | Trino Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 0 | 10 | 26 | 225 | 16 | 105 |
| `date_range_pruned` | 0 | 10 | 14 | 7 | 9 | 0 |
| `group_by_low_card` | 21 | 12 | 53 | 190 | 17 | 131 |
| `group_by_high_card` | 3,652 | 1,390 | 1,384 | 2,549 | 3,265 | 2,385 |
| `top_customers` | 481 | 900 | 1,506 | 2,383 | 2,865 | 649 |
| `star_join_rollup` | 32 | 87 | 172 | 380 | 76 | 533 |
| `selective_dim_filters` | 41 | 31 | 76 | 203 | 94 | 19 |
| `count_distinct` | 1,682 | 1,655 | 3,495 | 1,702 | 1,841 | 2,048 |
| `window_top_products` | 116 | 565 | 625 | 593 | 427 | 191 |
| `window_moving_avg` | 30 | 13 | 38 | 199 | 17 | 125 |
| `anti_join_inactive` | 314 | 217 | 506 | 335 | 399 | 160 |
| `full_sort` | 3,583 | 1,191 | 1,190 | 1,985 | 2,209 | 1,808 |

These are not measured the same way, so compare them only roughly. siltdb's
figure is the peak of its query memory pool, which counts what operators
reserve (hash tables, sort buffers) and not scan buffers, which is why plain
scans show 0. ClickHouse's is `memory_usage`, every allocation made for the
query. DuckDB's is the peak of its buffer manager during the statement, which
on native storage also counts table data it has cached (the 225 MiB for a
plain scan at scale 50 is cached data, not query state). Trino's is the
coordinator's `peakMemoryBytes`, the query's peak user memory across its
tasks. siltdb's numbers are a lower bound on what it used, and where they are
already the highest (high-cardinality grouping, full sort) the real
difference is at least as large as shown.

### Storage and preparation

| Scale | Configuration | Size on disk | Time | Step |
|---:|---|---:|---:|---|
| 10 | Parquet files | 214 MiB |  | the generated files every engine reads |
| 10 | ClickHouse MergeTree | 166 MiB | 0.9 s | INSERT ... SELECT from the Parquet files |
| 10 | ClickHouse MergeTree |  | 3.1 s | OPTIMIZE TABLE ... FINAL |
| 10 | DuckDB native | 139 MiB | 2.1 s | CREATE TABLE ... AS SELECT from the Parquet files, then CHECKPOINT |
| 10 | Trino Parquet |  | 1.7 s | ANALYZE of the five external tables (no data is loaded) |
| 50 | Parquet files | 1,075 MiB |  | the generated files every engine reads |
| 50 | ClickHouse MergeTree | 819 MiB | 3.4 s | INSERT ... SELECT from the Parquet files |
| 50 | ClickHouse MergeTree |  | 10.8 s | OPTIMIZE TABLE ... FINAL |
| 50 | DuckDB native | 703 MiB | 3.8 s | CREATE TABLE ... AS SELECT from the Parquet files, then CHECKPOINT |
| 50 | Trino Parquet |  | 3.4 s | ANALYZE of the five external tables (no data is loaded) |

### DuckDB, large results collected in memory

DuckDB's numbers above come from `EXPLAIN ANALYZE`, which runs the query and
hands the rows to nothing. The other engines are also timed without sending
rows anywhere, but they still produce the sorted rows as one ordered stream,
and it was not checked whether DuckDB does the same amount of work when
nothing consumes them. So for `full_sort`, the one query with a large result,
this may flatter DuckDB. A plain run in the DuckDB shell is the opposite
bound: it delivers the rows in order, but also holds all of them in memory
first, which no other engine here is asked to do. A client streaming the
result would see a time somewhere between the two.

| Scale | Configuration | Query | Rows discarded (as in the tables above) | Result collected in memory | Other engines, for reference |
|---:|---|---|---:|---:|---|
| 10 | DuckDB native | `full_sort` | 80.9 | 193 | ClickHouse MergeTree 478, siltdb 508 |
| 10 | DuckDB Parquet | `full_sort` | 155 | 273 | ClickHouse MergeTree 478, siltdb 508 |
| 50 | DuckDB native | `full_sort` | 396 | 941 | ClickHouse MergeTree 2,384, siltdb 2,684 |
| 50 | DuckDB Parquet | `full_sort` | 875 | 1,431 | ClickHouse MergeTree 2,384, siltdb 2,684 |

Warm medians in milliseconds. The collected figures are the average of two
further runs of the script for DuckDB alone (`ENGINES=duckdb`), made right
after the three main runs. Even collecting the whole result, DuckDB is the
fastest engine on this query at both scales.

## Reading the results

**DuckDB is the fastest engine here, by a wide margin on its own storage.**
DuckDB native takes 0.41 and 0.38 of ClickHouse MergeTree's warm total, and
is fastest on nine of the twelve queries at both scales. Its largest leads
are on scans and filters, where it is 3 to 9 times faster than ClickHouse
MergeTree (`scan_filter_agg`, `date_range_pruned`, `group_by_low_card`,
`selective_dim_filters`), and on the star join (4.6 times). ClickHouse
MergeTree is ahead of it on `top_customers`, `count_distinct` and
`anti_join_inactive`. Reading Parquet in place, DuckDB still takes only 0.72
and 0.75 of ClickHouse MergeTree's total, though without `full_sort` the two
are level at 10 million rows (1.10) and ClickHouse is ahead at 50 million
(1.17).

**ClickHouse is faster than siltdb, and the lead grows with data size.**
Warm, in total, siltdb takes 1.19 times as long as MergeTree at scale 10 and
1.35 times at scale 50. Leaving out the full sort, which is close between
the two and is 43% to 52% of their totals, the figures are 1.31 and 1.60.
ClickHouse reading the very same Parquet files is nearly as fast as
ClickHouse on MergeTree (1,022 against 980 ms, and 4,743 against 4,597 ms),
so most of siltdb's gap is the engine, not the storage format.

**Like for like, over the same Parquet files, siltdb is third of four.**
DuckDB takes 0.61 and 0.56 of siltdb's time and ClickHouse 0.88 and 0.76;
Trino takes 4.2 and 3.9 times as long.

**Where siltdb is furthest behind:**

- `count_distinct`: 1.9 and 2.8 times as long as ClickHouse MergeTree, 1.5
  to 2.0 times as long as ClickHouse over Parquet, and 1.4 to 2.2 times as
  long as either DuckDB configuration.
- `top_customers` (group by a 1M- or 5M-value key, then top 20): 1.5 and 2.2
  times as long as ClickHouse MergeTree.
- `full_sort`: level with ClickHouse (1.06 and 1.13), but 3.1 to 3.3 times
  as long as DuckDB over Parquet and 6 to 7 times as long as DuckDB native,
  with the reservation about DuckDB's figure described above.
- Scans with simple filters and aggregates against DuckDB native: 7 to 12
  times as long on `scan_filter_agg`, 4 to 7 times on `date_range_pruned`,
  `group_by_low_card` and `selective_dim_filters`. Against DuckDB over
  Parquet the same queries are 1.5 to 1.7 times as long, except
  `date_range_pruned`, where the two are level at scale 10 and siltdb is
  ahead at scale 50.

**Where siltdb is ahead of something other than Trino:**

- `star_join_rollup` against ClickHouse MergeTree at scale 10 (105 against
  127 ms). At scale 50 MergeTree is ahead by 9%, which is within the
  variation between runs.
- `selective_dim_filters` against ClickHouse over Parquet: ClickHouse takes
  about 1.6 times as long at both scales. `group_by_low_card` is level with
  it (0.96 and 0.95), and at scale 50 siltdb is ahead on
  `anti_join_inactive` (71 against 83 ms).
- `anti_join_inactive` against DuckDB over Parquet at both scales (about
  20% ahead), `group_by_high_card` and `top_customers` at scale 10 (14% and
  19% ahead; DuckDB is ahead on both at scale 50), and `date_range_pruned`
  at scale 50 (6.4 against 9.8 ms).
- Cold starts of short queries against ClickHouse: the first run of
  `date_range_pruned` takes 7 and 10 ms in siltdb and 12 to 23 ms in
  ClickHouse, and at scale 10 siltdb's cold run is faster than ClickHouse
  MergeTree's on seven of the twelve queries (two of twelve at scale 50).
  DuckDB native's cold runs are faster than siltdb's on eleven of the twelve
  queries at both scales.

**Trino is the slowest on every query**, taking 5.0 and 5.3 times
ClickHouse MergeTree's warm total and 4.2 and 3.9 times siltdb's. Its
smallest handicaps against siltdb are the plain scans (`scan_filter_agg`:
1.4 to 1.6 times as long) and its largest the anti-join (6 and 11 times).
Its cold totals are 17.8 and 41.4 seconds, against 1.4 and 6.7 for siltdb:
in a fresh JVM even the smallest query here takes 0.4 seconds.

**Memory.** For the two queries that hold the most state, siltdb reserves
more than every other engine: 3.6 GiB for the high-cardinality grouping at
scale 50 (ClickHouse 1.4, Trino 2.3, DuckDB 2.5 to 3.2 GiB) and 3.5 GiB for
the full sort (ClickHouse 1.2, Trino 1.8, DuckDB 1.9 to 2.2 GiB). It
reserves the least for `top_customers` (0.5 GiB at scale 50, against 0.6 to
2.8 GiB). The figures are not measured the same way; see the note under the
memory tables.

**Storage and preparation.** siltdb has nothing to prepare: it queries the
files in place. Loading 50 million rows took DuckDB 3.8 s and produced a
database 65% of the Parquet files' size; ClickHouse took 3.4 s to insert and
10.8 s to merge, for tables 76% of that size. Trino's `ANALYZE` took 3.4 s.

## Caveats

- **One machine, virtualised.** A laptop-class Apple-silicon CPU with
  performance and efficiency cores, running Linux in a VM under macOS. The
  CPU set pins the engines to 8 of the VM's virtual CPUs, not to particular
  physical cores, so macOS decides which cores do the work. Server hardware
  on bare-metal Linux may rank the engines differently.
- **Run-to-run variation.** Across the three runs, 91 of the 144 warm cells
  agreed within 10% and 30 more within 20%. Of the 23 that did not, eight
  are Trino's and six siltdb's. siltdb's first run was slower than its other
  two on the queries that hold the most state (`star_join_rollup` at scale
  10: 152, 105 and 104 ms), which made its total in that run 18% to 20%
  higher at scale 10 and 8% to 13% higher at scale 50; the cause was not
  established. The median keeps that run out of the scale-10 table. At scale
  50 siltdb's three runs were more evenly spread (5,912 to 6,685 ms in
  total), and its median there, 6,221 ms, is 7% above the 5,798 ms an earlier
  session measured with the same method, while ClickHouse MergeTree
  reproduced that session within 1% (4,597 against 4,592 ms). Cold timings
  vary more: 71 of the 144 cells agreed within 10%, 46 differed by 10% to
  20% and 27 by more. Treat warm differences under about 15%, and cold
  differences under about 30%, as not established.
- **Small data, one node.** 10 and 50 million rows, at most 1.1 GiB of
  Parquet, which fits in the page cache many times over. Nothing here is
  bound by disk or network. Trino is built to spread work over many machines
  and large datasets, and a single node with 50 million rows is far from the
  workload it is designed for; its numbers here say little about a Trino
  cluster. What happens at billions of rows, or when data exceeds memory, was
  not measured for any engine.
- **"Cold" is mild, and means different things.** A fresh process and an
  empty page cache on a fast local SSD. For Trino it also means a JVM that
  has compiled nothing yet, which is most of its cold time. It says nothing
  about object storage, where each engine's remote-storage caches would
  decide the outcome.
- **Warm runs repeat one identical query.** Every engine benefits from caches
  that a varied workload would use less; ClickHouse's query condition cache
  is on by default and applies here.
- **Trino's warm numbers assume a long-lived server.** They come from a JVM
  that had already run the suite 15 times. The other engines' warm numbers
  come from the same process as their cold run. On a Trino server that has
  just started, short queries take two to three times as long as shown.
- **DuckDB's `full_sort` number depends on what is done with the rows.**
  The tables use the time with the rows handed to nothing, which may be less
  work than producing them in order for a client. Collecting the whole
  result instead takes 193 and 941 ms on native storage and 273 and 1,431 ms
  over Parquet (see the table after the results). With those figures DuckDB's warm totals would be 0.53 and 0.50
  of ClickHouse MergeTree's on native storage and 0.84 and 0.88 over Parquet,
  and siltdb would take 1.41 and 1.55 times as long as DuckDB over Parquet
  instead of 1.65 and 1.79. The ranking does not change.
- **Default configuration for all.** No settings were tuned beyond what is
  listed under Environment, no ClickHouse projections, skipping indexes or
  alternative sorting keys were tried, and no siltdb options were changed.
  Someone expert in any of these engines could probably improve its numbers.
- **siltdb's own benchmark.** The schema, data distribution and queries were
  written by siltdb's authors alongside siltdb. It is not TPC-H, TPC-DS or
  ClickBench, and it may favour or disfavour any engine in ways a neutral
  suite would not. The synthetic data has uniform or simply skewed
  distributions.
- **One query at a time.** No concurrent load, no ingestion while querying.
- **No result transfer.** Serialising and sending rows to a client is
  excluded, which matters most for `full_sort`. An embedded engine like
  DuckDB never pays it; a server like ClickHouse, Trino or siltdb always
  does.
- **Timers are not identical.** Each engine reports its own elapsed time:
  siltdb around planning and execution in its own process, ClickHouse and
  Trino from the server receiving the query to finishing it, DuckDB for the
  whole statement. All include parsing and planning; none includes a network
  round trip. Trino's is rounded to a millisecond.
- **Memory figures are not comparable in detail.** See the note under the
  memory tables.
- **Not covered at all:** loading speed beyond one bulk load, updates and
  deletes, replication, clustering, concurrency, and the rest of what a
  production deployment needs. ClickHouse and Trino are distributed systems
  and DuckDB is an embedded library; siltdb is a single-node server.
- **A pre-release build.** siltdb 0.1.0 was built from a working tree, not a
  tagged release.

## Reproducing

```sh
scripts/compare-engines.sh
```

The script builds the siltdb image, generates the data, prepares each engine,
checks that results match, times all six configurations and prints the
tables. It needs Docker, Python 3 and curl, and removes its containers and
volumes when it finishes. One run at scales 10 and 50 takes about 40 minutes
on the machine above, most of it Trino. `ENGINES` selects a subset (for
example `ENGINES="siltdb duckdb"`), and `SCALES`, `CPUSET`, `MEMORY`,
`WARM_RUNS` and the image tags can be set in the environment; the header of
the script lists them all. Dropping the page cache uses a privileged
container and briefly slows other containers on the same Docker host.

The tables in this document are the per-cell median of three consecutive runs
with the defaults.
