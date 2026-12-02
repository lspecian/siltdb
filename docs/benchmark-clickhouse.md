# siltdb and ClickHouse on siltdb's star-schema benchmark

Measured on 2026-12-02 with siltdb 0.1.0 and ClickHouse 26.11.7.10.

## Summary

On this benchmark ClickHouse is faster than siltdb.

- **Warm queries:** over the twelve queries, siltdb takes 1.20 times as long
  as ClickHouse on native MergeTree tables at 10 million fact rows, and 1.26
  times as long at 50 million. Against ClickHouse reading the same Parquet
  files siltdb reads, it takes 1.15 and 1.23 times as long.
- **Per query:** ClickHouse on MergeTree is ahead on eleven of the twelve
  queries at both scales, though on two of them (the full sort and the
  high-cardinality grouping) by a margin close to run-to-run variation.
  siltdb is ahead on one, the four-table star join, by about 15%. The largest
  gaps are `COUNT(DISTINCT)` (siltdb takes 1.9 to 2.5 times as long), the
  anti-join and the top-N join (about 2 times at 50 million rows).
- **Same files, no loading:** against ClickHouse over Parquet, siltdb wins
  the star join with selective dimension filters (ClickHouse takes about 1.6
  times as long) and, at 50 million rows, the anti-join. The two are level on
  the low-cardinality grouping, and ClickHouse is ahead on the rest.
- **Cold queries:** at 10 million rows the totals are level. For short
  queries siltdb's first run is quicker (6 ms against 13 to 15 ms for the
  pruned date range). At 50 million rows ClickHouse is ahead cold as well:
  siltdb takes 16% to 23% longer in total.
- **Memory:** siltdb reserves 2.3 to 3 times as much memory as ClickHouse for
  the high-cardinality grouping and the full sort, and less for the top-N and
  window queries.
- **Storage:** the MergeTree tables are about 23% smaller than the Parquet
  files they were loaded from.

The gap widens with scale in this range. This is one machine, a synthetic
dataset that fits in memory, and a query suite written by siltdb's authors;
see [Caveats](#caveats) before generalising.

## What was measured

### Environment

| | |
|---|---|
| Host | Apple M4 Max (12 performance and 4 efficiency cores), 128 GB RAM, macOS 26.5.2 |
| Containers | OrbStack 2.2.5 (Docker engine 29.8.2), Linux arm64 VM with 16 CPUs and 94 GiB |
| Limits, both engines | `--cpuset-cpus 0-7 --memory 16g`; data in Docker volumes on the VM's disk |
| siltdb | 0.1.0 (DataFusion 56.0.0), release build from this repository's `Dockerfile`, default configuration: 8 partitions, 12 GiB query memory pool |
| ClickHouse | `clickhouse/clickhouse-server:26.11`, version 26.11.7.10 official arm64 build, default configuration: `max_threads` 8, server memory limit 0.9 of the container's (14.4 GiB) |

Both engines detected 8 CPUs and the 16 GiB limit. They were run one at a
time, with nothing else heavy running on the machine.

### Data

`siltdb bench generate` writes a `sales` fact table and four dimensions
(`customers`, `products`, `stores`, `dates`) as zstd-compressed Parquet. The
fact table is in date order, in files of 250,000 to about 390,000 rows.

| Scale | Fact rows | Customers | Products | Parquet files | Size |
|---:|---:|---:|---:|---:|---:|
| 10 | 10,000,000 | 1,000,000 | 200,000 | 44 | 214 MiB |
| 50 | 50,000,000 | 5,000,000 | 200,000 | 132 | 1,075 MiB |

### Three configurations

1. **siltdb** querying the Parquet files.
2. **ClickHouse MergeTree**: native tables loaded from the same Parquet
   files. This is ClickHouse as it is normally used, and its best case here.
   Column types are those of the Parquet files, low-cardinality strings are
   `LowCardinality(String)`, and tables were merged to one part each with
   `OPTIMIZE ... FINAL` before timing. The fact table is
   `ORDER BY (date_key, store_id, product_id, customer_id)`; each dimension
   is ordered by its key.
3. **ClickHouse Parquet**: `File(Parquet, ...)` tables over the same Parquet
   files, with no loading. This is the like-for-like comparison with siltdb.

### Queries

The twelve queries of `siltdb bench list`, taken from `src/bench.rs` by the
script, so both engines run the same text. One query needed a change for
ClickHouse:

- `window_top_products`: the inner `SELECT` lists `p.category, p.product_id,
  p.name, r.revenue`. Because `product_id` exists on both sides of the join,
  ClickHouse names those output columns `p.category`, `p.product_id` and so
  on, and the outer `SELECT` cannot find them. Each got an explicit alias
  (`p.category AS category`, ...). Nothing else changed.

The other eleven ran unmodified, including the correlated `NOT EXISTS`.

### Equivalence check

Before timing, every query's full result was exported from both engines as
CSV and compared row by row, in order, for both ClickHouse configurations
and both scales: 48 comparisons per run, including the 10- and 50-million-row
output of `full_sort`. Cells had to match exactly, or, for numbers, to within
a relative 10⁻⁶ (averages come back as a decimal from siltdb and a float from
ClickHouse). All comparisons passed in every run.

### Timing

- **What is timed:** execution inside the engine, without sending rows to a
  client. siltdb's `bench run` streams and counts result rows in process.
  ClickHouse ran each query with `FORMAT Null` over HTTP, and the time is the
  server's own `elapsed_ns` from the `X-ClickHouse-Summary` response header.
  That figure was checked against `system.query_log` and agrees.
- **Cold:** the first run of a query in a freshly started process, after the
  Linux page cache was dropped. Each query got its own fresh process: a new
  `siltdb` process, or a restarted ClickHouse server. Start-up work is not
  included for either engine (registering tables for siltdb, loading parts
  for ClickHouse).
- **Warm:** the median of the 15 runs that follow the cold one, back to back
  in the same process.
- **Reported numbers:** the whole procedure was run three times in a row.
  Each cell below is the median of the three runs.

Two details of the method matter for ClickHouse and were set in its favour
after measuring their effect:

- Runs are issued back to back over one connection. With a pause between
  runs (starting a new client process for each one is enough), ClickHouse's
  short queries measured several milliseconds slower: 9.8 ms instead of
  2.8 ms for `date_range_pruned`.
- Fifteen warm runs, not five. ClickHouse compiles expressions after a
  query's third execution and takes several runs to reach its steady state.

## Results

Latency cells are `cold / warm median`, in milliseconds.

### Scale 10 (10 million fact rows)

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet |
|---|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 55.6 / 31.7 | 53.5 / 21.8 | 61.6 / 30.1 |
| `date_range_pruned` | 1 | 6.2 / 3.4 | 13.1 / 2.8 | 14.9 / 2.6 |
| `group_by_low_card` | 4 | 43.0 / 25.5 | 47.0 / 18.9 | 55.1 / 27.2 |
| `group_by_high_card` | 1 | 143 / 102 | 139 / 84.3 | 135 / 87.8 |
| `top_customers` | 20 | 90.9 / 68.9 | 82.0 / 44.8 | 99.4 / 51.9 |
| `star_join_rollup` | 150 | 131 / 108 | 173 / 127 | 133 / 89.2 |
| `selective_dim_filters` | 12 | 50.8 / 31.9 | 62.7 / 25.0 | 85.7 / 50.3 |
| `count_distinct` | 12 | 191 / 167 | 121 / 87.2 | 156 / 109 |
| `window_top_products` | 30 | 107 / 81.0 | 99.1 / 59.3 | 102 / 60.5 |
| `window_moving_avg` | 1,096 | 32.5 / 21.7 | 40.6 / 17.2 | 39.2 / 17.6 |
| `anti_join_inactive` | 4 | 26.7 / 22.0 | 38.0 / 11.5 | 43.5 / 19.4 |
| `full_sort` | 10,000,000 | 522 / 512 | 564 / 479 | 561 / 473 |
| **sum** | | **1,400 / 1,175** | **1,433 / 979** | **1,487 / 1,018** |

### Scale 50 (50 million fact rows)

| Query | Rows | siltdb | ClickHouse MergeTree | ClickHouse Parquet |
|---|---:|---:|---:|---:|
| `scan_filter_agg` | 1 | 200 / 134 | 130 / 104 | 163 / 122 |
| `date_range_pruned` | 1 | 10.2 / 6.3 | 24.9 / 3.8 | 26.5 / 4.7 |
| `group_by_low_card` | 4 | 143 / 109 | 127 / 87.1 | 164 / 115 |
| `group_by_high_card` | 1 | 772 / 512 | 559 / 481 | 545 / 447 |
| `top_customers` | 20 | 424 / 398 | 262 / 200 | 330 / 204 |
| `star_join_rollup` | 150 | 490 / 522 | 576 / 619 | 500 / 430 |
| `selective_dim_filters` | 12 | 175 / 118 | 128 / 87.0 | 251 / 198 |
| `count_distinct` | 12 | 951 / 921 | 432 / 367 | 593 / 502 |
| `window_top_products` | 30 | 354 / 318 | 263 / 203 | 281 / 191 |
| `window_moving_avg` | 1,096 | 116 / 86.0 | 99.6 / 73.8 | 110 / 69.1 |
| `anti_join_inactive` | 4 | 85.4 / 69.1 | 86.6 / 33.7 | 126 / 82.2 |
| `full_sort` | 50,000,000 | 2,902 / 2,604 | 2,700 / 2,333 | 2,628 / 2,334 |
| **sum** | | **6,622 / 5,798** | **5,388 / 4,592** | **5,717 / 4,699** |

### Warm latency, siltdb relative to ClickHouse

siltdb's warm median divided by ClickHouse's. Above 1.0, ClickHouse is
faster; below, siltdb is.

| Query | vs MergeTree, scale 10 | vs MergeTree, scale 50 | vs Parquet, scale 10 | vs Parquet, scale 50 |
|---|---:|---:|---:|---:|
| `scan_filter_agg` | 1.45 | 1.29 | 1.05 | 1.10 |
| `date_range_pruned` | 1.24 | 1.66 | 1.30 | 1.35 |
| `group_by_low_card` | 1.35 | 1.26 | 0.94 | 0.96 |
| `group_by_high_card` | 1.21 | 1.07 | 1.16 | 1.15 |
| `top_customers` | 1.54 | 1.99 | 1.33 | 1.95 |
| `star_join_rollup` | 0.85 | 0.84 | 1.21 | 1.21 |
| `selective_dim_filters` | 1.27 | 1.36 | 0.63 | 0.60 |
| `count_distinct` | 1.91 | 2.51 | 1.53 | 1.83 |
| `window_top_products` | 1.37 | 1.57 | 1.34 | 1.66 |
| `window_moving_avg` | 1.27 | 1.17 | 1.23 | 1.24 |
| `anti_join_inactive` | 1.92 | 2.05 | 1.14 | 0.84 |
| `full_sort` | 1.07 | 1.12 | 1.08 | 1.12 |
| **sum of all twelve** | **1.20** | **1.26** | **1.15** | **1.23** |
| sum without `full_sort` | 1.33 | 1.41 | 1.22 | 1.35 |

`full_sort` accounts for 40% to 50% of every total and is close between the
engines, so the last row shows the other eleven on their own.

### Peak query memory, MiB

| Query | siltdb, 10 | MergeTree, 10 | Parquet, 10 | siltdb, 50 | MergeTree, 50 | Parquet, 50 |
|---|---:|---:|---:|---:|---:|---:|
| `scan_filter_agg` | 0 | 10 | 19 | 0 | 10 | 26 |
| `date_range_pruned` | 0 | 6 | 12 | 0 | 10 | 14 |
| `group_by_low_card` | 21 | 12 | 45 | 21 | 12 | 53 |
| `group_by_high_card` | 907 | 402 | 351 | 3,651 | 1,386 | 1,381 |
| `top_customers` | 96 | 286 | 437 | 515 | 900 | 1,503 |
| `star_join_rollup` | 40 | 79 | 144 | 31 | 86 | 167 |
| `selective_dim_filters` | 35 | 16 | 52 | 41 | 31 | 76 |
| `count_distinct` | 506 | 374 | 660 | 1,682 | 1,704 | 3,495 |
| `window_top_products` | 112 | 202 | 234 | 114 | 565 | 625 |
| `window_moving_avg` | 30 | 13 | 29 | 40 | 13 | 37 |
| `anti_join_inactive` | 43 | 54 | 128 | 314 | 217 | 504 |
| `full_sort` | 722 | 271 | 269 | 3,583 | 1,191 | 1,190 |

These are not measured the same way. siltdb's figure is the peak of its
query memory pool, which counts what operators reserve (hash tables, sort
buffers) and not scan buffers, which is why plain scans show 0. ClickHouse's
figure is `memory_usage`, which counts every allocation made for the query.
siltdb's numbers are therefore the lower bound of the two, and where they are
already higher (high-cardinality grouping, full sort) the real difference is
at least as large as shown.

### Storage and loading

| Scale | Parquet files | MergeTree on disk | `INSERT ... SELECT` | `OPTIMIZE ... FINAL` |
|---:|---:|---:|---:|---:|
| 10 | 214 MiB | 166 MiB | 0.9 s | 3.1 s |
| 50 | 1,075 MiB | 819 MiB | 3.1 s | 16.7 s |

Generating the Parquet files took 0.5 s and 2.2 s. siltdb has no load step:
it queries the files in place.

## Reading the results

**ClickHouse is faster overall, and the lead grows with data size.** Warm, in
total, siltdb takes 1.20 times as long as MergeTree at scale 10 and 1.26
times at scale 50. Leaving out the full sort, which is near parity and
dominates the totals, the figures are 1.33 and 1.41.

**Most of the gap is the engine, not the storage format.** ClickHouse reading
the very same Parquet files is nearly as fast as ClickHouse on MergeTree in
total (1,018 against 979 ms, and 4,699 against 4,592 ms), and still ahead of
siltdb on nine or ten of the twelve queries. Loading into MergeTree mainly
helps the
queries that filter or join selectively (`selective_dim_filters`,
`anti_join_inactive`, `scan_filter_agg`).

**Where ClickHouse is clearly ahead:**

- `count_distinct`: siltdb takes 1.9 to 2.5 times as long as MergeTree and
  1.5 to 1.8 times as long as ClickHouse over Parquet.
- `top_customers` (group by a 1M- or 5M-value key, then top 20): 1.3 to 2
  times.
- `window_top_products`: 1.3 to 1.7 times.
- `anti_join_inactive` against MergeTree: about 2 times.

**Where siltdb is ahead:**

- `star_join_rollup` against MergeTree, by about 15% at both scales. Against
  ClickHouse over Parquet the same query goes the other way, by about 20%.
- `selective_dim_filters` against ClickHouse over Parquet: ClickHouse takes
  about 1.6 times as long. Against MergeTree siltdb is 1.3 times slower.
- Cold starts of short queries: the first run of `date_range_pruned` takes 6
  to 10 ms in siltdb and 13 to 27 ms in ClickHouse, and at scale 10 the cold
  totals are level (1,400 against 1,433 and 1,487 ms). Once warm, ClickHouse
  is ahead on that query too.

**About level:** `full_sort`, `group_by_high_card` and, against Parquet,
`group_by_low_card` and `scan_filter_agg` are within 5% to 20%, which is
close to what separates one run from the next (see below).

**Memory:** for the two queries that hold the most state, siltdb reserves
far more: 3.6 GiB against 1.4 GiB for the high-cardinality grouping at scale
50, and 3.5 GiB against 1.2 GiB for the full sort. It reserves less for the
top-N and window queries.

## Caveats

- **One machine, virtualised.** A laptop-class Apple-silicon CPU with
  performance and efficiency cores, running Linux in a VM under macOS. The
  CPU set pins the engines to 8 of the VM's virtual CPUs, not to particular
  physical cores, so macOS decides which cores do the work. Server hardware
  on bare-metal Linux may rank the engines differently.
- **Run-to-run variation.** Across the three runs, 61 of the 72 warm cells
  agreed within 10% and 7 more within 20%. The remaining four, all ClickHouse
  at scale 50 and all in the first run, were 40% to 70% slower than in the
  other two runs (for example `count_distinct` over Parquet: 828, 502 and
  497 ms). Reporting the median of three runs keeps those out of the tables,
  but it was not established what caused them. Cold timings vary more: 28 of
  72 cells differed by more than 10% and 9 by more than 20%. Treat warm
  differences under about 15%, and cold differences under about 30%, as not
  established.
- **Small data.** 10 and 50 million rows, at most 1.1 GiB of Parquet. The
  data fits in the page cache many times over, and nothing here is bound by
  disk or network. The trend from scale 10 to 50 favours ClickHouse; what
  happens at billions of rows, or when data exceeds memory, was not measured.
- **"Cold" is mild.** A fresh process and an empty page cache on a fast
  local SSD. It says nothing about object storage, where siltdb's cache and
  ClickHouse's own remote-storage caches would decide the outcome.
- **Warm runs repeat one identical query.** Both engines benefit from caches
  that a varied workload would use less; ClickHouse's query condition cache
  is on by default and applies here.
- **Default configuration for both.** No settings were tuned, no ClickHouse
  projections, skipping indexes or alternative sorting keys were tried, and
  no siltdb options were changed. Someone expert in either engine could
  probably improve its numbers.
- **siltdb's own benchmark.** The schema, data distribution and queries were
  written by siltdb's authors alongside siltdb. It is not TPC-H, TPC-DS or
  ClickBench, and it may favour or disfavour either engine in ways a neutral
  suite would not. The synthetic data has uniform or simply skewed
  distributions.
- **One query at a time.** No concurrent load, no ingestion while querying.
- **No result transfer.** Serialising and sending rows to a client is
  excluded for both, which matters most for `full_sort`.
- **Timers are not identical.** siltdb is timed around planning and
  execution inside its own process. ClickHouse is timed by the server from
  receiving the query to finishing it. Both include parsing and planning;
  neither includes a network round trip.
- **Not covered at all:** loading speed beyond the one bulk insert, updates
  and deletes, replication, clustering, and the rest of what a production
  deployment needs. ClickHouse provides these; siltdb is a single-node engine
  without them.
- **A pre-release build.** siltdb 0.1.0 was built from a working tree, not a
  tagged release.

## Reproducing

```sh
scripts/compare-clickhouse.sh
```

The script builds the siltdb image, generates the data, loads ClickHouse,
checks that results match, times all three configurations and prints the
tables. It needs Docker, Python 3 and curl, takes about eleven minutes per
run on the machine above, and removes its containers and volumes when it
finishes. `SCALES`, `CPUSET`, `MEMORY`, `WARM_RUNS` and `CH_IMAGE` can be set
in the environment; the header of the script lists them all. Dropping the
page cache uses a privileged container and briefly slows other containers on
the same Docker host.

The tables in this document are the per-cell median of three consecutive
runs with the defaults.
