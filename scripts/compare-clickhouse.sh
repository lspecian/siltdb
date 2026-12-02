#!/usr/bin/env bash
#
# Compares siltdb with ClickHouse on siltdb's star-schema benchmark and prints
# tables like those in docs/benchmark-clickhouse.md (whose numbers are the
# median of three consecutive runs of this script).
#
# Both engines run in Docker containers with the same CPU set and memory
# limit, one at a time, over the same generated Parquet files. ClickHouse is
# measured twice: on native MergeTree tables loaded from those files, and
# reading the Parquet files directly. Before anything is timed, every query's
# result is compared between the engines; a mismatch stops the run.
#
# Requirements: docker, python3, curl, and about 1.5 GiB of free disk per 10
# scale units: the data sits in Docker volumes and the exported results under
# OUT, and both are removed once they have served their purpose.
#
# Usage: scripts/compare-clickhouse.sh
# Environment (defaults in parentheses):
#   SCALES      benchmark scales to run; 1 = 1M fact rows ("10 50")
#   CPUSET      CPUs both engines are pinned to ("0-7")
#   MEMORY      memory limit of both containers ("16g")
#   WARM_RUNS   timed runs after the cold one; the median is reported (15).
#               ClickHouse needs several runs of a query to reach its steady
#               state (it compiles expressions after the third), so fewer
#               than about ten understates it.
#   CH_IMAGE    ClickHouse image (clickhouse/clickhouse-server:26.11)
#   SILT_IMAGE  siltdb image tag to build and run (siltdb:bench)
#   SKIP_BUILD  set to 1 to reuse an existing SILT_IMAGE
#   OUT         directory for query files, result exports and timings
#               (target/compare-clickhouse)
#   CH_PORT     host port for ClickHouse's HTTP interface, bound to
#               127.0.0.1 only (18123)
#   KEEP_DATA   set to 1 to keep the Docker volumes and the exported results

set -euo pipefail

REPO="${REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
SCALES="${SCALES:-10 50}"
CPUSET="${CPUSET:-0-7}"
MEMORY="${MEMORY:-16g}"
WARM_RUNS="${WARM_RUNS:-15}"
CH_IMAGE="${CH_IMAGE:-clickhouse/clickhouse-server:26.11}"
SILT_IMAGE="${SILT_IMAGE:-siltdb:bench}"
OUT="${OUT:-$REPO/target/compare-clickhouse}"
CH_PORT="${CH_PORT:-18123}"

PREFIX="siltdb-compare"
CH_CONTAINER="$PREFIX-clickhouse"
CH_URL="http://127.0.0.1:$CH_PORT"
LIMITS=(--cpuset-cpus "$CPUSET" --memory "$MEMORY")
TABLES="sales customers products stores dates"

for tool in docker python3 curl; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; exit 1; }
done

log() { printf '\n== %s\n' "$*" >&2; }

cleanup() {
    docker rm -f "$CH_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
RESULTS="$OUT/timings.tsv"
LOADS="$OUT/loads.tsv"
: >"$RESULTS"
: >"$LOADS"

# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

# The suite is read out of src/bench.rs, so this script always times the same
# SQL that `siltdb bench run` executes.
log "extracting the query suite from src/bench.rs"
mkdir -p "$OUT/queries/siltdb" "$OUT/queries/clickhouse"
python3 - "$REPO/src/bench.rs" "$OUT/queries/siltdb" <<'PY'
import pathlib, re, sys

source = pathlib.Path(sys.argv[1]).read_text()
block = source[source.index("pub const QUERIES"):]
block = block[: block.index("\n];")]
pattern = re.compile(r'name:\s*"([^"]+)",\s*description:\s*"[^"]*",\s*sql:\s*"([^"]*)"')
queries = pattern.findall(block)
if not queries:
    sys.exit("no queries found in src/bench.rs")
for name, sql in queries:
    pathlib.Path(sys.argv[2], f"{name}.sql").write_text(" ".join(sql.split()) + "\n")
pathlib.Path(sys.argv[2], "ORDER").write_text("\n".join(name for name, _ in queries) + "\n")
print(f"{len(queries)} queries", file=sys.stderr)
PY
QUERIES="$(cat "$OUT/queries/siltdb/ORDER")"

# ClickHouse runs the same text unless a translation is listed here.
for name in $QUERIES; do
    cp "$OUT/queries/siltdb/$name.sql" "$OUT/queries/clickhouse/$name.sql"
done
# window_top_products: ClickHouse names the inner columns `p.category`,
# `p.product_id`, ... because `product_id` exists on both sides of the join,
# so the outer SELECT cannot find them. The inner columns get explicit
# aliases; nothing else changes.
cat >"$OUT/queries/clickhouse/window_top_products.sql" <<'SQL'
SELECT category, product_id, name, revenue, category_rank FROM (SELECT p.category AS category, p.product_id AS product_id, p.name AS name, r.revenue AS revenue, rank() OVER (PARTITION BY p.category ORDER BY r.revenue DESC, p.product_id) AS category_rank FROM (SELECT product_id, sum(amount) AS revenue FROM sales GROUP BY product_id) r JOIN products p ON p.product_id = r.product_id) WHERE category_rank <= 3 ORDER BY category, category_rank
SQL

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

silt() {
    docker run --rm --user root "${LIMITS[@]}" "$@"
}

# Empties the Linux page cache of the Docker host, so a cold run really reads
# from disk. Affects every container on the host, but only their speed.
drop_page_cache() {
    docker run --rm --privileged --user root --entrypoint sh "$SILT_IMAGE" \
        -c 'sync; echo 3 > /proc/sys/vm/drop_caches'
}

ch_wait() {
    local attempt
    for attempt in $(seq 1 120); do
        if [ "$(curl -s "$CH_URL/ping" 2>/dev/null)" = "Ok." ]; then
            return 0
        fi
        sleep 0.5
    done
    echo "ClickHouse did not become ready" >&2
    docker logs --tail 30 "$CH_CONTAINER" >&2
    return 1
}

# ch_sql <database> <sql>: runs a statement and prints its output.
ch_sql() {
    curl -sS --fail-with-body "$CH_URL/?database=$1" --data-binary "$2"
}

# ch_summary <database> <sql>: runs a statement, discarding its rows, and
# prints the server's own summary of it: elapsed_ns, memory_usage, result_rows.
ch_summary() {
    local headers
    headers="$(curl -sS --fail-with-body -o /dev/null -D - \
        "$CH_URL/?database=$1&wait_end_of_query=1" --data-binary "$2")"
    printf '%s' "$headers" | python3 -c '
import json, sys
for line in sys.stdin:
    if line.lower().startswith("x-clickhouse-summary:"):
        summary = json.loads(line.split(":", 1)[1])
        print(summary["elapsed_ns"], summary["memory_usage"], summary["result_rows"])
        break
else:
    sys.exit("no X-ClickHouse-Summary header in the response")
'
}

# ch_time <database> <sql-file> <runs>: runs a query repeatedly over one
# connection, discarding its rows, and prints the server's elapsed_ns,
# memory_usage and result_rows for each run.
#
# The runs are back to back, like the loop inside `siltdb bench run`. With a
# pause between them (a new client process per run is enough) ClickHouse's
# threads go to sleep and short queries measure several milliseconds slower.
ch_time() {
    python3 - "$CH_PORT" "$@" <<'PY'
import http.client, json, sys

port, database, sql_path, runs = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
body = (open(sql_path).read().strip() + " FORMAT Null").encode()
connection = http.client.HTTPConnection("127.0.0.1", int(port), timeout=3600)
for _ in range(runs):
    connection.request("POST", f"/?database={database}&wait_end_of_query=1", body=body)
    response = connection.getresponse()
    text = response.read()
    if response.status != 200:
        sys.exit(f"ClickHouse returned HTTP {response.status}: {text.decode(errors='replace')}")
    summary = json.loads(response.getheader("X-ClickHouse-Summary"))
    print(summary["elapsed_ns"], summary["memory_usage"], summary["result_rows"])
PY
}

ch_start() { # <scale>
    docker run -d --name "$CH_CONTAINER" "${LIMITS[@]}" \
        --ulimit nofile=262144:262144 \
        -p "127.0.0.1:$CH_PORT:8123" \
        -e CLICKHOUSE_SKIP_USER_SETUP=1 -e CLICKHOUSE_DO_NOT_CHOWN=1 \
        -v "$PREFIX-clickhouse-$1:/var/lib/clickhouse" \
        -v "$PREFIX-data-$1:/var/lib/clickhouse/user_files/data:ro" \
        "$CH_IMAGE" >/dev/null
    ch_wait
}

# A fresh server process with nothing in the page cache.
ch_restart_cold() {
    docker stop "$CH_CONTAINER" >/dev/null
    drop_page_cache
    docker start "$CH_CONTAINER" >/dev/null
    ch_wait
}

# compare_results <name> <siltdb.csv> <clickhouse.csv>
compare_results() {
    python3 - "$@" <<'PY'
import csv, itertools, sys
from decimal import Decimal, InvalidOperation

name, left_path, right_path = sys.argv[1:4]

def number(text):
    try:
        return Decimal(text)
    except InvalidOperation:
        return None

def same(left, right):
    if left == right:
        return True
    a, b = number(left), number(right)
    if a is None or b is None:
        return False
    # Averages come back as a decimal from one engine and a float from the
    # other; everything else is exact.
    return abs(a - b) <= Decimal("1e-6") * max(Decimal(1), abs(a), abs(b))

rows = 0
with open(left_path, newline="") as left, open(right_path, newline="") as right:
    left_rows, right_rows = csv.reader(left), csv.reader(right)
    next(left_rows), next(right_rows)  # column names differ in spelling only
    for a, b in itertools.zip_longest(left_rows, right_rows):
        rows += 1
        if a is None or b is None:
            sys.exit(f"{name}: the engines returned a different number of rows (differs at row {rows})")
        if len(a) != len(b) or not all(same(x, y) for x, y in zip(a, b)):
            sys.exit(f"{name}: row {rows} differs\n  siltdb:     {a}\n  clickhouse: {b}")
print(f"  {name}: {rows} rows identical", file=sys.stderr)
PY
}

# ---------------------------------------------------------------------------
# One scale
# ---------------------------------------------------------------------------

run_scale() {
    local scale="$1" name mode database table
    local data_volume="$PREFIX-data-$scale" ch_volume="$PREFIX-clickhouse-$scale"
    local exports="$OUT/results/$scale"
    mkdir -p "$exports/siltdb" "$exports/clickhouse-mergetree" "$exports/clickhouse-parquet"

    log "scale $scale: generating the dataset"
    docker volume rm "$data_volume" "$ch_volume" >/dev/null 2>&1 || true
    silt -v "$data_volume:/data" "$SILT_IMAGE" bench generate --dir /data/bench --scale "$scale" >&2
    local parquet_bytes
    parquet_bytes="$(silt -v "$data_volume:/data:ro" --entrypoint sh "$SILT_IMAGE" \
        -c 'du -sb /data/bench | cut -f1')"

    log "scale $scale: exporting siltdb's results"
    : >"$exports/export.sql"
    for name in $QUERIES; do
        printf "COPY (%s) TO '/out/siltdb/%s.csv' STORED AS CSV;\n" \
            "$(cat "$OUT/queries/siltdb/$name.sql")" "$name" >>"$exports/export.sql"
    done
    silt -v "$data_volume:/data:ro" -v "$exports:/out" "$SILT_IMAGE" query \
        -t sales=/data/bench/sales \
        -t customers=/data/bench/customers.parquet \
        -t products=/data/bench/products.parquet \
        -t stores=/data/bench/stores.parquet \
        -t dates=/data/bench/dates.parquet \
        -f /out/export.sql >"$exports/export.log" 2>&1 ||
        { cat "$exports/export.log" >&2; return 1; }

    log "scale $scale: loading ClickHouse"
    ch_start "$scale"
    ch_sql default "CREATE DATABASE pq" >/dev/null
    ch_sql default "CREATE DATABASE mt" >/dev/null
    # The Parquet files as they are.
    ch_sql pq "CREATE TABLE sales ENGINE = File(Parquet, 'data/bench/sales/*.parquet')"
    for table in customers products stores dates; do
        ch_sql pq "CREATE TABLE $table ENGINE = File(Parquet, 'data/bench/$table.parquet')"
    done
    # Native tables: the same column types, low-cardinality strings
    # dictionary-encoded, the fact table ordered by date first.
    ch_sql mt "CREATE TABLE sales (
            sale_id Int64, date_key Int32, customer_id Int64, product_id Int64,
            store_id Int64, quantity Int32, unit_price Decimal(10, 2),
            discount_pct Int32, amount Decimal(12, 2),
            payment_method LowCardinality(String))
        ENGINE = MergeTree ORDER BY (date_key, store_id, product_id, customer_id)"
    ch_sql mt "CREATE TABLE customers (
            customer_id Int64, name String, segment LowCardinality(String),
            country LowCardinality(String), region LowCardinality(String),
            signup_year Int32)
        ENGINE = MergeTree ORDER BY customer_id"
    ch_sql mt "CREATE TABLE products (
            product_id Int64, name String, category LowCardinality(String),
            subcategory LowCardinality(String), brand LowCardinality(String),
            unit_price Decimal(10, 2))
        ENGINE = MergeTree ORDER BY product_id"
    ch_sql mt "CREATE TABLE stores (
            store_id Int64, name String, country LowCardinality(String),
            region LowCardinality(String), format LowCardinality(String),
            opened_year Int32)
        ENGINE = MergeTree ORDER BY store_id"
    ch_sql mt "CREATE TABLE dates (
            date_key Int32, date Date32, year Int32, quarter Int32, month Int32,
            day Int32, day_of_week Int32, is_weekend Bool)
        ENGINE = MergeTree ORDER BY date_key"
    local insert_ns=0 optimize_ns=0 summary elapsed _rest
    for table in $TABLES; do
        summary="$(ch_summary mt "INSERT INTO $table SELECT * FROM pq.$table")"
        read -r elapsed _rest <<<"$summary"
        insert_ns=$((insert_ns + elapsed))
        summary="$(ch_summary mt "OPTIMIZE TABLE $table FINAL")"
        read -r elapsed _rest <<<"$summary"
        optimize_ns=$((optimize_ns + elapsed))
    done
    local parts mergetree_bytes mergetree_parts
    parts="$(ch_sql system \
        "SELECT sum(bytes_on_disk), count() FROM parts WHERE database = 'mt' AND active FORMAT TSV")"
    read -r mergetree_bytes mergetree_parts <<<"$parts"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$scale" "$parquet_bytes" "$mergetree_bytes" \
        "$mergetree_parts" "$insert_ns" "$optimize_ns" >>"$LOADS"

    log "scale $scale: checking that both engines return the same results"
    for mode in mergetree parquet; do
        database=mt
        [ "$mode" = parquet ] && database=pq
        for name in $QUERIES; do
            curl -sS --fail-with-body -o "$exports/clickhouse-$mode/$name.csv" \
                "$CH_URL/?database=$database&default_format=CSVWithNames&output_format_decimal_trailing_zeros=1" \
                --data-binary @"$OUT/queries/clickhouse/$name.sql"
            compare_results "$name ($mode)" "$exports/siltdb/$name.csv" "$exports/clickhouse-$mode/$name.csv"
        done
    done
    docker stop "$CH_CONTAINER" >/dev/null
    if [ "${KEEP_DATA:-0}" != 1 ]; then
        rm -rf "$exports"
    fi

    log "scale $scale: timing siltdb"
    for name in $QUERIES; do
        drop_page_cache
        # Columns: query, cold ms, min ms, median ms, rows, pool peak, "MiB", ...
        silt -v "$data_volume:/data:ro" "$SILT_IMAGE" bench run --dir /data/bench \
            --iterations "$((WARM_RUNS + 1))" --query "$name" |
            awk -v scale="$scale" -v name="$name" '$1 == name {
                printf "%s\tsiltdb\t%s\t%s\t%s\t%s\t%s\t%.0f\n",
                    scale, name, $2, $4, $3, $5, $6 * 1048576
            }' | tee -a "$RESULTS" >&2
        # Guards against a change in the report's layout going unnoticed.
        grep -q "^$scale	siltdb	$name	" "$RESULTS" ||
            { echo "could not read siltdb's timing for $name" >&2; return 1; }
    done

    for mode in mergetree parquet; do
        log "scale $scale: timing ClickHouse ($mode)"
        database=mt
        [ "$mode" = parquet ] && database=pq
        for name in $QUERIES; do
            ch_restart_cold
            local runs
            runs="$(ch_time "$database" "$OUT/queries/clickhouse/$name.sql" "$((WARM_RUNS + 1))")"
            printf '%s\n' "$runs" | python3 -c '
import statistics, sys
scale, mode, name = sys.argv[1:4]
runs = [tuple(int(v) for v in line.split()) for line in sys.stdin if line.strip()]
cold, warm = runs[0], runs[1:]
warm_ms = [elapsed / 1e6 for elapsed, _, _ in warm]
print("\t".join([
    scale, f"clickhouse-{mode}", name,
    f"{cold[0] / 1e6:.2f}", f"{statistics.median(warm_ms):.2f}", f"{min(warm_ms):.2f}",
    str(cold[2]), str(max(memory for _, memory, _ in runs)),
]))' "$scale" "$mode" "$name" | tee -a "$RESULTS" >&2
        done
    done
    docker rm -f "$CH_CONTAINER" >/dev/null

    if [ "${KEEP_DATA:-0}" != 1 ]; then
        docker volume rm "$data_volume" "$ch_volume" >/dev/null
    fi
}

# ---------------------------------------------------------------------------
# Run
# ---------------------------------------------------------------------------

if [ "${SKIP_BUILD:-0}" != 1 ]; then
    log "building $SILT_IMAGE"
    docker build -t "$SILT_IMAGE" "$REPO" >&2
fi
docker image inspect "$CH_IMAGE" >/dev/null 2>&1 || docker pull "$CH_IMAGE" >&2

cleanup
for scale in $SCALES; do
    run_scale "$scale"
done

log "results (also in $RESULTS and $LOADS)"
python3 - "$RESULTS" "$LOADS" "$WARM_RUNS" <<'PY'
import collections, sys

results_path, loads_path, warm_runs = sys.argv[1:4]
engines = ["siltdb", "clickhouse-mergetree", "clickhouse-parquet"]
titles = {"siltdb": "siltdb", "clickhouse-mergetree": "ClickHouse MergeTree",
          "clickhouse-parquet": "ClickHouse Parquet"}

timings = collections.defaultdict(dict)   # scale -> (query, engine) -> fields
order = collections.defaultdict(list)
for line in open(results_path):
    scale, engine, query, cold, median, low, rows, memory = line.rstrip("\n").split("\t")
    if query not in order[scale]:
        order[scale].append(query)
    timings[scale][query, engine] = {
        "cold": float(cold), "median": float(median), "rows": int(rows), "memory": int(memory)}

def mib(value):
    return f"{value / 1048576:,.0f}"

def ms(value):
    return f"{value:,.1f}" if value < 100 else f"{value:,.0f}"

for scale in timings:
    cells = timings[scale]
    for mismatch in [q for q in order[scale]
                     if len({cells[q, e]["rows"] for e in engines if (q, e) in cells}) > 1]:
        sys.exit(f"scale {scale}: {mismatch} returned different row counts while being timed")

    print(f"\n### Scale {scale}: latency in ms (cold / median of {warm_runs} warm)\n")
    print("| Query | Rows | " + " | ".join(titles[e] for e in engines) + " |")
    print("|---|---:|" + "---:|" * len(engines))
    totals = {e: [0.0, 0.0] for e in engines}
    for query in order[scale]:
        row = [f"`{query}`", f"{cells[query, 'siltdb']['rows']:,}"]
        for engine in engines:
            cell = cells[query, engine]
            totals[engine][0] += cell["cold"]
            totals[engine][1] += cell["median"]
            row.append(f"{ms(cell['cold'])} / {ms(cell['median'])}")
        print("| " + " | ".join(row) + " |")
    print("| **sum** | | " + " | ".join(
        f"**{ms(totals[e][0])} / {ms(totals[e][1])}**" for e in engines) + " |")

    print(f"\n### Scale {scale}: peak query memory in MiB\n")
    print("| Query | " + " | ".join(titles[e] for e in engines) + " |")
    print("|---|" + "---:|" * len(engines))
    for query in order[scale]:
        print(f"| `{query}` | " + " | ".join(mib(cells[query, e]["memory"]) for e in engines) + " |")

print("\n### Storage and load\n")
print("| Scale | Parquet files | MergeTree on disk | MergeTree parts | INSERT | OPTIMIZE FINAL |")
print("|---:|---:|---:|---:|---:|---:|")
for line in open(loads_path):
    scale, parquet, mergetree, parts, insert_ns, optimize_ns = line.split("\t")
    print(f"| {scale} | {mib(int(parquet))} MiB | {mib(int(mergetree))} MiB | {parts} | "
          f"{int(insert_ns) / 1e9:.1f} s | {int(optimize_ns) / 1e9:.1f} s |")
PY
