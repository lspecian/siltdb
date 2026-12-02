#!/usr/bin/env bash
#
# Compares siltdb with ClickHouse, DuckDB and Trino on siltdb's star-schema
# benchmark and prints tables like those in docs/benchmark-comparison.md
# (whose numbers are the median of three consecutive runs of this script).
#
# Every engine runs in a Docker container with the same CPU set and memory
# limit, one at a time, over the same generated Parquet files:
#
#   siltdb                 the Parquet files
#   clickhouse-mergetree   native MergeTree tables loaded from the files
#   clickhouse-parquet     the Parquet files (File engine)
#   duckdb-native          a native DuckDB database loaded from the files
#   duckdb-parquet         the Parquet files (views over read_parquet)
#   trino                  the Parquet files (Hive connector, file metastore)
#
# Before anything is timed, every query's full result is compared with
# siltdb's on each engine; a mismatch stops the run.
#
# Requirements: docker, python3, curl, and about 3 GiB of free disk per 10
# scale units: the data sits in Docker volumes and the exported results under
# OUT, and both are removed once they have served their purpose.
#
# Usage: scripts/compare-engines.sh
# Environment (defaults in parentheses):
#   ENGINES      engines to measure ("siltdb clickhouse duckdb trino"). siltdb's
#                results are always exported, as the reference the others are
#                checked against.
#   SCALES       benchmark scales to run; 1 = 1M fact rows ("10 50")
#   CPUSET       CPUs every engine is pinned to ("0-7")
#   MEMORY       memory limit of every container ("16g")
#   WARM_RUNS    timed runs after the cold one; the median is reported (15).
#                ClickHouse compiles expressions after a query's third run, so
#                fewer than about ten understates it.
#   SILT_IMAGE   siltdb image tag to build and run (siltdb:bench)
#   SKIP_BUILD   set to 1 to reuse an existing SILT_IMAGE
#   CH_IMAGE     ClickHouse image (clickhouse/clickhouse-server:26.11)
#   DUCK_IMAGE   DuckDB image (duckdb/duckdb:2.0.1)
#   DUCK_THREADS, DUCK_MEMORY
#                DuckDB's thread count and memory limit, which should match
#                CPUSET and 80% of MEMORY (8, 12.8GiB)
#   TRINO_IMAGE  Trino image (trinodb/trino:484). Its JVM heap is the image's
#                default, 80% of MEMORY.
#   TRINO_WARMUP runs of every query on the long-lived Trino server before its
#                warm runs are timed (15); see trino_scale
#   TRINO_DISCARD
#                queries Trino runs through EXPLAIN ANALYZE, which discards
#                the rows on the server ("full_sort"). The others return at
#                most a few thousand rows and are run as they are, because
#                EXPLAIN ANALYZE adds about 100 ms to every Trino query.
#   CH_PORT, TRINO_PORT
#                host ports, bound to 127.0.0.1 only (18123, 18080)
#   OUT          directory for query files, result exports and timings
#                (target/compare-engines)
#   KEEP_DATA    set to 1 to keep the Docker volumes and the exported results

set -euo pipefail

REPO="${REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
ENGINES="${ENGINES:-siltdb clickhouse duckdb trino}"
SCALES="${SCALES:-10 50}"
CPUSET="${CPUSET:-0-7}"
MEMORY="${MEMORY:-16g}"
WARM_RUNS="${WARM_RUNS:-15}"
SILT_IMAGE="${SILT_IMAGE:-siltdb:bench}"
CH_IMAGE="${CH_IMAGE:-clickhouse/clickhouse-server:26.11}"
DUCK_IMAGE="${DUCK_IMAGE:-duckdb/duckdb:2.0.1}"
DUCK_THREADS="${DUCK_THREADS:-8}"
DUCK_MEMORY="${DUCK_MEMORY:-12.8GiB}"
TRINO_IMAGE="${TRINO_IMAGE:-trinodb/trino:484}"
TRINO_DISCARD="${TRINO_DISCARD:-full_sort}"
TRINO_WARMUP="${TRINO_WARMUP:-15}"
CH_PORT="${CH_PORT:-18123}"
TRINO_PORT="${TRINO_PORT:-18080}"
OUT="${OUT:-$REPO/target/compare-engines}"

PREFIX="siltdb-compare"
CH_CONTAINER="$PREFIX-clickhouse"
TRINO_CONTAINER="$PREFIX-trino"
CH_URL="http://127.0.0.1:$CH_PORT"
LIMITS=(--cpuset-cpus "$CPUSET" --memory "$MEMORY")
TABLES="sales customers products stores dates"
# Results with more rows than this get DuckDB's second, collecting timing.
LARGE_RESULT_ROWS=100000
DIMENSIONS="customers products stores dates"
RUNS=$((WARM_RUNS + 1))

for tool in docker python3 curl; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; exit 1; }
done

log() { printf '\n== %s\n' "$*" >&2; }

selected() { case " $ENGINES " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

cleanup() {
    docker rm -f "$CH_CONTAINER" "$TRINO_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
RESULTS="$OUT/timings.tsv"
LOADS="$OUT/loads.tsv"
COLLECTED="$OUT/collected.tsv"
: >"$RESULTS"
: >"$LOADS"
: >"$COLLECTED"

# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

# The suite is read out of src/bench.rs, so this script always times the same
# SQL that `siltdb bench run` executes.
log "extracting the query suite from src/bench.rs"
for dialect in siltdb clickhouse duckdb trino; do
    mkdir -p "$OUT/queries/$dialect"
done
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

# Every engine runs siltdb's text unless a translation is listed below.
for dialect in clickhouse duckdb trino; do
    for name in $QUERIES; do
        cp "$OUT/queries/siltdb/$name.sql" "$OUT/queries/$dialect/$name.sql"
    done
done

# translate <dialect> <query> <text> <replacement>: rewrites one query for
# one engine, failing if the text it expects is no longer there.
translate() {
    python3 - "$OUT/queries/$1/$2.sql" "$3" "$4" <<'PY'
import pathlib, sys
path, old, new = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
sql = path.read_text()
if old not in sql:
    sys.exit(f"{path}: expected to find `{old}`; has the query changed?")
path.write_text(sql.replace(old, new))
PY
}

# ClickHouse, window_top_products: it names the inner columns `p.category`,
# `p.product_id`, ... because `product_id` exists on both sides of the join,
# so the outer SELECT cannot find them. The inner columns get explicit
# aliases; nothing else changes.
translate clickhouse window_top_products \
    "SELECT p.category, p.product_id, p.name, r.revenue," \
    "SELECT p.category AS category, p.product_id AS product_id, p.name AS name, r.revenue AS revenue,"

# Trino: avg() of a decimal is rounded to the decimal's own scale (two
# digits here), where the other engines return six digits or a double. The
# averaged value is cast to double so the results agree to the tolerance of
# the comparison; the sums stay decimal.
translate trino group_by_low_card "avg(amount)" "avg(CAST(amount AS double))"
translate trino window_moving_avg "avg(revenue)" "avg(CAST(revenue AS double))"

# ---------------------------------------------------------------------------
# Shared helpers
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

# compare_results <label> <reference.csv> <other.csv>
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
    # Averages come back as a decimal from one engine and a float from
    # another; everything else is exact.
    return abs(a - b) <= Decimal("1e-6") * max(Decimal(1), abs(a), abs(b))

rows = 0
with open(left_path, newline="") as left, open(right_path, newline="") as right:
    left_rows, right_rows = csv.reader(left), csv.reader(right)
    next(left_rows), next(right_rows)  # column names differ in spelling only
    for a, b in itertools.zip_longest(left_rows, right_rows):
        rows += 1
        if a is None or b is None:
            sys.exit(f"{name}: the engines returned a different number of rows (differs at row {rows})")
        if a != b and (len(a) != len(b) or not all(same(x, y) for x, y in zip(a, b))):
            sys.exit(f"{name}: row {rows} differs\n  siltdb: {a}\n  other:  {b}")
print(f"  {name}: {rows} rows identical", file=sys.stderr)
PY
}

# record <scale> <engine> <query> <rows>: reads one "elapsed_ns memory_bytes"
# line per run from stdin, the cold run first, and appends the timing row.
record() {
    python3 -c '
import statistics, sys
scale, engine, name, rows = sys.argv[1:5]
runs = [tuple(int(float(v)) for v in line.split()) for line in sys.stdin if line.strip()]
if len(runs) < 2:
    sys.exit(f"{engine} {name}: expected a cold run and warm runs, got {len(runs)}")
cold, warm = runs[0], [elapsed / 1e6 for elapsed, _ in runs[1:]]
print("\t".join([
    scale, engine, name,
    f"{cold[0] / 1e6:.2f}", f"{statistics.median(warm):.2f}", f"{min(warm):.2f}",
    rows, str(max(memory for _, memory in runs)),
]))' "$@" | tee -a "$RESULTS" >&2
}

# rows_of <csv>: data rows in an exported result (one line each, after the
# header).
rows_of() {
    echo $(($(wc -l <"$1") - 1))
}

# ---------------------------------------------------------------------------
# ClickHouse
# ---------------------------------------------------------------------------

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
# prints the server's own elapsed_ns for it.
ch_summary() {
    local headers
    headers="$(curl -sS --fail-with-body -o /dev/null -D - \
        "$CH_URL/?database=$1&wait_end_of_query=1" --data-binary "$2")"
    printf '%s' "$headers" | python3 -c '
import json, sys
for line in sys.stdin:
    if line.lower().startswith("x-clickhouse-summary:"):
        print(json.loads(line.split(":", 1)[1])["elapsed_ns"])
        break
else:
    sys.exit("no X-ClickHouse-Summary header in the response")
'
}

# ch_time <database> <sql-file> <runs>: runs a query repeatedly over one
# connection, discarding its rows, and prints the server's elapsed_ns and
# memory_usage for each run.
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
    print(summary["elapsed_ns"], summary["memory_usage"])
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

clickhouse_scale() { # <scale> <exports>
    local scale="$1" exports="$2" name mode database table
    docker volume rm "$PREFIX-clickhouse-$scale" >/dev/null 2>&1 || true

    log "scale $scale: loading ClickHouse"
    ch_start "$scale"
    ch_sql default "CREATE DATABASE pq" >/dev/null
    ch_sql default "CREATE DATABASE mt" >/dev/null
    # The Parquet files as they are.
    ch_sql pq "CREATE TABLE sales ENGINE = File(Parquet, 'data/bench/sales/*.parquet')"
    for table in $DIMENSIONS; do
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
    local insert_ns=0 optimize_ns=0 elapsed
    for table in $TABLES; do
        elapsed="$(ch_summary mt "INSERT INTO $table SELECT * FROM pq.$table")"
        insert_ns=$((insert_ns + elapsed))
        elapsed="$(ch_summary mt "OPTIMIZE TABLE $table FINAL")"
        optimize_ns=$((optimize_ns + elapsed))
    done
    local mergetree_bytes
    mergetree_bytes="$(ch_sql system \
        "SELECT sum(bytes_on_disk) FROM parts WHERE database = 'mt' AND active FORMAT TSV")"
    printf '%s\tclickhouse-mergetree\t%s\t%s\t%s\n' "$scale" "$mergetree_bytes" \
        "$insert_ns" "INSERT ... SELECT from the Parquet files" >>"$LOADS"
    printf '%s\tclickhouse-mergetree\t\t%s\t%s\n' "$scale" "$optimize_ns" \
        "OPTIMIZE TABLE ... FINAL" >>"$LOADS"

    log "scale $scale: checking ClickHouse's results against siltdb's"
    for mode in mergetree parquet; do
        database=mt
        [ "$mode" = parquet ] && database=pq
        mkdir -p "$exports/clickhouse-$mode"
        for name in $QUERIES; do
            curl -sS --fail-with-body -o "$exports/clickhouse-$mode/$name.csv" \
                "$CH_URL/?database=$database&default_format=CSVWithNames&output_format_decimal_trailing_zeros=1" \
                --data-binary @"$OUT/queries/clickhouse/$name.sql"
            compare_results "$name (clickhouse-$mode)" \
                "$exports/siltdb/$name.csv" "$exports/clickhouse-$mode/$name.csv"
        done
        rm -rf "$exports/clickhouse-$mode"
    done

    for mode in mergetree parquet; do
        log "scale $scale: timing ClickHouse ($mode)"
        database=mt
        [ "$mode" = parquet ] && database=pq
        for name in $QUERIES; do
            ch_restart_cold
            ch_time "$database" "$OUT/queries/clickhouse/$name.sql" "$RUNS" |
                record "$scale" "clickhouse-$mode" "$name" "$(cat "$exports/rows/$name")"
        done
    done
    docker rm -f "$CH_CONTAINER" >/dev/null
    if [ "${KEEP_DATA:-0}" != 1 ]; then
        docker volume rm "$PREFIX-clickhouse-$scale" >/dev/null
    fi
}

# ---------------------------------------------------------------------------
# DuckDB
# ---------------------------------------------------------------------------

# duck <docker options...> -- <duckdb arguments...>: runs the DuckDB shell on
# the script given on stdin.
duck() {
    local options=()
    while [ "$1" != "--" ]; do
        options+=("$1")
        shift
    done
    shift
    docker run --rm -i "${LIMITS[@]}" "${options[@]}" "$DUCK_IMAGE" duckdb "$@"
}

duck_settings() {
    printf "SET threads = %s;\nSET memory_limit = '%s';\n" "$DUCK_THREADS" "$DUCK_MEMORY"
}

# Views that read the Parquet files in place.
duck_views() {
    local table
    printf "CREATE VIEW sales AS SELECT * FROM read_parquet('/data/bench/sales/*.parquet');\n"
    for table in $DIMENSIONS; do
        printf "CREATE VIEW %s AS SELECT * FROM read_parquet('/data/bench/%s.parquet');\n" \
            "$table" "$table"
    done
}

# duck_profiles <file>: prints "elapsed_ns memory_bytes" for each JSON profile
# in a file of concatenated EXPLAIN ANALYZE outputs.
duck_profiles() {
    python3 - "$1" <<'PY'
import json, sys

text = open(sys.argv[1]).read()
decoder, position = json.JSONDecoder(), 0
while (start := text.find("{", position)) != -1:
    profile, position = decoder.raw_decode(text, start)
    print(round(profile["query"]["total_time"] * 1e9), profile["system"]["peak_buffer_memory"])
PY
}

duckdb_scale() { # <scale> <exports>
    local scale="$1" exports="$2" name mode table
    local database_volume="$PREFIX-duckdb-$scale" work="$OUT/duckdb"
    docker volume rm "$database_volume" >/dev/null 2>&1 || true
    rm -rf "$work"
    mkdir -p "$work"

    log "scale $scale: loading DuckDB"
    {
        duck_settings
        printf "SET enable_profiling = 'json';\n"
        printf "SET profiling_output = '/work/load-sales.json';\n"
        printf "CREATE TABLE sales AS SELECT * FROM read_parquet('/data/bench/sales/*.parquet');\n"
        for table in $DIMENSIONS; do
            printf "SET profiling_output = '/work/load-%s.json';\n" "$table"
            printf "CREATE TABLE %s AS SELECT * FROM read_parquet('/data/bench/%s.parquet');\n" \
                "$table" "$table"
        done
        printf "SET profiling_output = '/work/load-checkpoint.json';\nCHECKPOINT;\n"
    } | duck -v "$PREFIX-data-$scale:/data:ro" -v "$database_volume:/db" -v "$work:/work" \
        -- /db/bench.duckdb >/dev/null
    local load_ns database_bytes
    load_ns="$(python3 -c '
import glob, json, sys
print(round(sum(json.load(open(path))["query"]["total_time"] for path in glob.glob(sys.argv[1] + "/load-*.json")) * 1e9))
' "$work")"
    database_bytes="$(silt -v "$database_volume:/db:ro" --entrypoint sh "$SILT_IMAGE" \
        -c 'stat -c %s /db/bench.duckdb')"
    printf '%s\tduckdb-native\t%s\t%s\t%s\n' "$scale" "$database_bytes" "$load_ns" \
        "CREATE TABLE ... AS SELECT from the Parquet files, then CHECKPOINT" >>"$LOADS"

    log "scale $scale: checking DuckDB's results against siltdb's"
    for mode in native parquet; do
        mkdir -p "$work/results"
        {
            duck_settings
            [ "$mode" = parquet ] && duck_views
            for name in $QUERIES; do
                printf "COPY (%s) TO '/work/results/%s.csv' (HEADER);\n" \
                    "$(cat "$OUT/queries/duckdb/$name.sql")" "$name"
            done
        } | duck_mode "$mode" "$scale" "$work" >/dev/null
        for name in $QUERIES; do
            compare_results "$name (duckdb-$mode)" \
                "$exports/siltdb/$name.csv" "$work/results/$name.csv"
        done
        rm -rf "$work/results"
    done

    for mode in native parquet; do
        log "scale $scale: timing DuckDB ($mode)"
        for name in $QUERIES; do
            drop_page_cache
            # One process per query, like one `siltdb bench run`: the first
            # run is the cold one. EXPLAIN ANALYZE executes the query and
            # discards its rows inside the engine; a plain run in the shell
            # would first collect the whole result in memory.
            {
                duck_settings
                [ "$mode" = parquet ] && duck_views
                printf ".mode list\n.output /work/profiles.json\n"
                for _ in $(seq 1 "$RUNS"); do
                    printf "EXPLAIN (ANALYZE, FORMAT JSON) %s;\n" \
                        "$(cat "$OUT/queries/duckdb/$name.sql")"
                done
            } | duck_mode "$mode" "$scale" "$work" >/dev/null
            duck_profiles "$work/profiles.json" |
                record "$scale" "duckdb-$mode" "$name" "$(cat "$exports/rows/$name")"
            rm -f "$work/profiles.json"

            # For a large result, also time the plain run that collects it.
            # The EXPLAIN ANALYZE above hands the rows to nothing, which may
            # be less work than producing them in order for a client; the
            # plain run is the opposite bound, since it also pays for
            # holding the whole result. The truth for a streaming client
            # lies between the two.
            if [ "$(cat "$exports/rows/$name")" -gt "$LARGE_RESULT_ROWS" ]; then
                drop_page_cache
                mkdir -p "$work/collected"
                {
                    duck_settings
                    [ "$mode" = parquet ] && duck_views
                    printf "SET enable_profiling = 'json';\n.mode trash\n"
                    for run in $(seq 1 "$RUNS"); do
                        printf "SET profiling_output = '/work/collected/%03d.json';\n%s;\n" \
                            "$run" "$(cat "$OUT/queries/duckdb/$name.sql")"
                    done
                } | duck_mode "$mode" "$scale" "$work" >/dev/null
                cat "$work"/collected/*.json >"$work/collected.json"
                duck_profiles "$work/collected.json" |
                    RESULTS="$COLLECTED" record "$scale" "duckdb-$mode" "$name" \
                        "$(cat "$exports/rows/$name")"
                rm -rf "$work/collected" "$work/collected.json"
            fi
        done
    done
    rm -rf "$work"
    if [ "${KEEP_DATA:-0}" != 1 ]; then
        docker volume rm "$database_volume" >/dev/null
    fi
}

# duck_mode <native|parquet> <scale> <work>: runs the script on stdin against
# the loaded database, or against an empty in-memory one for the views.
duck_mode() {
    if [ "$1" = native ]; then
        duck -v "$PREFIX-duckdb-$2:/db:ro" -v "$3:/work" -- -readonly /db/bench.duckdb
    else
        duck -v "$PREFIX-data-$2:/data:ro" -v "$3:/work" --
    fi
}

# ---------------------------------------------------------------------------
# Trino
# ---------------------------------------------------------------------------

# trino_run <explain|plain|quiet> <runs> <sql>: runs a statement repeatedly
# and prints the coordinator's own "elapsed_ns peak_memory_bytes" for each
# run. `explain` wraps it in EXPLAIN ANALYZE; `quiet` prints nothing.
trino_run() {
    python3 - "$TRINO_PORT" "$@" <<'PY'
import json, sys, urllib.request

port, mode, runs, sql = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4].strip()
if mode == "explain":
    sql = "EXPLAIN ANALYZE " + sql
headers = {"X-Trino-User": "bench", "X-Trino-Catalog": "hive", "X-Trino-Schema": "bench"}
for _ in range(runs):
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/v1/statement", data=sql.encode(), headers=headers)
    while True:
        with urllib.request.urlopen(request, timeout=3600) as response:
            page = json.load(response)
        if "error" in page:
            sys.exit(f"Trino: {page['error'].get('message')}\n  statement: {sql[:300]}")
        if "nextUri" not in page:
            break
        request = urllib.request.Request(page["nextUri"], headers=headers)
    stats = page["stats"]
    if mode != "quiet":
        print(stats["elapsedTimeMillis"] * 1_000_000, stats.get("peakMemoryBytes", 0))
PY
}

trino_wait() {
    local attempt
    for attempt in $(seq 1 240); do
        if curl -s "http://127.0.0.1:$TRINO_PORT/v1/info" 2>/dev/null | grep -q '"starting":false' &&
            trino_run quiet 1 "SELECT 1" 2>/dev/null; then
            return 0
        fi
        sleep 0.5
    done
    echo "Trino did not become ready" >&2
    docker logs --tail 30 "$TRINO_CONTAINER" >&2
    return 1
}

# A fresh JVM with nothing in the page cache.
trino_restart_cold() {
    docker stop -t 20 "$TRINO_CONTAINER" >/dev/null
    drop_page_cache
    docker start "$TRINO_CONTAINER" >/dev/null
    trino_wait
}

trino_scale() { # <scale> <exports>
    local scale="$1" exports="$2" name table
    mkdir -p "$OUT/trino"
    # The Hive connector reading local files, with its metastore in a local
    # directory inside the container (it survives the restarts for cold runs).
    cat >"$OUT/trino/hive.properties" <<'PROPERTIES'
connector.name=hive
hive.metastore=file
hive.metastore.catalog.dir=local:///tmp/metastore
fs.native-local.enabled=true
local.location=/
PROPERTIES

    log "scale $scale: setting up Trino"
    # The image keeps its own state under /data, so the dataset goes elsewhere.
    docker run -d --name "$TRINO_CONTAINER" "${LIMITS[@]}" \
        -p "127.0.0.1:$TRINO_PORT:8080" \
        -v "$PREFIX-data-$scale:/dataset:ro" \
        -v "$OUT/trino/hive.properties:/etc/trino/catalog/hive.properties:ro" \
        "$TRINO_IMAGE" >/dev/null
    trino_wait
    # A Hive table is a directory; `tables/<name>/` holds a hard link to each
    # single-file dimension (see run_scale).
    local location="local:///dataset/bench"
    trino_run quiet 1 "CREATE SCHEMA hive.bench"
    trino_run quiet 1 "CREATE TABLE sales (
    sale_id bigint, date_key integer, customer_id bigint, product_id bigint,
    store_id bigint, quantity integer, unit_price decimal(10, 2),
    discount_pct integer, amount decimal(12, 2), payment_method varchar)
WITH (format = 'PARQUET', external_location = '$location/sales')"
    trino_run quiet 1 "CREATE TABLE customers (
    customer_id bigint, name varchar, segment varchar, country varchar,
    region varchar, signup_year integer)
WITH (format = 'PARQUET', external_location = '$location/tables/customers')"
    trino_run quiet 1 "CREATE TABLE products (
    product_id bigint, name varchar, category varchar, subcategory varchar,
    brand varchar, unit_price decimal(10, 2))
WITH (format = 'PARQUET', external_location = '$location/tables/products')"
    trino_run quiet 1 "CREATE TABLE stores (
    store_id bigint, name varchar, country varchar, region varchar,
    format varchar, opened_year integer)
WITH (format = 'PARQUET', external_location = '$location/tables/stores')"
    trino_run quiet 1 "CREATE TABLE dates (
    date_key integer, \"date\" date, year integer, quarter integer, month integer,
    day integer, day_of_week integer, is_weekend boolean)
WITH (format = 'PARQUET', external_location = '$location/tables/dates')"
    # Table and column statistics for the cost-based optimizer, which has
    # nothing to go on for external files otherwise.
    local analyze_ns=0 elapsed _memory
    for table in $TABLES; do
        read -r elapsed _memory < <(trino_run plain 1 "ANALYZE $table")
        analyze_ns=$((analyze_ns + elapsed))
    done
    printf '%s\ttrino\t\t%s\t%s\n' "$scale" "$analyze_ns" \
        "ANALYZE of the five external tables (no data is loaded)" >>"$LOADS"

    log "scale $scale: checking Trino's results against siltdb's"
    mkdir -p "$exports/trino"
    for name in $QUERIES; do
        docker exec "$TRINO_CONTAINER" trino --catalog hive --schema bench \
            --output-format CSV_HEADER --execute "$(cat "$OUT/queries/trino/$name.sql")" \
            >"$exports/trino/$name.csv" 2>"$exports/trino/$name.log" ||
            { cat "$exports/trino/$name.log" >&2; return 1; }
        compare_results "$name (trino)" "$exports/siltdb/$name.csv" "$exports/trino/$name.csv"
        rm -f "$exports/trino/$name.csv"
    done
    rm -rf "$exports/trino"

    # Trino is timed in two phases, because a JVM that has just started is
    # still compiling: fifteen runs of one query are not enough for it to
    # reach the speed of a server that has been up for a while. Cold is the
    # first run of each query in a fresh JVM, like every other engine. Warm
    # is taken afterwards from one long-lived server that has first run the
    # whole suite TRINO_WARMUP times.
    log "scale $scale: timing Trino (cold)"
    mkdir -p "$OUT/trino/cold"
    for name in $QUERIES; do
        trino_restart_cold
        trino_run "$(trino_how "$name")" 1 "$(cat "$OUT/queries/trino/$name.sql")" \
            >"$OUT/trino/cold/$name"
    done
    log "scale $scale: warming Trino up"
    for name in $QUERIES; do
        trino_run "$(trino_how "$name")" "$TRINO_WARMUP" \
            "$(cat "$OUT/queries/trino/$name.sql")" >"$OUT/trino/warmup-$scale-$name.txt"
    done
    log "scale $scale: timing Trino (warm)"
    for name in $QUERIES; do
        trino_run "$(trino_how "$name")" "$WARM_RUNS" \
            "$(cat "$OUT/queries/trino/$name.sql")" >"$OUT/trino/warm-$scale-$name.txt"
        cat "$OUT/trino/cold/$name" "$OUT/trino/warm-$scale-$name.txt" |
            record "$scale" trino "$name" "$(cat "$exports/rows/$name")"
    done
    rm -rf "$OUT/trino/cold"
    docker rm -f "$TRINO_CONTAINER" >/dev/null
}

# How Trino runs a query for timing: see TRINO_DISCARD.
trino_how() {
    case " $TRINO_DISCARD " in
        *" $1 "*) echo explain ;;
        *) echo plain ;;
    esac
}

# ---------------------------------------------------------------------------
# One scale
# ---------------------------------------------------------------------------

run_scale() {
    local scale="$1" name table
    local data_volume="$PREFIX-data-$scale"
    local exports="$OUT/results/$scale"
    rm -rf "$exports"
    mkdir -p "$exports/siltdb" "$exports/rows"

    log "scale $scale: generating the dataset"
    docker volume rm "$data_volume" >/dev/null 2>&1 || true
    silt -v "$data_volume:/data" "$SILT_IMAGE" bench generate --dir /data/bench --scale "$scale" >&2
    local parquet_bytes
    parquet_bytes="$(silt -v "$data_volume:/data:ro" --entrypoint sh "$SILT_IMAGE" \
        -c 'du -sb /data/bench | cut -f1')"
    printf '%s\tparquet\t%s\t\t%s\n' "$scale" "$parquet_bytes" \
        "the generated files every engine reads" >>"$LOADS"
    # One directory per dimension table, for engines whose tables are
    # directories. Hard links: the same files under a second name.
    silt -v "$data_volume:/data" --entrypoint sh "$SILT_IMAGE" -c "
        set -e
        cd /data/bench
        for table in $DIMENSIONS; do
            mkdir -p tables/\$table
            ln \$table.parquet tables/\$table/\$table.parquet
        done"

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
    for name in $QUERIES; do
        rows_of "$exports/siltdb/$name.csv" >"$exports/rows/$name"
    done

    if selected siltdb; then
        log "scale $scale: timing siltdb"
        for name in $QUERIES; do
            drop_page_cache
            # Columns: query, cold ms, min ms, median ms, rows, pool peak, "MiB", ...
            silt -v "$data_volume:/data:ro" "$SILT_IMAGE" bench run --dir /data/bench \
                --iterations "$RUNS" --query "$name" |
                awk -v scale="$scale" -v name="$name" '$1 == name {
                    printf "%s\tsiltdb\t%s\t%s\t%s\t%s\t%s\t%.0f\n",
                        scale, name, $2, $4, $3, $5, $6 * 1048576
                }' | tee -a "$RESULTS" >&2
            # Guards against a change in the report's layout going unnoticed.
            grep -q "^$scale	siltdb	$name	" "$RESULTS" ||
                { echo "could not read siltdb's timing for $name" >&2; return 1; }
        done
    fi

    if selected clickhouse; then clickhouse_scale "$scale" "$exports"; fi
    if selected duckdb; then duckdb_scale "$scale" "$exports"; fi
    if selected trino; then trino_scale "$scale" "$exports"; fi

    if [ "${KEEP_DATA:-0}" != 1 ]; then
        rm -rf "$exports"
        docker volume rm "$data_volume" >/dev/null
    fi
}

# ---------------------------------------------------------------------------
# Run
# ---------------------------------------------------------------------------

if [ "${SKIP_BUILD:-0}" != 1 ]; then
    log "building $SILT_IMAGE"
    docker build -t "$SILT_IMAGE" "$REPO" >&2
fi
for engine in clickhouse:"$CH_IMAGE" duckdb:"$DUCK_IMAGE" trino:"$TRINO_IMAGE"; do
    if selected "${engine%%:*}"; then
        docker image inspect "${engine#*:}" >/dev/null 2>&1 || docker pull "${engine#*:}" >&2
    fi
done

cleanup
for scale in $SCALES; do
    run_scale "$scale"
done

log "results (also in $RESULTS, $LOADS and $COLLECTED)"
python3 - "$RESULTS" "$LOADS" "$WARM_RUNS" "$COLLECTED" <<'PY'
import collections, sys

results_path, loads_path, warm_runs, collected_path = sys.argv[1:5]
titles = {"siltdb": "siltdb", "clickhouse-mergetree": "ClickHouse MergeTree",
          "clickhouse-parquet": "ClickHouse Parquet", "duckdb-native": "DuckDB native",
          "duckdb-parquet": "DuckDB Parquet", "trino": "Trino Parquet"}

timings = collections.defaultdict(dict)   # scale -> (query, engine) -> fields
order = collections.defaultdict(list)
present = []
for line in open(results_path):
    scale, engine, query, cold, median, low, rows, memory = line.rstrip("\n").split("\t")
    if query not in order[scale]:
        order[scale].append(query)
    if engine not in present:
        present.append(engine)
    timings[scale][query, engine] = {
        "cold": float(cold), "median": float(median), "rows": int(rows), "memory": int(memory)}
engines = [engine for engine in titles if engine in present]

def mib(value):
    return f"{value / 1048576:,.0f}"

def ms(value):
    return f"{value:,.1f}" if value < 100 else f"{value:,.0f}"

for scale in timings:
    cells = timings[scale]
    print(f"\n### Scale {scale}: latency in ms (cold / median of {warm_runs} warm)\n")
    print("| Query | Rows | " + " | ".join(titles[e] for e in engines) + " |")
    print("|---|---:|" + "---:|" * len(engines))
    totals = {e: [0.0, 0.0] for e in engines}
    for query in order[scale]:
        rows = next(cells[query, e]["rows"] for e in engines if (query, e) in cells)
        row = [f"`{query}`", f"{rows:,}"]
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

print("\n### Storage and preparation\n")
print("| Scale | What | Size on disk | Time | Step |")
print("|---:|---|---:|---:|---|")
for line in open(loads_path):
    scale, what, size, nanoseconds, step = line.rstrip("\n").split("\t")
    size = f"{mib(int(size))} MiB" if size else ""
    seconds = f"{int(nanoseconds) / 1e9:.1f} s" if nanoseconds else ""
    print(f"| {scale} | {titles.get(what, what)} | {size} | {seconds} | {step} |")

collected = [line.rstrip("\n").split("\t") for line in open(collected_path)]
if collected:
    print("\n### DuckDB, large results collected in memory: latency in ms\n")
    print("| Scale | Query | Configuration | Cold | Warm median | Warm median, rows discarded |")
    print("|---:|---|---|---:|---:|---:|")
    for scale, engine, query, cold, median, low, rows, memory in collected:
        discarded = timings[scale][query, engine]["median"]
        print(f"| {scale} | `{query}` | {titles[engine]} | {ms(float(cold))} | "
              f"{ms(float(median))} | {ms(discarded)} |")
PY
