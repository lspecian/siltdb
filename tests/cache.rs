//! The object store cache as seen through SQL queries.
//!
//! These run against local files with `cache.local_files = true`, which
//! routes every Parquet read through the same cache that fronts S3.

use std::path::Path;

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{Int64Type, UInt64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use siltdb::cache::CacheMetrics;
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

const QUERY: &str = "SELECT customer_id, count(*) AS orders, sum(amount) AS total
                     FROM orders WHERE id > 1000 GROUP BY customer_id ORDER BY customer_id";

async fn run(engine: &Engine, sql: &str) -> Vec<RecordBatch> {
    let mut last = Vec::new();
    for statement in engine.parse(sql).unwrap() {
        last = engine
            .execute(statement)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    last
}

async fn render(engine: &Engine, sql: &str) -> String {
    pretty_format_batches(&run(engine, sql).await)
        .unwrap()
        .to_string()
}

/// Writes an `orders` Parquet file with ids `1..=rows`, bypassing any cache.
async fn write_orders(path: &Path, rows: u64) {
    let writer = Engine::new(&Config::default()).await.unwrap();
    run(
        &writer,
        &format!(
            "COPY (SELECT value AS id, value % 7 AS customer_id, CAST(value AS DOUBLE) AS amount
                   FROM generate_series(1, {rows}))
             TO '{}' STORED AS PARQUET",
            path.display()
        ),
    )
    .await;
}

fn cached_engine_config(table: &Path, cache: &str) -> Config {
    Config::parse(&format!(
        "[cache]\nlocal_files = true\nblock_kb = 64\n{cache}\n\n\
         [[table]]\nname = \"orders\"\nlocation = \"{}\"",
        table.display()
    ))
    .unwrap()
}

fn metrics(engine: &Engine) -> CacheMetrics {
    engine.cache_metrics().unwrap()
}

#[tokio::test]
async fn a_repeated_query_reads_nothing_from_the_store() {
    let dir = TempDir::new().unwrap();
    let table = dir.path().join("orders.parquet");
    write_orders(&table, 200_000).await;
    let engine = Engine::new(&cached_engine_config(&table, "memory_mb = 64"))
        .await
        .unwrap();

    let first = render(&engine, QUERY).await;
    let cold = metrics(&engine);
    assert!(cold.misses > 0, "{cold:?}");
    assert!(cold.bytes_fetched > 0, "{cold:?}");

    let second = render(&engine, QUERY).await;
    let warm = metrics(&engine);
    assert_eq!(second, first);
    assert_eq!(warm.misses, cold.misses, "the second run fetched blocks");
    assert_eq!(warm.bytes_fetched, cold.bytes_fetched);
    assert!(warm.memory_hits > cold.memory_hits, "{warm:?}");
    assert!(warm.bytes_served > cold.bytes_served, "{warm:?}");

    // The same counters are visible from SQL.
    let stats = run(&engine, "SELECT misses, bytes_fetched FROM cache_stats()").await;
    let column = |index: usize| stats[0].column(index).as_primitive::<UInt64Type>().value(0);
    assert_eq!(column(0), warm.misses);
    assert_eq!(column(1), warm.bytes_fetched);
}

#[tokio::test]
async fn the_disk_tier_answers_when_memory_is_disabled() {
    let dir = TempDir::new().unwrap();
    let table = dir.path().join("orders.parquet");
    let cache_dir = dir.path().join("cache");
    write_orders(&table, 200_000).await;
    let cache = format!(
        "memory_mb = 0\ndisk_dir = \"{}\"\ndisk_mb = 64",
        cache_dir.display()
    );
    let engine = Engine::new(&cached_engine_config(&table, &cache))
        .await
        .unwrap();

    let first = render(&engine, QUERY).await;
    let cold = metrics(&engine);
    assert!(cold.disk_bytes > 0, "{cold:?}");

    let second = render(&engine, QUERY).await;
    let warm = metrics(&engine);
    assert_eq!(second, first);
    assert_eq!(warm.misses, cold.misses);
    assert!(warm.disk_hits > cold.disk_hits, "{warm:?}");
    assert_eq!(warm.memory_hits, 0);
    assert_eq!(warm.memory_bytes, 0);
}

#[tokio::test]
async fn a_rewritten_file_is_not_served_from_stale_blocks() {
    let dir = TempDir::new().unwrap();
    let table = dir.path().join("orders.parquet");
    write_orders(&table, 50_000).await;
    let engine = Engine::new(&cached_engine_config(&table, "memory_mb = 64"))
        .await
        .unwrap();
    let total = |batches: Vec<RecordBatch>| {
        let batch = &batches[0];
        (
            batch.column(0).as_primitive::<Int64Type>().value(0),
            batch.column(1).as_primitive::<Int64Type>().value(0),
        )
    };
    let sql = "SELECT count(*), max(id) FROM orders";
    assert_eq!(total(run(&engine, sql).await), (50_000, 50_000));

    // Replace the file, then declare the table again so the engine lists it
    // afresh; the cache must notice the new object rather than reuse blocks.
    write_orders(&table, 80_000).await;
    run(
        &engine,
        &format!(
            "DROP TABLE orders;
             CREATE EXTERNAL TABLE orders STORED AS PARQUET LOCATION '{}'",
            table.display()
        ),
    )
    .await;
    assert_eq!(total(run(&engine, sql).await), (80_000, 80_000));
}

#[tokio::test]
async fn the_cache_is_absent_when_nothing_is_wrapped() {
    let engine = Engine::new(&Config::default()).await.unwrap();
    assert!(engine.cache_metrics().is_none());

    let disabled = Config::parse("[cache]\nenabled = false\nlocal_files = true").unwrap();
    let engine = Engine::new(&disabled).await.unwrap();
    assert!(engine.cache_metrics().is_none());
}
