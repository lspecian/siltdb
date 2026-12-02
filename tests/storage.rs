//! Managed tables and the catalog under `storage.data_dir`.

use std::path::Path;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::assert_batches_eq;
use datafusion::error::DataFusionError;
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

async fn open(data_dir: &Path) -> Engine {
    try_open(data_dir).await.unwrap()
}

async fn try_open(data_dir: &Path) -> anyhow::Result<Engine> {
    let config = Config::parse(&format!("[storage]\ndata_dir = \"{}\"", data_dir.display()))?;
    Engine::new(&config).await
}

async fn try_run(engine: &Engine, sql: &str) -> Result<Vec<RecordBatch>, DataFusionError> {
    let mut last = Vec::new();
    for statement in engine.parse(sql)? {
        last = engine.execute(statement).await?.collect().await?;
    }
    Ok(last)
}

async fn run(engine: &Engine, sql: &str) -> Vec<RecordBatch> {
    try_run(engine, sql).await.unwrap()
}

async fn render(engine: &Engine, sql: &str) -> String {
    pretty_format_batches(&run(engine, sql).await)
        .unwrap()
        .to_string()
}

/// The managed table directories under a data directory.
fn table_dirs(data_dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(data_dir.join("tables"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn tables_views_and_schemas_survive_a_restart() {
    let dir = TempDir::new().unwrap();
    let external = dir.path().join("external.parquet");
    let data_dir = dir.path().join("data");

    let engine = open(&data_dir).await;
    run(
        &engine,
        &format!(
            "CREATE TABLE events (id BIGINT NOT NULL, name VARCHAR, at TIMESTAMP, price DECIMAL(10, 2));
             INSERT INTO events VALUES
                 (1, 'open', TIMESTAMP '2024-02-29 12:00:00', 9.99),
                 (2, 'close', NULL, 0.50);
             CREATE TABLE numbers AS SELECT value AS n FROM generate_series(1, 1000);
             CREATE VIEW big_numbers AS SELECT n FROM numbers WHERE n > 990;
             CREATE SCHEMA analytics;
             CREATE TABLE analytics.totals AS SELECT count(*) AS events FROM events;
             COPY (SELECT 7 AS lucky) TO '{external}' STORED AS PARQUET;
             CREATE EXTERNAL TABLE outside STORED AS PARQUET LOCATION '{external}';",
            external = external.display()
        ),
    )
    .await;

    let queries = [
        "SELECT * FROM events ORDER BY id",
        "SELECT count(*), sum(n) FROM numbers",
        "SELECT count(*) FROM big_numbers",
        "SELECT * FROM analytics.totals",
        "SELECT * FROM outside",
        "DESCRIBE events",
    ];
    let mut before = Vec::new();
    for query in queries {
        before.push(render(&engine, query).await);
    }
    assert_batches_eq!(
        [
            "+----+-------+---------------------+-------+",
            "| id | name  | at                  | price |",
            "+----+-------+---------------------+-------+",
            "| 1  | open  | 2024-02-29T12:00:00 | 9.99  |",
            "| 2  | close |                     | 0.50  |",
            "+----+-------+---------------------+-------+",
        ],
        &run(&engine, queries[0]).await
    );
    drop(engine);

    let engine = open(&data_dir).await;
    for (query, expected) in queries.iter().zip(&before) {
        assert_eq!(&render(&engine, query).await, expected, "{query}");
    }

    // The restored table keeps accepting writes.
    run(
        &engine,
        "INSERT INTO events VALUES (3, 'reopen', NULL, 1.25)",
    )
    .await;
    assert_batches_eq!(
        [
            "+----------+",
            "| count(*) |",
            "+----------+",
            "| 3        |",
            "+----------+",
        ],
        &run(&engine, "SELECT count(*) FROM events").await
    );
}

#[tokio::test]
async fn inserts_are_visible_to_the_next_query() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE log (line BIGINT)").await;
    assert_eq!(
        render(&engine, "SELECT count(*) AS n FROM log")
            .await
            .matches("| 0 ")
            .count(),
        1
    );

    for batch in 1..=3 {
        run(
            &engine,
            &format!(
                "INSERT INTO log SELECT value FROM generate_series(1, {})",
                batch * 10
            ),
        )
        .await;
    }
    assert_batches_eq!(
        [
            "+----+-----+",
            "| n  | top |",
            "+----+-----+",
            "| 60 | 30  |",
            "+----+-----+",
        ],
        &run(&engine, "SELECT count(*) AS n, max(line) AS top FROM log").await
    );
}

#[tokio::test]
async fn dropping_a_table_removes_its_data_and_catalog_entry() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE keep AS SELECT 1 AS a;
         CREATE TABLE scrap AS SELECT 2 AS a;
         CREATE VIEW scrap_view AS SELECT a FROM keep",
    )
    .await;
    assert_eq!(table_dirs(dir.path()), ["keep-000000", "scrap-000001"]);

    run(&engine, "DROP TABLE scrap; DROP VIEW scrap_view").await;
    assert_eq!(table_dirs(dir.path()), ["keep-000000"]);
    drop(engine);

    let engine = open(dir.path()).await;
    assert!(try_run(&engine, "SELECT * FROM scrap").await.is_err());
    assert!(try_run(&engine, "SELECT * FROM scrap_view").await.is_err());
    assert_eq!(
        render(&engine, "SELECT a FROM keep")
            .await
            .matches("| 1 ")
            .count(),
        1
    );

    // A dropped name can be reused, and gets a directory of its own.
    run(&engine, "CREATE TABLE scrap AS SELECT 3 AS a").await;
    assert_eq!(table_dirs(dir.path()), ["keep-000000", "scrap-000002"]);
}

#[tokio::test]
async fn create_table_respects_existing_tables() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE t AS SELECT 1 AS a").await;

    let duplicate = try_run(&engine, "CREATE TABLE t AS SELECT 2 AS a").await;
    assert!(
        duplicate
            .unwrap_err()
            .to_string()
            .contains("already exists")
    );

    run(&engine, "CREATE TABLE IF NOT EXISTS t AS SELECT 2 AS a").await;
    assert_eq!(
        render(&engine, "SELECT a FROM t")
            .await
            .matches("| 1 ")
            .count(),
        1
    );

    run(&engine, "CREATE OR REPLACE TABLE t AS SELECT 3 AS a").await;
    assert_eq!(
        render(&engine, "SELECT a FROM t")
            .await
            .matches("| 3 ")
            .count(),
        1
    );
    assert_eq!(table_dirs(dir.path()), ["t-000001"]);
    drop(engine);

    let engine = open(dir.path()).await;
    assert_eq!(
        render(&engine, "SELECT a FROM t")
            .await
            .matches("| 3 ")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_failed_create_table_leaves_nothing_behind() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE words AS SELECT 'x' AS word").await;

    // Fails while the query runs, after the table directory was made.
    let failed = try_run(
        &engine,
        "CREATE TABLE broken AS SELECT CAST(word AS INT) AS n FROM words",
    )
    .await;
    assert!(failed.is_err());
    assert_eq!(table_dirs(dir.path()), ["words-000000"]);
    assert!(try_run(&engine, "SELECT * FROM broken").await.is_err());
    drop(engine);

    let engine = open(dir.path()).await;
    assert!(try_run(&engine, "SELECT * FROM broken").await.is_err());
}

#[tokio::test]
async fn a_data_directory_admits_one_engine() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;

    let second = try_open(dir.path()).await;
    assert!(second.is_err_and(|error| error.to_string().contains("in use")));

    drop(engine);
    assert!(try_open(dir.path()).await.is_ok());
}

#[tokio::test]
async fn temporary_and_unconfigured_tables_stay_in_memory() {
    let dir = TempDir::new().unwrap();

    // No data directory: CREATE TABLE is DataFusion's in-memory table.
    let memory_only = Engine::new(&Config::default()).await.unwrap();
    run(&memory_only, "CREATE TABLE t AS SELECT 1 AS a").await;
    assert_eq!(
        render(&memory_only, "SELECT a FROM t")
            .await
            .matches("| 1 ")
            .count(),
        1
    );

    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE kept AS SELECT 1 AS a").await;
    assert_eq!(table_dirs(dir.path()), ["kept-000000"]);
}
