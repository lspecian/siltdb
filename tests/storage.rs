//! Managed tables and the catalog under `storage.data_dir`.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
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
            "+-------+",
            "| count |",
            "+-------+",
            "| 3     |",
            "+-------+",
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

/// The statistics of `table`'s scan, as `EXPLAIN` shows them.
async fn scan_statistics(engine: &Engine, table: &str) -> String {
    run(engine, "SET datafusion.explain.show_statistics = true").await;
    let plan = render(engine, &format!("EXPLAIN SELECT n FROM {table}")).await;
    run(engine, "SET datafusion.explain.show_statistics = false").await;
    plan
}

#[tokio::test]
async fn tables_keep_the_column_ranges_joins_are_planned_with() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE numbers AS SELECT value AS n FROM generate_series(1, 1000);
         INSERT INTO numbers VALUES (5000)",
    )
    .await;
    // Without a column's minimum and maximum, DataFusion takes a join of a
    // large table with a small one to be small, and builds its hash table
    // from the large side.
    let statistics = scan_statistics(&engine, "numbers").await;
    assert!(
        statistics.contains("Min=Exact(Int64(1)) Max=Exact(Int64(5000))"),
        "{statistics}"
    );
}

#[tokio::test]
async fn tables_written_by_an_older_version_are_upgraded() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE numbers AS SELECT value AS n FROM generate_series(1, 1000)",
    )
    .await;
    drop(engine);

    // Older versions kept the schema in a file the listing took for data.
    let table = dir.path().join("tables").join(&table_dirs(dir.path())[0]);
    std::fs::rename(table.join("_schema"), table.join("00000000-schema.parquet")).unwrap();

    let engine = open(dir.path()).await;
    assert!(table.join("_schema").exists());
    assert!(!table.join("00000000-schema.parquet").exists());
    assert_eq!(count(&engine, "numbers").await, 1000);
    let statistics = scan_statistics(&engine, "numbers").await;
    assert!(
        statistics.contains("Max=Exact(Int64(1000))"),
        "{statistics}"
    );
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

/// Opens an engine with extra `[storage]` settings.
async fn open_with(data_dir: &Path, storage_options: &str) -> Engine {
    let config = Config::parse(&format!(
        "[storage]\ndata_dir = \"{}\"\n{storage_options}",
        data_dir.display()
    ))
    .unwrap();
    Engine::new(&config).await.unwrap()
}

/// The data files of a table's current generation, as the catalog names it.
fn data_files(data_dir: &Path, table: &str) -> Vec<String> {
    let catalog: toml::Table = std::fs::read_to_string(data_dir.join("catalog.toml"))
        .unwrap()
        .parse()
        .unwrap();
    let dir = catalog["object"]
        .as_array()
        .unwrap()
        .iter()
        .find(|object| object["name"].as_str() == Some(&format!("datafusion.public.{table}")))
        .and_then(|object| object["dir"].as_str())
        .unwrap()
        .to_string();
    let mut files: Vec<String> = std::fs::read_dir(data_dir.join("tables").join(dir))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".parquet") && !name.ends_with("-schema.parquet"))
        .collect();
    files.sort();
    files
}

async fn count(engine: &Engine, table: &str) -> i64 {
    let batches = run(engine, &format!("SELECT count(*) FROM {table}")).await;
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

/// Ten single-file inserts of 100 rows each: values 1..=1000.
async fn insert_ten_batches(engine: &Engine, table: &str) {
    for batch in 0..10 {
        let (first, last) = (batch * 100 + 1, (batch + 1) * 100);
        run(
            engine,
            &format!("INSERT INTO {table} SELECT value FROM generate_series({first}, {last})"),
        )
        .await;
    }
}

#[tokio::test]
async fn compaction_merges_small_files_and_keeps_every_row() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    run(&engine, "CREATE TABLE log (n BIGINT)").await;
    insert_ten_batches(&engine, "log").await;
    assert_eq!(data_files(dir.path(), "log").len(), 10);
    let summary = "SELECT count(*), sum(n), min(n), max(n) FROM log";
    let before = render(&engine, summary).await;

    let compaction = engine.compact_table("log").await.unwrap().unwrap();
    assert_eq!((compaction.files_before, compaction.files_after), (10, 1));
    assert_eq!(data_files(dir.path(), "log").len(), 1);
    assert_eq!(render(&engine, summary).await, before);

    // One small file is nothing to merge.
    assert!(engine.compact_table("log").await.unwrap().is_none());

    // Inserts go to the new generation, and the table can be compacted again.
    run(&engine, "INSERT INTO log VALUES (1001)").await;
    assert_eq!(count(&engine, "log").await, 1001);
    let again = engine.compact_table("log").await.unwrap().unwrap();
    assert_eq!((again.files_before, again.files_after), (2, 1));
    assert_eq!(count(&engine, "log").await, 1001);
    drop(engine);

    // A restart finds the compacted table and clears the replaced
    // generations, which were only kept for queries then in flight.
    assert_eq!(table_dirs(dir.path()).len(), 3);
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    assert_eq!(table_dirs(dir.path()), ["log-000002"]);
    assert_eq!(count(&engine, "log").await, 1001);
}

#[tokio::test]
async fn plans_made_before_a_compaction_see_the_table_as_it_is_now() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    run(&engine, "CREATE TABLE log (n BIGINT)").await;
    insert_ten_batches(&engine, "log").await;

    // What a prepared statement holds on to between executions.
    let plan_of = |sql: &str| {
        let statement = engine.parse(sql).unwrap().pop_front().unwrap();
        engine.plan(statement)
    };
    let select = plan_of("SELECT count(*) FROM log").await.unwrap();
    let insert = plan_of("INSERT INTO log VALUES (0)").await.unwrap();

    engine.compact_table("log").await.unwrap().unwrap();
    engine.run(insert).await.unwrap().collect().await.unwrap();

    let counted = engine.run(select).await.unwrap().collect().await.unwrap();
    assert_eq!(
        counted[0].column(0).as_primitive::<Int64Type>().value(0),
        1001
    );
    assert_eq!(count(&engine, "log").await, 1001);
}

#[tokio::test]
async fn a_query_in_flight_survives_a_compaction() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    run(&engine, "CREATE TABLE log (n BIGINT)").await;
    insert_ten_batches(&engine, "log").await;

    // Planned down to its file list, but not yet reading.
    let statement = engine
        .parse("SELECT n FROM log")
        .unwrap()
        .pop_front()
        .unwrap();
    let frame = engine.execute(statement).await.unwrap();
    let physical = frame.create_physical_plan().await.unwrap();

    engine.compact_table("log").await.unwrap().unwrap();

    let batches = datafusion::physical_plan::collect(physical, engine.context().task_ctx())
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1000
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_are_compacted_in_the_background() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "compact_after_files = 4").await;
    run(&engine, "CREATE TABLE log (n BIGINT)").await;
    insert_ten_batches(&engine, "log").await;

    // Without compaction there would be ten files.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while data_files(dir.path(), "log").len() >= 4 {
        assert!(
            std::time::Instant::now() < deadline,
            "no compaction happened"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(count(&engine, "log").await, 1000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inserts_racing_compactions_lose_no_rows() {
    let dir = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open_with(dir.path(), "compact_after_files = 0").await);
    run(&engine, "CREATE TABLE log (n BIGINT)").await;

    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let engine = engine.clone();
            tokio::spawn(async move {
                for batch in 0..15 {
                    let first = writer * 10_000 + batch * 10;
                    let insert = format!(
                        "INSERT INTO log SELECT value FROM generate_series({}, {})",
                        first + 1,
                        first + 10
                    );
                    run(&engine, &insert).await;
                }
            })
        })
        .collect();
    let compactor = {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut compactions = 0;
            for _ in 0..40 {
                if engine.compact_table("log").await.unwrap().is_some() {
                    compactions += 1;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            compactions
        })
    };
    for writer in writers {
        writer.await.unwrap();
    }
    assert!(
        compactor.await.unwrap() > 0,
        "no compaction ran during the inserts"
    );

    assert_eq!(count(&engine, "log").await, 600);
    let distinct = run(&engine, "SELECT count(DISTINCT n) FROM log").await;
    assert_eq!(
        distinct[0].column(0).as_primitive::<Int64Type>().value(0),
        600
    );
}

#[tokio::test]
async fn only_tables_the_engine_stores_can_be_compacted() {
    let dir = TempDir::new().unwrap();
    let external = dir.path().join("outside.parquet");
    let engine = open(&dir.path().join("data")).await;
    run(
        &engine,
        &format!(
            "COPY (SELECT 1 AS a) TO '{external}' STORED AS PARQUET;
             CREATE EXTERNAL TABLE outside STORED AS PARQUET LOCATION '{external}'",
            external = external.display()
        ),
    )
    .await;
    let refused = engine.compact_table("outside").await.unwrap_err();
    assert!(
        refused.to_string().contains("not a table stored by siltdb"),
        "{refused}"
    );
    assert!(engine.compact_table("missing").await.is_err());

    let memory_only = Engine::new(&Config::default()).await.unwrap();
    run(&memory_only, "CREATE TABLE t AS SELECT 1 AS a").await;
    assert!(memory_only.compact_table("t").await.is_err());
}

#[tokio::test]
async fn tables_work_without_flushing_writes_to_disk() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "sync_writes = false").await;
    run(&engine, "CREATE TABLE log (n BIGINT)").await;
    insert_ten_batches(&engine, "log").await;
    run(&engine, "DELETE FROM log WHERE n > 900").await;
    engine.compact_table("log").await.unwrap().unwrap();
    drop(engine);

    let engine = open_with(dir.path(), "sync_writes = false").await;
    assert_eq!(count(&engine, "log").await, 900);
}

#[tokio::test]
async fn bulk_loads_survive_a_restart_and_leftovers_are_cleared() {
    use datafusion::arrow::array::{Int64Array, StringViewArray};
    use datafusion::common::TableReference;

    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE t (n BIGINT NOT NULL, s VARCHAR)").await;

    let table = TableReference::bare("t");
    let mut load = engine.begin_load(&table).await.unwrap().unwrap();
    let schema = engine
        .context()
        .table_provider(table.clone())
        .await
        .unwrap()
        .schema();
    for chunk in 0..3_i64 {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    chunk * 1000..(chunk + 1) * 1000,
                )),
                Arc::new(StringViewArray::from_iter(
                    (0..1000).map(|i| (i % 3 != 0).then_some("x")),
                )),
            ],
        )
        .unwrap();
        load.write(batch).await.unwrap();
    }
    assert_eq!(
        count(&engine, "t").await,
        0,
        "rows visible before the commit"
    );
    assert_eq!(load.commit().await.unwrap(), 3000);
    assert_eq!(count(&engine, "t").await, 3000);

    // An abandoned load leaves its file behind only until it is dropped.
    let abandoned = engine.begin_load(&table).await.unwrap().unwrap();
    let staged = dir.path().join("tables").join(".loading");
    assert_eq!(std::fs::read_dir(&staged).unwrap().count(), 1);
    drop(abandoned);
    assert_eq!(std::fs::read_dir(&staged).unwrap().count(), 0);

    // One left by a crash is removed when the data directory is opened.
    std::fs::write(staged.join("crashed.parquet"), b"half a file").unwrap();
    drop(engine);
    let engine = open(dir.path()).await;
    assert!(!staged.exists());
    assert_eq!(count(&engine, "t").await, 3000);
}

/// The values of the first column of a Parquet file, in file order.
fn file_values(path: &Path) -> Vec<i64> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let file = std::fs::File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    reader
        .flat_map(|batch| {
            let batch = batch.unwrap();
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// The data files of a table's current generation, as full paths.
fn data_paths(data_dir: &Path, table: &str) -> Vec<std::path::PathBuf> {
    let catalog: toml::Table = std::fs::read_to_string(data_dir.join("catalog.toml"))
        .unwrap()
        .parse()
        .unwrap();
    let dir = catalog["object"]
        .as_array()
        .unwrap()
        .iter()
        .find(|object| object["name"].as_str() == Some(&format!("datafusion.public.{table}")))
        .and_then(|object| object["dir"].as_str())
        .unwrap()
        .to_string();
    data_files(data_dir, table)
        .into_iter()
        .map(|name| data_dir.join("tables").join(&dir).join(name))
        .collect()
}

/// Inserts `count` rows with scattered keys, as one statement.
async fn insert_scattered(engine: &Engine, table: &str, offset: i64, count: i64) {
    run(
        engine,
        &format!(
            "INSERT INTO {table}
             SELECT (value * 7919) % {count} + {offset}, value
             FROM generate_series(1, {count})"
        ),
    )
    .await;
}

#[tokio::test]
async fn create_index_keeps_the_table_in_key_order() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    run(&engine, "CREATE TABLE events (k BIGINT, n BIGINT)").await;
    insert_scattered(&engine, "events", 0, 5000).await;
    insert_scattered(&engine, "events", 10_000, 5000).await;
    let before = render(&engine, "SELECT count(*), sum(k), sum(n) FROM events").await;

    run(&engine, "CREATE INDEX events_by_k ON events (k)").await;
    // One file, in order, holding the same rows.
    let files = data_paths(dir.path(), "events");
    assert_eq!(files.len(), 1);
    let values = file_values(&files[0]);
    assert_eq!(values.len(), 10_000);
    assert!(values.is_sorted(), "the table was not rewritten in order");
    assert_eq!(
        render(&engine, "SELECT count(*), sum(k), sum(n) FROM events").await,
        before
    );

    // Compaction writes what it merges in the same order.
    insert_scattered(&engine, "events", 20_000, 3000).await;
    insert_scattered(&engine, "events", 30_000, 3000).await;
    engine.compact_table("events").await.unwrap().unwrap();
    let compacted: Vec<_> = data_paths(dir.path(), "events")
        .into_iter()
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("compacted-")
        })
        .collect();
    assert!(!compacted.is_empty());
    for file in compacted {
        assert!(file_values(&file).is_sorted(), "{}", file.display());
    }

    // The key is remembered across a restart, and applies after it.
    drop(engine);
    let engine = open_with(dir.path(), "compact_after_files = 0").await;
    insert_scattered(&engine, "events", 40_000, 3000).await;
    insert_scattered(&engine, "events", 50_000, 3000).await;
    engine.compact_table("events").await.unwrap().unwrap();
    for file in data_paths(dir.path(), "events") {
        assert!(file_values(&file).is_sorted(), "{}", file.display());
    }
    assert_eq!(count(&engine, "events").await, 22_000);

    // Dropped, it no longer applies; the rows stay as they are.
    run(&engine, "DROP INDEX events_by_k").await;
    insert_scattered(&engine, "events", 60_000, 3000).await;
    insert_scattered(&engine, "events", 70_000, 3000).await;
    engine.compact_table("events").await.unwrap().unwrap();
    let unsorted = data_paths(dir.path(), "events")
        .into_iter()
        .any(|file| !file_values(&file).is_sorted());
    assert!(unsorted, "compaction still sorted after DROP INDEX");
    // The name is free again.
    run(&engine, "CREATE INDEX events_by_k ON events (k DESC)").await;
    let files = data_paths(dir.path(), "events");
    let mut values = file_values(&files[0]);
    values.reverse();
    assert!(values.is_sorted());
}

#[tokio::test]
async fn indexes_are_refused_where_they_cannot_work() {
    let dir = TempDir::new().unwrap();
    let external = dir.path().join("outside.parquet");
    let engine = open(&dir.path().join("data")).await;
    run(
        &engine,
        &format!(
            "CREATE TABLE t (a BIGINT, b BIGINT);
             CREATE INDEX t_a ON t (a);
             COPY (SELECT 1 AS a) TO '{external}' STORED AS PARQUET;
             CREATE EXTERNAL TABLE outside STORED AS PARQUET LOCATION '{external}'",
            external = external.display()
        ),
    )
    .await;

    for (sql, expected) in [
        ("CREATE INDEX t_b ON t (b)", "already has index \"t_a\""),
        ("CREATE INDEX t_a ON t (b)", "already exists"),
        ("CREATE UNIQUE INDEX t_u ON t (b)", "UNIQUE"),
        ("CREATE INDEX t_e ON t ((a + b))", "expression"),
        (
            "CREATE INDEX o_a ON outside (a)",
            "not a table stored by siltdb",
        ),
        ("DROP INDEX nope", "does not exist"),
    ] {
        let error = try_run(&engine, sql).await.unwrap_err().to_string();
        assert!(error.contains(expected), "{sql}: {error}");
    }
    // These succeed without doing anything.
    run(&engine, "CREATE INDEX IF NOT EXISTS t_a ON t (b)").await;
    run(&engine, "DROP INDEX IF EXISTS nope").await;
    // An index on an empty table is recorded; a name is made up if none is
    // given, as PostgreSQL does.
    run(&engine, "DROP INDEX t_a; CREATE INDEX ON t (b, a)").await;
    run(&engine, "DROP INDEX t_b_a_idx").await;
    // Dropping the table drops its index.
    run(&engine, "CREATE INDEX t_a ON t (a); DROP TABLE t").await;
    run(
        &engine,
        "CREATE TABLE t (a BIGINT); CREATE INDEX t_a ON t (a)",
    )
    .await;
}

/// How many row groups a filter on `k` skipped by their statistics. The
/// metric reads `<total> total → <matched> matched`.
async fn row_groups_pruned(engine: &Engine) -> usize {
    let plan = render(
        engine,
        "EXPLAIN ANALYZE SELECT count(*) FROM events WHERE k BETWEEN 5000 AND 5999",
    )
    .await;
    let number = |text: &str| -> usize {
        let digits: String = text
            .trim_start()
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        digits.parse().unwrap_or(0)
    };
    plan.split("row_groups_pruned_statistics=")
        .skip(1)
        .map(|rest| {
            let total = number(rest);
            let matched = rest
                .split_once("total →")
                .map_or(total, |(_, after)| number(after));
            total - matched
        })
        .sum()
}

#[tokio::test]
async fn filters_on_the_key_skip_row_groups() {
    let dir = TempDir::new().unwrap();
    let engine = open_with(
        dir.path(),
        "compact_after_files = 0\n[datafusion]\nexecution.parquet.max_row_group_size = 1000",
    )
    .await;
    run(&engine, "CREATE TABLE events (k BIGINT, n BIGINT)").await;
    insert_scattered(&engine, "events", 0, 20_000).await;
    // Scattered keys: every row group spans almost every key.
    let unordered = row_groups_pruned(&engine).await;
    run(&engine, "CREATE INDEX events_by_k ON events (k)").await;
    let ordered = row_groups_pruned(&engine).await;
    assert_eq!(unordered, 0, "row groups skipped before the index");
    assert!(
        ordered >= 18,
        "row groups pruned: {unordered} before the index, {ordered} after"
    );
    assert_eq!(
        count(&engine, "events WHERE k BETWEEN 5000 AND 5999").await,
        1000
    );
}

/// The codecs of a table's data files, one per file.
fn codecs(data_dir: &Path, table: &str) -> Vec<String> {
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    data_paths(data_dir, table)
        .iter()
        .map(|path| {
            let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
            let metadata = reader.metadata();
            let column = metadata.row_group(0).column(0);
            column.compression().to_string()
        })
        .collect()
}

#[tokio::test]
async fn every_write_uses_the_configured_codec() {
    use datafusion::arrow::array::Int64Array;
    use datafusion::common::TableReference;
    for (setting, codec) in [
        ("", "LZ4_RAW"),
        ("compression = \"zstd(1)\"", "ZSTD(ZstdLevel(1))"),
    ] {
        let dir = TempDir::new().unwrap();
        let engine = open_with(dir.path(), &format!("compact_after_files = 0\n{setting}")).await;
        run(
            &engine,
            "CREATE TABLE t AS SELECT value AS n FROM generate_series(1, 1000);
             INSERT INTO t VALUES (2000)",
        )
        .await;

        let table = TableReference::bare("t");
        let mut load = engine.begin_load(&table).await.unwrap().unwrap();
        let schema = engine
            .context()
            .table_provider(table)
            .await
            .unwrap()
            .schema();
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(3000..3010))],
        )
        .unwrap();
        load.write(batch).await.unwrap();
        load.commit().await.unwrap();
        // Bulk load, insert and CREATE TABLE ... AS: three files.
        assert_eq!(codecs(dir.path(), "t"), [codec; 3], "{setting}");

        run(&engine, "UPDATE t SET n = n + 1 WHERE n = 2000").await;
        engine.compact_table("t").await.unwrap().unwrap();
        assert_eq!(codecs(dir.path(), "t"), [codec], "{setting}");
        run(&engine, "CREATE INDEX ON t (n)").await;
        assert!(
            codecs(dir.path(), "t").iter().all(|c| c == codec),
            "{setting}"
        );
        assert_eq!(count(&engine, "t").await, 1011);
    }

    let error = Config::parse("[storage]\ncompression = \"lz5\"").unwrap_err();
    assert!(
        format!("{error:#}").contains("storage.compression"),
        "{error:#}"
    );
}
