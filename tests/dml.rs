//! `DELETE`, `UPDATE` and `TRUNCATE`.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{Int64Type, UInt64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::assert_batches_eq;
use datafusion::error::DataFusionError;
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

/// Opens an engine that stores tables under `data_dir` and compacts them
/// only when asked.
async fn open(data_dir: &Path) -> Engine {
    let config = Config::parse(&format!(
        "[storage]\ndata_dir = \"{}\"\ncompact_after_files = 0",
        data_dir.display()
    ))
    .unwrap();
    Engine::new(&config).await.unwrap()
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

/// Runs a statement that changes rows and returns how many it reports.
async fn change(engine: &Engine, sql: &str) -> u64 {
    let batches = run(engine, sql).await;
    batches[0].column(0).as_primitive::<UInt64Type>().value(0)
}

async fn count(engine: &Engine, table: &str) -> i64 {
    let batches = run(engine, &format!("SELECT count(*) FROM {table}")).await;
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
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

/// A table of the numbers 1..=1000, in ten files of a hundred each.
async fn numbers(engine: &Engine) {
    run(engine, "CREATE TABLE log (n BIGINT)").await;
    for batch in 0..10 {
        let (first, last) = (batch * 100 + 1, (batch + 1) * 100);
        run(
            engine,
            &format!("INSERT INTO log SELECT value FROM generate_series({first}, {last})"),
        )
        .await;
    }
}

#[tokio::test]
async fn delete_removes_the_matching_rows_and_rewrites_only_their_files() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;
    let before = data_files(dir.path(), "log");
    assert_eq!(before.len(), 10);

    // All of 301..=400, and part of the files on either side.
    let deleted = change(&engine, "DELETE FROM log WHERE n > 250 AND n <= 420").await;
    assert_eq!(deleted, 170);
    assert_batches_eq!(
        [
            "+----------+-------+--------+",
            "| count(*) | below | above  |",
            "+----------+-------+--------+",
            "| 830      | 31375 | 412090 |",
            "+----------+-------+--------+",
        ],
        &run(
            &engine,
            "SELECT count(*), sum(n) FILTER (WHERE n <= 250) AS below,
                    sum(n) FILTER (WHERE n > 420) AS above
             FROM log"
        )
        .await
    );

    // Seven files had no matching row and are carried over, one lost every
    // row and is gone, two were rewritten.
    let after = data_files(dir.path(), "log");
    assert_eq!(after.len(), 9);
    let carried_over = after.iter().filter(|file| before.contains(file)).count();
    assert_eq!(carried_over, 7);
}

#[tokio::test]
async fn delete_leaves_rows_where_the_predicate_is_null() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE readings (id INT, value INT);
         INSERT INTO readings VALUES (1, 10), (2, NULL), (3, 30), (4, NULL)",
    )
    .await;

    assert_eq!(
        change(&engine, "DELETE FROM readings WHERE value > 5").await,
        2
    );
    assert_batches_eq!(
        [
            "+----+-------+",
            "| id | value |",
            "+----+-------+",
            "| 2  |       |",
            "| 4  |       |",
            "+----+-------+",
        ],
        &run(&engine, "SELECT * FROM readings ORDER BY id").await
    );
}

#[tokio::test]
async fn delete_accepts_subqueries() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;
    run(
        &engine,
        "CREATE TABLE banned AS SELECT value AS n FROM generate_series(1, 1000, 10)",
    )
    .await;

    // Uncorrelated, correlated, and reading the table being changed.
    assert_eq!(
        change(
            &engine,
            "DELETE FROM log WHERE n IN (SELECT n FROM banned WHERE n < 500)"
        )
        .await,
        50
    );
    assert_eq!(
        change(
            &engine,
            "DELETE FROM log WHERE EXISTS (SELECT 1 FROM banned WHERE banned.n = log.n)"
        )
        .await,
        50
    );
    assert_eq!(
        change(
            &engine,
            "DELETE FROM log WHERE n > (SELECT max(n) - 9 FROM log)"
        )
        .await,
        9
    );
    assert_eq!(count(&engine, "log").await, 891);
    assert_eq!(
        count(&engine, "log JOIN banned ON log.n = banned.n").await,
        0
    );
}

#[tokio::test]
async fn delete_without_where_and_truncate_empty_the_table() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;

    assert_eq!(change(&engine, "DELETE FROM log").await, 1000);
    assert_eq!(count(&engine, "log").await, 0);
    assert!(data_files(dir.path(), "log").is_empty());

    // The table is still there, with its columns, and takes rows again.
    run(&engine, "INSERT INTO log VALUES (1), (2), (3)").await;
    assert_eq!(count(&engine, "log").await, 3);
    run(&engine, "TRUNCATE TABLE log").await;
    assert_eq!(count(&engine, "log").await, 0);
    assert_eq!(change(&engine, "DELETE FROM log").await, 0);

    run(&engine, "INSERT INTO log VALUES (7)").await;
    drop(engine);
    let engine = open(dir.path()).await;
    assert_batches_eq!(
        ["+---+", "| n |", "+---+", "| 7 |", "+---+"],
        &run(&engine, "SELECT * FROM log").await
    );
    // Only the current generation is left on disk.
    assert_eq!(table_dirs(dir.path()).len(), 1);
}

#[tokio::test]
async fn update_changes_only_the_matching_rows() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE stock (id INT NOT NULL, name VARCHAR, held INT, sold INT, price DECIMAL(10, 2));
         INSERT INTO stock VALUES (1, 'nut', 10, 0, 0.10), (2, 'bolt', 20, 5, 0.25);
         INSERT INTO stock VALUES (3, 'gear', 0, 7, 4.00), (4, 'belt', NULL, 1, 9.50)",
    )
    .await;

    // New values are computed from the row as it was, so this swaps.
    assert_eq!(
        change(
            &engine,
            "UPDATE stock SET held = sold, sold = held WHERE id = 2"
        )
        .await,
        1
    );
    // An assignment is not evaluated for rows the WHERE clause excludes:
    // `held` is 0 for id 3.
    assert_eq!(
        change(
            &engine,
            "UPDATE stock SET sold = 100 / held, name = upper(name) WHERE held > 0"
        )
        .await,
        2
    );
    // The table can be named through an alias, and values are cast to the
    // column's type.
    assert_eq!(
        change(
            &engine,
            "UPDATE stock AS s SET price = s.price * 2 WHERE s.name = 'gear'"
        )
        .await,
        1
    );
    assert_batches_eq!(
        [
            "+----+------+------+------+-------+",
            "| id | name | held | sold | price |",
            "+----+------+------+------+-------+",
            "| 1  | NUT  | 10   | 10   | 0.10  |",
            "| 2  | BOLT | 5    | 20   | 0.25  |",
            "| 3  | gear | 0    | 7    | 8.00  |",
            "| 4  | belt |      | 1    | 9.50  |",
            "+----+------+------+------+-------+",
        ],
        &run(&engine, "SELECT * FROM stock ORDER BY id").await
    );

    // Without WHERE, every row.
    assert_eq!(change(&engine, "UPDATE stock SET held = 1").await, 4);
    assert_eq!(count(&engine, "stock WHERE held = 1").await, 4);
}

#[tokio::test]
async fn update_cannot_put_a_null_in_a_not_null_column() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE stock (id INT NOT NULL, held INT);
         INSERT INTO stock VALUES (1, 10), (2, 20)",
    )
    .await;
    let dirs = table_dirs(dir.path());
    let before = render(&engine, "SELECT * FROM stock ORDER BY id").await;

    let refused = try_run(&engine, "UPDATE stock SET id = NULL WHERE held = 20").await;
    assert!(refused.is_err(), "{refused:?}");

    // The table is as it was, and nothing was left behind.
    assert_eq!(
        render(&engine, "SELECT * FROM stock ORDER BY id").await,
        before
    );
    assert_eq!(table_dirs(dir.path()), dirs);
}

#[tokio::test]
async fn changes_survive_a_restart_and_keep_the_columns_as_declared() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE stock (id INT NOT NULL, name VARCHAR NOT NULL, held INT);
         INSERT INTO stock VALUES (1, 'nut', 10), (2, 'bolt', 20), (3, 'gear', 30)",
    )
    .await;
    let described = render(&engine, "DESCRIBE stock").await;

    change(&engine, "UPDATE stock SET held = held + 1 WHERE id <> 2").await;
    change(&engine, "DELETE FROM stock WHERE id = 1").await;
    let expected = [
        "+----+------+------+",
        "| id | name | held |",
        "+----+------+------+",
        "| 2  | bolt | 20   |",
        "| 3  | gear | 31   |",
        "+----+------+------+",
    ];
    assert_batches_eq!(
        expected,
        &run(&engine, "SELECT * FROM stock ORDER BY id").await
    );
    assert_eq!(render(&engine, "DESCRIBE stock").await, described);
    drop(engine);

    let engine = open(dir.path()).await;
    assert_batches_eq!(
        expected,
        &run(&engine, "SELECT * FROM stock ORDER BY id").await
    );
    assert_eq!(render(&engine, "DESCRIBE stock").await, described);
    // NOT NULL still holds for inserts.
    assert!(
        try_run(&engine, "INSERT INTO stock VALUES (4, NULL, 1)")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_statement_that_matches_nothing_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;
    let dirs = table_dirs(dir.path());
    let files = data_files(dir.path(), "log");

    assert_eq!(change(&engine, "DELETE FROM log WHERE n > 5000").await, 0);
    assert_eq!(
        change(&engine, "UPDATE log SET n = 0 WHERE n IS NULL").await,
        0
    );

    assert_eq!(table_dirs(dir.path()), dirs);
    assert_eq!(data_files(dir.path(), "log"), files);
    assert_eq!(count(&engine, "log").await, 1000);
}

#[tokio::test]
async fn plans_made_earlier_change_the_table_as_it_is_now() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;

    // What a prepared statement holds on to between executions.
    let plan_of = |sql: &str| {
        let statement = engine.parse(sql).unwrap().pop_front().unwrap();
        engine.plan(statement)
    };
    let delete = plan_of("DELETE FROM log WHERE n % 2 = 0").await.unwrap();
    let update = plan_of("UPDATE log SET n = -n WHERE n > 990")
        .await
        .unwrap();
    let select = plan_of("SELECT count(*), min(n) FROM log").await.unwrap();

    // The files the plans were made against are replaced twice over.
    engine.compact_table("log").await.unwrap().unwrap();
    run(
        &engine,
        "INSERT INTO log SELECT value FROM generate_series(1001, 1010)",
    )
    .await;

    engine.run(delete).await.unwrap().collect().await.unwrap();
    engine.run(update).await.unwrap().collect().await.unwrap();
    assert_batches_eq!(
        [
            "+----------+------------+",
            "| count(*) | min(log.n) |",
            "+----------+------------+",
            "| 505      | -1009      |",
            "+----------+------------+",
        ],
        &engine.run(select).await.unwrap().collect().await.unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_racing_inserts_and_compactions_lose_no_rows() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(open(dir.path()).await);
    run(&engine, "CREATE TABLE log (n BIGINT)").await;

    // Each insert adds ten rows to keep and ten, negative, to delete.
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let engine = engine.clone();
            tokio::spawn(async move {
                for batch in 0..15 {
                    let first = writer * 10_000 + batch * 10;
                    let insert = format!(
                        "INSERT INTO log
                         SELECT value FROM generate_series({}, {})
                         UNION ALL
                         SELECT -value FROM generate_series({}, {})",
                        first + 1,
                        first + 10,
                        first + 1,
                        first + 10
                    );
                    run(&engine, &insert).await;
                }
            })
        })
        .collect();
    let changer = {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut deleted = 0;
            for round in 0..40 {
                deleted += change(&engine, "DELETE FROM log WHERE n < 0").await;
                if round % 4 == 0 {
                    engine.compact_table("log").await.unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(3)).await;
            }
            deleted
        })
    };
    for writer in writers {
        writer.await.unwrap();
    }
    let deleted = changer.await.unwrap() + change(&engine, "DELETE FROM log WHERE n < 0").await;

    // Every negative row was deleted exactly once and no other row was.
    assert_eq!(deleted, 600);
    assert_eq!(count(&engine, "log").await, 600);
    assert_eq!(count(&engine, "log WHERE n > 0").await, 600);
    let distinct = run(&engine, "SELECT count(DISTINCT n) FROM log").await;
    assert_eq!(
        distinct[0].column(0).as_primitive::<Int64Type>().value(0),
        600
    );
}

#[tokio::test]
async fn a_query_in_flight_survives_a_delete() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;

    // Planned and started, but not yet read to the end.
    let statement = engine
        .parse("SELECT n FROM log")
        .unwrap()
        .pop_front()
        .unwrap();
    let frame = engine.execute(statement).await.unwrap();
    let mut stream = frame.execute_stream().await.unwrap();

    assert_eq!(change(&engine, "DELETE FROM log").await, 1000);

    let mut rows = 0;
    while let Some(batch) = futures::StreamExt::next(&mut stream).await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 1000);
    assert_eq!(count(&engine, "log").await, 0);
}

#[tokio::test]
async fn update_from_another_table_is_refused() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(
        &engine,
        "CREATE TABLE stock (id INT, held INT);
         INSERT INTO stock VALUES (1, 10);
         CREATE TABLE deliveries (id INT, amount INT);
         INSERT INTO deliveries VALUES (1, 5)",
    )
    .await;

    let refused = try_run(
        &engine,
        "UPDATE stock SET held = held + d.amount FROM deliveries d WHERE stock.id = d.id",
    )
    .await
    .unwrap_err();
    assert!(
        refused.to_string().contains("not supported"),
        "unexpected error: {refused}"
    );
    assert_eq!(count(&engine, "stock WHERE held = 10").await, 1);
}

#[tokio::test]
async fn external_tables_cannot_be_changed() {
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

    for statement in [
        "DELETE FROM outside",
        "UPDATE outside SET a = 2",
        "TRUNCATE TABLE outside",
    ] {
        let refused = try_run(&engine, statement).await.unwrap_err();
        assert!(
            refused.to_string().contains("not supported"),
            "{statement}: {refused}"
        );
    }
    assert_eq!(count(&engine, "outside").await, 1);
}

#[tokio::test]
async fn in_memory_tables_accept_delete_and_update() {
    let engine = Engine::new(&Config::default()).await.unwrap();
    run(
        &engine,
        "CREATE TABLE scratch (id INT, held INT);
         INSERT INTO scratch VALUES (1, 10), (2, 20), (3, 30)",
    )
    .await;

    assert_eq!(change(&engine, "DELETE FROM scratch WHERE id = 1").await, 1);
    assert_eq!(
        change(&engine, "UPDATE scratch SET held = held + 1 WHERE id = 3").await,
        1
    );
    assert_batches_eq!(
        [
            "+----+------+",
            "| id | held |",
            "+----+------+",
            "| 2  | 20   |",
            "| 3  | 31   |",
            "+----+------+",
        ],
        &run(&engine, "SELECT * FROM scratch ORDER BY id").await
    );
}

#[tokio::test]
async fn explain_and_sql_level_execute_are_refused_without_changing_anything() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    numbers(&engine).await;

    let refused = try_run(
        &engine,
        "PREPARE trim AS DELETE FROM log WHERE n > $1; EXECUTE trim(500)",
    )
    .await
    .unwrap_err();
    assert!(
        refused.to_string().contains("statement of its own"),
        "unexpected error: {refused}"
    );
    let refused = try_run(&engine, "EXPLAIN ANALYZE DELETE FROM log WHERE n > 500")
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("statement of its own"),
        "unexpected error: {refused}"
    );
    assert_eq!(count(&engine, "log").await, 1000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inserts_through_sql_level_execute_take_part_in_the_locking() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(open(dir.path()).await);
    run(&engine, "CREATE TABLE log (n BIGINT)").await;

    // A session each, as connections have: prepared statements belong to
    // the session, the table to all of them.
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let engine = engine.new_session();
            tokio::spawn(async move {
                let prepare = format!(
                    "PREPARE writer{writer}(BIGINT, BIGINT) AS INSERT INTO log VALUES ($1), ($2)"
                );
                run(&engine, &prepare).await;
                for row in 1..=60 {
                    let n = writer * 10_000 + row;
                    run(&engine, &format!("EXECUTE writer{writer}({n}, -{n})")).await;
                }
            })
        })
        .collect();
    let changer = {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut deleted = 0;
            for round in 0..60 {
                deleted += change(&engine, "DELETE FROM log WHERE n < 0").await;
                if round % 3 == 0 {
                    engine.compact_table("log").await.unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            deleted
        })
    };
    for writer in writers {
        writer.await.unwrap();
    }
    let deleted = changer.await.unwrap() + change(&engine, "DELETE FROM log WHERE n < 0").await;

    assert_eq!(deleted, 240);
    assert_eq!(count(&engine, "log WHERE n > 0").await, 240);
    assert_eq!(count(&engine, "log").await, 240);
}
