//! Iceberg tables, read from tables pyiceberg wrote (`tests/data/iceberg`).
//! The expected answers are pyiceberg's own, printed by its generator.

use std::path::{Path, PathBuf};

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::DataFusionError;
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

fn warehouse() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/iceberg/warehouse/db")
}

async fn engine() -> Engine {
    Engine::new(&Config::default()).await.unwrap()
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

/// The first column of a one-row result.
async fn number(engine: &Engine, sql: &str) -> i64 {
    let batches = run(engine, sql).await;
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

async fn create(engine: &Engine, name: &str, location: &Path) {
    run(
        engine,
        &format!(
            "CREATE EXTERNAL TABLE {name} STORED AS ICEBERG LOCATION '{}'",
            location.display()
        ),
    )
    .await;
}

/// The table's metadata files, oldest first.
fn metadata_files(table: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".metadata.json"))
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn reads_the_current_snapshot_of_a_partitioned_table() {
    let engine = engine().await;
    create(&engine, "events", &warehouse().join("events")).await;
    let summary = pretty_format_batches(
        &run(
            &engine,
            "SELECT count(*) AS n, sum(id) AS ids, count(*) FILTER (WHERE kind = 'buy') AS buy
             FROM events",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(summary.contains("| 60 | 1770 | 20  |"), "{summary}");

    // Ids 0..60 are an hour apart from midnight on 2024-01-01: from 02:00
    // on the 2nd, ids 50 to 59, of which 50, 53, 56 and 59 are buys.
    assert_eq!(
        number(
            &engine,
            "SELECT count(*) FROM events
             WHERE kind = 'buy' AND ts >= TIMESTAMP '2024-01-03 02:00:00'",
        )
        .await,
        4
    );
    let plan =
        pretty_format_batches(&run(&engine, "EXPLAIN SELECT id FROM events WHERE id > 50").await)
            .unwrap()
            .to_string();
    assert!(plan.contains("predicate=id@0 > 50"), "{plan}");
}

/// The data files a query's scan reads: with no more files than
/// partitions, the number of file groups its plan shows.
async fn files_scanned(engine: &Engine, sql: &str) -> usize {
    let plan = pretty_format_batches(&run(engine, &format!("EXPLAIN {sql}")).await)
        .unwrap()
        .to_string();
    match plan.split_once("file_groups={") {
        Some((_, rest)) => rest
            .split(' ')
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("{plan}")),
        None => 0,
    }
}

#[tokio::test]
async fn skips_files_the_manifests_rule_out() {
    let engine = engine().await;
    // One file per group.
    run(&engine, "SET datafusion.execution.target_partitions = 32").await;
    create(&engine, "events", &warehouse().join("events")).await;
    // Three days and three kinds, over three appends: 15 files.
    assert_eq!(files_scanned(&engine, "SELECT id FROM events").await, 15);
    assert_eq!(
        files_scanned(&engine, "SELECT id FROM events WHERE kind = 'buy'").await,
        5
    );
    let late_buys = "SELECT count(*) FROM events
                     WHERE kind = 'buy' AND ts >= TIMESTAMP '2024-01-03 02:00:00'";
    assert_eq!(files_scanned(&engine, late_buys).await, 1);
    assert_eq!(number(&engine, late_buys).await, 4);
    assert_eq!(
        files_scanned(&engine, "SELECT id FROM events WHERE kind IS NULL").await,
        0
    );
    assert_eq!(
        number(&engine, "SELECT count(*) FROM events WHERE kind IS NULL").await,
        0
    );

    // With deletes: ids above 1200 were all written by the second insert.
    create(&engine, "mor", &warehouse().join("../trino/mor")).await;
    let late = "SELECT count(*) FROM mor WHERE id > 1200";
    assert_eq!(files_scanned(&engine, late).await, 1);
    assert_eq!(number(&engine, late).await, 270);
}

#[tokio::test]
async fn reads_format_v1_and_copy_on_write_deletes() {
    let engine = engine().await;
    create(&engine, "v1", &warehouse().join("events_v1")).await;
    create(&engine, "deleted", &warehouse().join("deleted")).await;
    assert_eq!(number(&engine, "SELECT count(*) FROM v1").await, 100);
    assert_eq!(number(&engine, "SELECT count(*) FROM deleted").await, 20);
    assert_eq!(
        number(&engine, "SELECT count(*) FROM deleted WHERE kind = 'buy'").await,
        0
    );
}

#[tokio::test]
async fn applies_position_deletes() {
    // Written by Trino: a DELETE of every tenth id, then an UPDATE of ids
    // 100 to 120, both as position-delete files. The answers are Trino's.
    let engine = engine().await;
    create(&engine, "mor", &warehouse().join("../trino/mor")).await;
    let summary = pretty_format_batches(
        &run(
            &engine,
            "SELECT count(*) AS n, sum(id) AS ids, sum(amount) AS amount,
                    count(*) FILTER (WHERE amount = -1) AS updated
             FROM mor",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(
        summary.contains("| 1350 | 1012500 | 364617.0 | 18      |"),
        "{summary}"
    );
    assert_eq!(
        number(&engine, "SELECT count(*) FROM mor WHERE id % 10 = 0").await,
        0
    );
    let updated = pretty_format_batches(
        &run(
            &engine,
            "SELECT id, amount FROM mor WHERE id BETWEEN 99 AND 101 ORDER BY id",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(
        updated.contains("| 99  | 49.5   |") && updated.contains("| 101 | -1.0   |"),
        "{updated}"
    );
    assert!(!updated.contains("| 100 "), "{updated}");
}

#[tokio::test]
async fn applies_deletion_vectors() {
    // Format v3, written by Trino: deletes and an update as deletion vectors
    // in Puffin files, the second delete's replacing the first's. The
    // answers are Trino's.
    let engine = engine().await;
    create(&engine, "dv", &warehouse().join("../trino/dv")).await;
    let summary = pretty_format_batches(
        &run(
            &engine,
            "SELECT count(*) AS n, sum(id) AS ids, sum(amount) AS amount,
                    count(*) FILTER (WHERE amount = -1) AS updated
             FROM dv",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(
        summary.contains("| 3195 | 6507507 | 2502292.5 | 25      |"),
        "{summary}"
    );
    assert_eq!(
        number(&engine, "SELECT count(*) FROM dv WHERE id % 7 = 0").await,
        0
    );
}

#[tokio::test]
async fn applies_equality_deletes() {
    // Deletes by id (3 and 7) and by (kind, v), NULL included, then a later
    // commit adds id 3 back, which the earlier delete does not touch. The
    // answers are Trino's.
    let engine = engine().await;
    create(&engine, "eq", &warehouse().join("equality")).await;
    let summary =
        pretty_format_batches(&run(&engine, "SELECT count(*) AS n, sum(id) AS ids FROM eq").await)
            .unwrap()
            .to_string();
    assert!(summary.contains("| 32 | 933 |"), "{summary}");
    assert_eq!(
        number(&engine, "SELECT count(*) FROM eq WHERE id < 10").await,
        7
    );
    let rows = pretty_format_batches(
        &run(
            &engine,
            "SELECT id, kind, v FROM eq WHERE id IN (0, 3, 5, 7, 8) ORDER BY id",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(
        rows.contains("| 3  | click | 3 |") && rows.contains("| 8  | buy   | 8 |"),
        "{rows}"
    );
    assert_eq!(rows.matches("\n| ").count(), 3, "{rows}");
    // Columns the deletes compare need not be selected.
    assert_eq!(number(&engine, "SELECT count(kind) FROM eq").await, 32);
}

#[tokio::test]
async fn reads_earlier_snapshots() {
    let engine = engine().await;
    let table = warehouse().join("events");
    let files = metadata_files(&table);
    let newest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(files.last().unwrap()).unwrap()).unwrap();
    let first = newest["snapshots"][0]["snapshot-id"].as_i64().unwrap();

    run(
        &engine,
        &format!(
            "CREATE EXTERNAL TABLE first STORED AS ICEBERG LOCATION '{}'
             OPTIONS ('snapshot_id' '{first}')",
            table.display()
        ),
    )
    .await;
    assert_eq!(number(&engine, "SELECT count(*) FROM first").await, 20);

    // A metadata file as the location pins the table to that version: the
    // second file is the table after its first append.
    create(&engine, "pinned", &files[1]).await;
    assert_eq!(number(&engine, "SELECT count(*) FROM pinned").await, 20);

    let missing = try_run(
        &engine,
        &format!(
            "CREATE EXTERNAL TABLE nope STORED AS ICEBERG LOCATION '{}'
             OPTIONS ('snapshot_id' '42')",
            table.display()
        ),
    )
    .await
    .unwrap_err();
    assert!(missing.to_string().contains("no snapshot 42"), "{missing}");
}

#[tokio::test]
async fn sees_commits_made_after_the_table_was_created() {
    let dir = TempDir::new().unwrap();
    let table = dir.path().join("events_v1");
    copy_dir(&warehouse().join("events_v1"), &table);
    let files = metadata_files(&table);

    let engine = engine().await;
    create(&engine, "t", &table).await;
    assert_eq!(number(&engine, "SELECT count(*) FROM t").await, 100);

    // A newer metadata file, as a commit would write: this one points back
    // at the table after its first append.
    std::fs::copy(&files[1], table.join("metadata/00009-later.metadata.json")).unwrap();
    assert_eq!(number(&engine, "SELECT count(*) FROM t").await, 50);
}

#[tokio::test]
async fn finds_renamed_columns_by_field_id() {
    // amount was renamed price after ids 0 to 9 were written: their file
    // still calls it amount. pyiceberg's sum of price is 90.0.
    let engine = engine().await;
    create(&engine, "renamed", &warehouse().join("renamed")).await;
    let summary = pretty_format_batches(
        &run(
            &engine,
            "SELECT count(*) AS n, count(price) AS priced, sum(price) AS total FROM renamed",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(summary.contains("| 20 | 18     | 90.0  |"), "{summary}");
    let early = pretty_format_batches(
        &run(
            &engine,
            "SELECT id, price FROM renamed WHERE price > 4 AND price < 6 ORDER BY id",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(
        early.contains("| 9  | 4.5   |") && early.contains("| 11 | 5.5   |"),
        "{early}"
    );
}

#[tokio::test]
async fn refuses_what_it_cannot_read_correctly() {
    let engine = engine().await;
    for (sql, message) in [
        (
            "CREATE EXTERNAL TABLE a (x INT) STORED AS ICEBERG LOCATION '{}'",
            "columns from",
        ),
        (
            "CREATE EXTERNAL TABLE b STORED AS ICEBERG LOCATION '{}' OPTIONS ('nope' '1')",
            "unknown option nope",
        ),
        (
            "CREATE EXTERNAL TABLE c STORED AS ICEBERG LOCATION '{}/missing'",
            "no Iceberg table metadata",
        ),
    ] {
        let sql = sql.replace("{}", &warehouse().join("events").display().to_string());
        let error = try_run(&engine, &sql).await.unwrap_err();
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
}

#[tokio::test]
async fn tables_are_remembered_across_restarts() {
    let dir = TempDir::new().unwrap();
    let config = Config::parse(&format!(
        "[storage]\ndata_dir = \"{}\"",
        dir.path().display()
    ))
    .unwrap();
    let engine = Engine::new(&config).await.unwrap();
    create(&engine, "events", &warehouse().join("events")).await;
    drop(engine);

    let engine = Engine::new(&config).await.unwrap();
    assert_eq!(number(&engine, "SELECT count(*) FROM events").await, 60);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
