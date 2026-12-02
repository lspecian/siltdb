//! The benchmark harness: dataset generation and the query suite.

use std::path::Path;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::util::pretty::pretty_format_batches;
use siltdb::bench::{self, Dataset, QUERIES};
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

/// 20,000 sales: small enough for a debug build, large enough that every
/// query in the suite has rows to return.
const SCALE: f64 = 0.02;

/// A small dataset split over several fact files, like a large one is.
fn small_dataset() -> Dataset {
    Dataset {
        sales_files: 3,
        ..Dataset::for_scale(SCALE).unwrap()
    }
}

async fn engine_over(dir: &Path) -> Engine {
    let engine = Engine::new(&Config::default()).await.unwrap();
    bench::register_tables(&engine, dir).await.unwrap();
    engine
}

async fn query(engine: &Engine, sql: &str) -> String {
    let statement = engine.parse(sql).unwrap().pop_front().unwrap();
    let batches = engine
        .execute(statement)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

/// The single BIGINT a query returns.
async fn scalar(engine: &Engine, sql: &str) -> i64 {
    let statement = engine.parse(sql).unwrap().pop_front().unwrap();
    let batches = engine
        .execute(statement)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let column = batches[0].column(0);
    assert_eq!(column.len(), 1, "{sql}");
    column.as_primitive::<Int64Type>().value(0)
}

#[tokio::test]
async fn generates_a_consistent_star_schema() {
    let dir = TempDir::new().unwrap();
    let dataset = small_dataset();
    let generated = bench::generate(dir.path(), &dataset).unwrap();
    assert_eq!(generated.dataset, dataset);
    assert_eq!(generated.files, 7);
    assert!(generated.bytes > 0);
    assert_eq!(
        std::fs::read_dir(dir.path().join("sales")).unwrap().count(),
        3
    );

    let engine = engine_over(dir.path()).await;
    for (table, rows) in [
        ("sales", dataset.sales),
        ("customers", dataset.customers),
        ("products", dataset.products),
        ("stores", dataset.stores),
        ("dates", dataset.dates),
    ] {
        let count = scalar(&engine, &format!("SELECT count(*) FROM {table}")).await;
        assert_eq!(count as u64, rows, "{table}");
    }

    // Keys are unique, and every fact foreign key resolves.
    for (table, key) in [
        ("sales", "sale_id"),
        ("customers", "customer_id"),
        ("products", "product_id"),
        ("stores", "store_id"),
        ("dates", "date_key"),
    ] {
        let duplicates = scalar(
            &engine,
            &format!("SELECT count(*) - count(DISTINCT {key}) FROM {table}"),
        )
        .await;
        assert_eq!(duplicates, 0, "{table}.{key}");
    }
    for (dimension, key) in [
        ("customers", "customer_id"),
        ("products", "product_id"),
        ("stores", "store_id"),
        ("dates", "date_key"),
    ] {
        let orphans = scalar(
            &engine,
            &format!(
                "SELECT count(*) FROM sales f
                 WHERE NOT EXISTS (SELECT 1 FROM {dimension} d WHERE d.{key} = f.{key})"
            ),
        )
        .await;
        assert_eq!(orphans, 0, "sales.{key}");
    }

    // The fact table repeats the product's list price and derives the amount
    // from it.
    let inconsistent = scalar(
        &engine,
        "SELECT count(*) FROM sales f JOIN products p ON f.product_id = p.product_id
         WHERE f.unit_price <> p.unit_price
            OR f.amount <> round(f.quantity * f.unit_price * (100 - f.discount_pct) / 100, 2)",
    )
    .await;
    assert_eq!(inconsistent, 0);

    // Sales are clustered by date across and within files, and span the
    // whole calendar.
    let out_of_order = scalar(
        &engine,
        "SELECT count(*) FROM (SELECT date_key, lag(date_key) OVER (ORDER BY sale_id) AS previous
                               FROM sales)
         WHERE date_key < previous",
    )
    .await;
    assert_eq!(out_of_order, 0);
    assert_eq!(
        query(
            &engine,
            "SELECT min(date_key) AS first, max(date_key) AS last,
                    count(DISTINCT date_key) AS days FROM sales"
        )
        .await,
        "+----------+----------+------+\n\
         | first    | last     | days |\n\
         +----------+----------+------+\n\
         | 20220101 | 20241231 | 1096 |\n\
         +----------+----------+------+"
    );

    // Foreign keys are skewed: the busiest tenth of customers buys far more
    // than a tenth of the sales.
    let top_decile = scalar(
        &engine,
        &format!(
            "SELECT count(*) FROM sales WHERE customer_id <= {}",
            dataset.customers / 10
        ),
    )
    .await;
    assert!(top_decile as u64 > dataset.sales / 4, "{top_decile}");
}

#[tokio::test]
async fn the_same_scale_generates_identical_results() {
    let first = TempDir::new().unwrap();
    let second = TempDir::new().unwrap();
    let dataset = small_dataset();
    bench::generate(first.path(), &dataset).unwrap();
    // A different file layout must not change the data.
    bench::generate(
        second.path(),
        &Dataset {
            sales_files: 1,
            ..dataset
        },
    )
    .unwrap();

    let first = engine_over(first.path()).await;
    let second = engine_over(second.path()).await;
    for benchmark in QUERIES {
        assert_eq!(
            query(&first, benchmark.sql).await,
            query(&second, benchmark.sql).await,
            "{}",
            benchmark.name
        );
    }
}

#[tokio::test]
async fn every_query_in_the_suite_runs_and_returns_rows() {
    let dir = TempDir::new().unwrap();
    let dataset = small_dataset();
    bench::generate(dir.path(), &dataset).unwrap();
    let engine = engine_over(dir.path()).await;

    let mut measurements = Vec::new();
    for benchmark in QUERIES {
        let measurement = bench::run_query(&engine, benchmark, 3).await.unwrap();
        assert!(measurement.rows > 0, "{} returned no rows", benchmark.name);
        assert_eq!(measurement.warm.len(), 2, "{}", benchmark.name);
        assert!(measurement.warm_min() <= measurement.warm_median());
        measurements.push(measurement);
    }

    let full_sort = measurements
        .iter()
        .find(|measurement| measurement.name == "full_sort")
        .unwrap();
    assert_eq!(full_sort.rows, dataset.sales);
    // Sorting the fact table holds it in the memory pool.
    assert!(full_sort.pool_peak > 0);

    let report = [
        bench::report_header(),
        bench::report_row(full_sort),
        bench::report_totals(&measurements),
    ];
    let width = report[0].len();
    assert!(report.iter().all(|line| line.len() == width), "{report:#?}");
}

#[tokio::test]
async fn regenerating_at_a_smaller_scale_replaces_the_fact_files() {
    let dir = TempDir::new().unwrap();
    bench::generate(dir.path(), &small_dataset()).unwrap();
    let smaller = Dataset::for_scale(0.005).unwrap();
    bench::generate(dir.path(), &smaller).unwrap();

    let engine = engine_over(dir.path()).await;
    let sales = scalar(&engine, "SELECT count(*) FROM sales").await;
    assert_eq!(sales as u64, smaller.sales);
}

#[tokio::test]
async fn running_without_a_dataset_says_how_to_create_one() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::new(&Config::default()).await.unwrap();
    let error = bench::register_tables(&engine, dir.path())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("bench generate"), "{error}");
}
