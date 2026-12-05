//! End-to-end SQL execution against Parquet files on local disk.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::assert_batches_eq;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::{ExecutionPlan, collect};
use siltdb::config::Config;
use siltdb::engine::Engine;
use tempfile::TempDir;

const CUSTOMERS: i64 = 10;

fn write_parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    // Small row groups so row-group pruning has something to prune.
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(path).unwrap(),
        batch.schema(),
        Some(properties),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// Orders with ids in `ids`, `customer_id = id % CUSTOMERS`, `amount = id`.
fn write_orders(path: &Path, ids: std::ops::Range<i64>) {
    write_parquet(
        path,
        vec![
            ("id", Arc::new(Int64Array::from_iter_values(ids.clone()))),
            (
                "customer_id",
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id % CUSTOMERS),
                )),
            ),
            (
                "amount",
                Arc::new(Float64Array::from_iter_values(ids.map(|id| id as f64))),
            ),
        ],
    );
}

fn write_customers(path: &Path) {
    write_parquet(
        path,
        vec![
            ("id", Arc::new(Int64Array::from_iter_values(0..CUSTOMERS))),
            (
                "name",
                Arc::new(StringArray::from_iter_values(
                    (0..CUSTOMERS).map(|id| format!("customer-{id}")),
                )),
            ),
        ],
    );
}

/// Runs every statement in `sql`, returning the last statement's result.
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

async fn run_to_string(engine: &Engine, sql: &str) -> String {
    pretty_format_batches(&run(engine, sql).await)
        .unwrap()
        .to_string()
}

fn spill_count(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let own = plan.metrics().and_then(|m| m.spill_count()).unwrap_or(0);
    own + plan.children().into_iter().map(spill_count).sum::<usize>()
}

#[tokio::test]
async fn queries_table_declared_in_config() {
    let dir = TempDir::new().unwrap();
    let orders = dir.path().join("orders.parquet");
    write_orders(&orders, 0..10_000);

    let config = Config::parse(&format!(
        "[[table]]\nname = \"orders\"\nlocation = \"{}\"",
        orders.display()
    ))
    .unwrap();
    let engine = Engine::new(&config).await.unwrap();

    let result = run(
        &engine,
        "SELECT count(*) AS orders, sum(amount) AS total, max(id) AS max_id FROM orders",
    )
    .await;
    assert_batches_eq!(
        [
            "+--------+------------+--------+",
            "| orders | total      | max_id |",
            "+--------+------------+--------+",
            "| 10000  | 49995000.0 | 9999   |",
            "+--------+------------+--------+",
        ],
        &result
    );
}

#[tokio::test]
async fn create_external_table_then_join_in_one_script() {
    let dir = TempDir::new().unwrap();
    let orders_dir = dir.path().join("orders");
    std::fs::create_dir(&orders_dir).unwrap();
    write_orders(&orders_dir.join("part-0.parquet"), 0..5_000);
    write_orders(&orders_dir.join("part-1.parquet"), 5_000..10_000);
    let customers = dir.path().join("customers.parquet");
    write_customers(&customers);

    let engine = Engine::new(&Config::default()).await.unwrap();
    let result = run(
        &engine,
        &format!(
            "CREATE EXTERNAL TABLE orders STORED AS PARQUET LOCATION '{}';
             CREATE EXTERNAL TABLE customers STORED AS PARQUET LOCATION '{}';
             SELECT c.name, count(*) AS orders, sum(o.amount) AS total
             FROM orders o JOIN customers c ON o.customer_id = c.id
             GROUP BY c.name ORDER BY c.name LIMIT 3;",
            orders_dir.display(),
            customers.display(),
        ),
    )
    .await;
    assert_batches_eq!(
        [
            "+------------+--------+-----------+",
            "| name       | orders | total     |",
            "+------------+--------+-----------+",
            "| customer-0 | 1000   | 4995000.0 |",
            "| customer-1 | 1000   | 4996000.0 |",
            "| customer-2 | 1000   | 4997000.0 |",
            "+------------+--------+-----------+",
        ],
        &result
    );
}

#[tokio::test]
async fn filters_are_pushed_into_the_parquet_scan() {
    let dir = TempDir::new().unwrap();
    let orders = dir.path().join("orders.parquet");
    write_orders(&orders, 0..10_000);

    let engine = Engine::new(&Config::default()).await.unwrap();
    engine
        .register_parquet("orders", &orders.display().to_string())
        .await
        .unwrap();
    let query = "SELECT amount FROM orders WHERE id = 4242";

    let plan = run_to_string(&engine, &format!("EXPLAIN {query}")).await;
    assert!(plan.contains("predicate=id@0 = 4242"), "{plan}");
    assert!(plan.contains("pruning_predicate="), "{plan}");
    // With pushdown the scan applies the filter itself.
    assert!(!plan.contains("FilterExec"), "{plan}");

    // 10 row groups of 1000 rows; min/max statistics leave exactly one.
    let analyzed = run_to_string(&engine, &format!("EXPLAIN ANALYZE {query}")).await;
    assert!(analyzed.contains("output_rows=1"), "{analyzed}");
    assert!(
        analyzed.contains("row_groups_pruned_statistics=10 total \u{2192} 1 matched"),
        "{analyzed}"
    );

    let result = run(&engine, query).await;
    assert_batches_eq!(
        [
            "+--------+",
            "| amount |",
            "+--------+",
            "| 4242.0 |",
            "+--------+"
        ],
        &result
    );
}

#[tokio::test]
async fn engine_and_datafusion_options_are_applied() {
    let config = Config::parse(
        r#"
        [engine]
        target_partitions = 3
        batch_size = 1024

        [datafusion]
        execution.parquet.reorder_filters = false
        "#,
    )
    .unwrap();
    let engine = Engine::new(&config).await.unwrap();

    let state = engine.context().state();
    let options = state.config().options();
    assert_eq!(options.execution.target_partitions, 3);
    assert_eq!(options.execution.batch_size.get(), 1024);
    assert!(options.execution.parquet.pushdown_filters);
    assert!(options.execution.parquet.enable_page_index);
    assert!(!options.execution.parquet.reorder_filters);
    assert!(options.catalog.information_schema);
}

#[tokio::test]
async fn sort_larger_than_memory_spills_to_disk() {
    const ROWS: i64 = 1_000_000;
    let dir = TempDir::new().unwrap();
    let spill_dir = dir.path().join("spill");
    let table = dir.path().join("events.parquet");
    write_parquet(
        &table,
        vec![
            // A multiplicative hash scatters the sort key.
            (
                "key",
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|i| i.wrapping_mul(2_654_435_761) % 1_000_003),
                )),
            ),
            (
                "payload",
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| format!("payload-{i:032}")),
                )),
            ),
        ],
    );

    let config = Config::parse(&format!(
        r#"
        [engine]
        # One partition, so that the sort is the only thing holding memory.
        # With several, each partition's merge of its spilled runs and the
        # merge of the partitions hold memory at once, and with a pool this
        # small that fails now and then (about one run in forty on Linux)
        # instead of spilling further.
        target_partitions = 1
        memory_limit_mb = 32
        spill_dir = "{}"

        [datafusion]
        execution.sort_spill_reservation_bytes = 4194304

        [[table]]
        name = "events"
        location = "{}"
        "#,
        spill_dir.display(),
        table.display()
    ))
    .unwrap();
    let engine = Engine::new(&config).await.unwrap();

    let statement = engine
        .parse("SELECT key, payload FROM events ORDER BY key, payload")
        .unwrap()
        .pop_front()
        .unwrap();
    let plan = engine
        .execute(statement)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(plan.clone(), engine.context().task_ctx())
        .await
        .unwrap();

    assert!(spill_count(&plan) > 0, "expected the sort to spill");
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        ROWS as usize
    );

    let keys: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            column.values().to_vec()
        })
        .collect();
    assert!(keys.is_sorted(), "output is not sorted");
}

/// The physical plan of `sql` and the rows it returns.
async fn planned(engine: &Engine, sql: &str) -> (String, Vec<RecordBatch>) {
    let statement = engine.parse(sql).unwrap().pop_front().unwrap();
    let plan = engine
        .execute(statement)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(plan.clone(), engine.context().task_ctx())
        .await
        .unwrap();
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    (shown, batches)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_sorts_are_merged_in_parallel_and_come_out_the_same() {
    const ROWS: i64 = 600_000;
    let dir = TempDir::new().unwrap();
    let table = dir.path().join("events.parquet");
    write_parquet(
        &table,
        vec![
            // Scattered, with many ties and some nulls, so that ranges have
            // to be cut between equal keys and around NULL.
            (
                "key",
                Arc::new(Int64Array::from_iter((0..ROWS).map(|i| {
                    (i % 97 != 0).then(|| i.wrapping_mul(2_654_435_761) % 5_003)
                }))),
            ),
            ("id", Arc::new(Int64Array::from_iter_values(0..ROWS))),
        ],
    );
    let engine_with = |parallel: bool| {
        let config = Config::parse(&format!(
            "[engine]\ntarget_partitions = 4\nparallel_merge = {parallel}\n\
             [[table]]\nname = \"events\"\nlocation = \"{}\"",
            table.display()
        ))
        .unwrap();
        async move { Engine::new(&config).await.unwrap() }
    };
    let parallel = engine_with(true).await;
    let plain = engine_with(false).await;

    for order in [
        "key, id",
        "key DESC NULLS FIRST, id DESC",
        "key % 7, key NULLS FIRST, id",
    ] {
        let sql = format!("SELECT key, id FROM events ORDER BY {order}");
        let (plan, rows) = planned(&parallel, &sql).await;
        assert!(plan.contains("ParallelMergeExec"), "{plan}");
        let (plain_plan, expected) = planned(&plain, &sql).await;
        assert!(
            plain_plan.contains("SortPreservingMergeExec"),
            "{plain_plan}"
        );
        assert!(!plain_plan.contains("ParallelMergeExec"), "{plain_plan}");

        // `id` is unique, so the order is fully determined and the two
        // must agree row for row.
        let ids = |batches: &[RecordBatch]| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column(1).as_any().downcast_ref::<Int64Array>();
                    column.unwrap().values().to_vec()
                })
                .collect()
        };
        let (rows, expected) = (ids(&rows), ids(&expected));
        assert_eq!(rows.len(), ROWS as usize, "{order}");
        assert!(
            rows == expected,
            "ORDER BY {order} differs from the plain merge"
        );
    }

    // A limit only wants the first rows; the plain merge stays.
    let (plan, rows) = planned(
        &parallel,
        "SELECT key, id FROM events ORDER BY key, id LIMIT 5",
    )
    .await;
    assert!(!plan.contains("ParallelMergeExec"), "{plan}");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anti_joins_against_a_key_set_return_the_hash_joins_rows() {
    let dir = TempDir::new().unwrap();
    // Customers 0..3000 with some NULL ids, over three files; orders by
    // some of them, with duplicates, NULLs, negative ids and ids past 32
    // bits.
    let customers = dir.path().join("customers");
    std::fs::create_dir(&customers).unwrap();
    for part in 0..3i64 {
        let ids = (part * 1000)..((part + 1) * 1000);
        write_parquet(
            &customers.join(format!("part-{part}.parquet")),
            vec![
                (
                    "id",
                    Arc::new(Int64Array::from_iter(
                        ids.clone().map(|i| (i % 211 != 0).then_some(i)),
                    )),
                ),
                (
                    "segment",
                    Arc::new(StringArray::from_iter_values(
                        ids.map(|i| ["a", "b", "c"][(i % 3) as usize]),
                    )),
                ),
            ],
        );
    }
    let orders = dir.path().join("orders.parquet");
    write_parquet(
        &orders,
        vec![
            (
                "customer",
                Arc::new(Int64Array::from_iter((0..20_000i64).map(|i| {
                    match i % 50 {
                        0 => None,
                        1 => Some(-(i % 7)),
                        2 => Some((1 << 40) + i % 5),
                        _ => Some(i.wrapping_mul(2_654_435_761) % 2_500),
                    }
                }))),
            ),
            (
                "amount",
                Arc::new(Float64Array::from_iter_values(
                    (0..20_000).map(|i| f64::from(i % 100)),
                )),
            ),
        ],
    );
    let engine_with = |sets: bool| {
        let config = Config::parse(&format!(
            "[engine]\ntarget_partitions = 4\nset_anti_joins = {sets}\n\
             [[table]]\nname = \"customers\"\nlocation = \"{}/\"\n\
             [[table]]\nname = \"orders\"\nlocation = \"{}\"",
            customers.display(),
            orders.display()
        ))
        .unwrap();
        async move { Engine::new(&config).await.unwrap() }
    };
    let sets = engine_with(true).await;
    let plain = engine_with(false).await;
    let rendered = |batches: &[RecordBatch]| pretty_format_batches(batches).unwrap().to_string();

    for (sql, replaced) in [
        (
            "SELECT segment, count(*), count(id) FROM customers c
             WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id)
             GROUP BY segment ORDER BY segment",
            true,
        ),
        (
            "SELECT count(*), count(customer), sum(amount) FROM orders o
             WHERE NOT EXISTS (SELECT 1 FROM customers c
                               WHERE c.id = o.customer AND c.segment = 'b')",
            true,
        ),
        (
            "SELECT count(*) FROM customers c
             WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id AND o.amount > 1000)",
            true,
        ),
        // A condition beyond the key, NOT IN's NULL semantics, and a
        // string key stay hash joins.
        (
            "SELECT count(*) FROM customers c
             WHERE NOT EXISTS (SELECT 1 FROM orders o
                               WHERE o.customer = c.id AND o.amount > c.id % 100)",
            false,
        ),
        (
            "SELECT count(*) FROM customers c
             WHERE c.id NOT IN (SELECT customer FROM orders)",
            false,
        ),
        (
            "SELECT count(*) FROM customers c
             WHERE NOT EXISTS (SELECT 1 FROM customers d
                               WHERE d.segment = c.segment AND d.id > 2990)",
            false,
        ),
    ] {
        let (plan, rows) = planned(&sets, sql).await;
        assert_eq!(plan.contains("SetAntiJoinExec"), replaced, "{sql}\n{plan}");
        let (plain_plan, expected) = planned(&plain, sql).await;
        assert!(!plain_plan.contains("SetAntiJoinExec"), "{plain_plan}");
        assert_eq!(rendered(&rows), rendered(&expected), "{sql}");
    }
}

#[tokio::test]
async fn integer_group_bys_return_datafusions_groups() {
    let dir = TempDir::new().unwrap();
    // Sales over three files: a customer key with thousands of values,
    // NULLs, negative ones and -1; a store key with a few; and nullable
    // amounts and prices.
    let sales = dir.path().join("sales");
    std::fs::create_dir(&sales).unwrap();
    for part in 0..3i64 {
        let ids = (part * 20_000)..((part + 1) * 20_000);
        let id = |i: i64| i.wrapping_mul(2_654_435_761) & 0xffff;
        write_parquet(
            &sales.join(format!("part-{part}.parquet")),
            vec![
                (
                    "customer",
                    Arc::new(Int64Array::from_iter(ids.clone().map(|i| match i % 97 {
                        0 => None,
                        1 => Some(-1),
                        2 => Some(-(i % 13)),
                        _ => Some(id(i) % 7_000),
                    }))),
                ),
                (
                    "store",
                    Arc::new(Int32Array::from_iter_values(
                        ids.clone().map(|i| (id(i) % 9) as i32),
                    )),
                ),
                (
                    "day",
                    Arc::new(Date32Array::from_iter_values(
                        ids.clone().map(|i| 19_000 + (i % 30) as i32),
                    )),
                ),
                (
                    "amount",
                    Arc::new(Float64Array::from_iter(
                        ids.clone()
                            .map(|i| (i % 11 != 0).then(|| (id(i) % 500) as f64)),
                    )),
                ),
                (
                    "price",
                    Arc::new(
                        Decimal128Array::from_iter(
                            ids.clone()
                                .map(|i| (i % 7 != 0).then(|| i128::from(id(i)) - 30_000)),
                        )
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                    ),
                ),
                (
                    "method",
                    Arc::new(StringArray::from_iter_values(
                        ids.map(|i| ["card", "cash"][(i % 2) as usize]),
                    )),
                ),
            ],
        );
    }
    let engine_with = |replace: bool| {
        let config = Config::parse(&format!(
            "[engine]\ntarget_partitions = 4\ninteger_group_by = {replace}\n\
             [[table]]\nname = \"sales\"\nlocation = \"{}/\"",
            sales.display()
        ))
        .unwrap();
        async move { Engine::new(&config).await.unwrap() }
    };
    let replaced = engine_with(true).await;
    let plain = engine_with(false).await;
    let rendered = |batches: &[RecordBatch]| pretty_format_batches(batches).unwrap().to_string();

    for (sql, replaces) in [
        (
            "SELECT customer, count(*), count(amount), sum(amount), sum(price), min(price),
                    max(price), min(day), max(store)
             FROM sales GROUP BY customer ORDER BY customer",
            true,
        ),
        (
            "SELECT store, count(*), sum(amount), max(customer) FROM sales
             GROUP BY store ORDER BY store",
            true,
        ),
        (
            "SELECT c.customer, c.orders, c.revenue
             FROM (SELECT customer, count(*) AS orders, sum(price) AS revenue FROM sales
                   GROUP BY customer ORDER BY revenue DESC, customer LIMIT 20) c
             ORDER BY c.revenue DESC, c.customer",
            true,
        ),
        // A string key, two keys, and an aggregate it does not keep stay
        // with DataFusion.
        (
            "SELECT method, count(*) FROM sales GROUP BY method ORDER BY method",
            false,
        ),
        (
            "SELECT store, day, count(*) FROM sales GROUP BY store, day ORDER BY store, day",
            false,
        ),
        (
            "SELECT store, avg(amount) FROM sales GROUP BY store ORDER BY store",
            false,
        ),
    ] {
        let (plan, rows) = planned(&replaced, sql).await;
        assert_eq!(
            plan.contains("IntegerGroupByExec"),
            replaces,
            "{sql}\n{plan}"
        );
        let (plain_plan, expected) = planned(&plain, sql).await;
        assert!(!plain_plan.contains("IntegerGroupByExec"), "{plain_plan}");
        assert_eq!(rendered(&rows), rendered(&expected), "{sql}");
    }
}
