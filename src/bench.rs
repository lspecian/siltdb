//! Benchmark harness: a synthetic star-schema dataset written as Parquet,
//! and a suite of join-heavy and aggregation queries timed against it.
//!
//! The dataset is a retail star: a `sales` fact table clustered by date, and
//! `customers`, `products`, `stores` and `dates` dimensions. Every value is a
//! pure function of its row number, so a given scale always produces the same
//! data and the fact files can be written in parallel.

use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use futures::StreamExt;

use crate::engine::Engine;

/// Fact rows at scale 1.
const SALES_PER_SCALE: f64 = 1_000_000.0;
/// Rows generated and written at a time; also the Parquet row group size, so
/// a row group covers a narrow slice of the date-clustered fact table.
const BATCH_ROWS: u64 = 50_000;
/// Target rows per fact file. Several files let scans parallelise and give
/// file-level pruning on top of row-group pruning.
const SALES_ROWS_PER_FILE: u64 = 250_000;
const MAX_SALES_FILES: u64 = 128;

/// The calendar covers 2022-01-01 through 2024-12-31.
const FIRST_DAY: i32 = 18_993;
const DAYS: u64 = 1_096;

const SEGMENTS: [&str; 4] = ["Consumer", "Corporate", "Home Office", "Small Business"];
const CATEGORIES: [&str; 10] = [
    "Electronics",
    "Grocery",
    "Home",
    "Garden",
    "Toys",
    "Clothing",
    "Sports",
    "Beauty",
    "Automotive",
    "Books",
];
const STORE_FORMATS: [&str; 4] = ["Hypermarket", "Supermarket", "Convenience", "Online"];
/// Weighted by repetition: card payments dominate.
const PAYMENT_METHODS: [&str; 10] = [
    "card", "card", "card", "card", "card", "cash", "cash", "wallet", "wallet", "transfer",
];
/// Weighted by repetition: most sales carry no discount.
const DISCOUNTS_PCT: [i32; 10] = [0, 0, 0, 0, 0, 0, 5, 10, 15, 20];
const COUNTRIES: [(&str, &str); 20] = [
    ("Germany", "Europe"),
    ("France", "Europe"),
    ("Spain", "Europe"),
    ("Italy", "Europe"),
    ("Poland", "Europe"),
    ("Netherlands", "Europe"),
    ("United States", "Americas"),
    ("Canada", "Americas"),
    ("Mexico", "Americas"),
    ("Brazil", "Americas"),
    ("Argentina", "Americas"),
    ("Japan", "Asia"),
    ("India", "Asia"),
    ("Singapore", "Asia"),
    ("South Korea", "Asia"),
    ("Indonesia", "Asia"),
    ("Australia", "Oceania"),
    ("New Zealand", "Oceania"),
    ("South Africa", "Africa"),
    ("Nigeria", "Africa"),
];

/// Row counts of one generated dataset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dataset {
    pub sales: u64,
    pub sales_files: u64,
    pub customers: u64,
    pub products: u64,
    pub stores: u64,
    pub dates: u64,
}

impl Dataset {
    /// Sizes for a scale factor; scale 1 is one million sales.
    pub fn for_scale(scale: f64) -> Result<Self> {
        ensure!(
            scale.is_finite() && scale > 0.0 && scale <= 100_000.0,
            "scale must be between 0 and 100000, got {scale}"
        );
        let sales = (SALES_PER_SCALE * scale).round() as u64;
        ensure!(
            sales >= 1_000,
            "scale {scale} is too small: it yields {sales} sales, the minimum is 1000"
        );
        Ok(Self {
            sales,
            sales_files: (sales / SALES_ROWS_PER_FILE).clamp(1, MAX_SALES_FILES),
            customers: (sales / 10).max(100),
            products: (sales / 50).clamp(50, 200_000),
            stores: (sales / 2_000).clamp(10, 5_000),
            dates: DAYS,
        })
    }
}

/// What [`generate`] wrote.
#[derive(Debug, Clone)]
pub struct Generated {
    pub dataset: Dataset,
    pub files: u64,
    pub bytes: u64,
}

/// Writes the dataset under `dir`, replacing a previous one.
///
/// Blocking and CPU-bound: call it off the async runtime's worker threads.
pub fn generate(dir: &Path, dataset: &Dataset) -> Result<Generated> {
    ensure!(
        dataset.sales > 0 && dataset.sales_files > 0 && dataset.sales_files <= dataset.sales,
        "a dataset needs at least one sale per fact file"
    );
    ensure!(
        dataset.customers > 0 && dataset.products > 0 && dataset.stores > 0,
        "every dimension needs at least one row"
    );

    let sales_dir = dir.join("sales");
    std::fs::create_dir_all(&sales_dir)
        .with_context(|| format!("creating {}", sales_dir.display()))?;
    remove_stale_parts(&sales_dir)?;

    let mut bytes = 0;
    bytes += write_table(&dir.join("dates.parquet"), 0..dataset.dates, dates_batch)?;
    bytes += write_table(
        &dir.join("customers.parquet"),
        0..dataset.customers,
        customers_batch,
    )?;
    bytes += write_table(&dir.join("products.parquet"), 0..dataset.products, |rows| {
        products_batch(rows, dataset)
    })?;
    bytes += write_table(&dir.join("stores.parquet"), 0..dataset.stores, stores_batch)?;
    bytes += write_sales(&sales_dir, dataset)?;

    Ok(Generated {
        dataset: dataset.clone(),
        files: dataset.sales_files + 4,
        bytes,
    })
}

/// A smaller regeneration must not leave the previous run's extra fact files
/// behind, or they would be scanned as part of the table.
fn remove_stale_parts(sales_dir: &Path) -> Result<()> {
    for entry in
        std::fs::read_dir(sales_dir).with_context(|| format!("reading {}", sales_dir.display()))?
    {
        let path = entry?.path();
        let name = path.file_name().and_then(|name| name.to_str());
        if name.is_some_and(|name| name.starts_with("part-") && name.ends_with(".parquet")) {
            std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))?;
        }
    }
    Ok(())
}

/// Writes the fact files on all cores; each file is an independent row range.
fn write_sales(sales_dir: &Path, dataset: &Dataset) -> Result<u64> {
    let files = dataset.sales_files;
    let next_file = AtomicUsize::new(0);
    let workers = std::thread::available_parallelism()
        .map_or(1, |cores| cores.get())
        .min(files as usize);

    let write_files = || -> Result<u64> {
        let mut bytes = 0;
        loop {
            let file = next_file.fetch_add(1, Ordering::Relaxed) as u64;
            if file >= files {
                return Ok(bytes);
            }
            let rows = (file * dataset.sales / files)..((file + 1) * dataset.sales / files);
            let path = sales_dir.join(format!("part-{file:04}.parquet"));
            bytes += write_table(&path, rows, |rows| sales_batch(rows, dataset))?;
        }
    };

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers).map(|_| scope.spawn(write_files)).collect();
        let mut bytes = 0;
        for handle in handles {
            bytes += handle
                .join()
                .map_err(|_| anyhow!("a generator thread panicked"))??;
        }
        Ok(bytes)
    })
}

/// Writes `rows` to one Parquet file, a batch at a time so memory stays
/// bounded however large the table is. Returns the file size.
fn write_table(
    path: &Path,
    rows: Range<u64>,
    make_batch: impl Fn(Range<u64>) -> Result<RecordBatch>,
) -> Result<u64> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(BATCH_ROWS as usize))
        // Page-level statistics build the page index used for page pruning.
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();

    let mut writer = None;
    let mut start = rows.start;
    while start < rows.end {
        let end = (start + BATCH_ROWS).min(rows.end);
        let batch = make_batch(start..end)?;
        let writer = match &mut writer {
            Some(writer) => writer,
            empty => {
                let file =
                    File::create(path).with_context(|| format!("creating {}", path.display()))?;
                empty.insert(ArrowWriter::try_new(
                    file,
                    batch.schema(),
                    Some(properties.clone()),
                )?)
            }
        };
        writer.write(&batch)?;
        start = end;
    }
    let writer = writer.ok_or_else(|| anyhow!("no rows to write to {}", path.display()))?;
    writer.close()?;
    Ok(std::fs::metadata(path)?.len())
}

/// Column identities for the stateless generator.
#[derive(Clone, Copy)]
enum Column {
    CustomerSegment,
    CustomerCountry,
    CustomerSignup,
    ProductCategory,
    ProductSubcategory,
    ProductBrand,
    ProductPrice,
    StoreCountry,
    StoreFormat,
    StoreOpened,
    SaleCustomer,
    SaleProduct,
    SaleStore,
    SaleQuantity,
    SaleDiscount,
    SalePayment,
}

/// A well-mixed 64-bit value for (column, row): the SplitMix64 finalizer over
/// a per-column stream.
fn hash(column: Column, row: u64) -> u64 {
    let mut value = row
        .wrapping_add((column as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .wrapping_mul(0xD6E8_FEB8_6659_FD93);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

/// Uniform in `[0, 1)`.
fn unit(column: Column, row: u64) -> f64 {
    (hash(column, row) >> 11) as f64 / (1_u64 << 53) as f64
}

/// Uniform in `0..count`.
fn pick(column: Column, row: u64, count: u64) -> u64 {
    hash(column, row) % count
}

/// The index in `0..count` that `fraction` of the way through it falls on.
fn index_at(fraction: f64, count: u64) -> u64 {
    ((fraction * count as f64) as u64).min(count - 1)
}

/// A product's list price in cents: 1.99 to about 500, most of them cheap.
/// Sales recompute it from the product id, so fact and dimension agree.
fn product_price_cents(product: u64) -> i64 {
    let u = unit(Column::ProductPrice, product);
    199 + (u * u * 49_800.0) as i64
}

/// Proleptic Gregorian (year, month, day) for a day count since 1970-01-01
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: i32) -> (i32, i32, i32) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i32::from(month <= 2);
    (year, month, day)
}

/// `YYYYMMDD` for the calendar's `day`-th day.
fn date_key(day: u64) -> i32 {
    let (year, month, day) = civil_from_days(FIRST_DAY + day as i32);
    year * 10_000 + month * 100 + day
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Result<RecordBatch> {
    Ok(RecordBatch::try_from_iter(columns)?)
}

fn int64(rows: Range<u64>, value: impl Fn(u64) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(rows.map(value)))
}

fn int32(rows: Range<u64>, value: impl Fn(u64) -> i32) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(rows.map(value)))
}

fn string<S: AsRef<str>>(rows: Range<u64>, value: impl Fn(u64) -> S) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(rows.map(value)))
}

fn money(rows: Range<u64>, precision: u8, cents: impl Fn(u64) -> i64) -> Result<ArrayRef> {
    let values = Decimal128Array::from_iter_values(rows.map(|row| i128::from(cents(row))));
    Ok(Arc::new(values.with_precision_and_scale(precision, 2)?))
}

fn dates_batch(rows: Range<u64>) -> Result<RecordBatch> {
    let civil = |row: u64| civil_from_days(FIRST_DAY + row as i32);
    // ISO weekday, 1 = Monday; 1970-01-01 was a Thursday.
    let weekday = |row: u64| (FIRST_DAY + row as i32 + 3).rem_euclid(7) + 1;
    batch(vec![
        ("date_key", int32(rows.clone(), date_key)),
        (
            "date",
            Arc::new(Date32Array::from_iter_values(
                rows.clone().map(|row| FIRST_DAY + row as i32),
            )),
        ),
        ("year", int32(rows.clone(), |row| civil(row).0)),
        ("quarter", int32(rows.clone(), |row| (civil(row).1 + 2) / 3)),
        ("month", int32(rows.clone(), |row| civil(row).1)),
        ("day", int32(rows.clone(), |row| civil(row).2)),
        ("day_of_week", int32(rows.clone(), weekday)),
        (
            "is_weekend",
            Arc::new(BooleanArray::from_iter(
                rows.map(|row| Some(weekday(row) >= 6)),
            )),
        ),
    ])
}

fn customers_batch(rows: Range<u64>) -> Result<RecordBatch> {
    let country =
        |row: u64| COUNTRIES[pick(Column::CustomerCountry, row, COUNTRIES.len() as u64) as usize];
    batch(vec![
        ("customer_id", int64(rows.clone(), |row| row as i64 + 1)),
        (
            "name",
            string(rows.clone(), |row| format!("Customer#{:09}", row + 1)),
        ),
        (
            "segment",
            string(rows.clone(), |row| {
                SEGMENTS[pick(Column::CustomerSegment, row, SEGMENTS.len() as u64) as usize]
            }),
        ),
        ("country", string(rows.clone(), |row| country(row).0)),
        ("region", string(rows.clone(), |row| country(row).1)),
        (
            "signup_year",
            int32(rows, |row| {
                2015 + pick(Column::CustomerSignup, row, 10) as i32
            }),
        ),
    ])
}

fn products_batch(rows: Range<u64>, dataset: &Dataset) -> Result<RecordBatch> {
    let category =
        |row: u64| CATEGORIES[pick(Column::ProductCategory, row, CATEGORIES.len() as u64) as usize];
    let brands = (dataset.products / 100).clamp(5, 500);
    batch(vec![
        ("product_id", int64(rows.clone(), |row| row as i64 + 1)),
        (
            "name",
            string(rows.clone(), |row| format!("Product#{:07}", row + 1)),
        ),
        ("category", string(rows.clone(), category)),
        (
            "subcategory",
            string(rows.clone(), |row| {
                format!(
                    "{} {}",
                    category(row),
                    pick(Column::ProductSubcategory, row, 5) + 1
                )
            }),
        ),
        (
            "brand",
            string(rows.clone(), |row| {
                format!("Brand#{:03}", pick(Column::ProductBrand, row, brands) + 1)
            }),
        ),
        ("unit_price", money(rows, 10, product_price_cents)?),
    ])
}

fn stores_batch(rows: Range<u64>) -> Result<RecordBatch> {
    let country =
        |row: u64| COUNTRIES[pick(Column::StoreCountry, row, COUNTRIES.len() as u64) as usize];
    batch(vec![
        ("store_id", int64(rows.clone(), |row| row as i64 + 1)),
        (
            "name",
            string(rows.clone(), |row| format!("Store#{:05}", row + 1)),
        ),
        ("country", string(rows.clone(), |row| country(row).0)),
        ("region", string(rows.clone(), |row| country(row).1)),
        (
            "format",
            string(rows.clone(), |row| {
                STORE_FORMATS[pick(Column::StoreFormat, row, STORE_FORMATS.len() as u64) as usize]
            }),
        ),
        (
            "opened_year",
            int32(rows, |row| 1995 + pick(Column::StoreOpened, row, 30) as i32),
        ),
    ])
}

fn sales_batch(rows: Range<u64>, dataset: &Dataset) -> Result<RecordBatch> {
    // Skewed foreign keys: a small share of customers, products and stores
    // accounts for most sales, as in real retail data. Powers are spelled as
    // multiplications and a square root so they are bit-identical everywhere.
    let customer = |row: u64| {
        let u = unit(Column::SaleCustomer, row);
        index_at(u * u, dataset.customers)
    };
    let product = |row: u64| {
        let u = unit(Column::SaleProduct, row);
        index_at(u * u * u, dataset.products)
    };
    let store = |row: u64| {
        let u = unit(Column::SaleStore, row);
        index_at(u * u.sqrt(), dataset.stores)
    };
    let quantity = |row: u64| {
        let u = unit(Column::SaleQuantity, row);
        1 + (u * u * 10.0) as i64
    };
    let discount = |row: u64| {
        DISCOUNTS_PCT[pick(Column::SaleDiscount, row, DISCOUNTS_PCT.len() as u64) as usize]
    };
    let amount_cents = |row: u64| {
        let gross = quantity(row) * product_price_cents(product(row));
        (gross * i64::from(100 - discount(row)) + 50) / 100
    };

    batch(vec![
        ("sale_id", int64(rows.clone(), |row| row as i64 + 1)),
        // Rows are in date order, which clusters every file and row group on
        // a narrow date range.
        (
            "date_key",
            int32(rows.clone(), |row| date_key(row * DAYS / dataset.sales)),
        ),
        (
            "customer_id",
            int64(rows.clone(), |row| customer(row) as i64 + 1),
        ),
        (
            "product_id",
            int64(rows.clone(), |row| product(row) as i64 + 1),
        ),
        ("store_id", int64(rows.clone(), |row| store(row) as i64 + 1)),
        ("quantity", int32(rows.clone(), |row| quantity(row) as i32)),
        (
            "unit_price",
            money(rows.clone(), 10, |row| product_price_cents(product(row)))?,
        ),
        ("discount_pct", int32(rows.clone(), discount)),
        ("amount", money(rows.clone(), 12, amount_cents)?),
        (
            "payment_method",
            string(rows, |row| {
                PAYMENT_METHODS
                    [pick(Column::SalePayment, row, PAYMENT_METHODS.len() as u64) as usize]
            }),
        ),
    ])
}

/// Table name and its location relative to the dataset directory.
const TABLES: [(&str, &str); 5] = [
    ("sales", "sales"),
    ("customers", "customers.parquet"),
    ("products", "products.parquet"),
    ("stores", "stores.parquet"),
    ("dates", "dates.parquet"),
];

/// Registers the dataset under `dir` as the tables the suite queries.
pub async fn register_tables(engine: &Engine, dir: &Path) -> Result<()> {
    for (table, location) in TABLES {
        let path: PathBuf = dir.join(location);
        if !path.exists() {
            bail!(
                "{} not found: run `siltdb bench generate --dir {}` first",
                path.display(),
                dir.display()
            );
        }
        engine
            .register_parquet(table, &path.display().to_string())
            .await?;
    }
    Ok(())
}

#[derive(Debug)]
pub struct Query {
    pub name: &'static str,
    pub description: &'static str,
    pub sql: &'static str,
}

/// The suite. Every query orders its output fully, so results are
/// reproducible row for row.
pub const QUERIES: &[Query] = &[
    Query {
        name: "scan_filter_agg",
        description: "full fact scan with a filter and global aggregates",
        sql: "SELECT count(*) AS sales, sum(amount) AS revenue, avg(quantity) AS avg_quantity
              FROM sales
              WHERE quantity >= 5 AND discount_pct = 0",
    },
    Query {
        name: "date_range_pruned",
        description: "one month of a date-clustered fact table (file and row-group pruning)",
        sql: "SELECT count(*) AS sales, sum(amount) AS revenue
              FROM sales
              WHERE date_key BETWEEN 20230601 AND 20230630",
    },
    Query {
        name: "group_by_low_card",
        description: "GROUP BY a low-cardinality string",
        sql: "SELECT payment_method, count(*) AS sales, sum(amount) AS revenue,
                     avg(amount) AS avg_ticket
              FROM sales
              GROUP BY payment_method
              ORDER BY payment_method",
    },
    Query {
        name: "group_by_high_card",
        description: "GROUP BY (customer, product): nearly one group per row",
        sql: "SELECT count(*) AS pairs, max(purchases) AS max_purchases, sum(revenue) AS revenue
              FROM (SELECT customer_id, product_id, count(*) AS purchases, sum(amount) AS revenue
                    FROM sales
                    GROUP BY customer_id, product_id)",
    },
    Query {
        name: "top_customers",
        description: "top-N customers by revenue, joined to their dimension",
        sql: "SELECT c.customer_id, c.name, c.country, t.orders, t.revenue
              FROM (SELECT customer_id, count(*) AS orders, sum(amount) AS revenue
                    FROM sales
                    GROUP BY customer_id
                    ORDER BY revenue DESC, customer_id
                    LIMIT 20) t
              JOIN customers c ON c.customer_id = t.customer_id
              ORDER BY t.revenue DESC, c.customer_id",
    },
    Query {
        name: "star_join_rollup",
        description: "four-table star join rolled up by year, region and category",
        sql: "SELECT d.year, s.region, p.category, count(*) AS sales, sum(f.amount) AS revenue
              FROM sales f
              JOIN dates d ON f.date_key = d.date_key
              JOIN stores s ON f.store_id = s.store_id
              JOIN products p ON f.product_id = p.product_id
              GROUP BY d.year, s.region, p.category
              ORDER BY d.year, s.region, p.category",
    },
    Query {
        name: "selective_dim_filters",
        description: "star join where selective dimension filters decide the fact rows",
        sql: "SELECT d.month, count(*) AS sales, sum(f.amount) AS revenue
              FROM sales f
              JOIN dates d ON f.date_key = d.date_key
              JOIN customers c ON f.customer_id = c.customer_id
              JOIN products p ON f.product_id = p.product_id
              WHERE d.year = 2024
                AND c.segment = 'Corporate'
                AND c.region = 'Europe'
                AND p.category = 'Electronics'
              GROUP BY d.month
              ORDER BY d.month",
    },
    Query {
        name: "count_distinct",
        description: "COUNT(DISTINCT) of two high-cardinality keys per quarter",
        sql: "SELECT d.year, d.quarter,
                     count(DISTINCT f.customer_id) AS customers,
                     count(DISTINCT f.product_id) AS products
              FROM sales f
              JOIN dates d ON f.date_key = d.date_key
              GROUP BY d.year, d.quarter
              ORDER BY d.year, d.quarter",
    },
    Query {
        name: "window_top_products",
        description: "rank() window: top three products per category by revenue",
        sql: "SELECT category, product_id, name, revenue, category_rank
              FROM (SELECT p.category, p.product_id, p.name, r.revenue,
                           rank() OVER (PARTITION BY p.category
                                        ORDER BY r.revenue DESC, p.product_id) AS category_rank
                    FROM (SELECT product_id, sum(amount) AS revenue
                          FROM sales
                          GROUP BY product_id) r
                    JOIN products p ON p.product_id = r.product_id)
              WHERE category_rank <= 3
              ORDER BY category, category_rank",
    },
    Query {
        name: "window_moving_avg",
        description: "seven-day moving average over daily revenue",
        sql: "SELECT date_key, revenue,
                     avg(revenue) OVER (ORDER BY date_key
                                        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS revenue_7d
              FROM (SELECT date_key, sum(amount) AS revenue FROM sales GROUP BY date_key)
              ORDER BY date_key",
    },
    Query {
        name: "anti_join_inactive",
        description: "anti join: customers with no purchase in the last six months",
        sql: "SELECT c.segment, count(*) AS inactive_customers
              FROM customers c
              WHERE NOT EXISTS (SELECT 1
                                FROM sales f
                                WHERE f.customer_id = c.customer_id
                                  AND f.date_key >= 20240701)
              GROUP BY c.segment
              ORDER BY c.segment",
    },
    Query {
        name: "full_sort",
        description: "sort of the whole fact table (spills under a tight memory limit)",
        sql: "SELECT customer_id, sale_id, amount
              FROM sales
              ORDER BY customer_id, amount DESC, sale_id",
    },
];

/// The queries with the given names, in suite order; all of them for no names.
pub fn select_queries(names: &[String]) -> Result<Vec<&'static Query>> {
    if let Some(unknown) = names
        .iter()
        .find(|name| !QUERIES.iter().any(|query| query.name == name.as_str()))
    {
        let known: Vec<_> = QUERIES.iter().map(|query| query.name).collect();
        bail!(
            "unknown benchmark query `{unknown}`; available: {}",
            known.join(", ")
        );
    }
    Ok(QUERIES
        .iter()
        .filter(|query| names.is_empty() || names.iter().any(|name| name == query.name))
        .collect())
}

/// Timings and memory for one query.
#[derive(Debug, Clone)]
pub struct Measurement {
    pub name: &'static str,
    /// First run: includes file opens, footer reads and cold OS caches.
    pub cold: Duration,
    /// The remaining runs, in execution order.
    pub warm: Vec<Duration>,
    pub rows: u64,
    /// Highest reservation of the engine's query memory pool, in bytes.
    pub pool_peak: u64,
    /// Highest sampled resident set size of the process, in bytes; `None`
    /// where the platform does not report it.
    pub rss_peak: Option<u64>,
}

impl Measurement {
    pub fn warm_min(&self) -> Option<Duration> {
        self.warm.iter().min().copied()
    }

    pub fn warm_median(&self) -> Option<Duration> {
        let mut sorted = self.warm.clone();
        sorted.sort();
        let middle = sorted.len() / 2;
        match sorted.len() {
            0 => None,
            length if length % 2 == 1 => Some(sorted[middle]),
            _ => Some((sorted[middle - 1] + sorted[middle]) / 2),
        }
    }
}

/// Runs `query` `iterations` times, streaming and counting its rows.
pub async fn run_query(engine: &Engine, query: &Query, iterations: usize) -> Result<Measurement> {
    ensure!(iterations >= 1, "a benchmark needs at least one iteration");
    let mut measurement = Measurement {
        name: query.name,
        cold: Duration::ZERO,
        warm: Vec::with_capacity(iterations - 1),
        rows: 0,
        pool_peak: 0,
        rss_peak: None,
    };
    for iteration in 0..iterations {
        engine.reset_memory_peak();
        let sampler = RssSampler::start();
        let started = Instant::now();
        let rows = count_rows(engine, query.sql).await;
        let elapsed = started.elapsed();
        // Stop the sampler before looking at the result, so a failed query
        // does not leave its thread running.
        let rss_peak = sampler.finish()?;
        measurement.rows = rows.with_context(|| format!("benchmark query {}", query.name))?;

        if iteration == 0 {
            measurement.cold = elapsed;
        } else {
            measurement.warm.push(elapsed);
        }
        measurement.pool_peak = measurement.pool_peak.max(engine.memory_peak() as u64);
        measurement.rss_peak = measurement.rss_peak.max(rss_peak);
    }
    Ok(measurement)
}

async fn count_rows(engine: &Engine, sql: &str) -> Result<u64> {
    let mut statements = engine.parse(sql)?;
    let statement = statements
        .pop_front()
        .ok_or_else(|| anyhow!("empty query"))?;
    ensure!(
        statements.is_empty(),
        "a benchmark query must be one statement"
    );

    let mut batches = engine.execute(statement).await?.execute_stream().await?;
    let mut rows = 0;
    while let Some(batch) = batches.next().await {
        rows += batch?.num_rows() as u64;
    }
    Ok(rows)
}

/// Samples the process's resident set size on its own OS thread while a
/// query runs. A thread, not a task: the runtime's workers are busy
/// executing the query being measured.
struct RssSampler {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Option<u64>>,
}

impl RssSampler {
    const INTERVAL: Duration = Duration::from_millis(10);

    fn start() -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let thread = std::thread::spawn({
            let stop = stop.clone();
            move || {
                let mut process = ProcessMemory::new();
                let mut peak = None;
                loop {
                    // Read once more after the stop request so the final
                    // state is always sampled.
                    let stopping = stop.load(Ordering::Relaxed);
                    peak = peak.max(process.as_mut().and_then(|p| p.resident()));
                    if stopping {
                        return peak;
                    }
                    std::thread::sleep(Self::INTERVAL);
                }
            }
        });
        Self { stop, thread }
    }

    fn finish(self) -> Result<Option<u64>> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread
            .join()
            .map_err(|_| anyhow!("the memory sampler thread panicked"))
    }
}

/// Resident set size of this process.
struct ProcessMemory {
    system: sysinfo::System,
    pid: sysinfo::Pid,
}

impl ProcessMemory {
    fn new() -> Option<Self> {
        Some(Self {
            system: sysinfo::System::new().ok()?,
            pid: sysinfo::get_current_pid().ok()?,
        })
    }

    fn resident(&mut self) -> Option<u64> {
        self.system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[self.pid]),
            false,
            sysinfo::ProcessRefreshKind::nothing().with_memory(),
        );
        self.system
            .process(self.pid)
            .map(|process| process.memory())
    }
}

/// Column header of the report table.
pub fn report_header() -> String {
    format!(
        "{:<24}{:>11}{:>11}{:>11}{:>12}{:>12}{:>12}",
        "query", "cold ms", "min ms", "median ms", "rows", "pool peak", "rss peak"
    )
}

/// One row of the report table.
pub fn report_row(measurement: &Measurement) -> String {
    format!(
        "{:<24}{:>11}{:>11}{:>11}{:>12}{:>12}{:>12}",
        measurement.name,
        millis(Some(measurement.cold)),
        millis(measurement.warm_min()),
        millis(measurement.warm_median()),
        measurement.rows,
        mebibytes(Some(measurement.pool_peak)),
        mebibytes(measurement.rss_peak),
    )
}

/// The totals line: latencies summed, memory peaks maximised.
pub fn report_totals(measurements: &[Measurement]) -> String {
    let sum = |latency: fn(&Measurement) -> Option<Duration>| {
        measurements
            .iter()
            .map(latency)
            .sum::<Option<Duration>>()
            .filter(|_| !measurements.is_empty())
    };
    format!(
        "{:<24}{:>11}{:>11}{:>11}{:>12}{:>12}{:>12}",
        "total",
        millis(sum(|measurement| Some(measurement.cold))),
        millis(sum(Measurement::warm_min)),
        millis(sum(Measurement::warm_median)),
        "",
        mebibytes(measurements.iter().map(|m| m.pool_peak).max()),
        mebibytes(measurements.iter().filter_map(|m| m.rss_peak).max()),
    )
}

fn millis(duration: Option<Duration>) -> String {
    duration.map_or_else(
        || "-".to_string(),
        |duration| format!("{:.2}", duration.as_secs_f64() * 1e3),
    )
}

fn mebibytes(bytes: Option<u64>) -> String {
    bytes.map_or_else(
        || "-".to_string(),
        |bytes| format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_day_counts_to_calendar_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(FIRST_DAY), (2022, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(date_key(0), 20220101);
        assert_eq!(date_key(DAYS - 1), 20241231);
    }

    #[test]
    fn sizes_tables_from_the_scale() {
        let dataset = Dataset::for_scale(1.0).unwrap();
        assert_eq!(
            dataset,
            Dataset {
                sales: 1_000_000,
                sales_files: 4,
                customers: 100_000,
                products: 20_000,
                stores: 500,
                dates: 1_096,
            }
        );
        assert_eq!(Dataset::for_scale(1_000.0).unwrap().sales_files, 128);
        assert_eq!(Dataset::for_scale(0.001).unwrap().sales, 1_000);

        for invalid in [0.0, -1.0, 0.0001, f64::NAN, f64::INFINITY] {
            assert!(Dataset::for_scale(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn generator_values_stay_in_range_and_are_skewed() {
        let rows = 100_000;
        let mut low_half = 0;
        for row in 0..rows {
            let u = unit(Column::SaleCustomer, row);
            assert!((0.0..1.0).contains(&u));
            let index = index_at(u * u, 1_000);
            assert!(index < 1_000);
            low_half += u64::from(index < 500);

            let price = product_price_cents(row);
            assert!((199..50_000).contains(&price), "{price}");
        }
        // Squaring a uniform value puts sqrt(1/2) = 70.7% of picks in the
        // lower half of the ids.
        assert!((69_000..73_000).contains(&low_half), "{low_half}");
        // Columns are independent streams.
        assert_ne!(hash(Column::SaleCustomer, 7), hash(Column::SaleProduct, 7));
    }

    #[test]
    fn summarises_warm_runs() {
        let measurement = |warm: &[u64]| Measurement {
            name: "q",
            cold: Duration::from_millis(9),
            warm: warm.iter().copied().map(Duration::from_millis).collect(),
            rows: 1,
            pool_peak: 0,
            rss_peak: None,
        };

        let odd = measurement(&[5, 1, 3]);
        assert_eq!(odd.warm_min(), Some(Duration::from_millis(1)));
        assert_eq!(odd.warm_median(), Some(Duration::from_millis(3)));
        assert_eq!(
            measurement(&[4, 1, 2, 3]).warm_median(),
            Some(Duration::from_micros(2_500))
        );

        // A single iteration has no warm runs; the report shows dashes.
        let cold_only = measurement(&[]);
        assert_eq!(cold_only.warm_median(), None);
        assert!(report_row(&cold_only).contains("-"));
        assert!(report_totals(&[odd, cold_only]).contains("18.00"));
    }

    #[test]
    fn selects_queries_by_name() {
        assert_eq!(select_queries(&[]).unwrap().len(), QUERIES.len());
        let selected =
            select_queries(&["full_sort".to_string(), "count_distinct".to_string()]).unwrap();
        let names: Vec<_> = selected.iter().map(|query| query.name).collect();
        assert_eq!(names, ["count_distinct", "full_sort"]);

        let error = select_queries(&["nope".to_string()])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("nope") && error.contains("full_sort"),
            "{error}"
        );
    }
}
