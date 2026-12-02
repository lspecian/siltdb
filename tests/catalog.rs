//! PostgreSQL catalog compatibility, tested by replaying the SQL that real
//! clients send.
//!
//! The statements under `tests/fixtures/pg_clients` were captured verbatim
//! from `psql` 18 (`psql -E`) and from the PostgreSQL JDBC driver 42.7.4
//! running against this server, which announces itself as PostgreSQL 16.6.
//! `{oid}` stands for the object identifier a previous query returned.

use std::net::SocketAddr;
use std::sync::Arc;

use siltdb::config::Config;
use siltdb::engine::Engine;
use siltdb::server::Server;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

type Rows = Vec<Vec<Option<String>>>;

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/pg_clients/", $name, ".sql"))
    };
}

async fn start_server() -> SocketAddr {
    let config = Config::parse("[server]\nport = 0").unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let server = Server::bind(engine, &config.server).await.unwrap();
    let address = server.local_addr().unwrap();
    tokio::spawn(server.run());
    address
}

async fn connect(address: SocketAddr) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=analyst dbname=sales",
            address.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    client
}

/// A server holding the tables the fixtures were captured against.
async fn server_with_tables() -> (SocketAddr, Client) {
    let address = start_server().await;
    let client = connect(address).await;
    client
        .batch_execute(
            "CREATE TABLE orders AS SELECT
                 CAST(value AS BIGINT) AS id,
                 CAST(value % 10 AS INT) AS customer_id,
                 CAST(value AS DOUBLE) * 1.5 AS amount,
                 CAST(value AS REAL) AS weight,
                 CAST(value % 2 = 0 AS BOOLEAN) AS paid,
                 'note-' || value AS note,
                 DATE '2024-02-29' AS day,
                 TIMESTAMP '2024-02-29 12:34:56' AS created_at,
                 CAST(value * 1.25 AS DECIMAL(12,2)) AS price,
                 CAST(value AS SMALLINT) AS qty
             FROM generate_series(1, 100);
             CREATE TABLE customers AS
                 SELECT CAST(value AS BIGINT) AS id, 'customer-' || value AS name
                 FROM generate_series(1, 10);
             CREATE VIEW big_orders AS SELECT id, amount FROM orders WHERE amount > 100",
        )
        .await
        .unwrap();
    (address, client)
}

/// Runs one statement over the simple protocol, as `psql` does.
async fn rows(client: &Client, sql: &str) -> Rows {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|error| panic!("{error}\n{sql}"));
    messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|column| row.get(column).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// Runs one statement over the extended protocol, as drivers do, and
/// returns how many rows it produced.
async fn row_count(client: &Client, sql: &str) -> usize {
    client
        .query(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{error}\n{sql}"))
        .len()
}

fn text(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|value| Some(value.to_string())).collect()
}

fn column(rows: &Rows, index: usize) -> Vec<String> {
    rows.iter()
        .map(|row| row[index].clone().unwrap_or_default())
        .collect()
}

/// The statements of a multi-query capture, with `{oid}` filled in.
fn queries(capture: &str, oid: &str) -> Vec<String> {
    capture
        .split("\n-- next query\n")
        .map(|query| query.replace("{oid}", oid))
        .collect()
}

#[tokio::test]
async fn psql_lists_tables_views_schemas_and_databases() {
    let (_, client) = server_with_tables().await;

    assert_eq!(
        rows(&client, fixture!("psql_dt")).await,
        [
            text(&["public", "customers", "table", "siltdb"]),
            text(&["public", "orders", "table", "siltdb"]),
        ]
    );
    assert_eq!(
        rows(&client, fixture!("psql_d")).await,
        [
            text(&["public", "big_orders", "view", "siltdb"]),
            text(&["public", "customers", "table", "siltdb"]),
            text(&["public", "orders", "table", "siltdb"]),
        ]
    );
    assert_eq!(
        rows(&client, fixture!("psql_dv")).await,
        [text(&["public", "big_orders", "view", "siltdb"])]
    );
    assert_eq!(
        rows(&client, fixture!("psql_dn")).await,
        [text(&["public", "siltdb"])]
    );

    // The database listed is the one this client connected to.
    let databases = rows(&client, fixture!("psql_l")).await;
    assert_eq!(databases.len(), 1);
    assert_eq!(databases[0][..3], text(&["sales", "siltdb", "UTF8"]));
}

#[tokio::test]
async fn psql_describes_a_table() {
    let (_, client) = server_with_tables().await;

    // \d orders: find the table, then its properties, columns and footers.
    let lookup = queries(fixture!("psql_d_orders"), "");
    let found = rows(&client, &lookup[0]).await;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0][1..], text(&["public", "orders"]));
    let oid = found[0][0].clone().unwrap();

    let describe = queries(fixture!("psql_d_orders"), &oid);
    let properties = rows(&client, &describe[1]).await;
    assert_eq!(properties.len(), 1);
    assert_eq!(properties[0][1].as_deref(), Some("r"), "relkind");

    let columns = rows(&client, &describe[2]).await;
    assert_eq!(
        column(&columns, 0),
        [
            "id",
            "customer_id",
            "amount",
            "weight",
            "paid",
            "note",
            "day",
            "created_at",
            "price",
            "qty"
        ]
    );
    assert_eq!(
        column(&columns, 1),
        [
            "bigint",
            "integer",
            "double precision",
            "real",
            "boolean",
            "text",
            "date",
            "timestamp without time zone",
            "numeric(12,2)",
            "smallint"
        ]
    );
    // Indexes, constraints, policies, statistics, publications, inheritance:
    // the engine has none, and each query must say so rather than fail.
    assert_eq!(describe.len(), 10);
    for footer in &describe[3..] {
        assert_eq!(rows(&client, footer).await, Rows::new(), "{footer}");
    }

    // \d+ adds storage and description columns.
    let verbose = queries(fixture!("psql_d_plus_orders"), &oid);
    assert_eq!(verbose.len(), 11);
    for (index, query) in verbose.iter().enumerate() {
        let result = rows(&client, query).await;
        match index {
            0 | 1 => assert_eq!(result.len(), 1, "{query}"),
            2 => assert_eq!(result.len(), 10, "{query}"),
            _ => assert_eq!(result, Rows::new(), "{query}"),
        }
    }
}

#[tokio::test]
async fn psql_describes_a_view() {
    let (_, client) = server_with_tables().await;

    let lookup = queries(fixture!("psql_d_big_orders"), "");
    let oid = rows(&client, &lookup[0]).await[0][0].clone().unwrap();
    let describe = queries(fixture!("psql_d_big_orders"), &oid);

    let properties = rows(&client, &describe[1]).await;
    assert_eq!(properties[0][1].as_deref(), Some("v"), "relkind");
    let columns = rows(&client, &describe[2]).await;
    assert_eq!(column(&columns, 0), ["id", "amount"]);
    assert_eq!(column(&columns, 1), ["bigint", "double precision"]);

    let definition = rows(
        &client,
        &format!("SELECT pg_catalog.pg_get_viewdef('{oid}'::pg_catalog.oid, true)"),
    )
    .await;
    assert_eq!(
        definition[0][0].as_deref(),
        Some("SELECT id, amount FROM orders WHERE amount > 100")
    );
}

#[tokio::test]
async fn other_psql_commands_run() {
    let (_, client) = server_with_tables().await;

    let privileges = rows(&client, fixture!("psql_dp")).await;
    assert_eq!(
        column(&privileges, 1),
        ["big_orders", "customers", "orders"]
    );

    let roles = rows(&client, fixture!("psql_du")).await;
    assert_eq!(column(&roles, 0), ["siltdb"]);

    let sized = rows(&client, fixture!("psql_dt_plus")).await;
    assert_eq!(column(&sized, 1), ["customers", "orders"]);
    assert_eq!(column(&sized, 5), ["heap", "heap"]);

    let databases = rows(&client, fixture!("psql_l_plus")).await;
    assert_eq!(column(&databases, 0), ["sales"]);

    assert_eq!(
        column(&rows(&client, fixture!("psql_db")).await, 0),
        ["pg_default"]
    );
    assert_eq!(
        rows(&client, fixture!("psql_d_access_methods")).await,
        [text(&["heap", "Table"])]
    );
    // Things the engine does not have: user types, extensions, functions,
    // indexes.
    for capture in [
        fixture!("psql_d_types"),
        fixture!("psql_dx"),
        fixture!("psql_df"),
        fixture!("psql_di"),
    ] {
        assert_eq!(rows(&client, capture).await, Rows::new(), "{capture}");
    }
}

#[tokio::test]
async fn jdbc_metadata_queries_describe_the_catalog() {
    let (_, client) = server_with_tables().await;

    assert_eq!(
        column(&rows(&client, fixture!("jdbc_get_catalogs")).await, 0),
        ["sales"]
    );
    assert_eq!(
        column(&rows(&client, fixture!("jdbc_get_schemas")).await, 0),
        ["information_schema", "pg_catalog", "public"]
    );

    // getTables(null, "public", "%", {"TABLE", "VIEW"})
    let tables = rows(&client, fixture!("jdbc_get_tables")).await;
    let described: Vec<_> = tables
        .iter()
        .map(|row| {
            (
                row[1].clone().unwrap(),
                row[2].clone().unwrap(),
                row[3].clone().unwrap(),
            )
        })
        .collect();
    let named = |schema: &str, table: &str, kind: &str| {
        (schema.to_string(), table.to_string(), kind.to_string())
    };
    assert_eq!(
        described,
        [
            named("public", "customers", "TABLE"),
            named("public", "orders", "TABLE"),
            named("public", "big_orders", "VIEW"),
        ]
    );
    // getTables(null, null, "%", null) includes the catalog's own tables.
    let everything = rows(&client, fixture!("jdbc_get_tables_all")).await;
    assert!(everything.len() > tables.len());
    assert!(
        everything
            .iter()
            .any(|row| row[1].as_deref() == Some("pg_catalog")
                && row[3].as_deref() == Some("SYSTEM TABLE"))
    );

    // getColumns(null, "public", "orders", "%"): name, type oid, not null,
    // type modifier.
    let columns = rows(&client, fixture!("jdbc_get_columns")).await;
    assert_eq!(column(&columns, 2)[..3], ["id", "customer_id", "amount"]);
    assert_eq!(
        column(&columns, 3),
        [
            "20", "23", "701", "700", "16", "25", "1082", "1114", "1700", "21"
        ]
    );
    let price = &columns[8];
    assert_eq!(price[2].as_deref(), Some("price"));
    assert_eq!(
        price[5].as_deref(),
        Some((((12 << 16) | 2) + 4).to_string().as_str()),
        "numeric(12,2) type modifier"
    );
    assert_eq!(
        column(&columns, 8)[..3],
        ["1", "2", "3"],
        "ordinal position"
    );

    // The driver's type cache.
    let types = rows(&client, fixture!("jdbc_get_type_info")).await;
    assert!(types.iter().any(|row| row[2].as_deref() == Some("numeric")));
    let arrays: Vec<_> = types
        .iter()
        .filter(|row| row[0].as_deref() == Some("t"))
        .collect();
    assert!(
        arrays.iter().any(|row| row[2].as_deref() == Some("_int4")),
        "array types are flagged"
    );

    // Keys, indexes and routines do not exist; the driver must be told so.
    for capture in [
        fixture!("jdbc_get_primary_keys"),
        fixture!("jdbc_get_index_info"),
        fixture!("jdbc_get_imported_keys"),
        fixture!("jdbc_get_exported_keys"),
        fixture!("jdbc_get_procedures"),
        fixture!("jdbc_get_functions"),
    ] {
        assert_eq!(rows(&client, capture).await, Rows::new(), "{capture}");
    }
}

#[tokio::test]
async fn jdbc_metadata_queries_work_over_the_extended_protocol() {
    let (_, client) = server_with_tables().await;

    assert_eq!(row_count(&client, fixture!("jdbc_get_catalogs")).await, 1);
    assert_eq!(row_count(&client, fixture!("jdbc_get_schemas")).await, 3);
    assert_eq!(row_count(&client, fixture!("jdbc_get_tables")).await, 3);
    assert_eq!(row_count(&client, fixture!("jdbc_get_columns")).await, 10);
    assert!(row_count(&client, fixture!("jdbc_type_names")).await > 10);
    assert!(row_count(&client, fixture!("jdbc_get_type_info")).await > 10);
    for capture in [
        fixture!("jdbc_get_primary_keys"),
        fixture!("jdbc_get_index_info"),
        fixture!("jdbc_get_imported_keys"),
        fixture!("jdbc_get_exported_keys"),
        fixture!("jdbc_get_procedures"),
        fixture!("jdbc_get_functions"),
    ] {
        assert_eq!(row_count(&client, capture).await, 0, "{capture}");
    }
    // What the driver asks while connecting.
    assert_eq!(row_count(&client, "select current_schema()").await, 1);
    assert_eq!(
        row_count(&client, "SHOW TRANSACTION ISOLATION LEVEL").await,
        1
    );
}

#[tokio::test]
async fn catalog_type_oids_match_the_types_of_result_columns() {
    let (_, client) = server_with_tables().await;

    let catalog = rows(
        &client,
        "SELECT a.attname, a.atttypid FROM pg_catalog.pg_attribute a
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
         WHERE c.relname = 'orders' ORDER BY a.attnum",
    )
    .await;
    let statement = client.prepare("SELECT * FROM orders").await.unwrap();
    let announced: Vec<_> = statement
        .columns()
        .iter()
        .map(|column| {
            vec![
                Some(column.name().to_string()),
                Some(column.type_().oid().to_string()),
            ]
        })
        .collect();
    assert_eq!(catalog, announced);
}

#[tokio::test]
async fn the_catalog_follows_ddl_and_keeps_its_oids() {
    let (address, first) = server_with_tables().await;
    let second = connect(address).await;
    let oid_of = |table: &'static str| {
        let second = &second;
        async move {
            let sql = format!("SELECT oid FROM pg_catalog.pg_class WHERE relname = '{table}'");
            rows(second, &sql).await
        }
    };
    let orders = oid_of("orders").await;
    assert_eq!(orders.len(), 1);

    // A table created on one connection is listed on another.
    first
        .batch_execute("CREATE TABLE refunds AS SELECT 1 AS order_id")
        .await
        .unwrap();
    let listed = rows(&second, fixture!("psql_dt")).await;
    assert_eq!(column(&listed, 1), ["customers", "orders", "refunds"]);
    assert_eq!(oid_of("orders").await, orders, "oids must not shift");
    assert_eq!(
        rows(&first, "SELECT 'orders'::regclass::oid").await,
        orders,
        "regclass agrees with pg_class"
    );
    assert_eq!(
        rows(
            &first,
            "SELECT c.oid::regclass FROM pg_catalog.pg_class c WHERE c.relname = 'refunds'"
        )
        .await,
        [text(&["refunds"])]
    );

    first.batch_execute("DROP TABLE refunds").await.unwrap();
    let listed = rows(&second, fixture!("psql_dt")).await;
    assert_eq!(column(&listed, 1), ["customers", "orders"]);
}

#[tokio::test]
async fn driver_probes_are_answered() {
    let (_, client) = server_with_tables().await;
    let value = |sql: &'static str| {
        let client = &client;
        async move { rows(client, sql).await[0][0].clone().unwrap() }
    };

    assert_eq!(value("SELECT current_schema()").await, "public");
    assert_eq!(value("SELECT current_database()").await, "sales");
    assert_eq!(value("SELECT current_user").await, "analyst");
    assert_eq!(value("SELECT session_user").await, "analyst");
    assert_eq!(value("SHOW transaction_isolation").await, "read committed");
    assert_eq!(
        value("SHOW TRANSACTION ISOLATION LEVEL").await,
        "read committed"
    );
    assert_eq!(value("SHOW server_version").await, "16.6");
    assert_eq!(value("SHOW search_path").await, "public");
    assert_eq!(value("SHOW standard_conforming_strings").await, "on");
    assert_eq!(
        value("SELECT current_setting('server_version')").await,
        "16.6"
    );
    assert!(
        value("SELECT version()")
            .await
            .starts_with("PostgreSQL 16.6")
    );
    assert!(
        value("SELECT pg_backend_pid()")
            .await
            .parse::<u32>()
            .is_ok()
    );
    assert_eq!(value("SELECT pg_is_in_recovery()").await, "f");
    assert_eq!(
        value("SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_identifier_length'")
            .await,
        "63"
    );
    // Unqualified catalog tables are found without a search path.
    assert_eq!(
        value("SELECT typname FROM pg_type WHERE oid = 1700").await,
        "numeric"
    );
    assert_eq!(
        rows(&client, "SELECT session_user, current_user, current_user").await,
        [text(&["analyst", "analyst", "analyst"])]
    );

    // The engine's own settings still answer for themselves, and unknown
    // ones are still errors.
    assert_eq!(
        rows(&client, "SHOW datafusion.execution.batch_size").await[0][1].as_deref(),
        Some("8192")
    );
    assert!(client.simple_query("SHOW no_such_setting").await.is_err());
}

#[tokio::test]
async fn catalog_browser_queries_run() {
    let (_, client) = server_with_tables().await;

    // The `t.oid, t.*` shape graphical tools use to load catalog objects.
    let namespaces = rows(
        &client,
        "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n
         LEFT OUTER JOIN pg_catalog.pg_description d
           ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass
         ORDER BY nspname",
    )
    .await;
    assert_eq!(
        column(&namespaces, 2),
        ["information_schema", "pg_catalog", "public"]
    );
    assert_eq!(column(&namespaces, 0), column(&namespaces, 1));

    let databases = rows(
        &client,
        "SELECT db.oid,db.* FROM pg_catalog.pg_database db
         WHERE datallowconn AND NOT datistemplate OR db.datname = 'sales'",
    )
    .await;
    assert_eq!(column(&databases, 2), ["sales"]);

    let relations = rows(
        &client,
        "SELECT c.oid,c.*,d.description,
                pg_catalog.pg_get_expr(c.relpartbound, c.oid) as partition_expr
         FROM pg_catalog.pg_class c
         LEFT OUTER JOIN pg_catalog.pg_description d
           ON d.objoid=c.oid AND d.objsubid=0 AND d.classoid='pg_class'::regclass
         WHERE c.relnamespace=2200 AND c.relkind not in ('i','I','c')
         ORDER BY c.relname",
    )
    .await;
    assert_eq!(column(&relations, 2), ["big_orders", "customers", "orders"]);

    // A wildcard over a table that is always empty still has its columns.
    let indexes = client
        .query(
            "SELECT i.*, c.relname FROM pg_catalog.pg_index i
             INNER JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
             WHERE i.indrelid = 2200",
            &[],
        )
        .await
        .unwrap();
    assert!(indexes.is_empty());
}
