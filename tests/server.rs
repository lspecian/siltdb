//! The PostgreSQL wire server, driven by an independent client
//! implementation (`tokio-postgres`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use siltdb::config::Config;
use siltdb::engine::Engine;
use siltdb::server::Server;
use tempfile::TempDir;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Starts a server on an ephemeral port.
async fn start_server() -> SocketAddr {
    start_server_with("[server]\nport = 0").await.0
}

/// Starts a server from a TOML config, also returning its engine.
async fn start_server_with(config: &str) -> (SocketAddr, Arc<Engine>) {
    let config = Config::parse(config).unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let server = Server::bind(engine.clone(), &config.server).await.unwrap();
    let address = server.local_addr().unwrap();
    tokio::spawn(server.run());
    (address, engine)
}

/// A server that requires `analyst` / `s3cret`.
const WITH_PASSWORD: &str = r#"
    [server]
    port = 0

    [[server.user]]
    name = "analyst"
    password = "s3cret"
"#;

async fn connect_as(
    address: SocketAddr,
    user: &str,
    password: &str,
) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user={user} password={password}",
            address.port()
        ),
        NoTls,
    )
    .await?;
    tokio::spawn(connection);
    Ok(client)
}

/// A query that would run for hours, holding memory for its groups while
/// it does.
const ENDLESS: &str = "SELECT value % 100000 AS bucket, count(*) AS n
                       FROM generate_series(1, 100000000000) GROUP BY 1";

/// How long a cancelled query may take to return. Generous for slow CI
/// machines, and still far below what the queries here need to finish.
const PROMPTLY: Duration = Duration::from_secs(20);

async fn connect(address: SocketAddr) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=test", address.port()),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    client
}

/// The data rows of a simple-protocol response, as text.
fn text_rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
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

fn text_row(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|value| Some(value.to_string())).collect()
}

#[tokio::test]
async fn simple_protocol_runs_a_script() {
    let client = connect(start_server().await).await;

    let messages = client
        .simple_query(
            "CREATE TABLE t AS VALUES (1, 'a', true), (2, NULL, false);
             SELECT column1, column2, column3 FROM t ORDER BY column1",
        )
        .await
        .unwrap();

    assert_eq!(
        text_rows(&messages),
        [
            text_row(&["1", "a", "t"]),
            vec![Some("2".to_string()), None, Some("f".to_string())],
        ]
    );
    // One completion per statement; the SELECT reports its row count.
    let completions: Vec<u64> = messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::CommandComplete(rows) => Some(*rows),
            _ => None,
        })
        .collect();
    assert_eq!(completions, [0, 2]);
}

#[tokio::test]
async fn extended_protocol_binds_parameters() {
    let client = connect(start_server().await).await;
    client
        .batch_execute(
            "CREATE TABLE orders AS
             SELECT value AS id, value % 10 AS customer_id, CAST(value AS DOUBLE) AS amount
             FROM generate_series(1, 1000)",
        )
        .await
        .unwrap();

    let rows = client
        .query("SELECT id, amount FROM orders WHERE id = $1", &[&42_i64])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i64>("id"), 42);
    assert_eq!(rows[0].get::<_, f64>("amount"), 42.0);

    // A prepared statement reports the inferred parameter types and can be
    // executed repeatedly with different values.
    let statement = client
        .prepare("SELECT count(*) FROM orders WHERE customer_id = $1 AND amount > $2")
        .await
        .unwrap();
    assert_eq!(statement.params(), [Type::INT8, Type::FLOAT8]);
    for (customer, minimum, expected) in [(3_i64, 500.0_f64, 50_i64), (7, 900.0, 10)] {
        let row = client
            .query_one(&statement, &[&customer, &minimum])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), expected);
    }

    // NULL parameters compare as NULL and match nothing.
    let row = client
        .query_one(&statement, &[&None::<i64>, &0.0_f64])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0);

    // A placeholder the planner cannot type is a text parameter.
    let untyped = client.prepare("SELECT $1::int + 1").await.unwrap();
    assert_eq!(untyped.params(), [Type::TEXT]);
    let row = client.query_one(&untyped, &[&"41"]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 42);
}

#[tokio::test]
async fn binary_results_decode_for_every_mapped_type() {
    let client = connect(start_server().await).await;

    let row = client
        .query_one(
            "SELECT CAST(1 AS SMALLINT) AS int2,
                    CAST(2 AS INT) AS int4,
                    CAST(3 AS BIGINT) AS int8,
                    CAST(1.5 AS REAL) AS float4,
                    CAST(2.5 AS DOUBLE) AS float8,
                    true AS bool,
                    'héllo' AS text,
                    X'DEADBEEF' AS bytea,
                    DATE '2024-02-29' AS date,
                    TIMESTAMP '2024-02-29 12:34:56.789' AS timestamp,
                    TIMESTAMP '2024-02-29 12:34:56.789' AT TIME ZONE 'UTC' AS timestamptz,
                    CAST(-12345.678 AS DECIMAL(12, 3)) AS numeric,
                    CAST(18446744073709551615 AS BIGINT UNSIGNED) AS uint8,
                    CAST(NULL AS INT) AS missing",
            &[],
        )
        .await
        .unwrap();

    let timestamp = NaiveDate::from_ymd_opt(2024, 2, 29)
        .unwrap()
        .and_hms_milli_opt(12, 34, 56, 789)
        .unwrap();
    assert_eq!(row.get::<_, i16>("int2"), 1);
    assert_eq!(row.get::<_, i32>("int4"), 2);
    assert_eq!(row.get::<_, i64>("int8"), 3);
    assert_eq!(row.get::<_, f32>("float4"), 1.5);
    assert_eq!(row.get::<_, f64>("float8"), 2.5);
    assert!(row.get::<_, bool>("bool"));
    assert_eq!(row.get::<_, &str>("text"), "héllo");
    assert_eq!(row.get::<_, &[u8]>("bytea"), [0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(
        row.get::<_, NaiveDate>("date"),
        NaiveDate::from_ymd_opt(2024, 2, 29).unwrap()
    );
    assert_eq!(row.get::<_, NaiveDateTime>("timestamp"), timestamp);
    assert_eq!(
        row.get::<_, DateTime<Utc>>("timestamptz"),
        timestamp.and_utc()
    );
    assert_eq!(
        row.get::<_, Decimal>("numeric"),
        "-12345.678".parse::<Decimal>().unwrap()
    );
    assert_eq!(row.get::<_, Decimal>("uint8"), Decimal::from(u64::MAX));
    assert_eq!(row.get::<_, Option<i32>>("missing"), None);
}

#[tokio::test]
async fn date_timestamp_and_numeric_parameters_bind() {
    let client = connect(start_server().await).await;
    client
        .batch_execute(
            "CREATE TABLE events AS SELECT
                 DATE '2024-02-29' AS day,
                 TIMESTAMP '2024-02-29 12:34:56' AS at,
                 CAST(19.99 AS DECIMAL(10, 2)) AS price,
                 'launch' AS name",
        )
        .await
        .unwrap();

    let day = NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
    let price = "19.99".parse::<Decimal>().unwrap();
    let row = client
        .query_one(
            "SELECT count(*) FROM events
             WHERE day = $1 AND at >= $2 AND price = $3 AND name = $4",
            &[&day, &day.and_hms_opt(12, 0, 0).unwrap(), &price, &"launch"],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

#[tokio::test]
async fn sql_level_prepare_and_execute() {
    let client = connect(start_server().await).await;

    let messages = client
        .simple_query(
            "PREPARE doubled(BIGINT) AS SELECT $1 * 2 AS result;
             EXECUTE doubled(21);
             DEALLOCATE doubled",
        )
        .await
        .unwrap();
    assert_eq!(text_rows(&messages), [text_row(&["42"])]);

    // The extended protocol has its own prepared statements; an EXECUTE
    // there cannot describe its columns up front and is refused.
    let refused = client.query("EXECUTE doubled(21)", &[]).await.unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
}

#[tokio::test]
async fn portals_are_fetched_in_chunks() {
    let mut client = connect(start_server().await).await;

    let transaction = client.transaction().await.unwrap();
    let portal = transaction
        .bind(
            "SELECT value FROM generate_series(1, 25) ORDER BY value",
            &[],
        )
        .await
        .unwrap();
    let mut fetched = Vec::new();
    loop {
        let rows = transaction.query_portal(&portal, 10).await.unwrap();
        if rows.is_empty() {
            break;
        }
        fetched.push(rows.len());
        if rows.len() < 10 {
            break;
        }
    }
    transaction.commit().await.unwrap();
    assert_eq!(fetched, [10, 10, 5]);
}

#[tokio::test]
async fn explain_analyze_returns_the_plan_with_metrics() {
    let client = connect(start_server().await).await;

    let explained = client
        .simple_query("EXPLAIN SELECT count(*) FROM generate_series(1, 1000) WHERE value > 10")
        .await
        .unwrap();
    let plan_types: Vec<_> = text_rows(&explained)
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect();
    assert_eq!(plan_types, ["logical_plan", "physical_plan"]);

    let analyzed = client
        .simple_query(
            "EXPLAIN ANALYZE SELECT count(*) FROM generate_series(1, 1000) WHERE value > 10",
        )
        .await
        .unwrap();
    let rows = text_rows(&analyzed);
    assert_eq!(rows[0][0].as_deref(), Some("Plan with Metrics"));
    let plan = rows[0][1].as_deref().unwrap();
    assert!(plan.contains("output_rows="), "{plan}");
    assert!(plan.contains("elapsed_compute="), "{plan}");
}

#[tokio::test]
async fn errors_carry_a_sqlstate_and_leave_the_connection_usable() {
    let client = connect(start_server().await).await;

    let syntax = client.simple_query("SELEC 1").await.unwrap_err();
    assert_eq!(syntax.code(), Some(&SqlState::SYNTAX_ERROR));

    let missing = client
        .query("SELECT * FROM nowhere", &[])
        .await
        .unwrap_err();
    assert_eq!(
        missing.code(),
        Some(&SqlState::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION)
    );
    let message = missing.as_db_error().unwrap().message();
    assert!(message.contains("nowhere"), "{message}");

    // A failing statement ends its script but not the session.
    let script = client
        .simple_query("SELECT 1; SELECT * FROM nowhere; SELECT 2")
        .await;
    assert!(script.is_err());

    let row = client.query_one("SELECT 1 + 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

async fn batch_size(client: &Client) -> String {
    let messages = client
        .simple_query("SHOW datafusion.execution.batch_size")
        .await
        .unwrap();
    text_rows(&messages)[0][1].clone().unwrap()
}

#[tokio::test]
async fn connections_share_tables_but_not_settings() {
    let address = start_server().await;
    let first = connect(address).await;
    let second = connect(address).await;
    first
        .batch_execute(
            "SET datafusion.execution.batch_size = 123;
             CREATE TABLE shared AS VALUES (1), (2)",
        )
        .await
        .unwrap();

    assert_eq!(batch_size(&first).await, "123");
    assert_eq!(batch_size(&second).await, "8192");
    let row = second
        .query_one("SELECT count(*) FROM shared", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

#[tokio::test]
async fn driver_session_statements_are_accepted() {
    let mut client = connect(start_server().await).await;

    // What JDBC and connection pools send while setting up a session, over
    // both protocols.
    client
        .batch_execute(
            "SET extra_float_digits = 3;
             SET application_name = 'PostgreSQL JDBC Driver';
             SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
             DISCARD ALL;
             DEALLOCATE ALL;
             DEALLOCATE PREPARE ALL",
        )
        .await
        .unwrap();
    client
        .execute("SET extra_float_digits = 3", &[])
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();
    let row = transaction.query_one("SELECT 7", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 7);
    transaction.commit().await.unwrap();

    let transaction = client.transaction().await.unwrap();
    transaction.rollback().await.unwrap();
    // The version is PostgreSQL's plain form, which some drivers parse.
    let version = client.query_one("SHOW server_version", &[]).await.unwrap();
    assert_eq!(version.get::<_, String>(0), "16.6");
}

#[tokio::test]
async fn parquet_tables_are_created_and_queried_over_the_wire() {
    let directory = TempDir::new().unwrap();
    let file = directory.path().join("orders.parquet");
    let client = connect(start_server().await).await;

    let written = client
        .execute(
            &format!(
                "COPY (SELECT value AS id, value % 10 AS customer_id FROM generate_series(1, 5000))
                 TO '{}' STORED AS PARQUET",
                file.display()
            ),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(written, 5000);

    client
        .batch_execute(&format!(
            "CREATE EXTERNAL TABLE orders STORED AS PARQUET LOCATION '{}'",
            file.display()
        ))
        .await
        .unwrap();
    let row = client
        .query_one(
            "SELECT count(*), max(id) FROM orders WHERE customer_id = $1",
            &[&4_i64],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 500);
    assert_eq!(row.get::<_, i64>(1), 4994);
}

#[tokio::test]
async fn rows_are_updated_and_deleted_over_the_wire() {
    let directory = TempDir::new().unwrap();
    let config = format!("[storage]\ndata_dir = \"{}\"", directory.path().display());
    let (address, _engine) = start_server_with(&config).await;
    let client = connect(address).await;
    client
        .batch_execute(
            "CREATE TABLE stock (id INT NOT NULL, name VARCHAR, held BIGINT);
             INSERT INTO stock VALUES (1, 'nut', 10), (2, 'bolt', 20), (3, 'gear', 30)",
        )
        .await
        .unwrap();

    // Parameters take their types from the columns they are compared with
    // or assigned to, and the command tag carries the number of rows.
    let updated = client
        .execute(
            "UPDATE stock SET name = $1, held = held + $2 WHERE id >= $3",
            &[&"spare", &5_i64, &2_i32],
        )
        .await
        .unwrap();
    assert_eq!(updated, 2);
    let deleted = client
        .execute("DELETE FROM stock WHERE id = $1", &[&1_i32])
        .await
        .unwrap();
    assert_eq!(deleted, 1);

    let rows = client
        .query("SELECT id, name, held FROM stock ORDER BY id", &[])
        .await
        .unwrap();
    let rows: Vec<(i32, String, i64)> = rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        rows,
        [(2, "spare".to_string(), 25), (3, "spare".to_string(), 35)]
    );

    let messages = client
        .simple_query("DELETE FROM stock WHERE held > 30; TRUNCATE TABLE stock")
        .await
        .unwrap();
    let completions: Vec<u64> = messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::CommandComplete(rows) => Some(*rows),
            _ => None,
        })
        .collect();
    assert_eq!(completions, [1, 0]);
    let left = client
        .query_one("SELECT count(*) FROM stock", &[])
        .await
        .unwrap();
    assert_eq!(left.get::<_, i64>(0), 0);
}

/// Polls `condition` for up to ten seconds.
async fn eventually(condition: impl Fn() -> bool) -> bool {
    for _ in 0..200 {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Sends a cancel request once the caller's query is visibly executing,
/// that is, once its operators hold memory.
async fn cancel_once_running(client: &Client, engine: &Engine) {
    let token = client.cancel_token();
    let pool = &engine.context().runtime_env().memory_pool;
    assert!(
        eventually(|| pool.reserved() > 0).await,
        "the query never started"
    );
    token.cancel_query(NoTls).await.unwrap();
}

/// Waits for the engine's memory pool to drain, which happens only when the
/// operators of every running query have been dropped: proof that a query
/// stopped executing rather than merely stopped answering.
async fn memory_released(engine: &Engine) -> bool {
    let pool = &engine.context().runtime_env().memory_pool;
    eventually(|| pool.reserved() == 0).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_request_stops_a_running_query() {
    let (address, engine) = start_server_with("[server]\nport = 0").await;
    let client = connect(address).await;

    // Extended protocol: the query is cancelled while the server waits for
    // its first batch.
    let started = Instant::now();
    let (result, ()) = tokio::join!(
        tokio::time::timeout(PROMPTLY, client.query(ENDLESS, &[])),
        cancel_once_running(&client, &engine)
    );
    let error = result.expect("the query kept running").unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    assert!(started.elapsed() < PROMPTLY);
    assert!(memory_released(&engine).await);

    // Simple protocol.
    let (result, ()) = tokio::join!(
        tokio::time::timeout(PROMPTLY, client.simple_query(ENDLESS)),
        cancel_once_running(&client, &engine)
    );
    let error = result.expect("the query kept running").unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    assert!(memory_released(&engine).await);

    // The connection survives, and a stale cancel does not hit the next query.
    client.cancel_token().cancel_query(NoTls).await.unwrap();
    let row = client.query_one("SELECT 1 + 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_request_stops_a_statement_that_returns_no_rows() {
    let (address, engine) = start_server_with("[server]\nport = 0").await;
    let client = connect(address).await;

    // CREATE TABLE AS runs to completion before anything is sent back, so
    // this cancels work that happens outside any row stream.
    let statement = format!("CREATE TABLE never AS {ENDLESS}");
    let (result, ()) = tokio::join!(
        tokio::time::timeout(PROMPTLY, client.batch_execute(&statement)),
        cancel_once_running(&client, &engine)
    );
    let error = result.expect("the statement kept running").unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    assert!(memory_released(&engine).await);

    let missing = client.query("SELECT * FROM never", &[]).await.unwrap_err();
    assert_eq!(
        missing.code(),
        Some(&SqlState::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION)
    );
}

/// A result far too large to buffer anywhere: receiving its first rows at
/// all shows the server streams it.
const BOUNDLESS: &str = "SELECT value FROM generate_series(1, 100000000000)";

/// Reads `rows` until it fails and returns the error.
async fn drain_until_error<S, T>(mut rows: std::pin::Pin<&mut S>) -> tokio_postgres::Error
where
    S: futures::Stream<Item = Result<T, tokio_postgres::Error>>,
{
    use futures::StreamExt;

    tokio::time::timeout(PROMPTLY, async {
        loop {
            match rows.next().await {
                Some(Ok(_)) => continue,
                Some(Err(error)) => break error,
                None => panic!("the result ended without an error"),
            }
        }
    })
    .await
    .expect("the result kept streaming")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_request_interrupts_a_result_that_is_streaming() {
    use futures::TryStreamExt;

    let (address, engine) = start_server_with("[server]\nport = 0").await;
    let client = connect(address).await;

    // Extended protocol.
    let rows = client
        .query_raw(BOUNDLESS, Vec::<i64>::new())
        .await
        .unwrap();
    futures::pin_mut!(rows);
    for expected in 1..=1000_i64 {
        let row = rows.try_next().await.unwrap().unwrap();
        assert_eq!(row.get::<_, i64>(0), expected);
    }
    client.cancel_token().cancel_query(NoTls).await.unwrap();
    let error = drain_until_error(rows).await;
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));

    // Simple protocol.
    let messages = client.simple_query_raw(BOUNDLESS).await.unwrap();
    futures::pin_mut!(messages);
    let mut received = 0;
    while received < 1000 {
        if let SimpleQueryMessage::Row(_) = messages.try_next().await.unwrap().unwrap() {
            received += 1;
        }
    }
    client.cancel_token().cancel_query(NoTls).await.unwrap();
    let error = drain_until_error(messages).await;
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));

    assert!(memory_released(&engine).await);
    let row = client.query_one("SELECT 1 + 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

#[tokio::test]
async fn password_authentication_accepts_only_configured_credentials() {
    let (address, _engine) = start_server_with(WITH_PASSWORD).await;

    let client = connect_as(address, "analyst", "s3cret").await.unwrap();
    let row = client.query_one("SELECT 40 + 2", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 42);

    // A wrong password and an unknown user fail the same way.
    for (user, password) in [("analyst", "wrong"), ("nobody", "s3cret")] {
        let error = connect_as(address, user, password).await.err().unwrap();
        assert_eq!(error.code(), Some(&SqlState::INVALID_PASSWORD), "{user}");
        let message = error.as_db_error().unwrap().message();
        assert!(message.contains(user), "{message}");
    }

    // No password at all: the client cannot answer the server's challenge.
    let anonymous = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=analyst", address.port()),
        NoTls,
    )
    .await;
    assert!(anonymous.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authenticated_connections_can_be_cancelled() {
    let (address, engine) = start_server_with(WITH_PASSWORD).await;
    let client = connect_as(address, "analyst", "s3cret").await.unwrap();

    let (result, ()) = tokio::join!(
        tokio::time::timeout(PROMPTLY, client.query(ENDLESS, &[])),
        cancel_once_running(&client, &engine)
    );
    let error = result.expect("the query kept running").unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
}

/// A server with a throwaway self-signed certificate for `localhost`, and a
/// TLS connector that trusts exactly that certificate.
async fn start_tls_server(directory: &TempDir) -> (SocketAddr, MakeRustlsConnect) {
    start_tls_server_with(directory, "").await
}

/// `server_options` are extra lines for the `[server]` section.
async fn start_tls_server_with(
    directory: &TempDir,
    server_options: &str,
) -> (SocketAddr, MakeRustlsConnect) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let certificate = directory.path().join("server.crt");
    let key = directory.path().join("server.key");
    std::fs::write(&certificate, identity.cert.pem()).unwrap();
    std::fs::write(&key, identity.signing_key.serialize_pem()).unwrap();

    let (address, _engine) = start_server_with(&format!(
        r#"
        [server]
        port = 0
        tls_cert = "{}"
        tls_key = "{}"
        {server_options}

        [[server.user]]
        name = "analyst"
        password = "s3cret"
        "#,
        certificate.display(),
        key.display()
    ))
    .await;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(identity.cert.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let client_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (address, MakeRustlsConnect::new(client_config))
}

#[tokio::test]
async fn tls_connections_are_accepted_when_configured() {
    let directory = TempDir::new().unwrap();
    let (address, tls) = start_tls_server(&directory).await;

    // `sslmode=require` fails unless the session is actually encrypted.
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=localhost hostaddr=127.0.0.1 port={} user=analyst password=s3cret \
             sslmode=require",
            address.port()
        ),
        tls.clone(),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let row = client.query_one("SELECT 40 + 2", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 42);

    // Authentication still applies over TLS.
    let refused = tokio_postgres::connect(
        &format!(
            "host=localhost hostaddr=127.0.0.1 port={} user=analyst password=wrong \
             sslmode=require",
            address.port()
        ),
        tls,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(refused.code(), Some(&SqlState::INVALID_PASSWORD));

    // TLS is offered, not required: plain connections keep working.
    let plain = connect_as(address, "analyst", "s3cret").await.unwrap();
    let row = plain.query_one("SELECT 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

/// Opens an unencrypted connection as `analyst` and returns the SASL
/// mechanisms the server offers in its first reply.
fn offered_sasl_mechanisms(address: SocketAddr) -> Vec<String> {
    use std::io::{Read, Write};

    let mut socket = std::net::TcpStream::connect(address).unwrap();
    // StartupMessage: length, protocol 3.0, then key/value pairs.
    let parameters = b"user\0analyst\0\0";
    let mut startup = Vec::new();
    startup.extend_from_slice(&(8 + parameters.len() as i32).to_be_bytes());
    startup.extend_from_slice(&196_608_i32.to_be_bytes());
    startup.extend_from_slice(parameters);
    socket.write_all(&startup).unwrap();

    // AuthenticationSASL: 'R', length, code 10, then the mechanism names,
    // each NUL-terminated, closed by an empty name.
    let mut header = [0_u8; 9];
    socket.read_exact(&mut header).unwrap();
    assert_eq!(header[0], b'R');
    assert_eq!(i32::from_be_bytes(header[5..9].try_into().unwrap()), 10);
    let length = i32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
    let mut names = vec![0_u8; length - 8];
    socket.read_exact(&mut names).unwrap();
    names
        .split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
        .map(|name| String::from_utf8(name.to_vec()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_binding_is_offered_only_over_tls() {
    let directory = TempDir::new().unwrap();
    let (address, _tls) = start_tls_server(&directory).await;

    // libpq refuses to authenticate at all when a server offers
    // SCRAM-SHA-256-PLUS on an unencrypted connection.
    let offered = tokio::task::spawn_blocking(move || offered_sasl_mechanisms(address))
        .await
        .unwrap();
    assert_eq!(offered, ["SCRAM-SHA-256"]);
}

#[tokio::test]
async fn plain_connections_are_refused_when_tls_is_required() {
    let directory = TempDir::new().unwrap();
    let (address, tls) = start_tls_server_with(&directory, "tls_required = true").await;

    // Refused before the password exchange, even with the right password.
    let refused = connect_as(address, "analyst", "s3cret")
        .await
        .err()
        .unwrap();
    assert_eq!(
        refused.code(),
        Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    );
    let message = refused.as_db_error().unwrap().message();
    assert!(message.contains("requires TLS"), "{message}");

    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=localhost hostaddr=127.0.0.1 port={} user=analyst password=s3cret \
             sslmode=require",
            address.port()
        ),
        tls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let row = client.query_one("SELECT 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

#[tokio::test]
async fn requiring_tls_needs_a_certificate() {
    let config = Config::parse("[server]\nport = 0\ntls_required = true").unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let error = Server::bind(engine, &config.server).await.err().unwrap();
    assert!(error.to_string().contains("tls_required needs"), "{error}");
}

#[tokio::test]
async fn tls_is_refused_when_not_configured() {
    let directory = TempDir::new().unwrap();
    // Only used for its client-side connector.
    let (_other, tls) = start_tls_server(&directory).await;
    let address = start_server().await;

    let refused = tokio_postgres::connect(
        &format!(
            "host=localhost hostaddr=127.0.0.1 port={} user=test sslmode=require",
            address.port()
        ),
        tls,
    )
    .await;
    assert!(refused.is_err());
}

#[tokio::test]
async fn tls_needs_both_certificate_and_key() {
    let config = Config::parse("[server]\nport = 0\ntls_cert = \"server.crt\"").unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let error = Server::bind(engine, &config.server).await.err().unwrap();
    assert!(error.to_string().contains("set together"), "{error}");
}

/// Sends one HTTP request and returns the status line and the body.
async fn http_get(address: SocketAddr, path: &str) -> (String, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    (head.lines().next().unwrap().to_string(), body.to_string())
}

/// The value of an unlabelled or fully spelled-out sample on a metrics page.
fn sample(page: &str, name: &str) -> f64 {
    let line = page
        .lines()
        .find(|line| line.split(' ').next() == Some(name))
        .unwrap_or_else(|| panic!("no sample {name} in:\n{page}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

#[tokio::test]
async fn metrics_are_served_over_http() {
    let config = Config::parse("[server]\nport = 0\nmetrics_port = 0").unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let server = Server::bind(engine, &config.server).await.unwrap();
    let address = server.local_addr().unwrap();
    let metrics = server.metrics_addr().unwrap().unwrap();
    tokio::spawn(server.run());

    let client = connect(address).await;
    let rows = client
        .query("SELECT value FROM generate_series(1, 250)", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 250);
    client.batch_execute("SELECT 1; SELECT 2").await.unwrap();
    // One that fails when it runs, one that does not parse.
    assert!(client.batch_execute("SELECT * FROM missing").await.is_err());
    assert!(client.batch_execute("SELEKT 1").await.is_err());

    let (status, page) = http_get(metrics, "/metrics").await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(sample(&page, "siltdb_connections_open"), 1.0);
    assert_eq!(sample(&page, "siltdb_connections_total"), 1.0);
    assert_eq!(
        sample(&page, r#"siltdb_statements_total{status="ok"}"#),
        3.0
    );
    assert_eq!(
        sample(&page, r#"siltdb_statements_total{status="error"}"#),
        2.0
    );
    assert_eq!(sample(&page, "siltdb_statements_running"), 0.0);
    assert_eq!(sample(&page, "siltdb_rows_sent_total"), 252.0);
    assert_eq!(
        sample(
            &page,
            r#"siltdb_statement_duration_seconds_bucket{le="+Inf"}"#
        ),
        5.0
    );
    assert_eq!(
        sample(&page, "siltdb_statement_duration_seconds_count"),
        5.0
    );
    assert!(sample(&page, "siltdb_query_memory_limit_bytes") > 0.0);
    assert!(page.contains("# TYPE siltdb_statement_duration_seconds histogram"));
    assert!(page.contains(&format!(
        "siltdb_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    )));

    drop(client);
    assert!(
        eventually_async(|| async {
            sample(
                &http_get(metrics, "/metrics").await.1,
                "siltdb_connections_open",
            ) == 0.0
        })
        .await,
        "the closed connection is still counted as open"
    );

    assert_eq!(http_get(metrics, "/health").await.1, "ok\n");
    assert_eq!(
        http_get(metrics, "/elsewhere").await.0,
        "HTTP/1.1 404 Not Found"
    );
}

/// Polls an asynchronous `condition` for up to ten seconds.
async fn eventually_async<F, Fut>(condition: F) -> bool
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..200 {
        if condition().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn the_metrics_endpoint_is_off_unless_configured() {
    let config = Config::parse("[server]\nport = 0").unwrap();
    let engine = Arc::new(Engine::new(&config).await.unwrap());
    let server = Server::bind(engine, &config.server).await.unwrap();
    assert!(server.metrics_addr().unwrap().is_none());
}

#[tokio::test]
async fn read_only_users_can_query_but_not_change_anything() {
    let directory = TempDir::new().unwrap();
    let exported = directory.path().join("export.parquet");
    let config = format!(
        r#"
        [server]
        port = 0

        [[server.user]]
        name = "etl"
        password = "load"

        [[server.user]]
        name = "analyst"
        password = "s3cret"
        read_only = true

        [storage]
        data_dir = "{}"
        "#,
        directory.path().join("data").display()
    );
    let (address, _engine) = start_server_with(&config).await;

    let etl = connect_as(address, "etl", "load").await.unwrap();
    etl.batch_execute(
        "CREATE TABLE stock (id INT, held INT);
         INSERT INTO stock VALUES (1, 10), (2, 20);
         CREATE VIEW low_stock AS SELECT * FROM stock WHERE held < 15",
    )
    .await
    .unwrap();

    // Reading, in every form, is allowed.
    let analyst = connect_as(address, "analyst", "s3cret").await.unwrap();
    let row = analyst
        .query_one("SELECT sum(held) FROM stock WHERE id >= $1", &[&1_i32])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 30);
    analyst
        .batch_execute(
            "SELECT * FROM low_stock;
             EXPLAIN SELECT * FROM stock;
             EXPLAIN ANALYZE SELECT * FROM stock;
             SET datafusion.execution.batch_size = 1024;
             BEGIN; SELECT 1; COMMIT;
             PREPARE held AS SELECT held FROM stock WHERE id = $1;
             EXECUTE held(2);
             DEALLOCATE held",
        )
        .await
        .unwrap();

    // Changing anything is refused, however the statement is wrapped.
    let copy = format!(
        "COPY (SELECT * FROM stock) TO '{}' STORED AS PARQUET",
        exported.display()
    );
    for statement in [
        "INSERT INTO stock VALUES (3, 30)",
        "UPDATE stock SET held = 0",
        "DELETE FROM stock",
        "TRUNCATE TABLE stock",
        "CREATE TABLE mine (id INT)",
        "CREATE TABLE mine AS SELECT * FROM stock",
        "CREATE VIEW mine AS SELECT 1",
        "CREATE SCHEMA mine",
        "CREATE INDEX stock_by_id ON stock (id)",
        "DROP INDEX IF EXISTS stock_by_id",
        "DROP TABLE stock",
        "DROP VIEW low_stock",
        "EXPLAIN INSERT INTO stock VALUES (3, 30)",
        "EXPLAIN ANALYZE INSERT INTO stock VALUES (3, 30)",
        "PREPARE sneak AS INSERT INTO stock VALUES (3, 30)",
        copy.as_str(),
    ] {
        let simple = analyst.batch_execute(statement).await.unwrap_err();
        assert_eq!(
            simple.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "{statement}: {simple}"
        );
        let message = simple.as_db_error().unwrap().message();
        assert!(message.contains("\"analyst\" is read-only"), "{message}");
        // And as a prepared statement, where it is refused before it runs.
        let extended = analyst.prepare(statement).await.unwrap_err();
        assert_eq!(
            extended.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "{statement}: {extended}"
        );
    }
    assert!(!exported.exists());

    // Nothing changed, and the other user is not restricted.
    let rows = etl
        .query("SELECT id FROM stock ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        etl.execute("DELETE FROM stock WHERE id = 1", &[])
            .await
            .unwrap(),
        1
    );
}

/// Loads `data` with a `COPY ... FROM STDIN` statement and returns the
/// number of rows the server reports.
async fn copy_in(
    client: &Client,
    statement: &str,
    data: &[&str],
) -> Result<u64, tokio_postgres::Error> {
    use futures::SinkExt;
    let sink = client.copy_in(statement).await?;
    let mut sink = std::pin::pin!(sink);
    // In pieces, as a client streaming a file would send it.
    for piece in data {
        sink.send(bytes::Bytes::copy_from_slice(piece.as_bytes()))
            .await?;
    }
    sink.finish().await
}

async fn text_of(client: &Client, query: &str) -> Vec<Vec<Option<String>>> {
    text_rows(&client.simple_query(query).await.unwrap())
}

#[tokio::test]
async fn copy_from_stdin_loads_text_and_csv() {
    let directory = TempDir::new().unwrap();
    let config = format!(
        "[server]\nport = 0\n[storage]\ndata_dir = \"{}\"",
        directory.path().display()
    );
    let (address, _engine) = start_server_with(&config).await;
    let client = connect(address).await;
    client
        .batch_execute(
            "CREATE TABLE events (
                 id BIGINT NOT NULL, name VARCHAR, price DECIMAL(10, 2),
                 at TIMESTAMP, day DATE, ok BOOLEAN, ratio DOUBLE)",
        )
        .await
        .unwrap();

    // The text format, cut mid-line and mid-escape.
    let loaded = copy_in(
        &client,
        "COPY events FROM STDIN",
        &[
            "1\topen\t9.99\t2024-02-29 12:00:00\t2024-02-29\tt\t0.5\n2\ttab\\",
            "there\t\\N\t\\N\t\\N\tf\t\\N\n",
            "3\t\\N\t0.10\t2025-01-01 00:00:00.25\t2025-01-01\ttrue\t1e3\n\\.\n",
        ],
    )
    .await
    .unwrap();
    assert_eq!(loaded, 3);

    // CSV with a header, for some of the columns, in another order.
    let loaded = copy_in(
        &client,
        "COPY events (name, id, price) FROM STDIN WITH (FORMAT csv, HEADER)",
        &[
            "name,id,price\n\"comma, quoted\",4,1.50\n",
            ",5,\n\"\",6,2\n",
        ],
    )
    .await
    .unwrap();
    assert_eq!(loaded, 3);

    assert_eq!(
        text_of(
            &client,
            "SELECT id, name, price, at, day, ok, ratio FROM events ORDER BY id"
        )
        .await,
        [
            text_row(&[
                "1",
                "open",
                "9.99",
                "2024-02-29 12:00:00",
                "2024-02-29",
                "t",
                "0.5"
            ]),
            vec![
                Some("2".to_string()),
                Some("tab\there".to_string()),
                None,
                None,
                None,
                Some("f".to_string()),
                None
            ],
            vec![
                Some("3".to_string()),
                None,
                Some("0.10".to_string()),
                Some("2025-01-01 00:00:00.250".to_string()),
                Some("2025-01-01".to_string()),
                Some("t".to_string()),
                Some("1000".to_string())
            ],
            vec![
                Some("4".to_string()),
                Some("comma, quoted".to_string()),
                Some("1.50".to_string()),
                None,
                None,
                None,
                None
            ],
            vec![Some("5".to_string()), None, None, None, None, None, None],
            vec![
                Some("6".to_string()),
                Some(String::new()),
                Some("2.00".to_string()),
                None,
                None,
                None,
                None
            ],
        ]
    );

    // An empty load is a load.
    assert_eq!(
        copy_in(&client, "COPY events FROM STDIN", &[])
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn copy_from_stdin_is_all_or_nothing() {
    let (address, _engine) = start_server_with(
        r#"
        [server]
        port = 0

        [[server.user]]
        name = "etl"
        password = "load"

        [[server.user]]
        name = "analyst"
        password = "s3cret"
        read_only = true
        "#,
    )
    .await;
    let client = connect_as(address, "etl", "load").await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE stock (id INT NOT NULL, held INT);
             INSERT INTO stock VALUES (1, 10)",
        )
        .await
        .unwrap();

    let failures = [
        // A value that is not a number, after rows that are fine.
        (
            "COPY stock FROM STDIN",
            "2\t20\n3\tmany\n",
            SqlState::INVALID_TEXT_REPRESENTATION,
        ),
        // Too few and too many columns.
        (
            "COPY stock FROM STDIN",
            "2\n",
            SqlState::BAD_COPY_FILE_FORMAT,
        ),
        (
            "COPY stock FROM STDIN",
            "2\t20\t200\n",
            SqlState::BAD_COPY_FILE_FORMAT,
        ),
        // A NULL where the table does not take one, here by leaving the
        // column out.
        (
            "COPY stock (held) FROM STDIN",
            "20\n",
            SqlState::NOT_NULL_VIOLATION,
        ),
    ];
    for (statement, data, expected) in failures {
        let error = copy_in(&client, statement, &[data]).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(&expected),
            "{statement} {data:?}: {error}"
        );
    }
    // Refused before any data is asked for.
    for (statement, expected) in [
        (
            "COPY missing FROM STDIN",
            SqlState::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION,
        ),
        (
            "COPY stock (id, nope) FROM STDIN",
            SqlState::UNDEFINED_COLUMN,
        ),
        (
            "COPY stock FROM STDIN WITH (FORMAT binary, HEADER)",
            SqlState::FEATURE_NOT_SUPPORTED,
        ),
    ] {
        let error = client
            .copy_in::<_, bytes::Bytes>(statement)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code(), Some(&expected), "{statement}: {error}");
    }
    let analyst = connect_as(address, "analyst", "s3cret").await.unwrap();
    let error = analyst
        .copy_in::<_, bytes::Bytes>("COPY stock FROM STDIN")
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));

    // Nothing was loaded, and the connection still works.
    assert_eq!(
        text_of(&client, "SELECT * FROM stock").await,
        [text_row(&["1", "10"])]
    );
    assert_eq!(
        copy_in(&client, "COPY stock FROM STDIN", &["2\t20\n"])
            .await
            .unwrap(),
        1
    );
}

/// Everything a `COPY ... TO STDOUT` statement sends, as one string.
async fn copy_out(client: &Client, statement: &str) -> Result<String, tokio_postgres::Error> {
    use futures::TryStreamExt;
    let pieces: Vec<bytes::Bytes> = client.copy_out(statement).await?.try_collect().await?;
    Ok(String::from_utf8(pieces.concat()).unwrap())
}

#[tokio::test]
async fn copy_to_stdout_exports_text_and_csv() {
    let (address, _engine) = start_server_with(
        r#"
        [server]
        port = 0

        [[server.user]]
        name = "analyst"
        password = "s3cret"
        read_only = true

        [[server.user]]
        name = "etl"
        password = "load"
        "#,
    )
    .await;
    let etl = connect_as(address, "etl", "load").await.unwrap();
    etl.batch_execute(
        "CREATE TABLE events (id INT, name VARCHAR, price DECIMAL(10, 2), day DATE, ok BOOLEAN);
         INSERT INTO events VALUES
             (1, 'plain', 9.99, DATE '2024-02-29', true),
             (2, 'tab	and, comma', NULL, NULL, false),
             (3, NULL, 0.10, DATE '2025-01-01', NULL),
             (4, '', 1.00, NULL, NULL)",
    )
    .await
    .unwrap();

    // Exporting is reading: the read-only user may do it.
    let analyst = connect_as(address, "analyst", "s3cret").await.unwrap();
    assert_eq!(
        copy_out(
            &analyst,
            "COPY (SELECT * FROM events ORDER BY id) TO STDOUT"
        )
        .await
        .unwrap(),
        "1\tplain\t9.99\t2024-02-29\tt\n\
         2\ttab\\tand, comma\t\\N\t\\N\tf\n\
         3\t\\N\t0.10\t2025-01-01\t\\N\n\
         4\t\t1.00\t\\N\t\\N\n"
    );
    assert_eq!(
        copy_out(
            &analyst,
            "COPY (SELECT id, name, price FROM events ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER)"
        )
        .await
        .unwrap(),
        "id,name,price\n1,plain,9.99\n2,\"tab\tand, comma\",\n3,,0.10\n4,\"\",1.00\n"
    );
    // A table, with a column list; and a header even when there are no rows.
    assert_eq!(
        copy_out(
            &analyst,
            "COPY (SELECT id, ok FROM events WHERE id = 1) TO STDOUT csv"
        )
        .await
        .unwrap(),
        "1,t\n"
    );
    let single = etl
        .batch_execute("CREATE TABLE one AS SELECT 7 AS lucky, 'x' AS mark")
        .await;
    single.unwrap();
    assert_eq!(
        copy_out(&analyst, "COPY one (mark, lucky) TO STDOUT")
            .await
            .unwrap(),
        "x\t7\n"
    );
    assert_eq!(
        copy_out(
            &analyst,
            "COPY (SELECT id, name FROM events WHERE id > 100) TO STDOUT WITH (FORMAT csv, HEADER)"
        )
        .await
        .unwrap(),
        "id,name\n"
    );

    // What is exported loads back.
    let exported = copy_out(&etl, "COPY events TO STDOUT").await.unwrap();
    etl.batch_execute("CREATE TABLE events_again AS SELECT * FROM events WHERE false")
        .await
        .unwrap();
    assert_eq!(
        copy_in(&etl, "COPY events_again FROM STDIN", &[&exported])
            .await
            .unwrap(),
        4
    );
    let differing = etl
        .query_one(
            "SELECT count(*) FROM (SELECT * FROM events EXCEPT SELECT * FROM events_again)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(differing.get::<_, i64>(0), 0);

    // A query that cannot run is refused when the statement is prepared.
    let error = analyst
        .copy_out("COPY missing TO STDOUT")
        .await
        .err()
        .unwrap();
    assert!(error.as_db_error().is_some(), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_and_finished_statements_can_be_queried() {
    let (address, _engine) = start_server_with(
        r#"
        [server]
        port = 0

        [[server.user]]
        name = "ops"
        password = "watch"

        [[server.user]]
        name = "etl"
        password = "load"

        [[server.user]]
        name = "analyst"
        password = "s3cret"
        read_only = true
        "#,
    )
    .await;
    let ops = connect_as(address, "ops", "watch").await.unwrap();
    let etl = connect_as(address, "etl", "load").await.unwrap();

    // A statement that keeps running, seen from another connection.
    let busy = connect_as(address, "etl", "load").await.unwrap();
    let cancel = busy.cancel_token();
    let long_running = tokio::spawn(async move { busy.simple_query(ENDLESS).await.map(|_| ()) });
    let mut running = Vec::new();
    for _ in 0..200 {
        running = text_of(
            &ops,
            "SELECT \"user\", query, elapsed_ms >= 0 FROM running_queries() WHERE \"user\" = 'etl'",
        )
        .await;
        if !running.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(running.len(), 1, "{running:?}");
    assert_eq!(running[0][0].as_deref(), Some("etl"));
    assert!(
        running[0][1]
            .as_deref()
            .unwrap()
            .contains("generate_series")
    );
    assert_eq!(running[0][2].as_deref(), Some("t"));

    // The watcher's own statement is running too, while it runs.
    let own = text_of(
        &ops,
        "SELECT count(*) FROM running_queries() WHERE \"user\" = 'ops'",
    )
    .await;
    assert_eq!(own, [text_row(&["1"])]);

    // Cancelled, it moves to the history.
    cancel.cancel_query(NoTls).await.unwrap();
    assert!(long_running.await.unwrap().is_err());
    etl.batch_execute("CREATE TABLE stock (id INT); INSERT INTO stock VALUES (1), (2)")
        .await
        .unwrap();
    etl.query("SELECT id FROM stock", &[]).await.unwrap();
    assert!(etl.batch_execute("SELECT * FROM missing").await.is_err());

    let mut interrupted = Vec::new();
    for _ in 0..200 {
        interrupted = text_of(
            &ops,
            "SELECT status FROM query_history() WHERE query LIKE '%generate_series%' AND \"user\" = 'etl'",
        )
        .await;
        if !interrupted.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(interrupted, [text_row(&["interrupted"])]);
    assert_eq!(
        text_of(
            &ops,
            "SELECT query, status, rows, error IS NOT NULL
             FROM query_history()
             WHERE \"user\" = 'etl' AND query NOT LIKE '%generate_series%'
             ORDER BY id"
        )
        .await,
        [
            vec![
                Some("CREATE TABLE stock (id INT)".to_string()),
                Some("ok".to_string()),
                None,
                Some("f".to_string())
            ],
            vec![
                Some("INSERT INTO stock VALUES (1), (2)".to_string()),
                Some("ok".to_string()),
                None,
                Some("f".to_string())
            ],
            vec![
                Some("SELECT id FROM stock".to_string()),
                Some("ok".to_string()),
                Some("2".to_string()),
                Some("f".to_string())
            ],
            vec![
                Some("SELECT * FROM missing".to_string()),
                Some("error".to_string()),
                None,
                Some("t".to_string())
            ],
        ]
    );

    // A user limited to reading does not get to see other users' statements.
    let analyst = connect_as(address, "analyst", "s3cret").await.unwrap();
    for query in [
        "SELECT * FROM query_history()",
        "SELECT * FROM running_queries()",
        "SELECT (SELECT count(*) FROM query_history()) AS statements",
    ] {
        let error = analyst.batch_execute(query).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "{query}: {error}"
        );
    }
    analyst.batch_execute("SELECT 1").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statements_are_stopped_when_their_timeout_runs_out() {
    // A server-wide limit.
    let (address, engine) =
        start_server_with("[server]\nport = 0\nstatement_timeout_secs = 1").await;
    let client = connect(address).await;
    let started = Instant::now();
    let error = tokio::time::timeout(PROMPTLY, client.simple_query(ENDLESS))
        .await
        .expect("the statement kept running")
        .unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    let message = error.as_db_error().unwrap().message();
    assert!(message.contains("statement timeout"), "{message}");
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(memory_released(&engine).await);

    // A session's own limit, shorter, then turned off: the extended protocol
    // and a statement that would not finish in the server's second.
    client
        .batch_execute("SET statement_timeout = '200ms'")
        .await
        .unwrap();
    let started = Instant::now();
    let error = tokio::time::timeout(PROMPTLY, client.query(ENDLESS, &[]))
        .await
        .expect("the statement kept running")
        .unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    assert!(started.elapsed() < Duration::from_secs(1));

    client
        .batch_execute("SET statement_timeout = 0")
        .await
        .unwrap();
    let row = client
        .query_one(
            "SELECT count(*) FROM generate_series(1, 30000000) WHERE value % 7 = 0",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 4285714);

    let error = client
        .batch_execute("SET statement_timeout = 'soon'")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::INVALID_PARAMETER_VALUE));
    // Other connections keep the server's limit.
    let other = connect(address).await;
    assert!(
        tokio::time::timeout(PROMPTLY, other.simple_query(ENDLESS))
            .await
            .expect("the statement kept running")
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_stops_when_its_client_disconnects() {
    let (address, engine) = start_server_with("[server]\nport = 0").await;
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=test", address.port()),
        NoTls,
    )
    .await
    .unwrap();
    let connection = tokio::spawn(connection);
    let query = tokio::spawn(async move { client.simple_query(ENDLESS).await.map(|_| ()) });

    // Once it is visibly executing, the client vanishes without a word.
    assert!(eventually(|| engine.memory_reserved() > 0).await);
    connection.abort();
    let _ = query.await;

    assert!(
        memory_released(&engine).await,
        "the statement of a client that is gone is still running"
    );
    let watcher = connect(address).await;
    assert_eq!(
        text_of(
            &watcher,
            "SELECT status FROM query_history() WHERE query LIKE '%generate_series%'"
        )
        .await,
        [text_row(&["interrupted"])]
    );
}

/// The names of the files under a directory, at any depth.
fn files_under(dir: &std::path::Path) -> Vec<String> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path.strip_prefix(&dir).unwrap().display().to_string());
            }
        }
    }
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_into_a_stored_table_streams_to_disk_and_lands_at_once() {
    let directory = TempDir::new().unwrap();
    // A query memory pool far smaller than the load.
    let config = format!(
        "[server]\nport = 0\n[engine]\nmemory_limit_mb = 64\n\
         [storage]\ndata_dir = \"{}\"\ncompact_after_files = 0",
        directory.path().display()
    );
    let (address, _engine) = start_server_with(&config).await;
    let loader = connect(address).await;
    let reader = connect(address).await;
    loader
        .batch_execute(
            "CREATE TABLE events (id BIGINT NOT NULL, note VARCHAR, amount DOUBLE);
             INSERT INTO events VALUES (0, 'already there', 0)",
        )
        .await
        .unwrap();

    // About 2.5 million rows and 150 MiB of text, sent in pieces. While
    // the load runs, a reader sees only the row that was there before.
    use futures::SinkExt;
    let sink = loader.copy_in("COPY events FROM STDIN").await.unwrap();
    let mut sink = std::pin::pin!(sink);
    let rows_per_piece = 50_000;
    let pieces = 50;
    for piece in 0..pieces {
        let mut text = String::with_capacity(rows_per_piece * 64);
        for row in 0..rows_per_piece {
            let id = piece * rows_per_piece + row + 1;
            text.push_str(&format!(
                "{id}\tnote number {id} with some padding to make it longer\t{}.5\n",
                id % 1000
            ));
        }
        sink.send(bytes::Bytes::from(text)).await.unwrap();
        if piece == pieces / 2 {
            let seen = reader
                .query_one("SELECT count(*) FROM events", &[])
                .await
                .unwrap();
            assert_eq!(
                seen.get::<_, i64>(0),
                1,
                "rows of an unfinished load are visible"
            );
        }
    }
    let loaded = sink.finish().await.unwrap();
    let expected = (rows_per_piece * pieces) as u64;
    assert_eq!(loaded, expected);

    let row = reader
        .query_one(
            "SELECT count(*), count(DISTINCT id), max(id), sum(amount) FROM events",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), expected as i64 + 1);
    assert_eq!(row.get::<_, i64>(1), expected as i64 + 1);
    assert_eq!(row.get::<_, i64>(2), expected as i64);

    // A load that fails part way leaves nothing behind: no rows, and no
    // file in the data directory.
    let before = files_under(directory.path());
    let sink = loader.copy_in("COPY events FROM STDIN").await.unwrap();
    let mut sink = std::pin::pin!(sink);
    let mut good = String::new();
    for id in 0..100_000 {
        good.push_str(&format!("{}\tx\t1\n", 10_000_000 + id));
    }
    sink.send(bytes::Bytes::from(good)).await.unwrap();
    sink.send(bytes::Bytes::from_static(b"oops\tx\t1\n"))
        .await
        .unwrap();
    let error = sink.finish().await.unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::INVALID_TEXT_REPRESENTATION));
    // A client that gives up says so with CopyFail, sent by dropping the sink.
    {
        let sink = loader.copy_in("COPY events FROM STDIN").await.unwrap();
        let mut sink = std::pin::pin!(sink);
        sink.send(bytes::Bytes::from_static(b"20000000\tx\t1\n"))
            .await
            .unwrap();
    }
    let count = loader
        .query_one("SELECT count(*) FROM events", &[])
        .await
        .unwrap();
    assert_eq!(count.get::<_, i64>(0), expected as i64 + 1);
    assert_eq!(files_under(directory.path()), before);
}

#[tokio::test]
async fn hashed_passwords_authenticate_like_plain_ones() {
    // "pencil" with RFC 7677's example salt, as PostgreSQL would store it.
    let config = r#"
        [server]
        port = 0

        [[server.user]]
        name = "analyst"
        password_hash = "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU="

        [[server.user]]
        name = "etl"
        password = "load"
    "#;
    let (address, _engine) = start_server_with(config).await;

    let analyst = connect_as(address, "analyst", "pencil").await.unwrap();
    let row = analyst.query_one("SELECT 40 + 2", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 42);
    connect_as(address, "etl", "load").await.unwrap();

    for (user, password) in [("analyst", "pen"), ("analyst", "load"), ("ghost", "pencil")] {
        let error = connect_as(address, user, password).await.err().unwrap();
        assert_eq!(error.code(), Some(&SqlState::INVALID_PASSWORD), "{user}");
    }

    // What `siltdb hash-password` prints works the same way.
    let made = siltdb::server::hash_password("s3cret");
    let config =
        format!("[server]\nport = 0\n[[server.user]]\nname = \"made\"\npassword_hash = \"{made}\"");
    let (address, _engine) = start_server_with(&config).await;
    connect_as(address, "made", "s3cret").await.unwrap();
    assert!(connect_as(address, "made", "secret").await.is_err());
}

#[tokio::test]
async fn binary_copy_from_stdin_loads_every_mapped_type() {
    use tokio_postgres::binary_copy::BinaryCopyInWriter;

    let directory = TempDir::new().unwrap();
    let config = format!(
        "[server]\nport = 0\n[storage]\ndata_dir = \"{}\"",
        directory.path().display()
    );
    let (address, _engine) = start_server_with(&config).await;
    let client = connect(address).await;
    client
        .batch_execute(
            "CREATE TABLE typed (id BIGINT NOT NULL, small INT, name VARCHAR,
                 price DECIMAL(10, 2), day DATE, at TIMESTAMP, ok BOOLEAN, ratio DOUBLE)",
        )
        .await
        .unwrap();

    let sink = client
        .copy_in("COPY typed FROM STDIN (FORMAT binary)")
        .await
        .unwrap();
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::INT8,
            Type::INT4,
            Type::TEXT,
            Type::NUMERIC,
            Type::DATE,
            Type::TIMESTAMP,
            Type::BOOL,
            Type::FLOAT8,
        ],
    );
    let mut writer = std::pin::pin!(writer);
    let day = NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
    let at = day.and_hms_micro_opt(12, 30, 0, 250_000).unwrap();
    writer
        .as_mut()
        .write(&[
            &1_i64,
            &7_i32,
            &"one",
            &Decimal::new(999, 2),
            &day,
            &at,
            &true,
            &0.5_f64,
        ])
        .await
        .unwrap();
    let nothing: Option<i32> = None;
    let no_text: Option<&str> = None;
    let no_decimal: Option<Decimal> = None;
    let no_day: Option<NaiveDate> = None;
    let no_time: Option<NaiveDateTime> = None;
    let no_bool: Option<bool> = None;
    let no_float: Option<f64> = None;
    writer
        .as_mut()
        .write(&[
            &2_i64,
            &nothing,
            &no_text,
            &no_decimal,
            &no_day,
            &no_time,
            &no_bool,
            &no_float,
        ])
        .await
        .unwrap();
    for id in 3..2003_i64 {
        writer
            .as_mut()
            .write(&[
                &id,
                &((id % 100) as i32),
                &format!("row {id}"),
                &Decimal::new(id, 1),
                &day,
                &at,
                &false,
                &(id as f64),
            ])
            .await
            .unwrap();
    }
    assert_eq!(writer.finish().await.unwrap(), 2002);

    assert_eq!(
        text_of(&client, "SELECT * FROM typed WHERE id <= 2 ORDER BY id").await,
        [
            text_row(&[
                "1",
                "7",
                "one",
                "9.99",
                "2024-02-29",
                "2024-02-29 12:30:00.250",
                "t",
                "0.5"
            ]),
            vec![
                Some("2".to_string()),
                None,
                None,
                None,
                None,
                None,
                None,
                None
            ],
        ]
    );
    let totals = client
        .query_one("SELECT count(*), sum(price), sum(small) FROM typed", &[])
        .await
        .unwrap();
    assert_eq!(totals.get::<_, i64>(0), 2002);

    // A NULL where the table takes none is refused, and nothing is loaded.
    let sink = client
        .copy_in("COPY typed (small) FROM STDIN BINARY")
        .await
        .unwrap();
    let writer = BinaryCopyInWriter::new(sink, &[Type::INT4]);
    let mut writer = std::pin::pin!(writer);
    writer.as_mut().write(&[&1_i32]).await.unwrap();
    let error = writer.finish().await.unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::NOT_NULL_VIOLATION));
    // The binary format cannot be sent the other way.
    assert!(
        client
            .copy_out("COPY typed TO STDOUT (FORMAT binary)")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn server_side_cursors_fetch_a_result_in_pieces() {
    let client = connect(start_server().await).await;

    // Simple protocol, as psql or a script would send it.
    let messages = client
        .simple_query(
            "BEGIN;
             DECLARE big NO SCROLL CURSOR WITHOUT HOLD FOR
                 SELECT value AS n FROM generate_series(1, 2500) ORDER BY value;
             FETCH 1000 FROM big;
             FETCH FORWARD 1000 FROM big;
             FETCH NEXT FROM big;
             FETCH ALL FROM big;
             FETCH 10 FROM big;
             CLOSE big;
             COMMIT",
        )
        .await
        .unwrap();
    let mut counts = Vec::new();
    let mut rows_in_fetch = 0;
    let mut first_values = Vec::new();
    for message in &messages {
        match message {
            SimpleQueryMessage::Row(row) => {
                if rows_in_fetch == 0 {
                    first_values.push(row.get(0).unwrap().to_string());
                }
                rows_in_fetch += 1;
            }
            SimpleQueryMessage::CommandComplete(rows) => {
                counts.push(*rows);
                rows_in_fetch = 0;
            }
            _ => {}
        }
    }
    // BEGIN, DECLARE, five fetches, CLOSE, COMMIT.
    assert_eq!(counts, [0, 0, 1000, 1000, 1, 499, 0, 0, 0]);
    assert_eq!(first_values, ["1", "1001", "2001", "2002"]);

    // Extended protocol, as drivers send it: each FETCH is a prepared
    // statement whose columns are described before it runs.
    client
        .batch_execute(
            "DECLARE \"Named\" CURSOR FOR SELECT value AS n, 'x' AS tag FROM generate_series(1, 30)",
        )
        .await
        .unwrap();
    let fetch = client.prepare("FETCH 12 FROM \"Named\"").await.unwrap();
    assert_eq!(fetch.columns().len(), 2);
    assert_eq!(fetch.columns()[0].name(), "n");
    let mut seen = 0;
    loop {
        let rows = client.query(&fetch, &[]).await.unwrap();
        if rows.is_empty() {
            break;
        }
        seen += rows.len();
        assert_eq!(rows[0].get::<_, String>(1), "x");
    }
    assert_eq!(seen, 30);
    client.batch_execute("CLOSE \"Named\"").await.unwrap();

    // Mistakes are reported with PostgreSQL's codes.
    for (sql, expected) in [
        ("FETCH 5 FROM nowhere", SqlState::INVALID_CURSOR_NAME),
        ("CLOSE nowhere", SqlState::INVALID_CURSOR_NAME),
        ("FETCH PRIOR FROM nowhere", SqlState::FEATURE_NOT_SUPPORTED),
    ] {
        let error = client.batch_execute(sql).await.unwrap_err();
        assert_eq!(error.code(), Some(&expected), "{sql}: {error}");
    }
    client
        .batch_execute("DECLARE twice CURSOR FOR SELECT 1")
        .await
        .unwrap();
    let error = client
        .batch_execute("DECLARE twice CURSOR FOR SELECT 2")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::DUPLICATE_CURSOR));
    client.batch_execute("CLOSE ALL").await.unwrap();
    client
        .batch_execute("DECLARE twice CURSOR FOR SELECT 3; CLOSE twice")
        .await
        .unwrap();
}
