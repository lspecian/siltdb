//! Iceberg REST catalogs, against a stand-in catalog serving the tables in
//! `tests/data/iceberg`: OAuth2 client credentials, a path prefix from
//! `/v1/config`, paged listings, and a current version that moves.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::DataFusionError;
use siltdb::config::Config;
use siltdb::engine::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn tables() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/iceberg/warehouse")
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

/// What the stand-in catalog serves: each table's current metadata file.
#[derive(Clone)]
struct Catalog {
    events: Arc<Mutex<PathBuf>>,
    mor: PathBuf,
}

const TOKEN: &str = "t0k3n";

impl Catalog {
    /// The status and JSON body for a request.
    fn answer(&self, method: &str, target: &str, headers: &str, body: &str) -> (u16, String) {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        if method == "POST" && path == "/v1/oauth/tokens" {
            return if body.contains("client_id=silt") && body.contains("client_secret=secret") {
                (
                    200,
                    format!(r#"{{"access_token": "{TOKEN}", "token_type": "bearer"}}"#),
                )
            } else {
                (
                    401,
                    r#"{"error": {"message": "bad credentials", "code": 401}}"#.into(),
                )
            };
        }
        if !headers.to_ascii_lowercase().contains(&format!(
            "authorization: bearer {}",
            TOKEN.to_ascii_lowercase()
        )) {
            return (
                401,
                r#"{"error": {"message": "no token", "code": 401}}"#.into(),
            );
        }
        let table = |file: &Path| {
            let metadata = std::fs::read_to_string(file).unwrap();
            format!(
                r#"{{"metadata-location": "{}", "metadata": {metadata}}}"#,
                file.display()
            )
        };
        match path {
            "/v1/config" => (
                200,
                r#"{"defaults": {}, "overrides": {"prefix": "test"}}"#.into(),
            ),
            "/v1/test/namespaces" if query.contains("parent=") => {
                (200, r#"{"namespaces": []}"#.into())
            }
            "/v1/test/namespaces" => (200, r#"{"namespaces": [["db"]]}"#.into()),
            // Two pages.
            "/v1/test/namespaces/db/tables" if query.contains("pageToken=two") => (
                200,
                r#"{"identifiers": [{"namespace": ["db"], "name": "mor"}]}"#.into(),
            ),
            "/v1/test/namespaces/db/tables" => (
                200,
                r#"{"identifiers": [{"namespace": ["db"], "name": "events"}],
                    "next-page-token": "two"}"#
                    .into(),
            ),
            "/v1/test/namespaces/db/tables/events" => (200, table(&self.events.lock().unwrap())),
            "/v1/test/namespaces/db/tables/mor" => (200, table(&self.mor)),
            _ => (
                404,
                r#"{"error": {"message": "no such table", "code": 404}}"#.into(),
            ),
        }
    }

    /// Serves on a free port, returning the catalog's URL.
    async fn serve(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let catalog = self.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buffer = [0u8; 4096];
                    let (head, mut body) = loop {
                        let read = socket.read(&mut buffer).await.unwrap_or(0);
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        let text = String::from_utf8_lossy(&request).to_string();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            break (head.to_string(), body.to_string());
                        }
                    };
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while body.len() < length {
                        let read = socket.read(&mut buffer).await.unwrap_or(0);
                        if read == 0 {
                            break;
                        }
                        body.push_str(&String::from_utf8_lossy(&buffer[..read]));
                    }
                    let mut words = head.split_whitespace();
                    let (method, target) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
                    let (status, json) = catalog.answer(method, target, &head, &body);
                    let response = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{json}",
                        json.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{address}")
    }
}

async fn try_run(engine: &Engine, sql: &str) -> Result<Vec<RecordBatch>, DataFusionError> {
    let mut last = Vec::new();
    for statement in engine.parse(sql)? {
        last = engine.execute(statement).await?.collect().await?;
    }
    Ok(last)
}

async fn number(engine: &Engine, sql: &str) -> i64 {
    let batches = try_run(engine, sql).await.unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

async fn engine(uri: &str, credential: &str) -> Engine {
    let config = Config::parse(&format!(
        "[[iceberg_catalog]]\nname = \"lake\"\nuri = \"{uri}\"\ncredential = \"{credential}\""
    ))
    .unwrap();
    Engine::new(&config).await.unwrap()
}

#[tokio::test]
async fn reads_the_tables_a_rest_catalog_serves() {
    let events = metadata_files(&tables().join("db/events"));
    let catalog = Catalog {
        // The table after its first append, though newer files exist: the
        // catalog, not the directory, says which version is current.
        events: Arc::new(Mutex::new(events[1].clone())),
        mor: metadata_files(&tables().join("trino/mor")).pop().unwrap(),
    };
    let uri = catalog.clone().serve().await;
    let engine = engine(&uri, "silt:secret").await;

    assert_eq!(
        number(&engine, "SELECT count(*) FROM lake.db.events").await,
        20
    );
    // A commit moves the catalog's pointer; the next query reads it.
    *catalog.events.lock().unwrap() = events.last().unwrap().clone();
    assert_eq!(
        number(&engine, "SELECT count(*) FROM lake.db.events").await,
        60
    );
    assert_eq!(
        number(&engine, "SELECT count(*) FROM lake.db.mor").await,
        1350
    );

    let missing = try_run(&engine, "SELECT * FROM lake.db.nope")
        .await
        .unwrap_err();
    assert!(missing.to_string().contains("nope"), "{missing}");

    // Listed in the background, over both pages.
    let mut listed = String::new();
    for _ in 0..50 {
        listed = pretty_format_batches(
            &try_run(
                &engine,
                "SELECT table_schema, table_name FROM information_schema.tables
                 WHERE table_catalog = 'lake' AND table_schema = 'db' ORDER BY table_name",
            )
            .await
            .unwrap(),
        )
        .unwrap()
        .to_string();
        if listed.contains("mor") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        listed.contains("| db           | events     |")
            && listed.contains("| db           | mor        |"),
        "{listed}"
    );

    let refused = try_run(&engine, "CREATE TABLE lake.db.t (x INT)").await;
    assert!(refused.is_err());
}

#[tokio::test]
async fn reports_refused_credentials() {
    let catalog = Catalog {
        events: Arc::new(Mutex::new(PathBuf::new())),
        mor: PathBuf::new(),
    };
    let uri = catalog.serve().await;
    let engine = engine(&uri, "silt:wrong").await;
    let error = try_run(&engine, "SELECT * FROM lake.db.events")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("bad credentials"), "{error}");
}
