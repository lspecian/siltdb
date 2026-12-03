//! PostgreSQL wire-protocol server.
//!
//! Speaks the simple and the extended query protocol (prepared statements
//! with bind parameters, text or binary results), so `psql` and driver-based
//! clients can run SQL against the engine. Clients can cancel running queries.
//! Password authentication (SCRAM-SHA-256) and TLS are optional and off by
//! default. There is no `pg_catalog` emulation.

mod activity;
mod auth;
mod cancel;
mod catalog;
mod copy;
mod cursors;
mod metrics;
mod rewrite;
mod tls;
mod types;

use std::any::Any;
use std::collections::HashSet;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    DdlStatement, DmlStatement, Expr, LogicalPlan, LogicalPlanBuilder, Statement as PlanStatement,
    WriteOp, lit,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Set, Statement as SqlStatement};
use futures::{Sink, SinkExt, StreamExt, stream};
use pgwire::api::auth::StartupHandler;
use pgwire::api::cancel::CancelHandler;
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{CopyResponse, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{MemPortalStore, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::{CopyData, CopyDone, CopyFail};
use pgwire::messages::extendedquery::Parse;
use pgwire::tokio::{TlsAcceptor, process_socket};
use tokio::net::TcpListener;

use self::activity::Activity;
use self::auth::Startup;
use self::cancel::{CancelRegistry, Cancelled, Stop};
use self::catalog::Catalog;
use self::copy::{Copy, CopyIn, CopyOut, Layout, Load, Refusal};
use self::cursors::{CursorCommand, Cursors, Parsed as ParsedCursor};
use self::metrics::{Ending, Metrics};
use crate::config::ServerConfig;
use crate::engine::Engine;
use crate::storage::{BulkLoad, DROP_INDEX};

pub struct Server {
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    handlers: Arc<Handlers>,
    /// Where Prometheus scrapes the metrics, when that is configured.
    metrics_listener: Option<TcpListener>,
}

impl Server {
    pub async fn bind(engine: Arc<Engine>, config: &ServerConfig) -> Result<Self> {
        let (tls, certificate_pem) = match (&config.tls_cert, &config.tls_key) {
            (Some(certificate), Some(key)) => {
                let pem = std::fs::read(certificate).with_context(|| {
                    format!("reading TLS certificate {}", certificate.display())
                })?;
                (Some(tls::acceptor(certificate, key)?), Some(pem))
            }
            (None, None) => (None, None),
            _ => bail!("server.tls_cert and server.tls_key must be set together"),
        };
        if config.tls_required && tls.is_none() {
            bail!("server.tls_required needs server.tls_cert and server.tls_key");
        }
        let startup = Arc::new(Startup::new(
            &config.users,
            certificate_pem.as_deref(),
            config.tls_required,
        )?);

        let listener = TcpListener::bind((config.host.as_str(), config.port))
            .await
            .with_context(|| format!("binding {}:{}", config.host, config.port))?;
        let metrics_listener = match config.metrics_port {
            Some(port) => Some(
                TcpListener::bind((config.host.as_str(), port))
                    .await
                    .with_context(|| format!("binding {}:{port} for metrics", config.host))?,
            ),
            None => None,
        };
        let cancels = Arc::new(CancelRegistry::default());
        let catalog =
            Catalog::install(engine.context()).context("installing the pg_catalog schema")?;
        let metrics = Arc::new(Metrics::default());
        let activity = Activity::install(engine.context());
        let read_only = config
            .users
            .iter()
            .filter(|user| user.read_only)
            .map(|user| user.name.clone())
            .collect();
        let parser = Arc::new(Parser {
            engine,
            catalog,
            metrics: metrics.clone(),
            read_only,
        });
        Ok(Self {
            listener,
            tls,
            handlers: Arc::new(Handlers {
                queries: Arc::new(QueryHandler {
                    parser,
                    cancels: cancels.clone(),
                    log_queries: config.log_queries,
                    statement_timeout: Some(config.statement_timeout_secs)
                        .filter(|seconds| *seconds > 0)
                        .map(Duration::from_secs),
                    metrics,
                    activity,
                }),
                startup,
                cancels,
            }),
            metrics_listener,
        })
    }

    /// The address of the metrics endpoint, when it is configured.
    pub fn metrics_addr(&self) -> Result<Option<SocketAddr>> {
        Ok(match &self.metrics_listener {
            Some(listener) => Some(listener.local_addr()?),
            None => None,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// How clients are authenticated and whether TLS is offered, for the
    /// startup banner.
    pub fn security(&self) -> String {
        let authentication = if self.handlers.startup.requires_password() {
            "SCRAM-SHA-256 password authentication"
        } else {
            "no authentication"
        };
        let tls = match (&self.tls, self.handlers.startup.requires_tls()) {
            (Some(_), true) => "TLS required",
            (Some(_), false) => "TLS available",
            (None, _) => "no TLS",
        };
        format!("{authentication}, {tls}")
    }

    /// Accepts connections until the future is dropped. Each connection runs
    /// on its own task.
    pub async fn run(self) -> Result<()> {
        let metrics = &self.handlers.queries.metrics;
        let scrapes = async {
            match self.metrics_listener {
                Some(listener) => {
                    let engine = self.handlers.queries.parser.engine.clone();
                    metrics::serve(listener, metrics.clone(), engine).await
                }
                None => std::future::pending().await,
            }
        };
        let connections = async {
            loop {
                // Accept errors (a client that hung up, a transient
                // descriptor shortage) concern one connection, not the
                // listener.
                let (socket, peer) = match self.listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        eprintln!("accept failed: {error}");
                        continue;
                    }
                };
                let handlers = self.handlers.clone();
                let tls = self.tls.clone();
                let open = metrics.connection_opened();
                // A second handle on the socket, to notice the client going
                // away while a statement runs and nothing reads from it.
                let (socket, watch) = match watched(socket) {
                    Ok(watched) => watched,
                    Err(error) => {
                        eprintln!("connection from {peer} failed: {error}");
                        continue;
                    }
                };
                tokio::spawn(async move {
                    let cancels = handlers.cancels.clone();
                    let served = process_socket(socket, tls, handlers);
                    tokio::pin!(served);
                    let mut checks = tokio::time::interval(DISCONNECT_CHECK);
                    let outcome = loop {
                        tokio::select! {
                            outcome = &mut served => break outcome,
                            _ = checks.tick() => {
                                if has_hung_up(&watch) {
                                    cancels.disconnected(peer);
                                }
                            }
                        }
                    };
                    if let Err(error) = outcome {
                        eprintln!("connection from {peer} failed: {error}");
                    }
                    drop(open);
                });
            }
        };
        tokio::join!(connections, scrapes);
        Ok(())
    }
}

/// How often an open connection is checked for a client that has gone.
const DISCONNECT_CHECK: Duration = Duration::from_secs(1);

/// Splits off a second handle on a connection's socket.
fn watched(
    socket: tokio::net::TcpStream,
) -> std::io::Result<(tokio::net::TcpStream, std::net::TcpStream)> {
    let socket = socket.into_std()?;
    let watch = socket.try_clone()?;
    Ok((tokio::net::TcpStream::from_std(socket)?, watch))
}

/// Whether the client has closed its end of a connection. Looks at what is
/// waiting to be read without reading it.
fn has_hung_up(socket: &std::net::TcpStream) -> bool {
    match socket.peek(&mut [0]) {
        // End of stream: the client closed, with nothing left unread.
        Ok(0) => true,
        Ok(_) => false,
        // Nothing waiting, on a socket that does not block.
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(_) => true,
    }
}

struct Handlers {
    queries: Arc<QueryHandler>,
    startup: Arc<Startup>,
    cancels: Arc<CancelRegistry>,
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.queries.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.queries.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancels.clone()
    }

    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.queries.clone()
    }
}

/// A statement ready to run.
#[derive(Clone)]
enum Prepared {
    Plan(LogicalPlan),
    Session(SessionCommand),
    /// `COPY ... FROM STDIN`, which is carried out by the connection: the
    /// rows arrive as copy data after the statement.
    CopyIn(Arc<CopyIn>),
    /// `COPY ... TO STDOUT`: the rows of a query, sent as copy data.
    CopyOut {
        plan: LogicalPlan,
        layout: Arc<Layout>,
    },
    /// `DECLARE`, `FETCH` or `CLOSE` of a server-side cursor.
    Cursor(CursorCommand),
}

/// Statements clients and drivers send to manage a PostgreSQL session. The
/// engine has no transactions and no PostgreSQL settings, so these succeed
/// without doing anything rather than failing the client's setup.
#[derive(Clone, Copy)]
enum SessionCommand {
    Begin,
    Commit,
    Rollback,
    Set,
    /// `SET statement_timeout`, the one PostgreSQL setting that is honoured.
    SetTimeout(TimeoutSetting),
    /// `SET statement_timeout` to something that is not a duration.
    InvalidTimeout,
    Discard,
    /// `DEALLOCATE ALL`, which drivers send to start afresh. The engine has
    /// no way to forget all of a session's SQL-level prepared statements
    /// at once; they last until the connection closes, which is when a
    /// session ends anyway.
    DeallocateAll,
}

/// A session's statement timeout.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum TimeoutSetting {
    /// The server's.
    #[default]
    Default,
    Off,
    After(Duration),
}

impl TimeoutSetting {
    /// Reads the value of `SET statement_timeout`: milliseconds, or a number
    /// with a unit, as PostgreSQL takes it. Zero turns the timeout off.
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim().trim_matches('\'').trim();
        if value.eq_ignore_ascii_case("default") {
            return Some(Self::Default);
        }
        let digits = value.bytes().take_while(u8::is_ascii_digit).count();
        let amount: u64 = value[..digits].parse().ok()?;
        let millis = match value[digits..].trim().to_ascii_lowercase().as_str() {
            "" | "ms" => 1,
            "s" => 1000,
            "min" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return None,
        };
        Some(match amount.checked_mul(millis)? {
            0 => Self::Off,
            millis => Self::After(Duration::from_millis(millis)),
        })
    }
}

/// The statement timeout a connection has set for itself.
#[derive(Default)]
struct SessionTimeout(std::sync::Mutex<TimeoutSetting>);

impl SessionTimeout {
    fn of<C: ClientInfo>(client: &C) -> Arc<Self> {
        client
            .session_extensions()
            .get_or_insert_with(Self::default)
    }

    fn get(&self) -> TimeoutSetting {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set(&self, setting: TimeoutSetting) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = setting;
    }
}

impl SessionCommand {
    fn of(statement: &Statement) -> Option<Self> {
        let Statement::Statement(statement) = statement else {
            return None;
        };
        match statement.as_ref() {
            SqlStatement::StartTransaction { .. } => Some(Self::Begin),
            SqlStatement::Commit { .. } => Some(Self::Commit),
            SqlStatement::Rollback { .. } => Some(Self::Rollback),
            SqlStatement::Discard { .. } => Some(Self::Discard),
            SqlStatement::Deallocate { name, .. }
                if name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all") =>
            {
                Some(Self::DeallocateAll)
            }
            // `SET datafusion.*` configures the engine; any other variable
            // (extra_float_digits, application_name, ...) is PostgreSQL's.
            SqlStatement::Set(Set::SingleAssignment { variable, .. })
                if variable.to_string().starts_with("datafusion.") =>
            {
                None
            }
            SqlStatement::Set(Set::SingleAssignment {
                variable, values, ..
            }) if variable
                .to_string()
                .eq_ignore_ascii_case("statement_timeout") =>
            {
                let setting = match values.as_slice() {
                    [value] => TimeoutSetting::parse(&value.to_string()),
                    _ => None,
                };
                Some(setting.map_or(Self::InvalidTimeout, Self::SetTimeout))
            }
            SqlStatement::Set(_) => Some(Self::Set),
            _ => None,
        }
    }

    fn response(self) -> Response {
        match self {
            Self::Begin => Response::TransactionStart(Tag::new("BEGIN")),
            Self::Commit => Response::TransactionEnd(Tag::new("COMMIT")),
            Self::Rollback => Response::TransactionEnd(Tag::new("ROLLBACK")),
            Self::Set | Self::SetTimeout(_) => Response::Execution(Tag::new("SET")),
            Self::InvalidTimeout => Response::Error(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                "22023".to_string(), // invalid_parameter_value
                "invalid value for parameter \"statement_timeout\"; use milliseconds, or a \
                 number with a unit such as '30s' or '5min'"
                    .to_string(),
            ))),
            Self::Discard => Response::Execution(Tag::new("DISCARD")),
            Self::DeallocateAll => Response::Execution(Tag::new("DEALLOCATE ALL")),
        }
    }
}

const TRUNCATE: &str = "TRUNCATE TABLE";

/// What a plan reports when it completes.
enum Outcome {
    /// A row set.
    Rows,
    /// A command tag carrying the number of rows written, except for
    /// `TRUNCATE`, whose tag PostgreSQL sends bare.
    RowsWritten(&'static str),
    /// A bare command tag.
    Done(String),
}

impl Outcome {
    fn of(plan: &LogicalPlan) -> Self {
        match plan {
            LogicalPlan::Dml(DmlStatement {
                op: WriteOp::Insert(_),
                ..
            }) => Self::RowsWritten("INSERT"),
            LogicalPlan::Dml(DmlStatement {
                op: WriteOp::Delete,
                ..
            }) => Self::RowsWritten("DELETE"),
            LogicalPlan::Dml(DmlStatement {
                op: WriteOp::Update,
                ..
            }) => Self::RowsWritten("UPDATE"),
            LogicalPlan::Dml(DmlStatement {
                op: WriteOp::Truncate,
                ..
            }) => Self::RowsWritten(TRUNCATE),
            LogicalPlan::Copy(_) => Self::RowsWritten("COPY"),
            // Whether the table lives in memory or on disk is the engine's
            // business; clients expect PostgreSQL's tag.
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(_)) => {
                Self::Done("CREATE TABLE".to_string())
            }
            LogicalPlan::Ddl(ddl) => Self::Done(upper_words(ddl.name())),
            LogicalPlan::Extension(extension) if extension.node.name() == DROP_INDEX => {
                Self::Done("DROP INDEX".to_string())
            }
            LogicalPlan::Statement(PlanStatement::SetVariable(_)) => Self::Done("SET".to_string()),
            LogicalPlan::Statement(PlanStatement::ResetVariable(_)) => {
                Self::Done("RESET".to_string())
            }
            LogicalPlan::Statement(PlanStatement::Prepare(_)) => Self::Done("PREPARE".to_string()),
            LogicalPlan::Statement(PlanStatement::Deallocate(_)) => {
                Self::Done("DEALLOCATE".to_string())
            }
            // SQL-level EXECUTE returns whatever the prepared statement
            // returns, which its own (empty) schema does not show.
            LogicalPlan::Statement(PlanStatement::Execute(_)) => Self::Rows,
            plan if plan.schema().fields().is_empty() => Self::Done("OK".to_string()),
            _ => Self::Rows,
        }
    }
}

/// DataFusion reports writes as a single-row `count` column.
fn rows_written(batches: &[RecordBatch]) -> u64 {
    batches
        .first()
        .and_then(|batch| batch.columns().first())
        .and_then(|column| column.as_primitive_opt::<UInt64Type>())
        .filter(|counts| !counts.is_empty())
        .map_or(0, |counts| counts.value(0))
}

/// `CreateExternalTable` -> `CREATE EXTERNAL TABLE`.
fn upper_words(camel_case: &str) -> String {
    let mut words = String::with_capacity(camel_case.len() + 4);
    for character in camel_case.chars() {
        if character.is_ascii_uppercase() && !words.is_empty() {
            words.push(' ');
        }
        words.push(character.to_ascii_uppercase());
    }
    words
}

/// The session belonging to this connection, created on first use.
fn session<C: ClientInfo>(engine: &Engine, client: &C) -> Arc<Engine> {
    client
        .session_extensions()
        .get_or_insert_with(|| engine.new_session())
}

/// The login and database names a client connected with.
struct Identity {
    user: String,
    database: String,
    /// The user may read but not change anything.
    read_only: bool,
}

impl Identity {
    fn of<C: ClientInfo>(client: &C) -> Self {
        let metadata = client.metadata();
        let user = metadata
            .get(pgwire::api::METADATA_USER)
            .cloned()
            .unwrap_or_else(|| catalog::OWNER.to_string());
        // Like PostgreSQL, the database defaults to the user's name.
        let database = metadata
            .get(pgwire::api::METADATA_DATABASE)
            .cloned()
            .unwrap_or_else(|| user.clone());
        Self {
            user,
            database,
            read_only: false,
        }
    }
}

/// Whether running a plan creates, changes or removes anything: tables,
/// views, schemas, rows, or files written by `COPY`. That includes a plan
/// wrapped in `EXPLAIN ANALYZE`, which runs it, and in `PREPARE`.
fn writes(plan: &LogicalPlan) -> bool {
    let found = plan.exists(|node| {
        Ok(match node {
            LogicalPlan::Ddl(_) | LogicalPlan::Dml(_) | LogicalPlan::Copy(_) => true,
            LogicalPlan::Extension(extension) => extension.node.name() == DROP_INDEX,
            _ => false,
        })
    });
    // The search itself cannot fail; if it ever did, refusing is the safe
    // answer.
    found.unwrap_or(true)
}

async fn prepare(
    session: &Engine,
    statement: Statement,
    identity: &Identity,
    catalog: &Catalog,
) -> PgWireResult<Prepared> {
    if let Some(command) = SessionCommand::of(&statement) {
        return Ok(Prepared::Session(command));
    }
    let client = rewrite::Client {
        user: &identity.user,
        database: &identity.database,
    };
    let statement = rewrite::rewrite(statement, &client, catalog).map_err(pg_error)?;
    let empty_columns = rewrite::empty_result_columns(&statement);
    match (session.plan(statement).await, empty_columns) {
        (Ok(plan), _) if identity.read_only && writes(&plan) => Err(read_only(identity)),
        (Ok(plan), _) if identity.read_only && activity::is_read_by(&plan) => Err(user_error(
            "42501", // insufficient_privilege
            format!(
                "permission denied: user \"{}\" is read-only and cannot see other users' statements",
                identity.user
            ),
        )),
        (Ok(plan), _) => Ok(Prepared::Plan(plan)),
        // A catalog query about something the engine does not have, written
        // in SQL it cannot plan: the answer is no rows either way.
        (Err(_), Some(columns)) => empty_result(session, &columns).await,
        (Err(error), None) => Err(pg_error(error)),
    }
}

/// A plan returning no rows, with the given text columns.
async fn empty_result(session: &Engine, columns: &[String]) -> PgWireResult<Prepared> {
    // PostgreSQL allows repeated column names in a result; the planner does
    // not, so repeats are numbered.
    let mut projection: Vec<String> = Vec::with_capacity(columns.len());
    let mut seen: Vec<&str> = Vec::with_capacity(columns.len());
    for column in columns {
        let repeats = seen.iter().filter(|name| *name == column).count();
        seen.push(column);
        let name = match repeats {
            0 => column.clone(),
            _ => format!("{column}_{repeats}"),
        };
        projection.push(format!(
            "CAST(NULL AS TEXT) AS \"{}\"",
            name.replace('"', "\"\"")
        ));
    }
    let sql = format!("SELECT {} WHERE false", projection.join(", "));
    let statement = session
        .parse(&sql)
        .map_err(pg_error)?
        .pop_front()
        .ok_or_else(|| user_error("XX000", "could not build an empty result".to_string()))?;
    let plan = session.plan(statement).await.map_err(pg_error)?;
    Ok(Prepared::Plan(plan))
}

/// Runs a statement. Row sets are streamed, and the stream ends with a
/// cancellation error if `cancelled` fires while it is being read; callers
/// race everything up to that point against `cancelled` themselves.
async fn execute(
    session: &Engine,
    prepared: Prepared,
    format: &Format,
    cancelled: &Cancelled,
) -> PgWireResult<Response> {
    let plan = match prepared {
        Prepared::Session(command) => return Ok(command.response()),
        Prepared::Plan(plan) => plan,
        Prepared::CopyOut { plan, layout } => {
            let frame = session.run(plan).await.map_err(pg_error)?;
            let batches = frame.execute_stream().await.map_err(pg_error)?;
            let schema = batches.schema();
            // Sent with the first row, or on its own if there are no rows.
            // Each message otherwise holds one row, which is how the rows
            // are counted for the command tag.
            let header =
                layout.header_line(schema.fields().iter().map(|field| field.name().as_str()));
            let header = Arc::new(std::sync::Mutex::new(header));
            let take_header = |header: &std::sync::Mutex<Option<bytes::Bytes>>| {
                header
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
            };
            let lines = cancel::until_cancelled(batches, cancelled.clone())
                .map({
                    let header = header.clone();
                    move |batch| {
                        let lines = match batch {
                            Ok(batch) => batch
                                .and_then(|batch| types::copy_lines(&batch, &layout))
                                .map_err(pg_error),
                            Err(cancel::Interrupted(why)) => Err(stopped(why)),
                        };
                        match lines {
                            Ok(mut lines) => {
                                if let Some(first) = lines.first_mut()
                                    && let Some(header) = take_header(&header)
                                {
                                    *first = [header.as_ref(), first.as_ref()].concat().into();
                                }
                                stream::iter(lines.into_iter().map(Ok)).left_stream()
                            }
                            Err(error) => stream::iter([Err(error)]).right_stream(),
                        }
                    }
                })
                .flatten()
                .chain(stream::iter(std::iter::from_fn(move || {
                    take_header(&header).map(Ok)
                })))
                .map(|line| line.map(CopyData::new));
            return Ok(Response::CopyOut(CopyResponse::new(
                0,
                schema.fields().len(),
                lines,
            )));
        }
        // Started by the query handlers, which can reach the connection.
        Prepared::Cursor(_) => {
            return Err(user_error(
                "0A000",
                "cursor statements cannot be run from here".to_string(),
            ));
        }
        Prepared::CopyIn(_) => {
            return Err(user_error(
                "0A000",
                "COPY FROM STDIN cannot be run from here".to_string(),
            ));
        }
    };
    let outcome = Outcome::of(&plan);
    let frame = session.run(plan).await.map_err(pg_error)?;

    match outcome {
        Outcome::Done(tag) => Ok(Response::Execution(Tag::new(&tag))),
        Outcome::RowsWritten(command) => {
            let batches = frame.collect().await.map_err(pg_error)?;
            let written = rows_written(&batches);
            let tag = Tag::new(command);
            Ok(Response::Execution(match command {
                TRUNCATE => tag,
                // PostgreSQL's INSERT tag is `INSERT <oid> <rows>`.
                "INSERT" => tag.with_oid(0).with_rows(written as usize),
                _ => tag.with_rows(written as usize),
            }))
        }
        Outcome::Rows => {
            let batches = frame.execute_stream().await.map_err(pg_error)?;
            Ok(Response::Query(row_set(batches, format, cancelled)))
        }
    }
}

/// The rows of a stream of batches, encoded as they come.
fn row_set(
    batches: SendableRecordBatchStream,
    format: &Format,
    cancelled: &Cancelled,
) -> QueryResponse {
    let fields = Arc::new(types::field_infos(&batches.schema(), format));
    // Cancellation is checked between batches: waiting for the next batch
    // is where a long query spends its time.
    let rows = cancel::until_cancelled(batches, cancelled.clone())
        .map({
            let fields = fields.clone();
            move |batch| {
                let rows = match batch {
                    Ok(batch) => batch
                        .and_then(|batch| types::encode_batch(&batch, &fields))
                        .map_err(pg_error),
                    Err(cancel::Interrupted(why)) => Err(stopped(why)),
                };
                match rows {
                    Ok(rows) => stream::iter(rows.into_iter().map(Ok)).left_stream(),
                    Err(error) => stream::iter([Err(error)]).right_stream(),
                }
            }
        })
        .flatten();
    QueryResponse::new(fields, rows)
}

/// Carries out a cursor statement for the connection that owns `cursors`.
async fn run_cursor(
    session: &Engine,
    cursors: &Cursors,
    command: CursorCommand,
    format: &Format,
    cancelled: &Cancelled,
) -> PgWireResult<Response> {
    match command {
        CursorCommand::Declare { name, plan } => {
            let frame = session.run(plan).await.map_err(pg_error)?;
            let stream = frame.execute_stream().await.map_err(pg_error)?;
            cursors.open(name, stream).map_err(cursor_refused)?;
            Ok(Response::Execution(Tag::new("DECLARE CURSOR")))
        }
        CursorCommand::Fetch { name, count, .. } => {
            let cursor = cursors.get(&name).map_err(cursor_refused)?;
            let mut cursor = cursor.lock().await;
            let batches = tokio::select! {
                batches = cursor.fetch(count) => batches.map_err(pg_error)?,
                why = cancelled.clone().wait() => return Err(stopped(why)),
            };
            let schema = cursor.schema();
            let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::iter(batches.into_iter().map(Ok)),
            ));
            let mut rows = row_set(stream, format, cancelled);
            rows.set_command_tag("FETCH");
            Ok(Response::Query(rows))
        }
        CursorCommand::Close { name } => {
            cursors.close(name.as_deref()).map_err(cursor_refused)?;
            Ok(Response::Execution(Tag::new("CLOSE CURSOR")))
        }
    }
}

/// Recognises a cursor statement and prepares it; `None` for any other.
async fn prepare_cursor(
    session: &Engine,
    statement: &Statement,
    identity: &Identity,
    catalog: &Catalog,
    cursors: &Cursors,
) -> Option<PgWireResult<Prepared>> {
    let parsed = match ParsedCursor::of(statement)? {
        Ok(parsed) => parsed,
        Err(refusal) => return Some(Err(cursor_refused(refusal))),
    };
    let command = match parsed {
        ParsedCursor::Declare { name, query } => {
            match prepare(session, query, identity, catalog).await {
                Ok(Prepared::Plan(plan)) if matches!(Outcome::of(&plan), Outcome::Rows) => {
                    CursorCommand::Declare { name, plan }
                }
                Ok(_) => {
                    return Some(Err(user_error(
                        "42601",
                        "a cursor needs a query that returns rows".to_string(),
                    )));
                }
                Err(error) => return Some(Err(error)),
            }
        }
        ParsedCursor::Fetch { name, count } => match cursors.schema(&name) {
            Ok(schema) => CursorCommand::Fetch {
                name,
                count,
                schema,
            },
            Err(refusal) => return Some(Err(cursor_refused(refusal))),
        },
        ParsedCursor::Close { name } => CursorCommand::Close { name },
    };
    Some(Ok(Prepared::Cursor(command)))
}

/// How a cursor statement changes the connection's protocol-level portals.
/// PostgreSQL makes a declared cursor a portal of the same name, which
/// drivers describe to learn its columns; psycopg's named cursors do.
enum PortalChange {
    None,
    Add(String),
    Remove(Vec<String>),
}

impl PortalChange {
    fn of(command: &CursorCommand, cursors: &Cursors) -> Self {
        match command {
            CursorCommand::Declare { name, .. } => Self::Add(name.clone()),
            CursorCommand::Close { name: Some(name) } => Self::Remove(vec![name.clone()]),
            CursorCommand::Close { name: None } => Self::Remove(cursors.names()),
            CursorCommand::Fetch { .. } => Self::None,
        }
    }

    /// Makes the change, once the statement has succeeded. A new portal's
    /// statement is a `FETCH ALL` from the cursor, parsed as any statement
    /// is, which gives it the cursor's columns.
    async fn apply<C, P>(self, client: &C, store: &P, parser: Arc<Parser>)
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
        P: PortalStore<Statement = Stored>,
    {
        match self {
            Self::None => {}
            Self::Add(name) => {
                let fetch = Parse::new(
                    None,
                    format!("FETCH ALL FROM \"{}\"", name.replace('"', "\"\"")),
                    Vec::new(),
                );
                if let Ok(Some(statement)) = StoredStatement::parse(client, &fetch, parser).await {
                    store.put_portal(Arc::new(Portal::new_cursor(name, Arc::new(statement))));
                }
            }
            Self::Remove(names) => {
                for name in names {
                    store.rm_portal(&name);
                }
            }
        }
    }
}

fn cursor_refused(refusal: cursors::Refusal) -> PgWireError {
    user_error(refusal.code, refusal.message)
}

/// The Arrow type the planner inferred for each `$n` placeholder, in order.
fn placeholder_types(plan: &LogicalPlan) -> PgWireResult<Vec<Option<DataType>>> {
    let mut types = Vec::new();
    for (name, data_type) in plan.get_parameter_types().map_err(pg_error)? {
        let index = name
            .strip_prefix('$')
            .and_then(|number| number.parse::<usize>().ok())
            .filter(|number| *number > 0)
            .ok_or_else(|| {
                user_error(
                    "0A000",
                    format!("unsupported placeholder {name}: use $1, $2, ..."),
                )
            })?;
        if types.len() < index {
            types.resize(index, None);
        }
        types[index - 1] = data_type;
    }
    Ok(types)
}

/// Substitutes the portal's bind parameters into the plan.
fn bind(plan: LogicalPlan, portal: &Portal<Stored>) -> PgWireResult<LogicalPlan> {
    if portal.parameter_len() == 0 {
        return Ok(plan);
    }
    let targets = placeholder_types(&plan)?;
    let values = portal
        .parameters
        .iter()
        .enumerate()
        .map(|(index, raw)| {
            let target = targets.get(index).and_then(Option::as_ref);
            // The same precedence Describe reports: the client's declared
            // type, else the inferred one, else text.
            let declared = portal
                .statement
                .parameter_types
                .get(index)
                .cloned()
                .flatten();
            let pg_type = declared.unwrap_or_else(|| target.map_or(Type::TEXT, types::pg_type));
            types::decode_parameter(
                raw.as_deref(),
                portal.parameter_format.is_binary(index),
                &pg_type,
                target,
            )
        })
        .collect::<Result<Vec<_>, DataFusionError>>()
        .map_err(pg_error)?;
    plan.with_param_values(values).map_err(pg_error)
}

struct Parser {
    engine: Arc<Engine>,
    catalog: Catalog,
    metrics: Arc<Metrics>,
    /// The users configured as read-only.
    read_only: HashSet<String>,
}

/// A prepared statement as the extended protocol keeps it between Parse and
/// Execute. The text is kept for the query log.
#[derive(Clone)]
struct Stored {
    prepared: Prepared,
    sql: Arc<str>,
}

impl Parser {
    /// Checks that a client may load into the table a `COPY` names, and
    /// that the table has the columns it names.
    async fn start_load<C: ClientInfo>(&self, client: &C, copy: CopyIn) -> PgWireResult<Load> {
        let identity = self.identity(client);
        if identity.read_only {
            return Err(read_only(&identity));
        }
        let session = session(&self.engine, client);
        let table = session
            .context()
            .table_provider(copy.table.clone())
            .await
            .map_err(pg_error)?;
        Load::new(copy, &table.schema(), &session).map_err(refused)
    }

    /// Plans the query of a `COPY ... TO STDOUT`.
    async fn copy_out<C: ClientInfo>(&self, client: &C, copy: &CopyOut) -> PgWireResult<Prepared> {
        let session = session(&self.engine, client);
        let mut statements = session.parse(&copy.query).map_err(pg_error)?;
        let (Some(statement), true) = (statements.pop_front(), statements.is_empty()) else {
            return Err(user_error(
                "42601",
                "COPY TO STDOUT takes one query".to_string(),
            ));
        };
        let identity = self.identity(client);
        match prepare(&session, statement, &identity, &self.catalog).await? {
            Prepared::Plan(plan) if matches!(Outcome::of(&plan), Outcome::Rows) => {
                Ok(Prepared::CopyOut {
                    plan,
                    layout: Arc::new(copy.layout.clone()),
                })
            }
            _ => Err(user_error(
                "0A000",
                "COPY TO STDOUT needs a query that returns rows".to_string(),
            )),
        }
    }

    /// Who a client is and what they may do.
    fn identity<C: ClientInfo>(&self, client: &C) -> Identity {
        let mut identity = Identity::of(client);
        identity.read_only = self.read_only.contains(&identity.user);
        identity
    }

    async fn parse<C: ClientInfo>(&self, client: &C, sql: &str) -> PgWireResult<Option<Stored>> {
        match Copy::parse(sql) {
            Some(Ok(Copy::In(copy))) => {
                // Like PostgreSQL, refuse a load that cannot work when it is
                // prepared, not when the client is about to send the data.
                self.start_load(client, copy.clone()).await?;
                return Ok(Some(Stored {
                    prepared: Prepared::CopyIn(Arc::new(copy)),
                    sql: sql.into(),
                }));
            }
            Some(Ok(Copy::Out(copy))) => {
                return Ok(Some(Stored {
                    prepared: self.copy_out(client, &copy).await?,
                    sql: sql.into(),
                }));
            }
            Some(Err(refusal)) => return Err(refused(refusal)),
            None => {}
        }
        let session = session(&self.engine, client);
        let mut statements = session.parse(sql).map_err(pg_error)?;
        let Some(statement) = statements.pop_front() else {
            return Ok(None);
        };
        if !statements.is_empty() {
            return Err(user_error(
                "42601",
                "cannot insert multiple commands into a prepared statement".to_string(),
            ));
        }
        let identity = self.identity(client);
        let cursors = Cursors::of(client);
        let prepared =
            match prepare_cursor(&session, &statement, &identity, &self.catalog, &cursors).await {
                Some(prepared) => prepared?,
                None => prepare(&session, statement, &identity, &self.catalog).await?,
            };
        if let Prepared::Plan(LogicalPlan::Statement(PlanStatement::Execute(_))) = &prepared {
            // Describe must announce the result columns before execution,
            // and an EXECUTE plan does not carry them.
            return Err(user_error(
                "0A000",
                "SQL EXECUTE is only supported in the simple query protocol; \
                 use a protocol-level prepared statement instead"
                    .to_string(),
            ));
        }
        Ok(Some(Stored {
            prepared,
            sql: sql.into(),
        }))
    }
}

#[async_trait]
impl QueryParser for Parser {
    type Statement = Stored;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Stored>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let parsed = self.parse(client, sql).await;
        if parsed.is_err() {
            // It never becomes a statement that is run and followed.
            self.metrics.statement_rejected();
        }
        parsed
    }

    fn get_parameter_types(&self, statement: &Stored) -> PgWireResult<Vec<Type>> {
        let Prepared::Plan(plan) = &statement.prepared else {
            return Ok(Vec::new());
        };
        Ok(placeholder_types(plan)?
            .iter()
            .map(|data_type| data_type.as_ref().map_or(Type::TEXT, types::pg_type))
            .collect())
    }

    fn get_result_schema(
        &self,
        statement: &Stored,
        format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        match &statement.prepared {
            Prepared::Plan(plan) if matches!(Outcome::of(plan), Outcome::Rows) => {
                Ok(types::field_infos(
                    plan.schema().as_arrow(),
                    format.unwrap_or(&Format::UnifiedText),
                ))
            }
            Prepared::Cursor(CursorCommand::Fetch { schema, .. }) => Ok(types::field_infos(
                schema,
                format.unwrap_or(&Format::UnifiedText),
            )),
            _ => Ok(Vec::new()),
        }
    }
}

struct QueryHandler {
    parser: Arc<Parser>,
    cancels: Arc<CancelRegistry>,
    log_queries: bool,
    /// How long a statement may run unless its session says otherwise.
    statement_timeout: Option<Duration>,
    metrics: Arc<Metrics>,
    activity: Arc<Activity>,
}

/// Follows a statement until it finishes or is abandoned. Meanwhile it is
/// listed as running; afterwards it is counted in the metrics, kept in the
/// history and, when query logging is on, written as one line on stderr: who
/// ran it, how long it took, how it ended, and its text.
struct QueryLog {
    metrics: Arc<Metrics>,
    activity: Arc<Activity>,
    /// What the activity knows the statement as.
    id: u64,
    user: String,
    sql: String,
    /// Whether to write the line on stderr.
    print: bool,
    started: Instant,
    /// Rows sent, for statements that return a row set.
    rows: Option<u64>,
    state: LogState,
}

enum LogState {
    /// Also how a statement ends when it is cancelled or its client goes
    /// away: it is dropped while still running.
    Running,
    Finished,
    Failed(String),
}

impl LogState {
    /// How a statement that returned `error` ended.
    fn of(error: &PgWireError) -> Self {
        match error {
            // Stopped on request, which is not a failure of the statement.
            PgWireError::QueryCanceled => Self::Running,
            error => Self::Failed(error_message(error)),
        }
    }
}

impl QueryLog {
    /// Statement text beyond this many characters is cut from the log line.
    const MAX_SQL_CHARS: usize = 1000;

    /// Records how a statement that is not followed through its response
    /// turned out.
    fn end(mut self, failure: Option<String>) {
        self.state = match failure {
            None => LogState::Finished,
            Some(message) => LogState::Failed(message),
        };
    }

    /// Records how a statement turned out. A row set is not over when its
    /// response is built, so its log follows the row stream to the end.
    fn follow(mut log: Self, response: PgWireResult<Response>) -> PgWireResult<Response> {
        match response {
            Ok(Response::Query(mut result)) => {
                log.state = LogState::Finished;
                log.rows = Some(0);
                let rows = std::mem::replace(result.data_rows(), Box::pin(stream::empty()));
                *result.data_rows() = Box::pin(rows.inspect(move |row| match row {
                    Ok(_) => log.rows = log.rows.map(|rows| rows + 1),
                    Err(error) => log.state = LogState::of(error),
                }));
                Ok(Response::Query(result))
            }
            Ok(response) => {
                log.state = LogState::Finished;
                Ok(response)
            }
            Err(error) => {
                log.state = LogState::of(&error);
                Err(error)
            }
        }
    }
}

impl Drop for QueryLog {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        let (ending, status) = match &self.state {
            LogState::Finished => (Ending::Ok, "ok".to_string()),
            // Dropped mid-flight: cancelled, or the client went away.
            LogState::Running => (Ending::Interrupted, "interrupted".to_string()),
            LogState::Failed(message) => (Ending::Error, format!("error ({message})")),
        };
        self.metrics
            .statement_ended(ending, elapsed, self.rows.unwrap_or(0));
        let error = match &self.state {
            LogState::Failed(message) => Some(message.as_str()),
            _ => None,
        };
        self.activity
            .end(self.id, elapsed, ending, error, self.rows);
        if !self.print {
            return;
        }
        let (user, sql) = (&self.user, &self.sql);
        let rows = self
            .rows
            .map(|rows| format!(" rows={rows}"))
            .unwrap_or_default();
        // One line per statement, whatever its layout was.
        let mut sql: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        if let Some((cut, _)) = sql.char_indices().nth(Self::MAX_SQL_CHARS) {
            sql.truncate(cut);
            sql.push_str("...");
        }
        eprintln!(
            "query user={user} elapsed_ms={:.1}{rows} status={status} sql={sql}",
            elapsed.as_secs_f64() * 1000.0,
        );
    }
}

fn error_message(error: &PgWireError) -> String {
    match error {
        PgWireError::UserError(info) => info.message.clone(),
        other => other.to_string(),
    }
}

impl QueryHandler {
    /// Starts following a statement.
    fn log<C: ClientInfo>(&self, client: &C, sql: impl FnOnce() -> String) -> QueryLog {
        self.metrics.statement_started();
        let user = Identity::of(client).user;
        let sql = sql();
        let (pid, _) = client.pid_and_secret_key();
        QueryLog {
            metrics: self.metrics.clone(),
            activity: self.activity.clone(),
            id: self.activity.begin(pid, &user, &sql),
            user,
            sql,
            print: self.log_queries,
            started: Instant::now(),
            rows: None,
            state: LogState::Running,
        }
    }

    /// Marks the start of a query on this connection and returns the signal
    /// that fires if a CancelRequest arrives for it.
    fn begin_query<C: ClientInfo>(&self, client: &C) -> Cancelled {
        // Registered on the first query rather than at startup: until then
        // there is nothing to cancel, and it works the same whichever
        // startup handler authenticated the connection.
        let registration = client.session_extensions().get_or_insert_with(|| {
            let (pid, secret_key) = client.pid_and_secret_key();
            self.cancels
                .register(pid, &secret_key, client.socket_addr())
        });
        let timeout = match SessionTimeout::of(client).get() {
            TimeoutSetting::Default => self.statement_timeout,
            TimeoutSetting::Off => None,
            TimeoutSetting::After(timeout) => Some(timeout),
        };
        registration.begin_query(timeout)
    }
}

#[async_trait]
impl SimpleQueryHandler for QueryHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session(&self.parser.engine, client);
        let cancelled = self.begin_query(client);
        match Copy::parse(query) {
            Some(Ok(Copy::In(copy))) => {
                return Ok(vec![self.begin_copy(client, Ok(copy), query).await?]);
            }
            Some(Ok(Copy::Out(copy))) => {
                let log = self.log(client, || query.to_string());
                let response = match self.parser.copy_out(client, &copy).await {
                    Ok(prepared) => tokio::select! {
                        response = execute(&session, prepared, &Format::UnifiedText, &cancelled) => {
                            response
                        }
                        why = cancelled.clone().wait() => Err(stopped(why)),
                    },
                    Err(error) => Err(error),
                };
                return Ok(vec![QueryLog::follow(log, response)?]);
            }
            Some(Err(refusal)) => {
                self.metrics.statement_rejected();
                return Err(refused(refusal));
            }
            None => {}
        }
        let statements = session.parse(query).map_err(|error| {
            self.metrics.statement_rejected();
            pg_error(error)
        })?;
        let identity = self.parser.identity(client);
        let catalog = &self.parser.catalog;

        let script = async {
            let mut responses = Vec::with_capacity(statements.len());
            for statement in statements {
                let log = self.log(client, || statement.to_string());
                let cursors = Cursors::of(client);
                let prepared = match prepare_cursor(
                    &session, &statement, &identity, catalog, &cursors,
                )
                .await
                {
                    Some(prepared) => prepared,
                    None => prepare(&session, statement, &identity, catalog).await,
                };
                let response = match prepared {
                    Ok(Prepared::Cursor(command)) => {
                        let change = PortalChange::of(&command, &cursors);
                        let response = run_cursor(
                            &session,
                            &cursors,
                            command,
                            &Format::UnifiedText,
                            &cancelled,
                        )
                        .await;
                        // The store's statement type is not named in this
                        // trait; it is siltdb's own.
                        let store: &dyn Any = client.portal_store().as_any();
                        if response.is_ok()
                            && let Some(store) = store.downcast_ref::<MemPortalStore<Stored>>()
                        {
                            change.apply(&*client, store, self.parser.clone()).await;
                        }
                        response
                    }
                    Ok(prepared) => {
                        apply_session_command(client, &prepared);
                        execute(&session, prepared, &Format::UnifiedText, &cancelled).await
                    }
                    Err(error) => Err(error),
                };
                let response = QueryLog::follow(log, response);
                match response {
                    Ok(response) => responses.push(response),
                    // Like PostgreSQL: keep the results of the statements
                    // that ran, report the failure, and skip the rest.
                    Err(PgWireError::UserError(info)) => {
                        responses.push(Response::Error(info));
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(responses)
        };
        tokio::select! {
            responses = script => responses,
            why = cancelled.clone().wait() => Err(stopped(why)),
        }
    }
}

#[async_trait]
impl ExtendedQueryHandler for QueryHandler {
    type Statement = Stored;
    type QueryParser = Parser;

    fn query_parser(&self) -> Arc<Parser> {
        self.parser.clone()
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Stored>,
        max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Stored>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session(&self.parser.engine, client);
        let cancelled = self.begin_query(client);
        let stored = &portal.statement.statement;
        if let Prepared::CopyIn(copy) = &stored.prepared {
            return self
                .begin_copy(client, Ok(copy.as_ref().clone()), &stored.sql)
                .await;
        }
        let log = self.log(client, || stored.sql.to_string());
        let run = async {
            let prepared = match stored.prepared.clone() {
                Prepared::Plan(plan) => Prepared::Plan(bind(plan, portal)?),
                command => command,
            };
            apply_session_command(client, &prepared);
            if let Prepared::Cursor(command) = prepared {
                let cursors = Cursors::of(client);
                let change = PortalChange::of(&command, &cursors);
                let response = run_cursor(
                    &session,
                    &cursors,
                    command,
                    &portal.result_column_format,
                    &cancelled,
                )
                .await?;
                change
                    .apply(&*client, client.portal_store(), self.parser.clone())
                    .await;
                return Ok(response);
            }
            tokio::select! {
                response = execute(&session, prepared, &portal.result_column_format, &cancelled) => {
                    response
                }
                why = cancelled.clone().wait() => Err(stopped(why)),
            }
        };
        let response = QueryLog::follow(log, run.await)?;

        match response {
            // pgwire collects every row a portal is asked for before sending
            // the first one. That bounds memory when the client fetches in
            // chunks, but a portal read to its end in one go (no row limit,
            // what drivers do by default) would buffer the entire result.
            // Send those rows from here as they are produced and hand back
            // only the completion.
            Response::Query(mut result) if max_rows == 0 => {
                let mut sent = 0;
                while let Some(row) = result.data_rows().next().await {
                    client.feed(PgWireBackendMessage::DataRow(row?)).await?;
                    sent += 1;
                }
                Ok(Response::Execution(
                    Tag::new(result.command_tag()).with_rows(sent),
                ))
            }
            response => Ok(response),
        }
    }
}

/// A `COPY ... FROM STDIN` between its statement and the end of its data.
struct Loading {
    /// The rows received and not yet handed on; `None` once the load has
    /// failed, after which the rest of the data is discarded.
    load: Option<Load>,
    /// Where the rows go as they arrive, for a table siltdb stores. Other
    /// tables take all of them in one insert at the end.
    bulk: Option<BulkLoad>,
    /// Why it failed. The client hears of it when it has sent everything,
    /// which is when the protocol lets the server answer.
    failure: Option<PgWireError>,
    log: QueryLog,
}

impl Loading {
    /// Takes in the next piece of the data stream.
    async fn receive(&mut self, data: &[u8]) {
        let Some(load) = self.load.as_mut() else {
            return;
        };
        let received = match load.receive(data) {
            Ok(()) => self.stream().await,
            Err(refusal) => Err(refused(refusal)),
        };
        if let Err(error) = received {
            self.fail(error);
        }
    }

    /// Hands the batches made so far to the bulk load, if there is one.
    async fn stream(&mut self) -> PgWireResult<()> {
        let (Some(load), Some(bulk)) = (self.load.as_mut(), self.bulk.as_mut()) else {
            return Ok(());
        };
        for batch in load.take_batches() {
            bulk.write(batch.clone()).await.map_err(pg_error)?;
            load.release(&batch);
        }
        load.hold_downstream(bulk.buffered_bytes()).map_err(refused)
    }

    /// Gives up on the load, discarding what was received.
    fn fail(&mut self, error: PgWireError) {
        self.failure = Some(error);
        self.load = None;
        self.bulk = None;
    }

    /// Ends the load: adds its rows to the table, and returns how many.
    async fn commit(&mut self, session: &Engine) -> PgWireResult<u64> {
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let Some(mut load) = self.load.take() else {
            return Err(user_error("XX000", "the COPY data was lost".to_string()));
        };
        let Some(mut bulk) = self.bulk.take() else {
            return insert_loaded(session, load).await;
        };
        load.end().map_err(refused)?;
        for batch in load.take_batches() {
            bulk.write(batch).await.map_err(pg_error)?;
        }
        bulk.commit().await.map_err(pg_error)
    }
}

/// The load a connection is in the middle of, if any.
#[derive(Default)]
struct CopySlot(std::sync::Mutex<Option<Loading>>);

impl CopySlot {
    fn of<C: ClientInfo>(client: &C) -> Arc<Self> {
        client
            .session_extensions()
            .get_or_insert_with(Self::default)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Loading>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl QueryHandler {
    /// Answers a `COPY ... FROM STDIN` statement by asking for the data.
    async fn begin_copy<C: ClientInfo>(
        &self,
        client: &C,
        copy: PgWireResult<CopyIn>,
        sql: &str,
    ) -> PgWireResult<Response> {
        let log = self.log(client, || sql.to_string());
        let load = match copy {
            Ok(copy) => self.parser.start_load(client, copy).await,
            Err(error) => Err(error),
        };
        match load {
            Ok(load) => {
                let columns = load.columns();
                let binary = load.is_binary();
                let session = session(&self.parser.engine, client);
                let bulk = match session.begin_load(&load.table).await {
                    Ok(bulk) => bulk,
                    Err(error) => {
                        let error = pg_error(error);
                        log.end(Some(error_message(&error)));
                        return Err(error);
                    }
                };
                *CopySlot::of(client).lock() = Some(Loading {
                    load: Some(load),
                    bulk,
                    failure: None,
                    log,
                });
                // Text or binary, for the whole stream and each column.
                let format = if binary { 1 } else { 0 };
                Ok(Response::CopyIn(CopyResponse::new(
                    format,
                    columns,
                    stream::empty(),
                )))
            }
            Err(error) => {
                log.end(Some(error_message(&error)));
                Err(error)
            }
        }
    }
}

/// Inserts the rows of a finished load and returns how many there were.
async fn insert_loaded(session: &Engine, load: Load) -> PgWireResult<u64> {
    let table = load.table.clone();
    // The reservation is held until the rows are written.
    let (loaded, batches, _reservation) = load.finish().map_err(refused)?;
    let target = session
        .context()
        .table_provider(table.clone())
        .await
        .map_err(pg_error)?;

    let plan = (|| {
        let rows = MemTable::try_new(loaded.clone(), vec![batches])?;
        let rows = LogicalPlanBuilder::scan("copy_data", provider_as_source(Arc::new(rows)), None)?;
        // Every column of the table, NULL where the load did not bring one.
        let mut columns = Vec::new();
        for field in target.schema().fields() {
            columns.push(match loaded.column_with_name(field.name()) {
                Some(_) => Expr::Column(Column::new_unqualified(field.name())),
                None => lit(ScalarValue::try_from(field.data_type())?).alias(field.name()),
            });
        }
        LogicalPlanBuilder::insert_into(
            rows.project(columns)?.build()?,
            table,
            provider_as_source(target),
            InsertOp::Append,
        )?
        .build()
    })()
    .map_err(pg_error)?;

    let written = session
        .run(plan)
        .await
        .map_err(pg_error)?
        .collect()
        .await
        .map_err(pg_error)?;
    Ok(rows_written(&written))
}

#[async_trait]
impl CopyHandler for QueryHandler {
    async fn on_copy_data<C>(&self, client: &mut C, data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let slot = CopySlot::of(client);
        // Out of the slot while it works: writing rows waits, and the slot
        // is not to be held across that. Messages on a connection are
        // handled one at a time, so nothing else wants it meanwhile.
        let Some(mut loading) = slot.lock().take() else {
            return Ok(());
        };
        loading.receive(&data.data).await;
        *slot.lock() = Some(loading);
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(mut loading) = CopySlot::of(client).lock().take() else {
            return Err(user_error("08P01", "no COPY is in progress".to_string()));
        };
        let session = session(&self.parser.engine, client);
        let loaded = loading.commit(&session).await;
        match loaded {
            Ok(rows) => {
                loading.log.end(None);
                let complete = Tag::new("COPY").with_rows(rows as usize);
                client
                    .send(PgWireBackendMessage::CommandComplete(complete.into()))
                    .await?;
                Ok(())
            }
            Err(error) => {
                loading.log.end(Some(error_message(&error)));
                Err(error)
            }
        }
    }

    async fn on_copy_fail<C>(&self, client: &mut C, fail: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let message = format!("COPY from stdin failed: {}", fail.message);
        if let Some(loading) = CopySlot::of(client).lock().take() {
            loading.log.end(Some(message.clone()));
        }
        user_error("57014", message) // query_canceled
    }
}

/// Carries out the one session command that changes anything. It takes
/// effect from the client's next message.
fn apply_session_command<C: ClientInfo>(client: &C, prepared: &Prepared) {
    if let Prepared::Session(SessionCommand::SetTimeout(setting)) = prepared {
        SessionTimeout::of(client).set(*setting);
    }
}

/// A password as the SCRAM-SHA-256 verifier that `password_hash` takes, in
/// PostgreSQL's form, with a new random salt.
pub fn hash_password(password: &str) -> String {
    auth::Verifier::of_password(password).to_string()
}

/// What a client is told when its statement was stopped.
fn stopped(why: Stop) -> PgWireError {
    match why {
        // Where a client has gone, nobody reads this.
        Stop::Requested | Stop::Disconnected => PgWireError::QueryCanceled,
        Stop::TimedOut => user_error(
            "57014", // query_canceled
            "canceling statement due to statement timeout".to_string(),
        ),
    }
}

fn refused(refusal: Refusal) -> PgWireError {
    user_error(refusal.code, refusal.message)
}

fn read_only(identity: &Identity) -> PgWireError {
    user_error(
        "42501", // insufficient_privilege
        format!("permission denied: user \"{}\" is read-only", identity.user),
    )
}

fn user_error(code: &str, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        code.to_string(),
        message,
    )))
}

/// Maps an engine error to a PostgreSQL error with the closest SQLSTATE.
fn pg_error(error: DataFusionError) -> PgWireError {
    let code = match error.find_root() {
        DataFusionError::SQL(..) => "42601", // syntax_error
        DataFusionError::Plan(_) | DataFusionError::SchemaError(..) => "42000", // syntax error or access rule violation
        DataFusionError::NotImplemented(_) => "0A000", // feature_not_supported
        DataFusionError::ResourcesExhausted(_) => "53000", // insufficient_resources
        DataFusionError::Configuration(_) => "22023",  // invalid_parameter_value
        _ => "XX000",                                  // internal_error
    };
    user_error(code, error.strip_backtrace())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_timeouts_are_read_as_postgres_reads_them() {
        let after = |millis| Some(TimeoutSetting::After(Duration::from_millis(millis)));
        assert_eq!(TimeoutSetting::parse("1500"), after(1500));
        assert_eq!(TimeoutSetting::parse("'30s'"), after(30_000));
        assert_eq!(TimeoutSetting::parse("'250 ms'"), after(250));
        assert_eq!(TimeoutSetting::parse("'5min'"), after(300_000));
        assert_eq!(TimeoutSetting::parse("'2h'"), after(7_200_000));
        assert_eq!(TimeoutSetting::parse("0"), Some(TimeoutSetting::Off));
        assert_eq!(TimeoutSetting::parse("'0s'"), Some(TimeoutSetting::Off));
        assert_eq!(
            TimeoutSetting::parse("DEFAULT"),
            Some(TimeoutSetting::Default)
        );
        for invalid in ["'soon'", "'30 parsecs'", "-1", "", "'1.5s'"] {
            assert_eq!(TimeoutSetting::parse(invalid), None, "{invalid}");
        }
    }
}
