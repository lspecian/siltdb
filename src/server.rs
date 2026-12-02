//! PostgreSQL wire-protocol server.
//!
//! Speaks the simple and the extended query protocol (prepared statements
//! with bind parameters, text or binary results), so `psql` and driver-based
//! clients can run SQL against the engine. Clients can cancel running queries.
//! Password authentication (SCRAM-SHA-256) and TLS are optional and off by
//! default. There is no `pg_catalog` emulation.

mod auth;
mod cancel;
mod catalog;
mod metrics;
mod rewrite;
mod tls;
mod types;

use std::collections::HashSet;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::common::tree_node::TreeNode;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    DdlStatement, DmlStatement, LogicalPlan, Statement as PlanStatement, WriteOp,
};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Set, Statement as SqlStatement};
use futures::{Sink, SinkExt, StreamExt, stream};
use pgwire::api::auth::StartupHandler;
use pgwire::api::cancel::CancelHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::QueryParser;
use pgwire::api::{ClientInfo, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::tokio::{TlsAcceptor, process_socket};
use tokio::net::TcpListener;

use self::auth::Startup;
use self::cancel::{CancelRegistry, Cancelled};
use self::catalog::Catalog;
use self::metrics::{Ending, Metrics};
use crate::config::ServerConfig;
use crate::engine::Engine;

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
                    metrics,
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
                tokio::spawn(async move {
                    if let Err(error) = process_socket(socket, tls, handlers).await {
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
}

/// A statement ready to run.
#[derive(Clone)]
enum Prepared {
    Plan(LogicalPlan),
    Session(SessionCommand),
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
    Discard,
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
            // `SET datafusion.*` configures the engine; any other variable
            // (extra_float_digits, application_name, ...) is PostgreSQL's.
            SqlStatement::Set(Set::SingleAssignment { variable, .. })
                if variable.to_string().starts_with("datafusion.") =>
            {
                None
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
            Self::Set => Response::Execution(Tag::new("SET")),
            Self::Discard => Response::Execution(Tag::new("DISCARD")),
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
        Ok(matches!(
            node,
            LogicalPlan::Ddl(_) | LogicalPlan::Dml(_) | LogicalPlan::Copy(_)
        ))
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
        (Ok(plan), _) if identity.read_only && writes(&plan) => Err(user_error(
            "42501", // insufficient_privilege
            format!("permission denied: user \"{}\" is read-only", identity.user),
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
    };
    let outcome = Outcome::of(&plan);
    let frame = session.run(plan).await.map_err(pg_error)?;

    match outcome {
        Outcome::Done(tag) => Ok(Response::Execution(Tag::new(&tag))),
        Outcome::RowsWritten(command) => {
            // DataFusion reports writes as a single-row `count` column.
            let batches = frame.collect().await.map_err(pg_error)?;
            let written = batches
                .first()
                .and_then(|batch| batch.columns().first())
                .and_then(|column| column.as_primitive_opt::<UInt64Type>())
                .filter(|counts| !counts.is_empty())
                .map_or(0, |counts| counts.value(0));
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
            let fields = Arc::new(types::field_infos(&batches.schema(), format));
            // Cancellation is checked between batches: waiting for the next
            // batch is where a long query spends its time.
            let rows = cancel::until_cancelled(batches, cancelled.clone())
                .map({
                    let fields = fields.clone();
                    move |batch| {
                        let rows = match batch {
                            Ok(batch) => batch
                                .and_then(|batch| types::encode_batch(&batch, &fields))
                                .map_err(pg_error),
                            Err(cancel::Interrupted) => Err(PgWireError::QueryCanceled),
                        };
                        match rows {
                            Ok(rows) => stream::iter(rows.into_iter().map(Ok)).left_stream(),
                            Err(error) => stream::iter([Err(error)]).right_stream(),
                        }
                    }
                })
                .flatten();
            Ok(Response::Query(QueryResponse::new(fields, rows)))
        }
    }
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
    /// Who a client is and what they may do.
    fn identity<C: ClientInfo>(&self, client: &C) -> Identity {
        let mut identity = Identity::of(client);
        identity.read_only = self.read_only.contains(&identity.user);
        identity
    }

    async fn parse<C: ClientInfo>(&self, client: &C, sql: &str) -> PgWireResult<Option<Stored>> {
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
        let prepared = prepare(&session, statement, &identity, &self.catalog).await?;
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
            _ => Ok(Vec::new()),
        }
    }
}

struct QueryHandler {
    parser: Arc<Parser>,
    cancels: Arc<CancelRegistry>,
    log_queries: bool,
    metrics: Arc<Metrics>,
}

/// Follows a statement until it finishes or is abandoned, then counts it in
/// the metrics and, when query logging is on, writes one line on stderr: who
/// ran it, how long it took, how it ended, and its text.
struct QueryLog {
    metrics: Arc<Metrics>,
    /// The user and the statement text, when statements are logged.
    line: Option<(String, String)>,
    started: Instant,
    /// Rows sent, for statements that return a row set.
    rows: Option<u64>,
    state: LogState,
}

enum LogState {
    Running,
    Finished,
    Failed(String),
}

impl QueryLog {
    /// Statement text beyond this many characters is cut from the log line.
    const MAX_SQL_CHARS: usize = 1000;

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
                    Err(error) => log.state = LogState::Failed(error_message(error)),
                }));
                Ok(Response::Query(result))
            }
            Ok(response) => {
                log.state = LogState::Finished;
                Ok(response)
            }
            Err(error) => {
                log.state = LogState::Failed(error_message(&error));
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
        let Some((user, sql)) = &self.line else {
            return;
        };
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
    /// Starts following a statement. `sql` is only rendered when query
    /// logging is on.
    fn log<C: ClientInfo>(&self, client: &C, sql: impl FnOnce() -> String) -> QueryLog {
        self.metrics.statement_started();
        QueryLog {
            metrics: self.metrics.clone(),
            line: self.log_queries.then(|| (Identity::of(client).user, sql())),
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
            self.cancels.register(pid, &secret_key)
        });
        registration.begin_query()
    }
}

#[async_trait]
impl SimpleQueryHandler for QueryHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let session = session(&self.parser.engine, client);
        let cancelled = self.begin_query(client);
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
                let response = match prepare(&session, statement, &identity, catalog).await {
                    Ok(prepared) => {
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
            () = cancelled.clone().wait() => Err(PgWireError::QueryCanceled),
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
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session(&self.parser.engine, client);
        let cancelled = self.begin_query(client);
        let stored = &portal.statement.statement;
        let log = self.log(client, || stored.sql.to_string());
        let run = async {
            let prepared = match stored.prepared.clone() {
                Prepared::Plan(plan) => Prepared::Plan(bind(plan, portal)?),
                command => command,
            };
            tokio::select! {
                response = execute(&session, prepared, &portal.result_column_format, &cancelled) => {
                    response
                }
                () = cancelled.clone().wait() => Err(PgWireError::QueryCanceled),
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
