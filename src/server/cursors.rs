//! Server-side cursors: `DECLARE name CURSOR FOR query`, `FETCH n FROM
//! name`, `CLOSE name`.
//!
//! A client reads a large result a piece at a time this way; psycopg's named
//! cursors do, for instance. A declared cursor holds the query's running
//! stream of batches, and each `FETCH` takes the next rows from it. Cursors
//! belong to a connection and last until they are closed or the connection
//! ends; with no transactions, `WITHOUT HOLD` makes no difference. Only
//! forward fetches are supported.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    CloseCursor, DeclareType, FetchDirection, Ident, Statement as SqlStatement, Value,
};
use futures::StreamExt;
use pgwire::api::ClientInfo;

/// What a cursor statement asks for.
#[derive(Clone)]
pub enum CursorCommand {
    /// Start the query and keep it under `name`.
    Declare { name: String, plan: LogicalPlan },
    /// Take up to `count` rows, all of them for `None`.
    Fetch {
        name: String,
        count: Option<usize>,
        schema: SchemaRef,
    },
    /// Forget a cursor, or all of them.
    Close { name: Option<String> },
}

/// A refusal of a cursor statement, with its SQLSTATE.
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    Refusal {
        code,
        message: message.into(),
    }
}

/// A recognised cursor statement, before the query of a `DECLARE` is planned.
pub enum Parsed {
    Declare { name: String, query: Statement },
    Fetch { name: String, count: Option<usize> },
    Close { name: Option<String> },
}

impl Parsed {
    /// Recognises `DECLARE ... CURSOR`, `FETCH` and `CLOSE`; `None` for any
    /// other statement.
    pub fn of(statement: &Statement) -> Option<Result<Self, Refusal>> {
        let Statement::Statement(statement) = statement else {
            return None;
        };
        Some(match statement.as_ref() {
            SqlStatement::Declare { stmts } => declare(stmts),
            SqlStatement::Fetch {
                name,
                direction,
                into,
                ..
            } => {
                if into.is_some() {
                    return Some(Err(refusal("0A000", "FETCH ... INTO is not supported")));
                }
                fetch_count(direction).map(|count| Self::Fetch {
                    name: cursor_name(name),
                    count,
                })
            }
            SqlStatement::Close { cursor } => Ok(Self::Close {
                name: match cursor {
                    CloseCursor::All => None,
                    CloseCursor::Specific { name } => Some(cursor_name(name)),
                },
            }),
            _ => return None,
        })
    }
}

fn declare(stmts: &[datafusion::sql::sqlparser::ast::Declare]) -> Result<Parsed, Refusal> {
    let [declare] = stmts else {
        return Err(refusal("0A000", "declare one cursor at a time"));
    };
    if !matches!(declare.declare_type, Some(DeclareType::Cursor)) {
        return Err(refusal("0A000", "only DECLARE ... CURSOR is supported"));
    }
    if declare.binary == Some(true) {
        return Err(refusal("0A000", "BINARY cursors are not supported"));
    }
    let ([name], Some(query)) = (declare.names.as_slice(), &declare.for_query) else {
        return Err(refusal("42601", "DECLARE needs one name and a query"));
    };
    Ok(Parsed::Declare {
        name: cursor_name(name),
        query: Statement::Statement(Box::new(SqlStatement::Query(query.clone()))),
    })
}

/// How many rows a `FETCH` takes: `None` for all.
fn fetch_count(direction: &FetchDirection) -> Result<Option<usize>, Refusal> {
    let count = |value: &Value| -> Result<usize, Refusal> {
        match value {
            Value::Number(number, _) => number.parse::<usize>().map_err(|_| {
                refusal(
                    "0A000",
                    format!("only fetching forward is supported, not {number} rows"),
                )
            }),
            other => Err(refusal("42601", format!("invalid row count {other}"))),
        }
    };
    match direction {
        FetchDirection::Next => Ok(Some(1)),
        FetchDirection::Count { limit } => count(&limit.value).map(Some),
        FetchDirection::Forward { limit: None } => Ok(Some(1)),
        FetchDirection::Forward { limit: Some(limit) } => count(&limit.value).map(Some),
        FetchDirection::All | FetchDirection::ForwardAll => Ok(None),
        other => Err(refusal(
            "0A000",
            format!("FETCH {other} is not supported; cursors only move forward"),
        )),
    }
}

/// Unquoted names fold to lower case, as everywhere in the engine.
fn cursor_name(name: &Ident) -> String {
    match name.quote_style {
        Some(_) => name.value.clone(),
        None => name.value.to_ascii_lowercase(),
    }
}

/// The cursors of one connection.
#[derive(Default)]
pub struct Cursors(Mutex<HashMap<String, Arc<tokio::sync::Mutex<Cursor>>>>);

/// A declared cursor: the rest of its query's result.
pub struct Cursor {
    schema: SchemaRef,
    stream: SendableRecordBatchStream,
    /// Rows of the last batch that a fetch did not take.
    leftover: Option<RecordBatch>,
    done: bool,
}

impl Cursors {
    pub fn of<C: ClientInfo>(client: &C) -> Arc<Self> {
        client
            .session_extensions()
            .get_or_insert_with(Self::default)
    }

    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<tokio::sync::Mutex<Cursor>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn open(&self, name: String, stream: SendableRecordBatchStream) -> Result<(), Refusal> {
        let mut cursors = self.map();
        if cursors.contains_key(&name) {
            return Err(refusal(
                "42P03", // duplicate_cursor
                format!("cursor \"{name}\" already exists"),
            ));
        }
        let cursor = Cursor {
            schema: stream.schema(),
            stream,
            leftover: None,
            done: false,
        };
        cursors.insert(name, Arc::new(tokio::sync::Mutex::new(cursor)));
        Ok(())
    }

    pub fn get(&self, name: &str) -> Result<Arc<tokio::sync::Mutex<Cursor>>, Refusal> {
        self.map().get(name).cloned().ok_or_else(|| missing(name))
    }

    /// The columns a cursor's fetches return.
    pub fn schema(&self, name: &str) -> Result<SchemaRef, Refusal> {
        let cursor = self.get(name)?;
        // Not in use by a fetch while a statement is being prepared.
        let schema = match cursor.try_lock() {
            Ok(cursor) => cursor.schema.clone(),
            Err(_) => return Err(refusal("55000", format!("cursor \"{name}\" is busy"))),
        };
        Ok(schema)
    }

    /// The names of the open cursors.
    pub fn names(&self) -> Vec<String> {
        self.map().keys().cloned().collect()
    }

    pub fn close(&self, name: Option<&str>) -> Result<(), Refusal> {
        let mut cursors = self.map();
        match name {
            None => cursors.clear(),
            Some(name) => {
                if cursors.remove(name).is_none() {
                    return Err(missing(name));
                }
            }
        }
        Ok(())
    }
}

fn missing(name: &str) -> Refusal {
    refusal(
        "34000", // invalid_cursor_name
        format!("cursor \"{name}\" does not exist"),
    )
}

impl Cursor {
    /// Takes up to `count` rows, all that remain for `None`.
    pub async fn fetch(
        &mut self,
        count: Option<usize>,
    ) -> datafusion::error::Result<Vec<RecordBatch>> {
        let mut wanted = count.unwrap_or(usize::MAX);
        let mut taken = Vec::new();
        while wanted > 0 {
            let batch = match self.leftover.take() {
                Some(batch) => batch,
                None if self.done => break,
                None => match self.stream.next().await {
                    Some(batch) => batch?,
                    None => {
                        self.done = true;
                        break;
                    }
                },
            };
            if batch.num_rows() <= wanted {
                wanted -= batch.num_rows();
                taken.push(batch);
            } else {
                taken.push(batch.slice(0, wanted));
                self.leftover = Some(batch.slice(wanted, batch.num_rows() - wanted));
                wanted = 0;
            }
        }
        Ok(taken)
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
