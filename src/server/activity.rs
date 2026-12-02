//! What the server is running and what it ran recently, as two table
//! functions: `running_queries()` and `query_history()`.
//!
//! Both show every user's statements with their text, so users limited to
//! reading are not allowed to call them.

use std::any::Any;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, Float64Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    UInt64Array,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{MemTable, source_as_provider};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, LogicalPlan, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use super::metrics::Ending;

/// How many finished statements are remembered.
const HISTORY: usize = 1000;
/// Statement text beyond this many bytes is cut.
const MAX_SQL_BYTES: usize = 8 * 1024;

#[derive(Debug, Default)]
pub struct Activity {
    next_id: AtomicU64,
    statements: Mutex<Statements>,
}

#[derive(Debug, Default)]
struct Statements {
    running: BTreeMap<u64, Started>,
    /// Oldest first.
    finished: VecDeque<Finished>,
}

#[derive(Debug, Clone)]
struct Started {
    /// The connection's process id, as the client knows it.
    pid: i32,
    user: String,
    sql: Arc<str>,
    at: SystemTime,
}

#[derive(Debug, Clone)]
struct Finished {
    id: u64,
    started: Started,
    elapsed: Duration,
    ending: Ending,
    error: Option<String>,
    /// Rows sent, for statements that return a row set.
    rows: Option<u64>,
}

impl Activity {
    /// Registers `running_queries()` and `query_history()` with the engine.
    pub fn install(ctx: &SessionContext) -> Arc<Self> {
        let activity = Arc::new(Self::default());
        for (name, history) in [("running_queries", false), ("query_history", true)] {
            ctx.register_udtf(
                name,
                Arc::new(ActivityFunction {
                    activity: activity.clone(),
                    history,
                }),
            );
        }
        activity
    }

    /// Records that a statement started, and returns the id to end it with.
    pub fn begin(&self, pid: i32, user: &str, sql: &str) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let mut cut = sql.len().min(MAX_SQL_BYTES);
        while !sql.is_char_boundary(cut) {
            cut -= 1;
        }
        let started = Started {
            pid,
            user: user.to_string(),
            sql: sql[..cut].into(),
            at: SystemTime::now(),
        };
        self.lock().running.insert(id, started);
        id
    }

    /// Records how a statement ended.
    pub fn end(
        &self,
        id: u64,
        elapsed: Duration,
        ending: Ending,
        error: Option<&str>,
        rows: Option<u64>,
    ) {
        let mut statements = self.lock();
        let Some(started) = statements.running.remove(&id) else {
            return;
        };
        if statements.finished.len() == HISTORY {
            statements.finished.pop_front();
        }
        statements.finished.push_back(Finished {
            id,
            started,
            elapsed,
            ending,
            error: error.map(str::to_string),
            rows,
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Statements> {
        self.statements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn running(&self) -> Result<RecordBatch> {
        let running = self.lock().running.clone();
        let now = SystemTime::now();
        let started: Vec<&Started> = running.values().collect();
        let elapsed = started
            .iter()
            .map(|statement| millis(now.duration_since(statement.at).unwrap_or_default()));
        Ok(RecordBatch::try_from_iter([
            ("id", ids(running.keys().copied())),
            ("pid", pids(&started)),
            ("user", users(&started)),
            ("started", times(&started)),
            (
                "elapsed_ms",
                Arc::new(Float64Array::from_iter_values(elapsed)) as ArrayRef,
            ),
            ("query", texts(&started)),
        ])?)
    }

    fn history(&self) -> Result<RecordBatch> {
        let finished = self.lock().finished.clone();
        let started: Vec<&Started> = finished
            .iter()
            .map(|statement| &statement.started)
            .collect();
        let elapsed = finished.iter().map(|statement| millis(statement.elapsed));
        let status = finished.iter().map(|statement| statement.ending.label());
        let rows = finished.iter().map(|statement| statement.rows);
        let errors = finished.iter().map(|statement| statement.error.as_deref());
        Ok(RecordBatch::try_from_iter_with_nullable([
            (
                "id",
                ids(finished.iter().map(|statement| statement.id)),
                false,
            ),
            ("pid", pids(&started), false),
            ("user", users(&started), false),
            ("started", times(&started), false),
            (
                "elapsed_ms",
                Arc::new(Float64Array::from_iter_values(elapsed)) as ArrayRef,
                false,
            ),
            (
                "status",
                Arc::new(StringArray::from_iter_values(status)) as ArrayRef,
                false,
            ),
            (
                "rows",
                Arc::new(UInt64Array::from_iter(rows)) as ArrayRef,
                true,
            ),
            (
                "error",
                Arc::new(StringArray::from_iter(errors)) as ArrayRef,
                true,
            ),
            ("query", texts(&started), false),
        ])?)
    }
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn ids(ids: impl Iterator<Item = u64>) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(ids))
}

fn pids(statements: &[&Started]) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(
        statements.iter().map(|statement| statement.pid),
    ))
}

fn users(statements: &[&Started]) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(
        statements.iter().map(|statement| statement.user.as_str()),
    ))
}

fn texts(statements: &[&Started]) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(
        statements.iter().map(|statement| statement.sql.as_ref()),
    ))
}

/// Start times, in UTC.
fn times(statements: &[&Started]) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter_values(
        statements.iter().map(|statement| {
            let since_epoch = statement.at.duration_since(UNIX_EPOCH).unwrap_or_default();
            since_epoch.as_micros() as i64
        }),
    ))
}

#[derive(Debug)]
struct ActivityFunction {
    activity: Arc<Activity>,
    history: bool,
}

impl TableFunctionImpl for ActivityFunction {
    fn call_with_args(&self, _args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let batch = if self.history {
            self.activity.history()?
        } else {
            self.activity.running()?
        };
        let rows = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        Ok(Arc::new(ActivityTable { rows }))
    }
}

/// The rows of one call, in a type of its own so that a plan that reads
/// them can be recognised.
#[derive(Debug)]
struct ActivityTable {
    rows: MemTable,
}

#[async_trait]
impl TableProvider for ActivityTable {
    fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.rows.scan(state, projection, filters, limit).await
    }
}

/// Whether a plan reads `running_queries()` or `query_history()`, anywhere
/// in it.
pub fn is_read_by(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let searched = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            let provider: &dyn Any = provider.as_ref();
            if provider.is::<ActivityTable>() {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    // If the search itself failed, assume the worst.
    found || searched.is_err()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;

    use super::*;

    #[test]
    fn statements_move_from_running_to_history() {
        let activity = Activity::default();
        let first = activity.begin(7, "ann", "SELECT 1");
        let second = activity.begin(8, "bob", "SELECT 2");
        assert_eq!(activity.running().unwrap().num_rows(), 2);
        assert_eq!(activity.history().unwrap().num_rows(), 0);

        activity.end(first, Duration::from_millis(5), Ending::Ok, None, Some(1));
        activity.end(
            second,
            Duration::from_millis(9),
            Ending::Error,
            Some("no such table"),
            None,
        );
        // Ending twice, or something never begun, changes nothing.
        activity.end(first, Duration::ZERO, Ending::Ok, None, None);
        activity.end(99, Duration::ZERO, Ending::Ok, None, None);

        assert_eq!(activity.running().unwrap().num_rows(), 0);
        let history = activity.history().unwrap();
        assert_eq!(history.num_rows(), 2);
        let column = |name: &str| history.column_by_name(name).unwrap().clone();
        let text = |name: &str, row: usize| {
            let column = column(name);
            let strings = column.as_any().downcast_ref::<StringArray>().unwrap();
            (!strings.is_null(row)).then(|| strings.value(row).to_string())
        };
        assert_eq!(text("user", 0).as_deref(), Some("ann"));
        assert_eq!(text("status", 1).as_deref(), Some("error"));
        assert_eq!(text("error", 0), None);
        assert_eq!(text("error", 1).as_deref(), Some("no such table"));
        assert_eq!(text("query", 1).as_deref(), Some("SELECT 2"));
    }

    #[test]
    fn history_is_bounded_and_long_statements_are_cut() {
        let activity = Activity::default();
        for _ in 0..HISTORY + 25 {
            let id = activity.begin(1, "ann", "SELECT 1");
            activity.end(id, Duration::ZERO, Ending::Ok, None, None);
        }
        let history = activity.history().unwrap();
        assert_eq!(history.num_rows(), HISTORY);
        let ids = history.column_by_name("id").unwrap();
        let ids = ids.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(ids.value(0), 26);

        // Cut on a character boundary.
        let long = "é".repeat(MAX_SQL_BYTES);
        activity.begin(1, "ann", &long);
        let running = activity.running().unwrap();
        let text = running.column_by_name("query").unwrap();
        let text = text.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(text.value(0).len(), MAX_SQL_BYTES);
    }
}
