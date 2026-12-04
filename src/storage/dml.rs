//! `DELETE`, `UPDATE` and `TRUNCATE` on managed tables.
//!
//! Parquet files are not changed in place. A statement that changes rows
//! writes the table's next generation: files holding no affected row are
//! carried over as they are, files whose every row is deleted are left out,
//! and the others are rewritten. Readers see the generation before or the
//! one after, never a mix, and a statement that fails leaves the table as it
//! was.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::{Column, TableReference, internal_err, not_impl_err};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    DmlStatement, Expr, LogicalPlan, LogicalPlanBuilder, WriteOp, when,
};
use datafusion::prelude::SessionContext;

use super::managed::{ManagedTable, directory_url, parquet_files};
use super::{SCHEMA_FILE, Storage, data_files, resolve};

impl Storage {
    /// Runs a `DELETE`, `UPDATE` or `TRUNCATE`. On a managed table it runs to
    /// completion here, holding the table's write lock exclusively, so it
    /// sees every row inserted before it and none is inserted while it runs.
    pub(super) async fn change_rows(
        &self,
        ctx: &SessionContext,
        dml: DmlStatement,
    ) -> Result<DataFrame> {
        let provider = source_as_provider(&dml.target)?;
        let Some(table) = ManagedTable::of(&provider) else {
            return ctx.execute_logical_plan(LogicalPlan::Dml(dml)).await;
        };
        let rewrite = match dml.op {
            WriteOp::Truncate => None,
            _ => Rewrite::of(&dml)?,
        };

        let mut catalog = self.catalog.lock().await;
        let _exclusive = table.writes.write().await;
        let old_dir = table.dir();
        let schema = table.schema();
        // Rewritten files are written one for one, not split.
        let mut state = ctx.state();
        state
            .config_mut()
            .options_mut()
            .set("datafusion.execution.minimum_parallel_output_files", "1")?;

        let mut files = Vec::new();
        for path in data_files(&old_dir)? {
            let rows =
                parquet_files(ctx, vec![path.display().to_string()], Some(&schema), None).await?;
            files.push(File { path, rows });
        }

        let Some(rewrite) = rewrite else {
            // Every row goes: the next generation is just the schema.
            let mut removed = 0;
            for file in &files {
                removed += count(&state, scan(&dml.table_name, &file.rows)?.build()?).await?;
            }
            if removed > 0 {
                let next = self.next_generation(&mut catalog, &resolve(ctx, &dml.table_name).table);
                link_schema(&old_dir, &next.dir)?;
                self.switch_generation(ctx, &mut catalog, table, next)
                    .await?;
            }
            return affected(ctx, removed);
        };

        // Decide what happens to each file before writing anything.
        let mut changed = 0;
        let mut kept = Vec::new();
        let mut rewritten = Vec::new();
        for file in &files {
            let matching = count(&state, rewrite.matching(&file.rows)?).await?;
            if matching == 0 {
                kept.push(file);
                continue;
            }
            changed += matching;
            let emptied = rewrite.values.is_none()
                && matching == count(&state, rewrite.rows(&file.rows)?.build()?).await?;
            if !emptied {
                rewritten.push(file);
            }
        }
        if changed == 0 {
            return affected(ctx, 0);
        }

        let next = self.next_generation(&mut catalog, &resolve(ctx, &dml.table_name).table);
        link_schema(&old_dir, &next.dir)?;
        // Hard links: untouched files are shared between the generations.
        for file in kept {
            if let Some(name) = file.path.file_name() {
                std::fs::hard_link(&file.path, next.dir.join(name))?;
            }
        }
        if !rewritten.is_empty() {
            // Written through the same path as an INSERT, which also checks
            // that an UPDATE leaves no null in a NOT NULL column.
            let target = parquet_files(
                ctx,
                vec![directory_url(&next.dir)],
                Some(&schema),
                Some(&self.compression),
            )
            .await?;
            let target = provider_as_source(target);
            for file in rewritten {
                let insert = LogicalPlanBuilder::insert_into(
                    rewrite.remaining(&file.rows)?,
                    TableReference::bare("rewritten"),
                    target.clone(),
                    InsertOp::Append,
                )?
                .build()?;
                DataFrame::new(state.clone(), insert).collect().await?;
            }
        }
        self.switch_generation(ctx, &mut catalog, table, next)
            .await?;
        affected(ctx, changed)
    }
}

/// One of a table's data files.
struct File {
    path: PathBuf,
    /// The rows in it, with the table's schema.
    rows: Arc<dyn TableProvider>,
}

/// What a `DELETE` or `UPDATE` does, taken from its plan in a form that can
/// be applied to one file at a time.
struct Rewrite {
    /// The table as the statement names it.
    name: TableReference,
    /// The alias the statement gives the table, which its expressions use.
    alias: Option<TableReference>,
    /// The `WHERE` clause.
    predicate: Option<Expr>,
    /// For `UPDATE`, the new value of every column, in table order; a column
    /// that is not assigned is itself.
    values: Option<Vec<Expr>>,
}

impl Rewrite {
    /// `None` for a `DELETE` of every row, which rewrites nothing.
    fn of(dml: &DmlStatement) -> Result<Option<Self>> {
        // DELETE plans its rows as `[Filter] TableScan`; UPDATE adds a
        // projection that computes the new value of every column.
        let (values, rows) = match (&dml.op, dml.input.as_ref()) {
            (WriteOp::Update, LogicalPlan::Projection(projection)) => {
                (Some(projection.expr.clone()), projection.input.as_ref())
            }
            (WriteOp::Delete, rows) => (None, rows),
            (op, _) => return internal_err!("unexpected plan for {}", op.name()),
        };
        let (predicate, relation) = match rows {
            LogicalPlan::Filter(filter) => (Some(filter.predicate.clone()), filter.input.as_ref()),
            relation => (None, relation),
        };
        let alias = match relation {
            LogicalPlan::TableScan(_) => None,
            LogicalPlan::SubqueryAlias(aliased)
                if matches!(aliased.input.as_ref(), LogicalPlan::TableScan(_)) =>
            {
                Some(aliased.alias.clone())
            }
            _ => {
                return not_impl_err!(
                    "{} with a FROM clause or a join is not supported",
                    dml.op.name().to_uppercase()
                );
            }
        };
        if values.is_none() && predicate.is_none() {
            return Ok(None);
        }
        Ok(Some(Self {
            name: dml.table_name.clone(),
            alias,
            predicate,
            values,
        }))
    }

    /// The rows of one file, named as the statement's expressions expect.
    fn rows(&self, file: &Arc<dyn TableProvider>) -> Result<LogicalPlanBuilder> {
        let rows = scan(&self.name, file)?;
        match &self.alias {
            Some(alias) => rows.alias(alias.clone()),
            None => Ok(rows),
        }
    }

    /// The rows of one file that the statement deletes or updates.
    fn matching(&self, file: &Arc<dyn TableProvider>) -> Result<LogicalPlan> {
        let rows = self.rows(file)?;
        match &self.predicate {
            Some(predicate) => rows.filter(predicate.clone())?.build(),
            None => rows.build(),
        }
    }

    /// What one file holds once the statement has run.
    fn remaining(&self, file: &Arc<dyn TableProvider>) -> Result<LogicalPlan> {
        let rows = self.rows(file)?;
        let Some(values) = &self.values else {
            // A row is deleted only where the predicate is true; where it is
            // false or null the row stays.
            return match &self.predicate {
                Some(predicate) => rows.filter(predicate.clone().is_not_true())?.build(),
                None => rows.build(),
            };
        };

        let schema = rows.schema().clone();
        let mut columns = Vec::with_capacity(values.len());
        for (index, value) in values.iter().enumerate() {
            let (qualifier, field) = schema.qualified_field(index);
            let old = Expr::Column(Column::from((qualifier, field)));
            let new = value.clone().unalias();
            let value = match &self.predicate {
                // Assignments are evaluated only for the rows that match.
                Some(predicate) if new != old => when(predicate.clone(), new).otherwise(old)?,
                _ => new,
            };
            columns.push(value.alias(field.name()));
        }
        rows.project(columns)?.build()
    }
}

fn scan(name: &TableReference, file: &Arc<dyn TableProvider>) -> Result<LogicalPlanBuilder> {
    LogicalPlanBuilder::scan(name.clone(), provider_as_source(file.clone()), None)
}

async fn count(state: &SessionState, rows: LogicalPlan) -> Result<u64> {
    let rows = DataFrame::new(state.clone(), rows).count().await?;
    Ok(rows as u64)
}

/// A generation starts with the file that carries the table's schema.
fn link_schema(old_dir: &Path, new_dir: &Path) -> Result<()> {
    std::fs::create_dir_all(new_dir)?;
    std::fs::hard_link(old_dir.join(SCHEMA_FILE), new_dir.join(SCHEMA_FILE))?;
    Ok(())
}

/// What a statement that changes rows returns: how many.
fn affected(ctx: &SessionContext, rows: u64) -> Result<DataFrame> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]));
    let counts = UInt64Array::from(vec![rows]);
    ctx.read_batch(RecordBatch::try_new(schema, vec![Arc::new(counts)])?)
}
