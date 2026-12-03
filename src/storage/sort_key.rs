//! Sort keys: the order a managed table's rows are kept in.
//!
//! `CREATE INDEX name ON t (a, b DESC)` gives a table a sort key. siltdb has
//! no indexes of the B-tree kind; Parquet files carry the minimum and
//! maximum of each column for every row group, and a scan skips the row
//! groups whose range cannot match its filter. Rows kept in order by the
//! columns a query filters on make those ranges narrow and the skipping
//! effective. So the statement rewrites the table in that order, and from
//! then on compaction writes the files it merges in that order too. Rows
//! added since the last compaction are in the order they arrived.
//!
//! A table has at most one sort key. `DROP INDEX` removes it; the rows stay
//! as they are until compaction rewrites them.

use std::sync::{Arc, LazyLock};

use datafusion::common::{
    DFSchema, DFSchemaRef, ResolvedTableReference, exec_err, internal_err, not_impl_err,
};
use datafusion::dataframe::DataFrame;
use datafusion::error::Result;
use datafusion::logical_expr::{
    CreateIndex, Expr, Extension, LogicalPlan, SortExpr, UserDefinedLogicalNodeCore, col,
};
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};

use super::managed::ManagedTable;
use super::{Catalog, Kind, Storage, data_files, resolve};

/// The name of the plan node for `DROP INDEX`.
pub const DROP_INDEX: &str = "DropIndex";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortKey {
    /// The index's name, as `CREATE INDEX` gave it or made it up.
    pub name: String,
    pub columns: Vec<SortColumn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortColumn {
    pub name: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub descending: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nulls_first: bool,
}

impl SortKey {
    /// The key as sort expressions over the table's columns.
    pub fn sort_exprs(&self) -> Vec<SortExpr> {
        self.columns
            .iter()
            .map(|column| SortExpr {
                expr: col(datafusion::common::Column::new_unqualified(&column.name)),
                asc: !column.descending,
                nulls_first: column.nulls_first,
            })
            .collect()
    }
}

/// `DROP INDEX`, which DataFusion does not plan.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub struct DropIndex {
    pub names: Vec<String>,
    pub if_exists: bool,
}

static EMPTY: LazyLock<DFSchemaRef> = LazyLock::new(|| Arc::new(DFSchema::empty()));

impl DropIndex {
    pub fn plan(names: Vec<String>, if_exists: bool) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self { names, if_exists }),
        })
    }
}

impl UserDefinedLogicalNodeCore for DropIndex {
    fn name(&self) -> &str {
        DROP_INDEX
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &EMPTY
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DropIndex: {}", self.names.join(", "))
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !inputs.is_empty() {
            return internal_err!("DropIndex takes no inputs");
        }
        Ok(Self {
            names: self.names.clone(),
            if_exists: self.if_exists,
        })
    }
}

impl Storage {
    /// Gives a managed table a sort key and rewrites it in that order.
    pub(super) async fn create_index(
        &self,
        ctx: &SessionContext,
        catalog: &mut Catalog,
        create: CreateIndex,
    ) -> Result<DataFrame> {
        if create.unique {
            return not_impl_err!(
                "UNIQUE indexes are not supported: siltdb does not enforce uniqueness"
            );
        }
        if let Some(method) = create.using.as_deref().filter(|method| *method != "btree") {
            return not_impl_err!("index method {method} is not supported");
        }
        let resolved = resolve(ctx, &create.table);
        let provider = ctx.table_provider(create.table.clone()).await?;
        let Some(table) = ManagedTable::of(&provider) else {
            return not_impl_err!(
                "{} is not a table stored by siltdb, and only those can have an index",
                create.table
            );
        };

        let mut columns = Vec::with_capacity(create.columns.len());
        for sort in &create.columns {
            let Expr::Column(column) = &sort.expr else {
                return not_impl_err!("an index on an expression is not supported");
            };
            columns.push(SortColumn {
                name: column.name.clone(),
                descending: !sort.asc,
                nulls_first: sort.nulls_first,
            });
        }
        let name = create
            .name
            .clone()
            .unwrap_or_else(|| default_name(&resolved, &columns));
        if find_index(catalog, &name).is_some() {
            return if create.if_not_exists {
                ctx.read_empty()
            } else {
                exec_err!("relation \"{name}\" already exists")
            };
        }
        let full_name = resolved.to_string();
        let Some(entry) = catalog
            .objects
            .iter()
            .position(|object| object.kind == Kind::Table && object.name == full_name)
        else {
            return exec_err!("{} is not in the catalog", create.table);
        };
        if let Some(existing) = &catalog.objects[entry].sort_key {
            return exec_err!(
                "{} already has index \"{}\": siltdb keeps a table in one order, so drop \
                 that index first",
                create.table,
                existing.name
            );
        }

        let key = SortKey { name, columns };
        let _exclusive = table.writes.write().await;
        catalog.objects[entry].sort_key = Some(key.clone());
        let old_dir = table.dir();
        let rewritten = async {
            let files = data_files(&old_dir)?;
            if files.is_empty() {
                return self
                    .save(catalog)
                    .or_else(|error| exec_err!("the catalog could not be saved: {error:#}"));
            }
            let next = self.next_generation(catalog, &resolved.table);
            self.write_generation(ctx, &old_dir, &next.dir, &files, Some(&key))
                .await?;
            self.switch_generation(ctx, catalog, table, next).await
        }
        .await;
        if let Err(error) = rewritten {
            catalog.objects[entry].sort_key = None;
            return Err(error);
        }
        ctx.read_empty()
    }

    /// Removes sort keys by their index names.
    pub(super) async fn drop_index(
        &self,
        ctx: &SessionContext,
        catalog: &mut Catalog,
        drop: &DropIndex,
    ) -> Result<DataFrame> {
        let mut entries = Vec::with_capacity(drop.names.len());
        for name in &drop.names {
            match find_index(catalog, name) {
                Some(entry) => entries.push(entry),
                None if drop.if_exists => {}
                None => return exec_err!("index \"{name}\" does not exist"),
            }
        }
        if entries.is_empty() {
            return ctx.read_empty();
        }
        let previous: Vec<_> = entries
            .iter()
            .map(|entry| catalog.objects[*entry].sort_key.take())
            .collect();
        if let Err(error) = self.save(catalog) {
            for (entry, key) in entries.into_iter().zip(previous) {
                catalog.objects[entry].sort_key = key;
            }
            return exec_err!("the catalog could not be saved: {error:#}");
        }
        ctx.read_empty()
    }
}

/// The sort key of the managed table `name`, if it has one.
pub(super) fn sort_key_of(catalog: &Catalog, name: &ResolvedTableReference) -> Option<SortKey> {
    let full_name = name.to_string();
    catalog
        .objects
        .iter()
        .find(|object| object.kind == Kind::Table && object.name == full_name)
        .and_then(|object| object.sort_key.clone())
}

fn find_index(catalog: &Catalog, name: &str) -> Option<usize> {
    catalog
        .objects
        .iter()
        .position(|object| object.sort_key.as_ref().is_some_and(|key| key.name == name))
}

/// The name PostgreSQL gives an index created without one.
fn default_name(table: &ResolvedTableReference, columns: &[SortColumn]) -> String {
    let columns: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    format!("{}_{}_idx", table.table, columns.join("_"))
}
