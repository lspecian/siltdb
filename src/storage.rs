//! Durable tables and catalog.
//!
//! With `storage.data_dir` set, `CREATE TABLE` creates a Parquet-backed table
//! under that directory instead of an in-memory one, and the tables, views
//! and schemas created through SQL are recorded in a catalog file and
//! restored when the engine starts.
//!
//! A managed table is a directory of Parquet files: `CREATE TABLE` writes an
//! empty file that carries the schema, and each `INSERT` adds files. Primary
//! key and other constraints are accepted but, as everywhere in the engine,
//! not enforced.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::{
    ResolvedTableReference, SchemaReference, TableReference, exec_datafusion_err, exec_err,
    not_impl_err,
};
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{CreateMemoryTable, DdlStatement, LogicalPlan};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

const CATALOG_FILE: &str = "catalog.toml";
const TABLES_DIR: &str = "tables";
/// Sorts first in a table directory; holds no rows, only the schema.
const SCHEMA_FILE: &str = "00000000-schema.parquet";

pub struct Storage {
    tables_dir: PathBuf,
    catalog_path: PathBuf,
    /// Held for the whole of each DDL statement, so the catalog file always
    /// matches what the statements did, in the order they ran.
    catalog: Mutex<Catalog>,
    /// Held for the life of the process: two engines writing one data
    /// directory would overwrite each other's catalog.
    _lock: File,
}

#[derive(Default, Serialize, Deserialize)]
struct Catalog {
    #[serde(default)]
    next_table_id: u64,
    /// In creation order, which is a valid order to recreate them in.
    #[serde(default, rename = "object")]
    objects: Vec<Object>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Object {
    /// `catalog.schema.name`, or `catalog.schema` for a schema.
    name: String,
    kind: Kind,
    /// The statement that recreates an external table or a view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<String>,
    /// A managed table's directory, relative to the tables directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dir: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Schema,
    Table,
    ExternalTable,
    View,
}

/// What a DDL statement does to the catalog once it has succeeded.
enum Change {
    Record(Object),
    Forget(String),
    ForgetSchema(String),
}

impl Storage {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let tables_dir = data_dir.join(TABLES_DIR);
        std::fs::create_dir_all(&tables_dir)
            .with_context(|| format!("creating data directory {}", data_dir.display()))?;
        // Statements recorded in the catalog must keep resolving wherever the
        // process is later started from.
        let data_dir = data_dir
            .canonicalize()
            .with_context(|| format!("resolving data directory {}", data_dir.display()))?;
        let tables_dir = data_dir.join(TABLES_DIR);

        let lock_path = data_dir.join("LOCK");
        let lock = File::create(&lock_path)
            .with_context(|| format!("creating {}", lock_path.display()))?;
        if lock.try_lock().is_err() {
            bail!(
                "data directory {} is in use by another siltdb process",
                data_dir.display()
            );
        }

        let catalog_path = data_dir.join(CATALOG_FILE);
        let catalog = match std::fs::read_to_string(&catalog_path) {
            Ok(text) => toml::from_str(&text)
                .with_context(|| format!("parsing catalog {}", catalog_path.display()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Catalog::default(),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("reading catalog {}", catalog_path.display()));
            }
        };

        Ok(Self {
            tables_dir,
            catalog_path,
            catalog: Mutex::new(catalog),
            _lock: lock,
        })
    }

    /// Recreates every recorded object. One that can no longer be created
    /// (say, an external table whose bucket is unreachable) is reported and
    /// skipped; it stays in the catalog for the next start.
    pub async fn restore(&self, ctx: &SessionContext) {
        let catalog = self.catalog.lock().await;
        for object in &catalog.objects {
            let sql = self.creation_sql(object);
            if let Err(error) = ctx.sql(&sql).await {
                eprintln!(
                    "warning: could not restore {}: {}",
                    object.name,
                    error.strip_backtrace()
                );
            }
        }
    }

    /// Runs a plan, keeping the catalog in step with any DDL it performs.
    pub async fn run(&self, ctx: &SessionContext, plan: LogicalPlan) -> DfResult<DataFrame> {
        let ddl = match plan {
            LogicalPlan::Ddl(ddl) => ddl,
            plan => return ctx.execute_logical_plan(plan).await,
        };
        let mut catalog = self.catalog.lock().await;
        match ddl {
            DdlStatement::CreateMemoryTable(create) if !create.temporary => {
                self.create_table(ctx, &mut catalog, create).await
            }
            ddl => {
                let change = change_of(ctx, &ddl)?;
                let frame = ctx.execute_logical_plan(LogicalPlan::Ddl(ddl)).await?;
                if let Some(change) = change {
                    self.apply(&mut catalog, change)?;
                }
                Ok(frame)
            }
        }
    }

    fn creation_sql(&self, object: &Object) -> String {
        match (object.kind, &object.sql, &object.dir) {
            (Kind::Schema, _, _) => format!("CREATE SCHEMA IF NOT EXISTS {}", object.name),
            (Kind::Table, _, Some(dir)) => {
                external_table_sql(&object.name, &self.tables_dir.join(dir))
            }
            (_, Some(sql), _) => sql.clone(),
            // A hand-edited catalog; the statement fails and is reported.
            _ => format!("SELECT 'catalog entry {} is incomplete'", object.name),
        }
    }

    async fn create_table(
        &self,
        ctx: &SessionContext,
        catalog: &mut Catalog,
        create: CreateMemoryTable,
    ) -> DfResult<DataFrame> {
        if !create.column_defaults.is_empty() {
            return not_impl_err!("column defaults are not supported on persistent tables");
        }
        let name = resolve(ctx, &create.name);
        if ctx.table_exist(create.name.clone())? {
            if create.if_not_exists {
                return ctx.read_empty();
            }
            if !create.or_replace {
                return exec_err!("table {} already exists", create.name);
            }
            ctx.deregister_table(create.name.clone())?;
            self.apply(catalog, Change::Forget(name.to_string()))?;
        }

        // `CREATE TABLE t (...)` plans an empty relation with the declared
        // columns; `CREATE TABLE t AS query` plans the query. Like
        // PostgreSQL, the columns of the latter are nullable, so later
        // inserts are not rejected over the query's incidental nullability.
        let from_query = !matches!(create.input.as_ref(), LogicalPlan::EmptyRelation(_));
        let declared = create.input.schema().as_arrow();
        let schema: SchemaRef = Arc::new(if from_query {
            Schema::new(
                declared
                    .fields()
                    .iter()
                    .map(|field| field.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            )
        } else {
            declared.clone()
        });

        let dir_name = format!("{}-{:06}", file_safe(&name.table), catalog.next_table_id);
        catalog.next_table_id += 1;
        let dir = self.tables_dir.join(&dir_name);

        let created = self
            .populate_table(
                ctx,
                &name,
                &dir,
                schema,
                from_query.then_some(&create.input),
            )
            .await;
        if let Err(error) = created {
            // Leave nothing behind that the catalog does not know about.
            let _ = ctx.deregister_table(create.name.clone());
            let _ = std::fs::remove_dir_all(&dir);
            return Err(error);
        }

        self.apply(
            catalog,
            Change::Record(Object {
                name: name.to_string(),
                kind: Kind::Table,
                sql: None,
                dir: Some(dir_name),
            }),
        )?;
        ctx.read_empty()
    }

    async fn populate_table(
        &self,
        ctx: &SessionContext,
        name: &ResolvedTableReference,
        dir: &Path,
        schema: SchemaRef,
        query: Option<&Arc<LogicalPlan>>,
    ) -> DfResult<()> {
        std::fs::create_dir_all(dir)?;
        let file = File::create(dir.join(SCHEMA_FILE))?;
        ArrowWriter::try_new(file, schema, None)?.close()?;

        ctx.sql(&external_table_sql(&name.to_string(), dir)).await?;
        if let Some(query) = query {
            ctx.execute_logical_plan(query.as_ref().clone())
                .await?
                .write_table(&quoted(name), DataFrameWriteOptions::new())
                .await?;
        }
        Ok(())
    }

    /// Updates the catalog and writes it out.
    fn apply(&self, catalog: &mut Catalog, change: Change) -> DfResult<()> {
        let removed: Vec<Object> = match change {
            Change::Record(object) => {
                // A replaced object moves to the end: its new definition may
                // depend on objects created after the old one.
                let replaced = take_where(&mut catalog.objects, |old| old.name == object.name);
                catalog.objects.push(object);
                replaced
            }
            Change::Forget(name) => take_where(&mut catalog.objects, |old| old.name == name),
            Change::ForgetSchema(schema) => {
                let prefix = format!("{schema}.");
                take_where(&mut catalog.objects, |old| {
                    old.name == schema || old.name.starts_with(&prefix)
                })
            }
        };
        self.save(catalog)
            .map_err(|error| exec_datafusion_err!("the catalog could not be saved: {error:#}"))?;

        for object in removed {
            // Only ever a directory this module created, directly under the
            // tables directory.
            if let Some(dir) = object.dir.filter(|dir| !dir.contains(['/', '\\', '.'])) {
                let _ = std::fs::remove_dir_all(self.tables_dir.join(dir));
            }
        }
        Ok(())
    }

    /// Replaces the catalog file atomically, so a crash leaves either the old
    /// or the new catalog, never a torn one.
    fn save(&self, catalog: &Catalog) -> Result<()> {
        let text = toml::to_string(catalog).context("serializing the catalog")?;
        let temporary = self.catalog_path.with_extension("toml.tmp");
        std::fs::write(&temporary, text)
            .with_context(|| format!("writing {}", temporary.display()))?;
        File::open(&temporary)
            .and_then(|file| file.sync_all())
            .with_context(|| format!("syncing {}", temporary.display()))?;
        std::fs::rename(&temporary, &self.catalog_path)
            .with_context(|| format!("replacing {}", self.catalog_path.display()))?;
        Ok(())
    }
}

/// The catalog change a statement implies, decided before it runs because
/// whether `IF NOT EXISTS` is a no-op depends on the state it runs against.
fn change_of(ctx: &SessionContext, ddl: &DdlStatement) -> DfResult<Option<Change>> {
    let record = |name: &TableReference, kind: Kind, sql: &Option<String>| {
        sql.as_ref().map(|sql| {
            Change::Record(Object {
                name: resolve(ctx, name).to_string(),
                kind,
                sql: Some(sql.clone()),
                dir: None,
            })
        })
    };
    Ok(match ddl {
        DdlStatement::CreateExternalTable(create) => {
            let untouched = create.temporary
                || (create.if_not_exists && ctx.table_exist(create.name.clone())?);
            if untouched {
                None
            } else {
                record(&create.name, Kind::ExternalTable, &create.definition)
            }
        }
        DdlStatement::CreateView(create) if !create.temporary => {
            record(&create.name, Kind::View, &create.definition)
        }
        DdlStatement::CreateCatalogSchema(create) => Some(Change::Record(Object {
            name: resolve_schema(ctx, &create.schema_name),
            kind: Kind::Schema,
            sql: None,
            dir: None,
        })),
        DdlStatement::DropTable(drop) => Some(Change::Forget(resolve(ctx, &drop.name).to_string())),
        DdlStatement::DropView(drop) => Some(Change::Forget(resolve(ctx, &drop.name).to_string())),
        DdlStatement::DropCatalogSchema(drop) => Some(Change::ForgetSchema(match &drop.name {
            SchemaReference::Bare { schema } => resolve_schema(ctx, schema),
            SchemaReference::Full { schema, catalog } => format!("{catalog}.{schema}"),
        })),
        _ => None,
    })
}

fn resolve(ctx: &SessionContext, name: &TableReference) -> ResolvedTableReference {
    let state = ctx.state();
    let catalog = &state.config_options().catalog;
    name.clone()
        .resolve(&catalog.default_catalog, &catalog.default_schema)
}

/// `CREATE SCHEMA` takes `schema` or `catalog.schema`.
fn resolve_schema(ctx: &SessionContext, name: &str) -> String {
    if name.contains('.') {
        return name.to_string();
    }
    let state = ctx.state();
    format!("{}.{name}", state.config_options().catalog.default_catalog)
}

fn quoted(name: &ResolvedTableReference) -> String {
    TableReference::from(name.clone()).to_quoted_string()
}

fn external_table_sql(name: &str, dir: &Path) -> String {
    format!(
        "CREATE EXTERNAL TABLE {} STORED AS PARQUET LOCATION '{}/'",
        TableReference::parse_str(name).to_quoted_string(),
        dir.display().to_string().replace('\'', "''"),
    )
}

/// A directory-name-friendly rendering of a table name. Uniqueness comes
/// from the id appended to it, not from this.
fn file_safe(name: &str) -> String {
    name.chars()
        .take(48)
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Removes and returns the elements matching `predicate`, keeping the order
/// of the rest.
fn take_where<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) -> Vec<T> {
    let (taken, kept) = std::mem::take(items)
        .into_iter()
        .partition(|item| predicate(item));
    *items = kept;
    taken
}
