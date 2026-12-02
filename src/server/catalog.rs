//! A `pg_catalog` schema, so PostgreSQL clients can discover what the engine
//! holds: `psql`'s `\d` commands, JDBC `DatabaseMetaData`, and the probes
//! drivers run when they connect.
//!
//! Every catalog table is computed from the live DataFusion catalog each
//! time a query references it, so tables created after startup show up.
//! Only what clients need to browse tables, views and columns is modelled;
//! PostgreSQL features the engine lacks (indexes, constraints, triggers,
//! roles, ...) appear as empty tables with the right columns.

mod functions;
mod tables;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::common::{exec_datafusion_err, plan_datafusion_err};
use datafusion::error::Result;
use datafusion::logical_expr::TableType;
use datafusion::prelude::SessionContext;

pub use self::tables::{always_empty, always_null_column, column_names, is_catalog_table};
use super::types;

pub const SCHEMA: &str = "pg_catalog";

/// The role every object is reported as owned by.
pub const OWNER: &str = "siltdb";
pub const OWNER_OID: i32 = 10;

const PUBLIC: &str = "public";
const INFORMATION_SCHEMA: &str = "information_schema";

/// Object identifiers below this are reserved by PostgreSQL for its own
/// catalog; user objects are numbered from here.
const FIRST_USER_OID: i32 = 16_384;

/// Separates a catalog table's name from the database name a connection
/// wants it rendered for, e.g. `pg_database@sales`. See [`database_table`].
const DATABASE_MARKER: char = '@';

/// Session parameters reported by `SHOW`, `current_setting()` and
/// `pg_settings`. Fixed: the engine has no PostgreSQL settings to change.
pub const SETTINGS: &[(&str, &str)] = &[
    ("application_name", ""),
    ("bytea_output", "hex"),
    ("client_encoding", "UTF8"),
    ("client_min_messages", "notice"),
    ("datestyle", "ISO, MDY"),
    ("default_transaction_isolation", "read committed"),
    ("default_transaction_read_only", "off"),
    ("extra_float_digits", "1"),
    ("integer_datetimes", "on"),
    ("intervalstyle", "postgres"),
    ("is_superuser", "on"),
    ("lc_collate", "C"),
    ("lc_ctype", "C"),
    ("max_identifier_length", "63"),
    ("max_index_keys", "32"),
    ("search_path", "public"),
    ("server_encoding", "UTF8"),
    ("server_version", "16.6"),
    ("server_version_num", "160006"),
    ("standard_conforming_strings", "on"),
    ("statement_timeout", "0"),
    ("timezone", "UTC"),
    ("transaction_isolation", "read committed"),
    ("transaction_read_only", "off"),
];

/// The value of a PostgreSQL session parameter, by case-insensitive name.
pub fn setting(name: &str) -> Option<&'static str> {
    SETTINGS
        .iter()
        .find(|(known, _)| known.eq_ignore_ascii_case(name))
        .map(|(_, value)| *value)
}

/// The name under which a connection asks for a catalog table that names
/// the current database.
///
/// PostgreSQL has one catalog per database, and tools check that the
/// database they connected to is listed. Every database name leads to the
/// same engine here, so the name a client used travels in the table name
/// and comes back as that table's row.
pub fn database_table(table: &str, database: &str) -> String {
    format!("{table}{DATABASE_MARKER}{database}")
}

/// Handle to an installed catalog.
#[derive(Debug, Clone)]
pub struct Catalog {
    oids: Arc<Oids>,
}

impl Catalog {
    /// Registers the `pg_catalog` schema and its functions in `ctx`.
    /// Sessions created from `ctx` afterwards see both.
    pub fn install(ctx: &SessionContext) -> Result<Self> {
        let state = ctx.state();
        let default_catalog = state.config_options().catalog.default_catalog.clone();
        let catalog = ctx.catalog(&default_catalog).ok_or_else(|| {
            plan_datafusion_err!("default catalog {default_catalog} does not exist")
        })?;

        let oids = Arc::new(Oids::default());
        catalog.register_schema(
            SCHEMA,
            Arc::new(PgCatalogSchema {
                // Weak: the catalog list owns this schema.
                catalogs: Arc::downgrade(state.catalog_list()),
                default_catalog,
                oids: oids.clone(),
            }),
        )?;
        for function in functions::all(&oids) {
            ctx.register_udf(function);
        }
        Ok(Self { oids })
    }

    /// The object identifier `'name'::regclass` denotes.
    pub fn relation_oid(&self, name: &str) -> i32 {
        let unquoted = name.replace('"', "");
        let (schema, table) = match unquoted.split_once('.') {
            Some((schema, table)) => (schema, table),
            None if is_catalog_table(&unquoted) => (SCHEMA, unquoted.as_str()),
            None => (PUBLIC, unquoted.as_str()),
        };
        self.oids.relation(schema, table)
    }
}

/// Assigns object identifiers on first sight and keeps them for the life of
/// the server, so every catalog table and function agrees on them.
#[derive(Debug, Default)]
struct Oids {
    state: Mutex<OidState>,
}

#[derive(Debug, Default)]
struct OidState {
    assigned: HashMap<(String, String), i32>,
    names: HashMap<i32, (String, String)>,
    view_definitions: HashMap<i32, String>,
}

impl Oids {
    fn lock(&self) -> MutexGuard<'_, OidState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn namespace(&self, schema: &str) -> i32 {
        // The identifiers PostgreSQL itself uses for these.
        match schema {
            SCHEMA => 11,
            PUBLIC => 2200,
            INFORMATION_SCHEMA => 13_183,
            _ => self.relation(schema, ""),
        }
    }

    /// The identifier of `schema.table`; an empty `table` names the schema.
    fn relation(&self, schema: &str, table: &str) -> i32 {
        let mut state = self.lock();
        let key = (schema.to_string(), table.to_string());
        if let Some(oid) = state.assigned.get(&key) {
            return *oid;
        }
        let oid = FIRST_USER_OID + state.assigned.len() as i32;
        state.names.insert(oid, key.clone());
        state.assigned.insert(key, oid);
        oid
    }

    /// `schema.table` as `regclass` output prints it.
    fn relation_name(&self, oid: i32) -> Option<String> {
        let state = self.lock();
        let (schema, table) = state.names.get(&oid)?;
        Some(match schema.as_str() {
            PUBLIC | SCHEMA => table.clone(),
            _ => format!("{schema}.{table}"),
        })
    }

    fn view_definition(&self, oid: i32) -> Option<String> {
        self.lock().view_definitions.get(&oid).cloned()
    }

    fn set_view_definition(&self, oid: i32, definition: Option<String>) {
        let mut state = self.lock();
        match definition {
            Some(definition) => state.view_definitions.insert(oid, definition),
            None => state.view_definitions.remove(&oid),
        };
    }
}

/// What the engine holds at one moment, as PostgreSQL would describe it.
#[derive(Debug, Default)]
struct Snapshot {
    /// The databases to list; the first is the current one.
    databases: Vec<String>,
    namespaces: Vec<Namespace>,
    relations: Vec<Relation>,
}

#[derive(Debug)]
struct Namespace {
    oid: i32,
    name: String,
}

#[derive(Debug)]
struct Relation {
    oid: i32,
    namespace: i32,
    schema: String,
    name: String,
    /// `pg_class.relkind`: `r` for a table, `v` for a view.
    kind: &'static str,
    columns: Vec<Column>,
    definition: Option<String>,
}

#[derive(Debug)]
struct Column {
    name: String,
    type_oid: i32,
    type_modifier: i32,
    nullable: bool,
}

impl Column {
    fn new(name: &str, data_type: &DataType, nullable: bool) -> Self {
        let type_modifier = match data_type {
            // numeric's modifier packs precision and scale.
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale)
                if *scale >= 0 =>
            {
                ((i32::from(*precision) << 16) | i32::from(*scale)) + 4
            }
            _ => -1,
        };
        Self {
            name: name.to_string(),
            type_oid: types::pg_type(data_type).oid() as i32,
            type_modifier,
            nullable,
        }
    }
}

#[derive(Debug)]
struct PgCatalogSchema {
    catalogs: Weak<dyn CatalogProviderList>,
    default_catalog: String,
    oids: Arc<Oids>,
}

impl PgCatalogSchema {
    async fn snapshot(&self, database: Option<&str>) -> Result<Snapshot> {
        let catalogs = self
            .catalogs
            .upgrade()
            .ok_or_else(|| exec_datafusion_err!("the engine's catalog is gone"))?;
        let catalog = catalogs.catalog(&self.default_catalog).ok_or_else(|| {
            exec_datafusion_err!("default catalog {} does not exist", self.default_catalog)
        })?;

        let mut schemas = catalog.schema_names();
        // DataFusion serves information_schema without listing it.
        if !schemas.iter().any(|schema| schema == INFORMATION_SCHEMA) {
            schemas.push(INFORMATION_SCHEMA.to_string());
        }
        schemas.sort();

        let mut snapshot = Snapshot {
            databases: vec![database.unwrap_or(&self.default_catalog).to_string()],
            ..Default::default()
        };
        for schema_name in schemas {
            let namespace = self.oids.namespace(&schema_name);
            snapshot.namespaces.push(Namespace {
                oid: namespace,
                name: schema_name.clone(),
            });
            let relation = |name: &str, kind, columns, definition| {
                let oid = self.oids.relation(&schema_name, name);
                self.oids.set_view_definition(oid, None);
                Relation {
                    oid,
                    namespace,
                    schema: schema_name.clone(),
                    name: name.to_string(),
                    kind,
                    columns,
                    definition,
                }
            };

            if schema_name == SCHEMA {
                // Described from their definitions: asking this schema for
                // its own tables would build this snapshot again.
                for (name, schema) in tables::catalog_schemas()? {
                    snapshot
                        .relations
                        .push(relation(name, "r", columns_of(&schema), None));
                }
                continue;
            }
            let Some(schema) = catalog.schema(&schema_name) else {
                continue;
            };
            let mut names = schema.table_names();
            names.sort();
            for name in names {
                let Some(table) = schema.table(&name).await? else {
                    continue;
                };
                let (kind, definition) = match table.table_type() {
                    TableType::View => ("v", table.get_table_definition().map(view_query)),
                    TableType::Base | TableType::Temporary => ("r", None),
                };
                let relation = relation(&name, kind, columns_of(&table.schema()), definition);
                self.oids
                    .set_view_definition(relation.oid, relation.definition.clone());
                snapshot.relations.push(relation);
            }
        }
        Ok(snapshot)
    }
}

fn columns_of(schema: &SchemaRef) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .map(|field| Column::new(field.name(), field.data_type(), field.is_nullable()))
        .collect()
}

/// The query of a view, from the `CREATE VIEW ... AS <query>` text
/// DataFusion keeps.
fn view_query(definition: &str) -> String {
    let lower = definition.to_ascii_lowercase();
    match lower.find(" as ") {
        Some(position) if lower.trim_start().starts_with("create") => {
            definition[position + 4..].trim().to_string()
        }
        _ => definition.trim().to_string(),
    }
}

#[async_trait]
impl SchemaProvider for PgCatalogSchema {
    fn table_names(&self) -> Vec<String> {
        tables::names().map(str::to_string).collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let (name, database) = match name.split_once(DATABASE_MARKER) {
            Some((name, database)) => (name, Some(database)),
            None => (name, None),
        };
        if !is_catalog_table(name) {
            return Ok(None);
        }
        let snapshot = if always_empty(name) {
            Snapshot::default()
        } else {
            self.snapshot(database).await?
        };
        tables::build(name, &snapshot).map(Some)
    }

    fn table_exist(&self, name: &str) -> bool {
        let name = name
            .split_once(DATABASE_MARKER)
            .map_or(name, |(name, _)| name);
        is_catalog_table(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oids_are_stable_and_distinct() {
        let oids = Oids::default();
        let orders = oids.relation("public", "orders");
        let customers = oids.relation("public", "customers");
        assert_ne!(orders, customers);
        assert_eq!(oids.relation("public", "orders"), orders);
        assert!(orders >= FIRST_USER_OID);

        assert_eq!(oids.namespace("public"), 2200);
        assert_eq!(oids.namespace("pg_catalog"), 11);
        let sales = oids.namespace("sales");
        assert_eq!(oids.namespace("sales"), sales);
        assert_ne!(sales, orders);

        assert_eq!(oids.relation_name(orders).as_deref(), Some("orders"));
        let other = oids.relation("sales", "orders");
        assert_eq!(oids.relation_name(other).as_deref(), Some("sales.orders"));
        assert_eq!(oids.relation_name(1), None);
    }

    #[test]
    fn view_query_strips_the_create_view_prefix() {
        assert_eq!(
            view_query("CREATE VIEW big AS SELECT id FROM orders WHERE id > 1"),
            "SELECT id FROM orders WHERE id > 1"
        );
        assert_eq!(view_query("SELECT 1"), "SELECT 1");
    }

    #[test]
    fn settings_are_looked_up_case_insensitively() {
        assert_eq!(setting("DateStyle"), Some("ISO, MDY"));
        assert_eq!(setting("server_version"), Some("16.6"));
        assert_eq!(setting("no_such_setting"), None);
    }
}
