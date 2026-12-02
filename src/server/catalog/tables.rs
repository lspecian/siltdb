//! The catalog tables: their columns, and the rows computed for them.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Int16Array, Int32Array, Int64Array, ListBuilder,
    RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::internal_datafusion_err;
use datafusion::datasource::MemTable;
use datafusion::error::Result;

use super::{OWNER, OWNER_OID, SCHEMA, SETTINGS, Snapshot};

/// One catalog table.
struct Table {
    name: &'static str,
    /// Space-separated `name:type` pairs; see [`Type::parse`].
    columns: &'static str,
    /// `None` for tables describing features the engine does not have.
    rows: Option<fn(&Snapshot) -> Vec<Row>>,
}

#[derive(Clone, Copy)]
enum Type {
    Int2,
    Int4,
    Int8,
    Float4,
    Bool,
    Text,
    TextList,
}

impl Type {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "int2" => Self::Int2,
            // Object identifiers are exposed as int4, which every client
            // reads without knowing the oid type.
            "int4" | "oid" => Self::Int4,
            "int8" => Self::Int8,
            "float4" => Self::Float4,
            "bool" => Self::Bool,
            "text" => Self::Text,
            "text[]" => Self::TextList,
            _ => return None,
        })
    }

    fn arrow(self) -> DataType {
        match self {
            Self::Int2 => DataType::Int16,
            Self::Int4 => DataType::Int32,
            Self::Int8 => DataType::Int64,
            Self::Float4 => DataType::Float32,
            Self::Bool => DataType::Boolean,
            Self::Text => DataType::Utf8,
            Self::TextList => DataType::new_list(DataType::Utf8, true),
        }
    }
}

#[derive(Clone, Debug)]
enum Value {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::Int(i64::from(value))
    }
}

impl From<usize> for Value {
    fn from(value: usize) -> Self {
        Self::Int(value as i64)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl From<&String> for Value {
    fn from(value: &String) -> Self {
        Self::Text(value.clone())
    }
}

impl From<Option<&String>> for Value {
    fn from(value: Option<&String>) -> Self {
        value.map_or(Self::Null, Self::from)
    }
}

/// A row as the columns it sets. Columns left out take their type's
/// default: zero, false, or NULL for text and lists.
#[derive(Default)]
struct Row(Vec<(&'static str, Value)>);

impl Row {
    fn new() -> Self {
        Self::default()
    }

    fn set(mut self, column: &'static str, value: impl Into<Value>) -> Self {
        self.0.push((column, value.into()));
        self
    }

    fn get(&self, column: &str) -> Option<&Value> {
        self.0
            .iter()
            .find(|(name, _)| *name == column)
            .map(|(_, value)| value)
    }
}

/// A PostgreSQL type as `pg_type` and `format_type()` describe it.
pub(super) struct PgType {
    pub oid: i32,
    /// `pg_type.typname`.
    pub name: &'static str,
    /// The SQL spelling `format_type()` prints.
    pub display: &'static str,
    /// Byte width, or -1 for variable-length types.
    pub len: i16,
    /// `pg_type.typcategory`.
    pub category: &'static str,
    /// The oid of the corresponding array type.
    pub array: i32,
}

pub(super) const TYPES: &[PgType] = &[
    pg_type(16, "bool", "boolean", 1, "B", 1000),
    pg_type(17, "bytea", "bytea", -1, "U", 1001),
    pg_type(18, "char", "\"char\"", 1, "Z", 1002),
    pg_type(19, "name", "name", 64, "S", 1003),
    pg_type(20, "int8", "bigint", 8, "N", 1016),
    pg_type(21, "int2", "smallint", 2, "N", 1005),
    pg_type(23, "int4", "integer", 4, "N", 1007),
    pg_type(25, "text", "text", -1, "S", 1009),
    pg_type(26, "oid", "oid", 4, "N", 1028),
    pg_type(114, "json", "json", -1, "U", 199),
    pg_type(700, "float4", "real", 4, "N", 1021),
    pg_type(701, "float8", "double precision", 8, "N", 1022),
    pg_type(705, "unknown", "unknown", -2, "X", 0),
    pg_type(1042, "bpchar", "character", -1, "S", 1014),
    pg_type(1043, "varchar", "character varying", -1, "S", 1015),
    pg_type(1082, "date", "date", 4, "D", 1182),
    pg_type(1083, "time", "time without time zone", 8, "D", 1183),
    pg_type(
        1114,
        "timestamp",
        "timestamp without time zone",
        8,
        "D",
        1115,
    ),
    pg_type(
        1184,
        "timestamptz",
        "timestamp with time zone",
        8,
        "D",
        1185,
    ),
    pg_type(1186, "interval", "interval", 16, "T", 1187),
    pg_type(1700, "numeric", "numeric", -1, "N", 1231),
    pg_type(2205, "regclass", "regclass", 4, "N", 2210),
    pg_type(2950, "uuid", "uuid", 16, "U", 2951),
    pg_type(3802, "jsonb", "jsonb", -1, "U", 3807),
];

const fn pg_type(
    oid: i32,
    name: &'static str,
    display: &'static str,
    len: i16,
    category: &'static str,
    array: i32,
) -> PgType {
    PgType {
        oid,
        name,
        display,
        len,
        category,
        array,
    }
}

/// Access methods: tables are reported as `heap`.
const HEAP: i32 = 2;

const TABLES: &[Table] = &[
    Table {
        name: "pg_namespace",
        columns: "oid:oid nspname:text nspowner:oid nspacl:text[]",
        rows: Some(|snapshot| {
            snapshot
                .namespaces
                .iter()
                .map(|namespace| {
                    Row::new()
                        .set("oid", namespace.oid)
                        .set("nspname", &namespace.name)
                        .set("nspowner", OWNER_OID)
                })
                .collect()
        }),
    },
    Table {
        name: "pg_class",
        columns: "oid:oid relname:text relnamespace:oid reltype:oid reloftype:oid relowner:oid \
                  relam:oid relfilenode:oid reltablespace:oid relpages:int4 reltuples:float4 \
                  relallvisible:int4 reltoastrelid:oid relhasindex:bool relisshared:bool \
                  relpersistence:text relkind:text relnatts:int2 relchecks:int2 relhasrules:bool \
                  relhastriggers:bool relhassubclass:bool relrowsecurity:bool \
                  relforcerowsecurity:bool relispopulated:bool relreplident:text \
                  relispartition:bool relrewrite:oid relfrozenxid:int4 relminmxid:int4 \
                  relacl:text[] reloptions:text[] relpartbound:text",
        rows: Some(|snapshot| {
            snapshot
                .relations
                .iter()
                .map(|relation| {
                    Row::new()
                        .set("oid", relation.oid)
                        .set("relname", &relation.name)
                        .set("relnamespace", relation.namespace)
                        .set("relowner", OWNER_OID)
                        .set("relam", if relation.kind == "r" { HEAP } else { 0 })
                        .set("reltuples", Value::Int(-1))
                        .set("relpersistence", "p")
                        .set("relkind", relation.kind)
                        .set("relnatts", relation.columns.len())
                        .set("relispopulated", true)
                        .set("relreplident", "d")
                })
                .collect()
        }),
    },
    Table {
        name: "pg_attribute",
        columns: "attrelid:oid attname:text atttypid:oid attlen:int2 attnum:int2 \
                  attcacheoff:int4 atttypmod:int4 attndims:int2 attbyval:bool attalign:text \
                  attstorage:text attcompression:text attnotnull:bool atthasdef:bool \
                  atthasmissing:bool attidentity:text attgenerated:text attisdropped:bool \
                  attislocal:bool attinhcount:int2 attstattarget:int2 attcollation:oid \
                  attacl:text[] attoptions:text[] attfdwoptions:text[] attmissingval:text",
        rows: Some(|snapshot| {
            let mut rows = Vec::new();
            for relation in &snapshot.relations {
                for (index, column) in relation.columns.iter().enumerate() {
                    let length = TYPES
                        .iter()
                        .find(|pg_type| pg_type.oid == column.type_oid)
                        .map_or(-1, |pg_type| pg_type.len);
                    rows.push(
                        Row::new()
                            .set("attrelid", relation.oid)
                            .set("attname", &column.name)
                            .set("atttypid", column.type_oid)
                            .set("attlen", i32::from(length))
                            .set("attnum", index + 1)
                            .set("attcacheoff", -1)
                            .set("atttypmod", column.type_modifier)
                            .set("attalign", "i")
                            .set("attstorage", "p")
                            .set("attcompression", "")
                            .set("attnotnull", !column.nullable)
                            .set("attidentity", "")
                            .set("attgenerated", "")
                            .set("attislocal", true)
                            .set("attstattarget", -1),
                    );
                }
            }
            rows
        }),
    },
    Table {
        name: "pg_type",
        columns: "oid:oid typname:text typnamespace:oid typowner:oid typlen:int2 typbyval:bool \
                  typtype:text typcategory:text typispreferred:bool typisdefined:bool \
                  typdelim:text typrelid:oid typsubscript:text typelem:oid typarray:oid \
                  typinput:text typoutput:text typreceive:text typsend:text typmodin:text \
                  typmodout:text typanalyze:text typalign:text typstorage:text typnotnull:bool \
                  typbasetype:oid typtypmod:int4 typndims:int4 typcollation:oid \
                  typdefaultbin:text typdefault:text typacl:text[]",
        rows: Some(|snapshot| {
            let namespace = snapshot
                .namespaces
                .iter()
                .find(|namespace| namespace.name == SCHEMA)
                .map_or(11, |namespace| namespace.oid);
            let row = |oid: i32, name: String, len: i16, category: &'static str| {
                Row::new()
                    .set("oid", oid)
                    .set("typname", &name)
                    .set("typnamespace", namespace)
                    .set("typowner", OWNER_OID)
                    .set("typlen", i32::from(len))
                    .set("typbyval", (1..=8).contains(&len))
                    .set("typtype", "b")
                    .set("typcategory", category)
                    .set("typisdefined", true)
                    .set("typdelim", ",")
                    .set("typalign", "i")
                    .set("typstorage", "p")
                    .set("typtypmod", -1)
            };
            let mut rows = Vec::new();
            for pg_type in TYPES {
                rows.push(
                    row(
                        pg_type.oid,
                        pg_type.name.to_string(),
                        pg_type.len,
                        pg_type.category,
                    )
                    .set("typarray", pg_type.array)
                    .set("typinput", format!("{}in", pg_type.name).as_str())
                    .set("typoutput", format!("{}out", pg_type.name).as_str()),
                );
                if pg_type.array != 0 {
                    rows.push(
                        row(pg_type.array, format!("_{}", pg_type.name), -1, "A")
                            .set("typelem", pg_type.oid)
                            .set("typinput", "array_in")
                            .set("typoutput", "array_out"),
                    );
                }
            }
            rows
        }),
    },
    Table {
        name: "pg_database",
        columns: "oid:oid datname:text datdba:oid encoding:int4 datlocprovider:text \
                  datistemplate:bool datallowconn:bool datconnlimit:int4 datfrozenxid:int4 \
                  datminmxid:int4 dattablespace:oid datcollate:text datctype:text \
                  daticulocale:text daticurules:text datcollversion:text datacl:text[]",
        rows: Some(|snapshot| {
            snapshot
                .databases
                .iter()
                .enumerate()
                .map(|(index, database)| {
                    Row::new()
                        .set("oid", index + 1)
                        .set("datname", database)
                        .set("datdba", OWNER_OID)
                        .set("encoding", UTF8)
                        .set("datlocprovider", "c")
                        .set("datallowconn", true)
                        .set("datconnlimit", -1)
                        .set("dattablespace", DEFAULT_TABLESPACE)
                        .set("datcollate", "C")
                        .set("datctype", "C")
                })
                .collect()
        }),
    },
    Table {
        name: "pg_am",
        columns: "oid:oid amname:text amhandler:text amtype:text",
        rows: Some(|_| {
            vec![
                Row::new()
                    .set("oid", HEAP)
                    .set("amname", "heap")
                    .set("amhandler", "heap_tableam_handler")
                    .set("amtype", "t"),
            ]
        }),
    },
    Table {
        name: "pg_tablespace",
        columns: "oid:oid spcname:text spcowner:oid spcacl:text[] spcoptions:text[]",
        rows: Some(|_| {
            vec![
                Row::new()
                    .set("oid", DEFAULT_TABLESPACE)
                    .set("spcname", "pg_default")
                    .set("spcowner", OWNER_OID),
            ]
        }),
    },
    Table {
        name: "pg_roles",
        columns: "rolname:text rolsuper:bool rolinherit:bool rolcreaterole:bool \
                  rolcreatedb:bool rolcanlogin:bool rolreplication:bool rolconnlimit:int4 \
                  rolpassword:text rolvaliduntil:text rolbypassrls:bool rolconfig:text[] oid:oid",
        rows: Some(|_| {
            vec![
                Row::new()
                    .set("rolname", OWNER)
                    .set("rolsuper", true)
                    .set("rolinherit", true)
                    .set("rolcreaterole", true)
                    .set("rolcreatedb", true)
                    .set("rolcanlogin", true)
                    .set("rolconnlimit", -1)
                    .set("oid", OWNER_OID),
            ]
        }),
    },
    Table {
        name: "pg_user",
        columns: "usename:text usesysid:oid usecreatedb:bool usesuper:bool userepl:bool \
                  usebypassrls:bool passwd:text valuntil:text useconfig:text[]",
        rows: Some(|_| {
            vec![
                Row::new()
                    .set("usename", OWNER)
                    .set("usesysid", OWNER_OID)
                    .set("usecreatedb", true)
                    .set("usesuper", true),
            ]
        }),
    },
    Table {
        name: "pg_settings",
        columns: "name:text setting:text unit:text category:text short_desc:text \
                  extra_desc:text context:text vartype:text source:text min_val:text \
                  max_val:text enumvals:text[] boot_val:text reset_val:text sourcefile:text \
                  sourceline:int4 pending_restart:bool",
        rows: Some(|_| {
            SETTINGS
                .iter()
                .map(|(name, value)| {
                    Row::new()
                        .set("name", *name)
                        .set("setting", *value)
                        .set("category", "Preset Options")
                        .set("short_desc", "")
                        .set("context", "internal")
                        .set("vartype", "string")
                        .set("source", "default")
                        .set("boot_val", *value)
                        .set("reset_val", *value)
                })
                .collect()
        }),
    },
    Table {
        name: "pg_tables",
        columns: "schemaname:text tablename:text tableowner:text tablespace:text \
                  hasindexes:bool hasrules:bool hastriggers:bool rowsecurity:bool",
        rows: Some(|snapshot| {
            snapshot
                .relations
                .iter()
                .filter(|relation| relation.kind == "r")
                .map(|relation| {
                    Row::new()
                        .set("schemaname", &relation.schema)
                        .set("tablename", &relation.name)
                        .set("tableowner", OWNER)
                })
                .collect()
        }),
    },
    Table {
        name: "pg_views",
        columns: "schemaname:text viewname:text viewowner:text definition:text",
        rows: Some(|snapshot| {
            snapshot
                .relations
                .iter()
                .filter(|relation| relation.kind == "v")
                .map(|relation| {
                    Row::new()
                        .set("schemaname", &relation.schema)
                        .set("viewname", &relation.name)
                        .set("viewowner", OWNER)
                        .set("definition", relation.definition.as_ref())
                })
                .collect()
        }),
    },
    empty(
        "pg_description",
        "objoid:oid classoid:oid objsubid:int4 description:text",
    ),
    empty(
        "pg_shdescription",
        "objoid:oid classoid:oid description:text",
    ),
    empty("pg_attrdef", "oid:oid adrelid:oid adnum:int2 adbin:text"),
    empty(
        "pg_index",
        "indexrelid:oid indrelid:oid indnatts:int2 indnkeyatts:int2 indisunique:bool \
         indnullsnotdistinct:bool indisprimary:bool indisexclusion:bool indimmediate:bool \
         indisclustered:bool indisvalid:bool indcheckxmin:bool indisready:bool indislive:bool \
         indisreplident:bool indkey:text indcollation:text indclass:text indoption:text \
         indexprs:text indpred:text",
    ),
    empty(
        "pg_constraint",
        "oid:oid conname:text connamespace:oid contype:text condeferrable:bool \
         condeferred:bool convalidated:bool conrelid:oid contypid:oid conindid:oid \
         conparentid:oid confrelid:oid confupdtype:text confdeltype:text confmatchtype:text \
         conislocal:bool coninhcount:int2 connoinherit:bool conkey:text[] confkey:text[] \
         conpfeqop:text[] conppeqop:text[] conffeqop:text[] confdelsetcols:text[] \
         conexclop:text[] conbin:text",
    ),
    empty(
        "pg_inherits",
        "inhrelid:oid inhparent:oid inhseqno:int4 inhdetachpending:bool",
    ),
    empty(
        "pg_trigger",
        "oid:oid tgrelid:oid tgparentid:oid tgname:text tgfoid:oid tgtype:int2 tgenabled:text \
         tgisinternal:bool tgconstrrelid:oid tgconstrindid:oid tgconstraint:oid \
         tgdeferrable:bool tginitdeferred:bool tgnargs:int2 tgattr:text tgargs:text \
         tgqual:text tgoldtable:text tgnewtable:text",
    ),
    empty(
        "pg_policy",
        "oid:oid polname:text polrelid:oid polcmd:text polpermissive:bool polroles:text[] \
         polqual:text polwithcheck:text",
    ),
    empty(
        "pg_rewrite",
        "oid:oid rulename:text ev_class:oid ev_type:text ev_enabled:text is_instead:bool \
         ev_qual:text ev_action:text",
    ),
    empty(
        "pg_statistic_ext",
        "oid:oid stxrelid:oid stxname:text stxnamespace:oid stxowner:oid stxstattarget:int4 \
         stxkeys:text stxkind:text[] stxexprs:text",
    ),
    empty(
        "pg_publication",
        "oid:oid pubname:text pubowner:oid puballtables:bool pubinsert:bool pubupdate:bool \
         pubdelete:bool pubtruncate:bool pubviaroot:bool",
    ),
    empty(
        "pg_publication_rel",
        "oid:oid prpubid:oid prrelid:oid prqual:text prattrs:text",
    ),
    empty(
        "pg_publication_namespace",
        "oid:oid pnpubid:oid pnnspid:oid",
    ),
    empty(
        "pg_depend",
        "classid:oid objid:oid objsubid:int4 refclassid:oid refobjid:oid refobjsubid:int4 \
         deptype:text",
    ),
    empty(
        "pg_proc",
        "oid:oid proname:text pronamespace:oid proowner:oid prolang:oid procost:float4 \
         prorows:float4 provariadic:oid prosupport:text prokind:text prosecdef:bool \
         proleakproof:bool proisstrict:bool proretset:bool provolatile:text proparallel:text \
         pronargs:int2 pronargdefaults:int2 prorettype:oid proargtypes:text \
         proallargtypes:text[] proargmodes:text[] proargnames:text[] proargdefaults:text \
         protrftypes:text[] prosrc:text probin:text prosqlbody:text proconfig:text[] \
         proacl:text[]",
    ),
    empty(
        "pg_enum",
        "oid:oid enumtypid:oid enumsortorder:float4 enumlabel:text",
    ),
    empty(
        "pg_range",
        "rngtypid:oid rngsubtype:oid rngmultitypid:oid rngcollation:oid rngsubopc:oid \
         rngcanonical:text rngsubdiff:text",
    ),
    empty(
        "pg_collation",
        "oid:oid collname:text collnamespace:oid collowner:oid collprovider:text \
         collisdeterministic:bool collencoding:int4 collcollate:text collctype:text \
         colliculocale:text collicurules:text collversion:text",
    ),
    empty(
        "pg_extension",
        "oid:oid extname:text extowner:oid extnamespace:oid extrelocatable:bool \
         extversion:text extconfig:text[] extcondition:text[]",
    ),
    empty(
        "pg_foreign_table",
        "ftrelid:oid ftserver:oid ftoptions:text[]",
    ),
    empty(
        "pg_partitioned_table",
        "partrelid:oid partstrat:text partnatts:int2 partdefid:oid partattrs:text \
         partclass:text partcollation:text partexprs:text",
    ),
    empty(
        "pg_sequence",
        "seqrelid:oid seqtypid:oid seqstart:int8 seqincrement:int8 seqmax:int8 seqmin:int8 \
         seqcache:int8 seqcycle:bool",
    ),
    empty(
        "pg_matviews",
        "schemaname:text matviewname:text matviewowner:text tablespace:text hasindexes:bool \
         ispopulated:bool definition:text",
    ),
    empty(
        "pg_indexes",
        "schemaname:text tablename:text indexname:text tablespace:text indexdef:text",
    ),
];

/// `pg_database.encoding` for UTF-8.
const UTF8: i32 = 6;
const DEFAULT_TABLESPACE: i32 = 1663;

const fn empty(name: &'static str, columns: &'static str) -> Table {
    Table {
        name,
        columns,
        rows: None,
    }
}

fn find(name: &str) -> Option<&'static Table> {
    TABLES.iter().find(|table| table.name == name)
}

pub(super) fn names() -> impl Iterator<Item = &'static str> {
    TABLES.iter().map(|table| table.name)
}

pub fn is_catalog_table(name: &str) -> bool {
    find(name).is_some()
}

/// Whether `name` is a catalog table that never has rows, because it
/// describes something the engine does not have.
pub fn always_empty(name: &str) -> bool {
    find(name).is_some_and(|table| table.rows.is_none())
}

/// The column names of the catalog table `name`, in order.
pub fn column_names(name: &str) -> Option<Vec<&'static str>> {
    let table = find(name)?;
    Some(
        table
            .columns
            .split_whitespace()
            .filter_map(|column| column.split_once(':'))
            .map(|(name, _)| name)
            .collect(),
    )
}

/// Whether `name` is a catalog column that is NULL in every row: the list
/// columns (privileges, options, ...) of features the engine does not have.
pub fn always_null_column(name: &str) -> bool {
    TABLES.iter().any(|table| {
        table
            .columns
            .split_whitespace()
            .any(|column| column.strip_suffix(":text[]") == Some(name))
    })
}

fn columns(table: &Table) -> Result<Vec<(&'static str, Type)>> {
    table
        .columns
        .split_whitespace()
        .map(|column| {
            column
                .split_once(':')
                .and_then(|(name, type_name)| Some((name, Type::parse(type_name)?)))
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "malformed column {column} in catalog table {}",
                        table.name
                    )
                })
        })
        .collect()
}

fn schema(table: &Table) -> Result<SchemaRef> {
    let fields: Vec<Field> = columns(table)?
        .into_iter()
        .map(|(name, column_type)| Field::new(name, column_type.arrow(), true))
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

/// Name and schema of every catalog table.
pub(super) fn catalog_schemas() -> Result<Vec<(&'static str, SchemaRef)>> {
    TABLES
        .iter()
        .map(|table| Ok((table.name, schema(table)?)))
        .collect()
}

/// Builds the catalog table `name` from `snapshot`.
pub(super) fn build(name: &str, snapshot: &Snapshot) -> Result<Arc<dyn TableProvider>> {
    let batch = rows(name, snapshot)?;
    Ok(Arc::new(MemTable::try_new(
        batch.schema(),
        vec![vec![batch]],
    )?))
}

fn rows(name: &str, snapshot: &Snapshot) -> Result<RecordBatch> {
    let table =
        find(name).ok_or_else(|| internal_datafusion_err!("{name} is not a catalog table"))?;
    let rows = table.rows.map(|rows| rows(snapshot)).unwrap_or_default();
    let columns = columns(table)?;
    for row in &rows {
        if let Some((unknown, _)) = row
            .0
            .iter()
            .find(|(name, _)| !columns.iter().any(|(column, _)| column == name))
        {
            return Err(internal_datafusion_err!(
                "catalog table {name} has no column {unknown}"
            ));
        }
    }

    let arrays = columns
        .iter()
        .map(|(column, column_type)| {
            let values = rows.iter().map(|row| row.get(column));
            array(*column_type, values).ok_or_else(|| {
                internal_datafusion_err!("catalog table {name}: wrong value type for {column}")
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema(table)?, arrays)?)
}

/// One column's values as an Arrow array; `None` if a value does not fit
/// the column's type.
fn array<'a>(
    column_type: Type,
    values: impl Iterator<Item = Option<&'a Value>>,
) -> Option<ArrayRef> {
    // An unset integer or boolean is zero or false; `Value::Null` is NULL.
    let int = |value: Option<&Value>| match value {
        None => Some(Some(0)),
        Some(Value::Null) => Some(None),
        Some(Value::Int(value)) => Some(Some(*value)),
        Some(_) => None,
    };
    Some(match column_type {
        Type::Int2 => Arc::new(
            values
                .map(|value| Some(int(value)?.map(|value| value as i16)))
                .collect::<Option<Int16Array>>()?,
        ),
        Type::Int4 => Arc::new(
            values
                .map(|value| Some(int(value)?.map(|value| value as i32)))
                .collect::<Option<Int32Array>>()?,
        ),
        Type::Int8 => Arc::new(values.map(int).collect::<Option<Int64Array>>()?),
        Type::Float4 => Arc::new(
            values
                .map(|value| Some(int(value)?.map(|value| value as f32)))
                .collect::<Option<Float32Array>>()?,
        ),
        Type::Bool => Arc::new(
            values
                .map(|value| match value {
                    None => Some(Some(false)),
                    Some(Value::Null) => Some(None),
                    Some(Value::Bool(value)) => Some(Some(*value)),
                    Some(_) => None,
                })
                .collect::<Option<BooleanArray>>()?,
        ),
        Type::Text => Arc::new(
            values
                .map(|value| match value {
                    None | Some(Value::Null) => Some(None),
                    Some(Value::Text(value)) => Some(Some(value.as_str())),
                    Some(_) => None,
                })
                .collect::<Option<StringArray>>()?,
        ),
        Type::TextList => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for value in values {
                // No catalog table has list contents to report yet.
                match value {
                    None | Some(Value::Null) => builder.append(false),
                    Some(_) => return None,
                }
            }
            Arc::new(builder.finish())
        }
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int32Type;

    use super::super::{Column, Namespace, Relation};
    use super::*;

    fn sample() -> Snapshot {
        Snapshot {
            databases: vec!["sales".to_string()],
            namespaces: vec![
                Namespace {
                    oid: 11,
                    name: "pg_catalog".to_string(),
                },
                Namespace {
                    oid: 2200,
                    name: "public".to_string(),
                },
            ],
            relations: vec![
                Relation {
                    oid: 16_384,
                    namespace: 2200,
                    schema: "public".to_string(),
                    name: "orders".to_string(),
                    kind: "r",
                    columns: vec![
                        Column::new("id", &DataType::Int64, false),
                        Column::new("price", &DataType::Decimal128(12, 2), true),
                    ],
                    definition: None,
                },
                Relation {
                    oid: 16_385,
                    namespace: 2200,
                    schema: "public".to_string(),
                    name: "big".to_string(),
                    kind: "v",
                    columns: vec![Column::new("id", &DataType::Int64, true)],
                    definition: Some("SELECT id FROM orders".to_string()),
                },
            ],
        }
    }

    fn batch(name: &str, snapshot: &Snapshot) -> RecordBatch {
        rows(name, snapshot).unwrap()
    }

    #[test]
    fn every_table_builds_with_its_declared_columns() {
        let snapshot = sample();
        for table in TABLES {
            let batch = batch(table.name, &snapshot);
            assert_eq!(
                batch.num_columns(),
                table.columns.split_whitespace().count(),
                "{}",
                table.name
            );
            assert_eq!(
                batch.num_rows() == 0,
                always_empty(table.name),
                "{}",
                table.name
            );
        }
    }

    #[test]
    fn table_names_are_unique() {
        let mut names: Vec<_> = names().collect();
        names.sort_unstable();
        let count = names.len();
        names.dedup();
        assert_eq!(names.len(), count);
    }

    #[test]
    fn attributes_describe_each_column() {
        let batch = batch("pg_attribute", &sample());
        assert_eq!(batch.num_rows(), 3);
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        assert_eq!(
            column("atttypid").as_primitive::<Int32Type>().values(),
            &[20, 1700, 20]
        );
        // numeric(12, 2)
        assert_eq!(
            column("atttypmod").as_primitive::<Int32Type>().values(),
            &[-1, ((12 << 16) | 2) + 4, -1]
        );
        let not_null = column("attnotnull");
        let not_null = not_null.as_boolean();
        assert!(not_null.value(0) && !not_null.value(1));
    }

    #[test]
    fn unset_columns_take_their_defaults() {
        let batch = batch("pg_class", &sample());
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        assert!(!column("relhasindex").as_boolean().value(0));
        assert_eq!(column("relchecks").null_count(), 0);
        assert_eq!(column("reloptions").null_count(), 2);
        assert_eq!(column("relkind").as_string::<i32>().value(1), "v");
    }

    #[test]
    fn type_oids_are_unique() {
        let mut oids: Vec<i32> = TYPES
            .iter()
            .flat_map(|pg_type| [pg_type.oid, pg_type.array])
            .filter(|oid| *oid != 0)
            .collect();
        oids.sort_unstable();
        let count = oids.len();
        oids.dedup();
        assert_eq!(oids.len(), count);
    }
}
