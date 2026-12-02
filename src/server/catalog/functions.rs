//! The PostgreSQL system functions that client catalog queries call.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListBuilder, StringArray, StringBuilder,
    new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};

use super::tables::TYPES;
use super::{OWNER, Oids, PUBLIC, SCHEMA, setting};

/// Computes a function over `rows` rows. Arguments arrive as arrays of
/// whatever type the caller passed, each of length `rows` or 1.
type Eval = dyn Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync;

/// A system function. It takes any arguments, because clients call these
/// with string literals, integers and oids interchangeably.
struct PgFunction {
    name: &'static str,
    signature: Signature,
    returns: DataType,
    eval: Box<Eval>,
}

impl fmt::Debug for PgFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgFunction")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl PartialEq for PgFunction {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for PgFunction {}

impl Hash for PgFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for PgFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.returns.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let constant = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if constant { 1 } else { args.number_rows };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let result = (self.eval)(&arrays, rows)?;
        if constant {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn function(
    name: &'static str,
    returns: DataType,
    eval: impl Fn(&[ArrayRef], usize) -> Result<ArrayRef> + Send + Sync + 'static,
) -> ScalarUDF {
    ScalarUDF::new_from_impl(PgFunction {
        name,
        signature: Signature::one_of(
            vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
            // Stable, not immutable: several read the catalog.
            Volatility::Stable,
        ),
        returns,
        eval: Box::new(eval),
    })
}

/// A function that returns the same text whatever it is given.
fn constant_text(name: &'static str, value: Option<&'static str>) -> ScalarUDF {
    function(name, DataType::Utf8, move |_, rows| {
        Ok(Arc::new(StringArray::from(vec![value; rows])))
    })
}

fn constant_bool(name: &'static str, value: bool) -> ScalarUDF {
    function(name, DataType::Boolean, move |_, rows| {
        Ok(Arc::new(BooleanArray::from(vec![value; rows])))
    })
}

fn constant_int(name: &'static str, value: i64) -> ScalarUDF {
    function(name, DataType::Int64, move |_, rows| {
        Ok(Arc::new(Int64Array::from(vec![value; rows])))
    })
}

/// Argument `index` as integers; NULL where it is missing or not a number.
fn integers(args: &[ArrayRef], index: usize, rows: usize) -> Result<Int64Array> {
    match args.get(index) {
        Some(array) => Ok(cast(array, &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .clone()),
        None => Ok(Int64Array::new_null(rows)),
    }
}

fn strings(args: &[ArrayRef], index: usize, rows: usize) -> Result<StringArray> {
    match args.get(index) {
        Some(array) => Ok(cast(array, &DataType::Utf8)?.as_string::<i32>().clone()),
        None => Ok(StringArray::new_null(rows)),
    }
}

/// The value for row `row` of an argument that may be a single constant.
fn at<T: Copy>(values: &[Option<T>], row: usize) -> Option<T> {
    match values {
        [single] => *single,
        _ => values.get(row).copied().flatten(),
    }
}

/// `format_type(type_oid, typemod)`: the SQL name of a type.
pub(super) fn format_type(oid: i64, modifier: Option<i64>) -> String {
    let element = TYPES.iter().find(|pg_type| i64::from(pg_type.array) == oid);
    if let Some(element) = element {
        return format!("{}[]", element.display);
    }
    let Some(pg_type) = TYPES.iter().find(|pg_type| i64::from(pg_type.oid) == oid) else {
        return "???".to_string();
    };
    match (pg_type.name, modifier) {
        ("numeric", Some(modifier)) if modifier >= 4 => {
            let packed = modifier - 4;
            format!("numeric({},{})", packed >> 16, packed & 0xffff)
        }
        ("varchar" | "bpchar", Some(modifier)) if modifier >= 4 => {
            format!("{}({})", pg_type.display, modifier - 4)
        }
        _ => pg_type.display.to_string(),
    }
}

/// `quote_ident(name)`: quoted unless it is a plain lower-case identifier.
fn quote_ident(name: &str) -> String {
    let plain = name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty();
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn pg_size_pretty(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["bytes", "kB", "MB", "GB", "TB"];
    let mut size = bytes;
    let mut unit = 0;
    while size.abs() >= 10 * 1024 && unit + 1 < UNITS.len() {
        size /= 1024;
        unit += 1;
    }
    format!("{size} {}", UNITS[unit])
}

pub(super) fn all(oids: &Arc<Oids>) -> Vec<ScalarUDF> {
    let mut functions = vec![
        constant_text("pg_get_userbyid", Some(OWNER)),
        constant_text("pg_encoding_to_char", Some("UTF8")),
        constant_text("pg_client_encoding", Some("UTF8")),
        // Clients parse this to decide which features to use, so it leads
        // with the PostgreSQL version the wire protocol announces.
        constant_text(
            "version",
            Some(concat!(
                "PostgreSQL 16.6 (siltdb ",
                env!("CARGO_PKG_VERSION"),
                ")"
            )),
        ),
        constant_bool("pg_is_in_recovery", false),
        constant_bool("pg_relation_is_publishable", false),
        constant_int("pg_backend_pid", i64::from(std::process::id())),
        constant_int("pg_my_temp_schema", 0),
        function("format_type", DataType::Utf8, |args, rows| {
            let oids = integers(args, 0, rows)?;
            let modifiers = integers(args, 1, rows)?;
            let (oids, modifiers): (Vec<_>, Vec<_>) =
                (oids.iter().collect(), modifiers.iter().collect());
            Ok(Arc::new(
                (0..rows)
                    .map(|row| at(&oids, row).map(|oid| format_type(oid, at(&modifiers, row))))
                    .collect::<StringArray>(),
            ))
        }),
        function("quote_ident", DataType::Utf8, |args, rows| {
            let names = strings(args, 0, rows)?;
            Ok(Arc::new(
                names
                    .iter()
                    .map(|name| name.map(quote_ident))
                    .collect::<StringArray>(),
            ))
        }),
        function("pg_size_pretty", DataType::Utf8, |args, rows| {
            let sizes = integers(args, 0, rows)?;
            Ok(Arc::new(
                sizes
                    .iter()
                    .map(|size| size.map(pg_size_pretty))
                    .collect::<StringArray>(),
            ))
        }),
        function("current_setting", DataType::Utf8, |args, rows| {
            let names = strings(args, 0, rows)?;
            Ok(Arc::new(
                names
                    .iter()
                    .map(|name| name.and_then(setting))
                    .collect::<StringArray>(),
            ))
        }),
        // set_config(name, value, is_local) returns the value it was given.
        function("set_config", DataType::Utf8, |args, rows| {
            Ok(Arc::new(strings(args, 1, rows)?))
        }),
        function(
            "current_schemas",
            DataType::new_list(DataType::Utf8, true),
            |_, rows| {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for _ in 0..rows {
                    builder.values().append_value(SCHEMA);
                    builder.values().append_value(PUBLIC);
                    builder.append(true);
                }
                Ok(Arc::new(builder.finish()))
            },
        ),
        {
            let oids = oids.clone();
            function("pg_get_viewdef", DataType::Utf8, move |args, rows| {
                let relations = integers(args, 0, rows)?;
                Ok(Arc::new(
                    relations
                        .iter()
                        .map(|oid| oids.view_definition(oid? as i32))
                        .collect::<StringArray>(),
                ))
            })
        },
        {
            let oids = oids.clone();
            // The text of an oid cast to regclass: the relation's name.
            function("pg_relation_name", DataType::Utf8, move |args, rows| {
                let relations = integers(args, 0, rows)?;
                Ok(Arc::new(
                    relations
                        .iter()
                        .map(|oid| {
                            let oid = oid?;
                            Some(
                                oids.relation_name(oid as i32)
                                    .unwrap_or_else(|| oid.to_string()),
                            )
                        })
                        .collect::<StringArray>(),
                ))
            })
        },
        // An oid cast to regtype prints like format_type without a modifier.
        function("pg_type_name", DataType::Utf8, |args, rows| {
            let types = integers(args, 0, rows)?;
            Ok(Arc::new(
                types
                    .iter()
                    .map(|oid| oid.map(|oid| format_type(oid, None)))
                    .collect::<StringArray>(),
            ))
        }),
        // Int64 like the engine's other integers, so the results can be
        // passed on to functions such as generate_series.
        function("array_lower", DataType::Int64, |args, rows| {
            let Some(array) = args.first() else {
                return Ok(new_null_array(&DataType::Int64, rows));
            };
            // PostgreSQL arrays start at 1; NULL for NULL or empty arrays.
            let lengths = list_lengths(array)?;
            Ok(Arc::new(
                lengths
                    .into_iter()
                    .map(|length| length.filter(|length| *length > 0).map(|_| 1))
                    .collect::<Int64Array>(),
            ))
        }),
        function("array_upper", DataType::Int64, |args, rows| {
            let Some(array) = args.first() else {
                return Ok(new_null_array(&DataType::Int64, rows));
            };
            let lengths = list_lengths(array)?;
            Ok(Arc::new(
                lengths
                    .into_iter()
                    .map(|length| length.filter(|length| *length > 0))
                    .collect::<Int64Array>(),
            ))
        }),
    ];

    // Everything is visible to, and permitted for, every user.
    for name in [
        "pg_table_is_visible",
        "pg_type_is_visible",
        "pg_function_is_visible",
        "has_table_privilege",
        "has_schema_privilege",
        "has_database_privilege",
        "has_column_privilege",
        "has_any_column_privilege",
        "pg_has_role",
    ] {
        functions.push(constant_bool(name, true));
    }
    // Definitions of things the engine does not have.
    for name in [
        "pg_get_expr",
        "obj_description",
        "col_description",
        "shobj_description",
        "pg_get_indexdef",
        "pg_get_constraintdef",
        "pg_get_triggerdef",
        "pg_get_ruledef",
        "pg_get_statisticsobjdef_columns",
        "pg_get_partkeydef",
        "pg_get_function_arguments",
        "pg_get_function_result",
        "pg_get_function_identity_arguments",
        "pg_get_serial_sequence",
        "pg_tablespace_location",
    ] {
        functions.push(constant_text(name, None));
    }
    for name in [
        "pg_relation_size",
        "pg_total_relation_size",
        "pg_table_size",
        "pg_indexes_size",
        "pg_database_size",
        "pg_stat_get_numscans",
    ] {
        functions.push(constant_int(name, 0));
    }
    functions
}

/// The length of each list in a list array; NULL for NULL lists and for
/// arguments that are not lists.
fn list_lengths(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
    let Some(lists) = array.as_list_opt::<i32>() else {
        return Ok(vec![None; array.len()]);
    };
    Ok((0..lists.len())
        .map(|row| {
            lists
                .is_valid(row)
                .then(|| i64::from(lists.value_length(row)))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_type_spells_types_like_postgres() {
        assert_eq!(format_type(20, Some(-1)), "bigint");
        assert_eq!(format_type(23, None), "integer");
        assert_eq!(format_type(701, Some(-1)), "double precision");
        assert_eq!(format_type(1114, Some(-1)), "timestamp without time zone");
        assert_eq!(
            format_type(1700, Some(((12 << 16) | 2) + 4)),
            "numeric(12,2)"
        );
        assert_eq!(format_type(1700, Some(-1)), "numeric");
        assert_eq!(format_type(1043, Some(24)), "character varying(20)");
        assert_eq!(format_type(1007, Some(-1)), "integer[]");
        assert_eq!(format_type(999_999, Some(-1)), "???");
    }

    #[test]
    fn quote_ident_quotes_only_when_needed() {
        assert_eq!(quote_ident("orders"), "orders");
        assert_eq!(quote_ident("Orders"), "\"Orders\"");
        assert_eq!(quote_ident("my table"), "\"my table\"");
        assert_eq!(quote_ident("1st"), "\"1st\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn pg_size_pretty_picks_a_readable_unit() {
        assert_eq!(pg_size_pretty(0), "0 bytes");
        assert_eq!(pg_size_pretty(10_239), "10239 bytes");
        assert_eq!(pg_size_pretty(10_240), "10 kB");
        assert_eq!(pg_size_pretty(5 * 1024 * 1024 * 1024), "5120 MB");
    }
}
