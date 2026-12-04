//! Skipping data files by the column bounds manifests keep for them.
//!
//! A manifest records each data file's lower and upper bound and null
//! count per column. Before any file is opened, the query's filters are
//! checked against them, and files that cannot hold a matching row are
//! left out of the scan.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
use datafusion::catalog::Session;
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_optimizer::pruning::{PruningPredicateBuilder, PruningStatistics};

use super::manifest::DataFile;
use super::metadata::FIELD_ID;

/// Which of `files` may hold rows matching `filters`. Every file is kept
/// when the filters cannot be checked against the bounds.
pub fn keep(
    state: &dyn Session,
    schema: &SchemaRef,
    files: &[DataFile],
    filters: &[Expr],
) -> Vec<bool> {
    let all = || vec![true; files.len()];
    let Some(filter) = conjunction(filters.iter().cloned()) else {
        return all();
    };
    let Ok(df_schema) = DFSchema::try_from(Arc::clone(schema)) else {
        return all();
    };
    let Ok(predicate) = state.create_physical_expr(filter, &df_schema) else {
        return all();
    };
    let Ok(pruning) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(schema))
        .try_build(predicate)
    else {
        return all();
    };
    if pruning.always_true() {
        return all();
    }
    let bounds = Bounds { schema, files };
    pruning.prune(&bounds).unwrap_or_else(|_| all())
}

/// The manifests' statistics, one container per data file.
struct Bounds<'a> {
    schema: &'a SchemaRef,
    files: &'a [DataFile],
}

impl Bounds<'_> {
    /// The column's field id and Arrow field.
    fn field(&self, column: &Column) -> Option<(i32, &Field)> {
        let field = self.schema.field_with_name(column.name()).ok()?;
        let id = field.metadata().get(FIELD_ID)?.parse().ok()?;
        Some((id, field))
    }

    fn values(&self, column: &Column, upper: bool) -> Option<ArrayRef> {
        let (id, field) = self.field(column)?;
        let data_type = field.data_type();
        let null = ScalarValue::try_from(data_type).ok()?;
        let float = matches!(data_type, DataType::Float32 | DataType::Float64);
        let mut any = false;
        let values = self.files.iter().map(|file| {
            // A float column's bounds leave NaN out, and NaN sorts above
            // every number: they hold only for a file known to have none.
            if float && file.nan_counts.get(&id) != Some(&0) {
                return null.clone();
            }
            let bounds = if upper {
                &file.upper_bounds
            } else {
                &file.lower_bounds
            };
            match bounds.get(&id).and_then(|bytes| decode(bytes, data_type)) {
                Some(value) => {
                    any = true;
                    value
                }
                None => null.clone(),
            }
        });
        let array = ScalarValue::iter_to_array(values).ok()?;
        any.then_some(array)
    }
}

impl PruningStatistics for Bounds<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, false)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, true)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let (id, _) = self.field(column)?;
        let counts: UInt64Array = self
            .files
            .iter()
            .map(|file| file.null_counts.get(&id).copied())
            .collect();
        (counts.null_count() < counts.len()).then(|| Arc::new(counts) as ArrayRef)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let counts: UInt64Array = self
            .files
            .iter()
            .map(|file| Some(file.record_count))
            .collect();
        Some(Arc::new(counts))
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// A bound in Iceberg's single-value binary encoding, as a value of the
/// column's type. A column promoted from int to long, or float to double,
/// keeps the narrower encoding in files written before.
fn decode(bytes: &[u8], data_type: &DataType) -> Option<ScalarValue> {
    let int = || -> Option<i32> { Some(i32::from_le_bytes(bytes.try_into().ok()?)) };
    let long = || -> Option<i64> {
        match bytes.len() {
            4 => int().map(i64::from),
            _ => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        }
    };
    Some(match data_type {
        DataType::Boolean => ScalarValue::Boolean(Some(*bytes.first()? != 0)),
        DataType::Int32 => ScalarValue::Int32(Some(int()?)),
        DataType::Int64 => ScalarValue::Int64(Some(long()?)),
        DataType::Float32 => ScalarValue::Float32(Some(f32::from_le_bytes(bytes.try_into().ok()?))),
        DataType::Float64 => ScalarValue::Float64(Some(match bytes.len() {
            4 => f64::from(f32::from_le_bytes(bytes.try_into().ok()?)),
            _ => f64::from_le_bytes(bytes.try_into().ok()?),
        })),
        DataType::Date32 => ScalarValue::Date32(Some(int()?)),
        DataType::Time64(TimeUnit::Microsecond) => ScalarValue::Time64Microsecond(Some(long()?)),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            ScalarValue::TimestampMicrosecond(Some(long()?), zone.clone())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            ScalarValue::TimestampNanosecond(Some(long()?), zone.clone())
        }
        // Possibly truncated, but still a bound: a lower bound is cut short,
        // an upper bound is cut short and its last character raised.
        DataType::Utf8 => ScalarValue::Utf8(Some(String::from_utf8(bytes.to_vec()).ok()?)),
        DataType::Utf8View => ScalarValue::Utf8View(Some(String::from_utf8(bytes.to_vec()).ok()?)),
        DataType::Decimal128(precision, scale) => {
            ScalarValue::Decimal128(Some(big_endian(bytes)?), *precision, *scale)
        }
        _ => return None,
    })
}

/// A two's-complement big-endian integer of at most 16 bytes.
fn big_endian(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xff } else { 0 };
    let mut wide = [fill; 16];
    wide[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(wide))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_bounds_of_each_type() {
        assert_eq!(
            decode(&7i32.to_le_bytes(), &DataType::Int64),
            Some(ScalarValue::Int64(Some(7)))
        );
        assert_eq!(
            decode(&(-3i64).to_le_bytes(), &DataType::Int64),
            Some(ScalarValue::Int64(Some(-3)))
        );
        assert_eq!(
            decode(&1.5f32.to_le_bytes(), &DataType::Float64),
            Some(ScalarValue::Float64(Some(1.5)))
        );
        assert_eq!(
            decode(b"buy", &DataType::Utf8View),
            Some(ScalarValue::Utf8View(Some("buy".into())))
        );
        // -1.23 as decimal(5, 2): unscaled -123 in one byte.
        assert_eq!(
            decode(&[0x85], &DataType::Decimal128(5, 2)),
            Some(ScalarValue::Decimal128(Some(-123), 5, 2))
        );
        assert_eq!(
            decode(&[0x01, 0x00], &DataType::Decimal128(5, 2)),
            Some(ScalarValue::Decimal128(Some(256), 5, 2))
        );
        assert_eq!(decode(&[1, 2], &DataType::Int32), None);
        assert_eq!(decode(&[1], &DataType::Binary), None);
    }
}
