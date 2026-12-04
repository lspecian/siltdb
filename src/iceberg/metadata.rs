//! An Iceberg table's metadata file, and its schema as Arrow's.
//!
//! Only what reading needs is parsed; the rest of the file is ignored.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use serde::Deserialize;
use serde_json::Value;

/// The key Parquet readers and writers keep a column's Iceberg field id
/// under, in Arrow field metadata.
pub const FIELD_ID: &str = "PARQUET:field_id";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableMetadata {
    pub format_version: u8,
    /// Where the table was when this file was written.
    pub location: String,
    #[serde(default)]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub snapshots: Vec<Snapshot>,
    /// Format v2 and later; v1 files may have them too.
    #[serde(default)]
    pub schemas: Vec<IcebergSchema>,
    #[serde(default)]
    pub current_schema_id: Option<i32>,
    /// Format v1.
    #[serde(default)]
    pub schema: Option<IcebergSchema>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Snapshot {
    pub snapshot_id: i64,
    /// The Avro file listing the snapshot's manifests.
    #[serde(default)]
    pub manifest_list: Option<String>,
    /// Format v1 may list the manifests here instead.
    #[serde(default)]
    pub manifests: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSchema {
    #[serde(default)]
    pub schema_id: Option<i32>,
    pub fields: Vec<IcebergField>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IcebergField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: Value,
}

impl TableMetadata {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes)
            .map_err(|error| plan_datafusion_err!("invalid Iceberg table metadata: {error}"))
    }

    /// The table's current schema.
    pub fn current_schema(&self) -> Result<&IcebergSchema> {
        let by_id = self.current_schema_id.and_then(|id| {
            self.schemas
                .iter()
                .find(|schema| schema.schema_id == Some(id))
        });
        by_id
            .or(self.schema.as_ref())
            .or(self.schemas.last())
            .ok_or_else(|| plan_datafusion_err!("Iceberg table metadata has no schema"))
    }

    /// The snapshot with this id, or the current one. `None` when the
    /// table has no snapshot yet, and so no rows.
    pub fn snapshot(&self, id: Option<i64>) -> Result<Option<&Snapshot>> {
        let wanted = match id {
            Some(id) => id,
            // v1 tables record "no snapshot" as -1.
            None => match self.current_snapshot_id {
                Some(id) if id >= 0 => id,
                _ => return Ok(None),
            },
        };
        match self.snapshots.iter().find(|s| s.snapshot_id == wanted) {
            Some(snapshot) => Ok(Some(snapshot)),
            None => plan_err!("Iceberg table has no snapshot {wanted}"),
        }
    }
}

impl IcebergSchema {
    /// The schema as Arrow's. Strings and binaries are read as views when
    /// `views` is set, as DataFusion reads Parquet by default.
    pub fn to_arrow(&self, views: bool) -> Result<SchemaRef> {
        let fields = self
            .fields
            .iter()
            .map(|field| {
                arrow_field(
                    field.id,
                    &field.name,
                    &field.field_type,
                    field.required,
                    views,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Schema::new(fields)))
    }
}

fn arrow_field(
    id: i32,
    name: &str,
    field_type: &Value,
    required: bool,
    views: bool,
) -> Result<Field> {
    let data_type = arrow_type(field_type, views)?;
    Ok(Field::new(name, data_type, !required)
        .with_metadata(HashMap::from([(FIELD_ID.to_string(), id.to_string())])))
}

fn arrow_type(field_type: &Value, views: bool) -> Result<DataType> {
    match field_type {
        Value::String(name) => primitive(name, views),
        Value::Object(object) => match object.get("type").and_then(Value::as_str) {
            Some("struct") => {
                let fields: Vec<IcebergField> =
                    serde_json::from_value(object.get("fields").cloned().unwrap_or(Value::Null))
                        .map_err(invalid)?;
                let fields = fields
                    .iter()
                    .map(|f| arrow_field(f.id, &f.name, &f.field_type, f.required, views))
                    .collect::<Result<Vec<_>>>()?;
                Ok(DataType::Struct(Fields::from(fields)))
            }
            Some("list") => {
                let element = arrow_field(
                    id_of(object, "element-id")?,
                    "element",
                    object.get("element").unwrap_or(&Value::Null),
                    object
                        .get("element-required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    views,
                )?;
                Ok(DataType::List(Arc::new(element)))
            }
            Some("map") => {
                let key = arrow_field(
                    id_of(object, "key-id")?,
                    "key",
                    object.get("key").unwrap_or(&Value::Null),
                    true,
                    views,
                )?;
                let value = arrow_field(
                    id_of(object, "value-id")?,
                    "value",
                    object.get("value").unwrap_or(&Value::Null),
                    object
                        .get("value-required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    views,
                )?;
                let entries = Field::new(
                    "key_value",
                    DataType::Struct(Fields::from(vec![key, value])),
                    false,
                );
                Ok(DataType::Map(Arc::new(entries), false))
            }
            _ => plan_err!("unsupported Iceberg type {field_type}"),
        },
        _ => plan_err!("unsupported Iceberg type {field_type}"),
    }
}

fn primitive(name: &str, views: bool) -> Result<DataType> {
    Ok(match name {
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "timestamptz_ns" => DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
        "string" if views => DataType::Utf8View,
        "string" => DataType::Utf8,
        "binary" if views => DataType::BinaryView,
        "binary" => DataType::Binary,
        "uuid" => DataType::FixedSizeBinary(16),
        _ => {
            if let Some(length) = name
                .strip_prefix("fixed[")
                .and_then(|n| n.strip_suffix(']'))
            {
                let length = length.trim().parse().map_err(|_| unsupported(name))?;
                DataType::FixedSizeBinary(length)
            } else if let Some(args) = name
                .strip_prefix("decimal(")
                .and_then(|n| n.strip_suffix(')'))
            {
                let (precision, scale) = args.split_once(',').ok_or_else(|| unsupported(name))?;
                let precision = precision.trim().parse().map_err(|_| unsupported(name))?;
                let scale = scale.trim().parse().map_err(|_| unsupported(name))?;
                DataType::Decimal128(precision, scale)
            } else {
                return Err(unsupported(name));
            }
        }
    })
}

fn id_of(object: &serde_json::Map<String, Value>, key: &str) -> Result<i32> {
    object
        .get(key)
        .and_then(Value::as_i64)
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| plan_datafusion_err!("Iceberg type without {key}"))
}

fn unsupported(name: &str) -> DataFusionError {
    plan_datafusion_err!("unsupported Iceberg type {name}")
}

fn invalid(error: serde_json::Error) -> DataFusionError {
    plan_datafusion_err!("invalid Iceberg schema: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_schemas_of_every_shape() {
        let schema: IcebergSchema = serde_json::from_str(
            r#"{"schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "long", "required": true},
                {"id": 2, "name": "price", "type": "decimal(10, 2)", "required": false},
                {"id": 3, "name": "at", "type": "timestamptz", "required": false},
                {"id": 4, "name": "tags", "required": false, "type":
                    {"type": "list", "element-id": 5, "element": "string", "element-required": true}},
                {"id": 6, "name": "attrs", "required": false, "type":
                    {"type": "map", "key-id": 7, "key": "string", "value-id": 8, "value": "int",
                     "value-required": false}},
                {"id": 9, "name": "point", "required": false, "type":
                    {"type": "struct", "fields": [
                        {"id": 10, "name": "x", "type": "double", "required": true}]}},
                {"id": 11, "name": "hash", "type": "fixed[4]", "required": false}
            ]}"#,
        )
        .unwrap();
        let arrow = schema.to_arrow(false).unwrap();
        let types: Vec<String> = arrow
            .fields()
            .iter()
            .map(|f| f.data_type().to_string())
            .collect();
        assert_eq!(types[0], "Int64");
        assert_eq!(types[1], "Decimal128(10, 2)");
        assert_eq!(types[2], "Timestamp(µs, \"+00:00\")");
        assert!(types[3].starts_with("List("), "{}", types[3]);
        assert!(types[4].starts_with("Map("), "{}", types[4]);
        assert!(types[5].starts_with("Struct("), "{}", types[5]);
        assert_eq!(types[6], "FixedSizeBinary(4)");
        assert!(!arrow.field(0).is_nullable());
        assert_eq!(arrow.field(1).metadata()[FIELD_ID], "2");
        assert_eq!(
            schema
                .to_arrow(true)
                .unwrap()
                .field(3)
                .data_type()
                .to_string(),
            types[3].replace("Utf8", "Utf8View")
        );
    }

    #[test]
    fn finds_snapshots_and_schemas() {
        let metadata = TableMetadata::parse(
            br#"{"format-version": 1, "location": "file:///t", "current-snapshot-id": -1,
                 "schema": {"fields": [{"id": 1, "name": "a", "type": "int", "required": false}]}}"#,
        )
        .unwrap();
        assert!(metadata.snapshot(None).unwrap().is_none());
        assert!(metadata.snapshot(Some(5)).is_err());
        assert_eq!(metadata.current_schema().unwrap().fields[0].name, "a");
    }
}
