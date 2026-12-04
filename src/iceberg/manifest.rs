//! An Iceberg snapshot's manifest list and manifests: Avro files naming
//! the data files that hold the snapshot's rows.

use std::collections::HashMap;

use apache_avro::Reader;
use apache_avro::types::Value;
use datafusion::common::{Result, exec_datafusion_err};

/// A manifest named by a manifest list.
#[derive(Debug)]
pub struct ManifestFile {
    pub path: String,
    /// The sequence number of the commit that added the manifest, which
    /// its added entries inherit. 0 in format v1.
    pub sequence_number: i64,
}

/// A data file a snapshot holds.
#[derive(Debug, Clone)]
pub struct DataFile {
    pub path: String,
    pub format: String,
    pub record_count: u64,
    pub size: u64,
    /// The sequence number of the commit that added the file: an equality
    /// delete applies to data files added by earlier commits.
    pub sequence_number: i64,
    /// The partition the file belongs to, as a comparable key; empty for an
    /// unpartitioned file.
    pub partition: String,
    /// For an equality-delete file, the field ids of the columns whose
    /// values it deletes rows by.
    pub equality_ids: Vec<i32>,
    /// For a deletion vector (format v3): the data file it deletes rows of,
    /// and where its blob is in the Puffin file.
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<u64>,
    pub content_size: Option<u64>,
    /// Column bounds by field id, in Iceberg's single-value encoding.
    pub lower_bounds: HashMap<i32, Vec<u8>>,
    pub upper_bounds: HashMap<i32, Vec<u8>>,
    pub null_counts: HashMap<i32, u64>,
    /// NaN values by field id: the bounds of a float column leave them out.
    pub nan_counts: HashMap<i32, u64>,
}

/// What a manifest lists for the snapshot that reads it.
#[derive(Debug, Default)]
pub struct Entries {
    pub data_files: Vec<DataFile>,
    /// Files naming rows of data files that are deleted, by position.
    pub position_deletes: Vec<DataFile>,
    /// Files deleting rows by their values.
    pub equality_deletes: Vec<DataFile>,
}

/// The manifests of a manifest list.
pub fn manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    records(bytes)?
        .into_iter()
        .map(|record| {
            Ok(ManifestFile {
                path: string(&record, "manifest_path")?,
                sequence_number: optional_long(&record, "sequence_number")?.unwrap_or(0),
            })
        })
        .collect()
}

/// The live entries of a manifest: those it has not marked deleted. Its
/// added entries without a sequence number take `sequence_number`, the
/// manifest's own.
pub fn manifest(bytes: &[u8], sequence_number: i64) -> Result<Entries> {
    let mut entries = Entries::default();
    for record in records(bytes)? {
        // 0 existing, 1 added, 2 deleted.
        let status = long(&record, "status")?;
        if status == 2 {
            continue;
        }
        let sequence_number = match optional_long(&record, "sequence_number")? {
            Some(number) => number,
            None if status == 1 => sequence_number,
            // Format v1, which has no sequence numbers and no deletes.
            None => 0,
        };
        let file = field(&record, "data_file")?;
        let Value::Record(file) = file else {
            return Err(invalid("data_file"));
        };
        let listed = DataFile {
            path: string(file, "file_path")?,
            format: string(file, "file_format")?,
            record_count: u64::try_from(long(file, "record_count")?).unwrap_or(0),
            size: u64::try_from(long(file, "file_size_in_bytes")?).unwrap_or(0),
            sequence_number,
            partition: partition_key(file),
            equality_ids: int_list(file, "equality_ids"),
            referenced_data_file: optional_string(file, "referenced_data_file")?,
            content_offset: optional_long(file, "content_offset")?
                .and_then(|n| u64::try_from(n).ok()),
            content_size: optional_long(file, "content_size_in_bytes")?
                .and_then(|n| u64::try_from(n).ok()),
            lower_bounds: bytes_map(file, "lower_bounds"),
            upper_bounds: bytes_map(file, "upper_bounds"),
            null_counts: count_map(file, "null_value_counts"),
            nan_counts: count_map(file, "nan_value_counts"),
        };
        // 0 data, 1 position deletes, 2 equality deletes.
        match optional_long(file, "content")?.unwrap_or(0) {
            0 => entries.data_files.push(listed),
            1 => entries.position_deletes.push(listed),
            _ => entries.equality_deletes.push(listed),
        }
    }
    Ok(entries)
}

type Record = Vec<(String, Value)>;

fn records(bytes: &[u8]) -> Result<Vec<Record>> {
    let reader = Reader::new(bytes).map_err(avro)?;
    reader
        .map(|value| match value.map_err(avro)? {
            Value::Record(fields) => Ok(fields),
            _ => Err(invalid("record")),
        })
        .collect()
}

fn field<'a>(record: &'a Record, name: &str) -> Result<&'a Value> {
    record
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| unwrapped(value))
        .ok_or_else(|| invalid(name))
}

fn unwrapped(value: &Value) -> &Value {
    match value {
        Value::Union(_, inner) => unwrapped(inner),
        other => other,
    }
}

fn string(record: &Record, name: &str) -> Result<String> {
    match field(record, name)? {
        Value::String(value) => Ok(value.clone()),
        Value::Enum(_, value) => Ok(value.clone()),
        _ => Err(invalid(name)),
    }
}

/// A string that may be absent, or null.
fn optional_string(record: &Record, name: &str) -> Result<Option<String>> {
    let Some((_, value)) = record.iter().find(|(key, _)| key == name) else {
        return Ok(None);
    };
    match unwrapped(value) {
        Value::Null => Ok(None),
        Value::String(value) => Ok(Some(value.clone())),
        _ => Err(invalid(name)),
    }
}

fn long(record: &Record, name: &str) -> Result<i64> {
    optional_long(record, name)?.ok_or_else(|| invalid(name))
}

/// A number that may be absent, or null.
fn optional_long(record: &Record, name: &str) -> Result<Option<i64>> {
    let Some((_, value)) = record.iter().find(|(key, _)| key == name) else {
        return Ok(None);
    };
    match unwrapped(value) {
        Value::Null => Ok(None),
        Value::Int(value) => Ok(Some(i64::from(*value))),
        Value::Long(value) => Ok(Some(*value)),
        _ => Err(invalid(name)),
    }
}

/// The partition tuple of a data file, written out so that files of the
/// same partition have the same key.
fn partition_key(record: &Record) -> String {
    match field(record, "partition") {
        Ok(Value::Record(values)) if !values.is_empty() => format!("{values:?}"),
        _ => String::new(),
    }
}

/// A list of ints, empty when absent.
fn int_list(record: &Record, name: &str) -> Vec<i32> {
    match field(record, name) {
        Ok(Value::Array(items)) => items
            .iter()
            // The spec says int; pyiceberg writes long.
            .filter_map(|item| match unwrapped(item) {
                Value::Int(value) => Some(*value),
                Value::Long(value) => i32::try_from(*value).ok(),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// The entries of a map from field id, which Avro keeps as an array of
/// key-value records. An absent or unreadable map is empty: these maps only
/// help skip files.
fn map_entries<'a>(record: &'a Record, name: &str) -> Vec<(i32, &'a Value)> {
    let Ok(Value::Array(items)) = field(record, name) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| match item {
            Value::Record(pair) => {
                let key = match field(pair, "key").ok()? {
                    Value::Int(key) => *key,
                    _ => return None,
                };
                Some((key, field(pair, "value").ok()?))
            }
            _ => None,
        })
        .collect()
}

fn bytes_map(record: &Record, name: &str) -> HashMap<i32, Vec<u8>> {
    map_entries(record, name)
        .into_iter()
        .filter_map(|(key, value)| match value {
            Value::Bytes(bytes) | Value::Fixed(_, bytes) => Some((key, bytes.clone())),
            _ => None,
        })
        .collect()
}

fn count_map(record: &Record, name: &str) -> HashMap<i32, u64> {
    map_entries(record, name)
        .into_iter()
        .filter_map(|(key, value)| match value {
            Value::Long(count) => Some((key, u64::try_from(*count).ok()?)),
            Value::Int(count) => Some((key, u64::try_from(*count).ok()?)),
            _ => None,
        })
        .collect()
}

fn avro(error: apache_avro::Error) -> datafusion::error::DataFusionError {
    exec_datafusion_err!("invalid Iceberg manifest: {error}")
}

fn invalid(name: &str) -> datafusion::error::DataFusionError {
    exec_datafusion_err!("invalid Iceberg manifest: no usable {name}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{Schema, Writer};

    /// A manifest with the fields this reader uses: one live data file, one
    /// removed data file and one live position-delete file.
    fn sample_manifest() -> Vec<u8> {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "manifest_entry", "fields": [
                {"name": "status", "type": "int"},
                {"name": "snapshot_id", "type": ["null", "long"]},
                {"name": "data_file", "type": {"type": "record", "name": "r2", "fields": [
                    {"name": "content", "type": "int"},
                    {"name": "file_path", "type": "string"},
                    {"name": "file_format", "type": "string"},
                    {"name": "record_count", "type": "long"},
                    {"name": "file_size_in_bytes", "type": "long"},
                    {"name": "lower_bounds", "type": ["null", {"type": "array", "items":
                        {"type": "record", "name": "k126_v127", "fields": [
                            {"name": "key", "type": "int"},
                            {"name": "value", "type": "bytes"}]}}], "default": null},
                    {"name": "null_value_counts", "type": ["null", {"type": "array", "items":
                        {"type": "record", "name": "k121_v122", "fields": [
                            {"name": "key", "type": "int"},
                            {"name": "value", "type": "long"}]}}], "default": null}
                ]}}
            ]}"#,
        )
        .unwrap();
        let mut writer = Writer::new(&schema, Vec::new()).unwrap();
        for (status, content, path) in [
            (1, 0, "a.parquet"),
            (2, 0, "gone.parquet"),
            (1, 1, "d.parquet"),
        ] {
            let entry = Value::Record(vec![
                ("status".into(), Value::Int(status)),
                (
                    "snapshot_id".into(),
                    Value::Union(1, Box::new(Value::Long(7))),
                ),
                (
                    "data_file".into(),
                    Value::Record(vec![
                        ("content".into(), Value::Int(content)),
                        ("file_path".into(), Value::String(path.into())),
                        ("file_format".into(), Value::String("PARQUET".into())),
                        ("record_count".into(), Value::Long(10)),
                        ("file_size_in_bytes".into(), Value::Long(1000)),
                        (
                            "lower_bounds".into(),
                            Value::Union(
                                1,
                                Box::new(Value::Array(vec![Value::Record(vec![
                                    ("key".into(), Value::Int(1)),
                                    ("value".into(), Value::Bytes(vec![5, 0, 0, 0])),
                                ])])),
                            ),
                        ),
                        (
                            "null_value_counts".into(),
                            Value::Union(0, Box::new(Value::Null)),
                        ),
                    ]),
                ),
            ]);
            writer.append_value(entry).unwrap();
        }
        writer.into_inner().unwrap()
    }

    #[test]
    fn counts_live_data_and_delete_files() {
        let entries = manifest(&sample_manifest(), 4).unwrap();
        let paths: Vec<&str> = entries.data_files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["a.parquet"]);
        assert_eq!(entries.data_files[0].record_count, 10);
        assert_eq!(entries.data_files[0].lower_bounds[&1], [5, 0, 0, 0]);
        assert!(entries.data_files[0].null_counts.is_empty());
        assert_eq!(entries.position_deletes[0].path, "d.parquet");
        assert!(entries.equality_deletes.is_empty());
        // Added without a sequence number: the manifest's.
        assert_eq!(entries.data_files[0].sequence_number, 4);
        assert_eq!(entries.data_files[0].partition, "");
    }

    #[test]
    fn rejects_files_that_are_not_manifests() {
        assert!(manifest(b"not avro", 0).is_err());
    }
}
