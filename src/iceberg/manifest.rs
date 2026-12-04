//! An Iceberg snapshot's manifest list and manifests: Avro files naming
//! the data files that hold the snapshot's rows.

use apache_avro::Reader;
use apache_avro::types::Value;
use datafusion::common::{Result, exec_datafusion_err};

/// A manifest named by a manifest list.
#[derive(Debug)]
pub struct ManifestFile {
    pub path: String,
}

/// A data file a snapshot holds.
#[derive(Debug, Clone)]
pub struct DataFile {
    pub path: String,
    pub format: String,
    pub record_count: u64,
    pub size: u64,
}

/// What a manifest lists for the snapshot that reads it.
#[derive(Debug, Default)]
pub struct Entries {
    pub data_files: Vec<DataFile>,
    /// Files naming rows of data files that are deleted, by position.
    pub position_deletes: Vec<DataFile>,
    /// Files deleting rows by their values, which this reader cannot apply.
    pub equality_deletes: usize,
}

/// The manifests of a manifest list.
pub fn manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    records(bytes)?
        .into_iter()
        .map(|record| {
            Ok(ManifestFile {
                path: string(&record, "manifest_path")?,
            })
        })
        .collect()
}

/// The live entries of a manifest: those it has not marked deleted.
pub fn manifest(bytes: &[u8]) -> Result<Entries> {
    let mut entries = Entries::default();
    for record in records(bytes)? {
        // 0 existing, 1 added, 2 deleted.
        if long(&record, "status")? == 2 {
            continue;
        }
        let file = field(&record, "data_file")?;
        let Value::Record(file) = file else {
            return Err(invalid("data_file"));
        };
        let listed = DataFile {
            path: string(file, "file_path")?,
            format: string(file, "file_format")?,
            record_count: u64::try_from(long(file, "record_count")?).unwrap_or(0),
            size: u64::try_from(long(file, "file_size_in_bytes")?).unwrap_or(0),
        };
        // 0 data, 1 position deletes, 2 equality deletes.
        match optional_long(file, "content")?.unwrap_or(0) {
            0 => entries.data_files.push(listed),
            1 => entries.position_deletes.push(listed),
            _ => entries.equality_deletes += 1,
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
                    {"name": "file_size_in_bytes", "type": "long"}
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
                    ]),
                ),
            ]);
            writer.append_value(entry).unwrap();
        }
        writer.into_inner().unwrap()
    }

    #[test]
    fn counts_live_data_and_delete_files() {
        let entries = manifest(&sample_manifest()).unwrap();
        let paths: Vec<&str> = entries.data_files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["a.parquet"]);
        assert_eq!(entries.data_files[0].record_count, 10);
        assert_eq!(entries.position_deletes[0].path, "d.parquet");
        assert_eq!(entries.equality_deletes, 0);
    }

    #[test]
    fn rejects_files_that_are_not_manifests() {
        assert!(manifest(b"not avro").is_err());
    }
}
