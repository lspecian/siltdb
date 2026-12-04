//! Finding a table's columns in its data files by Iceberg field id.
//!
//! A column keeps its field id when it is renamed, and a dropped column's
//! name may be taken by a new one, so names alone can find the wrong
//! column in files written under an earlier schema. Before the Parquet
//! scan adapts its expressions to a file, the table's columns are given the
//! names the file has for their field ids; a column the file does not have
//! gets a name the file cannot have, and reads as NULL.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};

use super::metadata::FIELD_ID;

#[derive(Debug, Default)]
pub struct FieldIdAdapterFactory;

impl PhysicalExprAdapterFactory for FieldIdAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        let names = names_in_file(&logical_file_schema, &physical_file_schema);
        let renamed = match &names {
            Some(names) => Arc::new(Schema::new_with_metadata(
                logical_file_schema
                    .fields()
                    .iter()
                    .zip(names)
                    .map(|(field, name)| Field::clone(field).with_name(name.clone()))
                    .collect::<Vec<_>>(),
                logical_file_schema.metadata().clone(),
            )),
            None => Arc::clone(&logical_file_schema),
        };
        let inner = DefaultPhysicalExprAdapterFactory.create(renamed, physical_file_schema)?;
        Ok(Arc::new(FieldIdAdapter {
            logical: logical_file_schema,
            names,
            inner,
        }))
    }
}

#[derive(Debug)]
struct FieldIdAdapter {
    logical: SchemaRef,
    /// The file's name for each column of the table, by position. `None`
    /// when the file has no field ids, and columns are found by name.
    names: Option<Vec<String>>,
    inner: Arc<dyn PhysicalExprAdapter>,
}

impl PhysicalExprAdapter for FieldIdAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let Some(names) = &self.names else {
            return self.inner.rewrite(expr);
        };
        let renamed = expr
            .transform(|expr| {
                let Some(column) = expr.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(expr));
                };
                // Columns past the table's, such as partition values, are
                // left alone.
                match self.logical.index_of(column.name()) {
                    Ok(index) if index == column.index() && names[index] != column.name() => Ok(
                        Transformed::yes(Arc::new(Column::new(&names[index], index)) as _),
                    ),
                    _ => Ok(Transformed::no(expr)),
                }
            })
            .data()?;
        self.inner.rewrite(renamed)
    }
}

/// The file's name for each of the table's columns, by field id, or `None`
/// when the file records no field ids.
fn names_in_file(logical: &Schema, physical: &Schema) -> Option<Vec<String>> {
    let by_id: HashMap<&str, &str> = physical
        .fields()
        .iter()
        .filter_map(|field| {
            Some((
                field.metadata().get(FIELD_ID)?.as_str(),
                field.name().as_str(),
            ))
        })
        .collect();
    if by_id.is_empty() {
        return None;
    }
    Some(
        logical
            .fields()
            .iter()
            .map(|field| {
                let found = field
                    .metadata()
                    .get(FIELD_ID)
                    .and_then(|id| by_id.get(id.as_str()));
                match found {
                    Some(name) => (*name).to_string(),
                    None => absent(field, physical),
                }
            })
            .collect(),
    )
}

/// A name for a column the file does not have, which no column of the
/// file has.
fn absent(field: &Field, physical: &Schema) -> String {
    let mut name = format!("{} (not in this file)", field.name());
    while physical.field_with_name(&name).is_ok() {
        name.push('_');
    }
    name
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    fn field(name: &str, id: Option<i32>) -> Field {
        let field = Field::new(name, DataType::Int64, true);
        match id {
            Some(id) => field.with_metadata(HashMap::from([(FIELD_ID.into(), id.to_string())])),
            None => field,
        }
    }

    #[test]
    fn finds_renamed_and_replaced_columns_by_id() {
        // The table renamed amount (2) to price, dropped old (3) and added
        // a new column under its name (4).
        let table = Schema::new(vec![
            field("id", Some(1)),
            field("price", Some(2)),
            field("old", Some(4)),
        ]);
        let file = Schema::new(vec![
            field("id", Some(1)),
            field("amount", Some(2)),
            field("old", Some(3)),
        ]);
        let names = names_in_file(&table, &file).unwrap();
        assert_eq!(names[0], "id");
        assert_eq!(names[1], "amount");
        assert_ne!(names[2], "old");
        assert!(file.field_with_name(&names[2]).is_err());
    }

    #[test]
    fn files_without_ids_are_read_by_name() {
        let table = Schema::new(vec![field("id", Some(1))]);
        let file = Schema::new(vec![field("id", None)]);
        assert!(names_in_file(&table, &file).is_none());
    }
}
