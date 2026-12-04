//! PostgreSQL's names for unaliased result columns.
//!
//! DataFusion names a column after its whole expression (`count(*)`,
//! `sum(t.amount)`), PostgreSQL after the outermost function, column or
//! type (`count`, `sum`, `?column?`). Clients that read results by column
//! name expect PostgreSQL's, so a query's output columns are renamed to
//! them. The rules follow PostgreSQL's `FigureColname`.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::{Column, Result as DfResult};
use datafusion::logical_expr::{Expr as PlanExpr, LogicalPlan, Projection};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectName, ObjectNamePart, Query, SelectItem, SetExpr, Statement as SqlStatement,
    TrimWhereField,
};

/// The name PostgreSQL gives an expression it cannot name otherwise.
const UNNAMED: &str = "?column?";

/// Renames the output columns of a query plan to the names PostgreSQL would
/// give them. Plans of other statements are returned as they are. A column
/// keeps DataFusion's name where PostgreSQL's would repeat another column's,
/// because DataFusion needs the names of a result to be distinct.
pub fn rename(statement: &Statement, plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let Statement::Statement(statement) = statement else {
        return Ok(plan);
    };
    let SqlStatement::Query(query) = statement.as_ref() else {
        return Ok(plan);
    };
    let Some(items) = select_items(query) else {
        return Ok(plan);
    };
    let wanted = positions(items, plan.schema().fields().len());

    let current: Vec<String> = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut taken: HashSet<String> = current.iter().cloned().collect();
    let mut renamed = false;
    let mut exprs = Vec::with_capacity(current.len());
    for ((qualifier, field), wanted) in plan.schema().iter().zip(wanted) {
        let column = PlanExpr::Column(Column::new(qualifier.cloned(), field.name()));
        match wanted {
            Some(name) if name != *field.name() && !taken.contains(&name) => {
                taken.remove(field.name());
                taken.insert(name.clone());
                renamed = true;
                exprs.push(column.alias(name));
            }
            _ => exprs.push(column),
        }
    }
    if !renamed {
        return Ok(plan);
    }
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}

/// The select list that names a query's columns: for set operations, the
/// leftmost one's, as in PostgreSQL.
fn select_items(query: &Query) -> Option<&[SelectItem]> {
    let mut body = query.body.as_ref();
    loop {
        match body {
            SetExpr::Select(select) => return Some(&select.projection),
            SetExpr::Query(query) => body = query.body.as_ref(),
            SetExpr::SetOperation { left, .. } => body = left.as_ref(),
            _ => return None,
        }
    }
}

/// PostgreSQL's name for each of `width` output columns, where one is
/// known. Columns that come from a wildcard keep their names; after a
/// second wildcard positions are no longer known.
fn positions(items: &[SelectItem], width: usize) -> Vec<Option<String>> {
    let wildcards = items
        .iter()
        .filter(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        })
        .count();
    let mut names = Vec::with_capacity(width);
    for item in items {
        match item {
            SelectItem::UnnamedExpr(expr) => names.push(Some(name_of(expr).name)),
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                if wildcards > 1 {
                    break;
                }
                let expanded = (width + 1).saturating_sub(items.len());
                names.extend(std::iter::repeat_n(None, expanded));
            }
            _ => names.push(None),
        }
    }
    names.resize(width, None);
    names
}

/// A name and how sure PostgreSQL is of it: a column or function name wins
/// over a type name, which wins over nothing.
struct Named {
    name: String,
    strength: u8,
}

impl Named {
    fn strong(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            strength: 2,
        }
    }

    fn weak(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            strength: 1,
        }
    }

    fn unnamed() -> Self {
        Self {
            name: UNNAMED.to_string(),
            strength: 0,
        }
    }
}

fn name_of(expr: &Expr) -> Named {
    match expr {
        Expr::Identifier(ident) => Named::strong(folded(ident)),
        Expr::CompoundIdentifier(idents) => match idents.last() {
            Some(ident) => Named::strong(folded(ident)),
            None => Named::unnamed(),
        },
        Expr::Function(function) => match last_name(&function.name) {
            Some(name) => Named::strong(name),
            None => Named::unnamed(),
        },
        Expr::Cast {
            expr, data_type, ..
        } => {
            let inner = name_of(expr);
            if inner.strength > 0 {
                inner
            } else {
                type_name(&data_type.to_string())
            }
        }
        Expr::TypedString(typed) => type_name(&typed.data_type.to_string()),
        Expr::Interval(_) => Named::weak("interval"),
        Expr::Nested(expr) | Expr::Collate { expr, .. } => name_of(expr),
        Expr::Case { else_result, .. } => {
            let otherwise = else_result.as_deref().map(name_of);
            match otherwise {
                Some(named) if named.strength > 0 => named,
                _ => Named::weak("case"),
            }
        }
        Expr::Exists { .. } => Named::strong("exists"),
        Expr::Array(_) => Named::strong("array"),
        Expr::Subquery(query) => match select_items(query).and_then(|items| items.first()) {
            Some(SelectItem::UnnamedExpr(expr)) => {
                let named = name_of(expr);
                if named.name == UNNAMED {
                    Named::unnamed()
                } else {
                    named
                }
            }
            Some(SelectItem::ExprWithAlias { alias, .. }) => Named::strong(folded(alias)),
            _ => Named::unnamed(),
        },
        Expr::Extract { .. } => Named::strong("extract"),
        Expr::Substring { .. } => Named::strong("substring"),
        Expr::Position { .. } => Named::strong("position"),
        Expr::Overlay { .. } => Named::strong("overlay"),
        Expr::Ceil { .. } => Named::strong("ceil"),
        Expr::Floor { .. } => Named::strong("floor"),
        Expr::Trim { trim_where, .. } => Named::strong(match trim_where {
            Some(TrimWhereField::Leading) => "ltrim",
            Some(TrimWhereField::Trailing) => "rtrim",
            _ => "btrim",
        }),
        _ => Named::unnamed(),
    }
}

/// An identifier as PostgreSQL stores it: unquoted ones in lower case.
fn folded(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

fn last_name(name: &ObjectName) -> Option<String> {
    match name.0.last()? {
        ObjectNamePart::Identifier(ident) => Some(folded(ident)),
        ObjectNamePart::Function(_) => None,
    }
}

/// PostgreSQL's internal name for a SQL type, which names a cast constant:
/// `1::int` is `int4`.
fn type_name(sql: &str) -> Named {
    let sql = sql.to_lowercase();
    let base = sql.split('(').next().unwrap_or_default().trim();
    let name = match base {
        "int" | "integer" | "int4" => "int4",
        "bigint" | "int8" => "int8",
        "smallint" | "int2" => "int2",
        "real" | "float4" => "float4",
        "double" | "double precision" | "float" | "float8" => "float8",
        "numeric" | "decimal" | "dec" => "numeric",
        "boolean" | "bool" => "bool",
        "text" | "string" => "text",
        "varchar" | "character varying" => "varchar",
        "char" | "character" | "bpchar" => "bpchar",
        "bytea" => "bytea",
        "date" => "date",
        "time" | "time without time zone" => "time",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "timestamp" | "timestamp without time zone" => "timestamp",
        "interval" => "interval",
        "uuid" => "uuid",
        _ => return Named::unnamed(),
    };
    Named::weak(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    async fn names(sql: &str) -> Vec<String> {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (id INT, amount DOUBLE, kind VARCHAR) AS VALUES (1, 2.0, 'a')")
            .await
            .unwrap();
        ctx.sql("CREATE TABLE u (id INT, note VARCHAR) AS VALUES (1, 'b')")
            .await
            .unwrap();
        let state = ctx.state();
        let statement = state
            .sql_to_statement(sql, &datafusion::config::Dialect::PostgreSQL)
            .unwrap();
        let plan = state.statement_to_plan(statement.clone()).await.unwrap();
        let plan = rename(&statement, plan).unwrap();
        // The renamed plan must still run.
        ctx.execute_logical_plan(plan.clone())
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        plan.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    #[tokio::test]
    async fn names_columns_as_postgres_does() {
        // Only the first unnamed column can be `?column?`: DataFusion cannot
        // have the name twice, so the others keep their own.
        assert_eq!(
            names("SELECT count(*), sum(amount), max(t.id), id + 1, 'x', 2 FROM t GROUP BY id")
                .await,
            ["count", "sum", "max", "?column?", "Utf8(\"x\")", "Int64(2)"]
        );
    }

    #[tokio::test]
    async fn names_casts_cases_and_special_forms() {
        assert_eq!(
            names(
                "SELECT id::bigint, CAST(1 AS INT), CASE WHEN id > 0 THEN 1 ELSE amount END, \
                 CASE WHEN id > 0 THEN 1 END, EXTRACT(YEAR FROM DATE '2024-01-02'), \
                 DATE '2024-01-02', upper(kind), TRIM(kind), (SELECT max(id) FROM u) FROM t"
            )
            .await,
            [
                "id", "int4", "amount", "case", "extract", "date", "upper", "btrim", "max"
            ]
        );
    }

    #[tokio::test]
    async fn keeps_aliases_wildcards_and_distinct_names() {
        assert_eq!(
            names("SELECT row_number() OVER () AS n, * FROM t").await,
            ["n", "id", "amount", "kind"]
        );
        assert_eq!(
            names("SELECT *, count(*) OVER () FROM t").await,
            ["id", "amount", "kind", "count"]
        );
        assert_eq!(
            names("SELECT count(id), count(kind) FROM t").await,
            ["count", "count(t.kind)"]
        );
        assert_eq!(
            names("SELECT t.id, u.id, u.note FROM t JOIN u ON t.id = u.id").await,
            ["id", "id", "note"]
        );
        assert_eq!(
            names("SELECT sum(id) FROM t UNION ALL SELECT max(id) FROM u").await,
            ["sum"]
        );
        assert_eq!(
            names("SELECT count(*) FROM t ORDER BY 1 LIMIT 1").await,
            ["count"]
        );
    }
}
