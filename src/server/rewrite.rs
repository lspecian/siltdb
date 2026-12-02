//! Rewrites the PostgreSQL-specific SQL that clients send into SQL the
//! engine can plan.
//!
//! `psql` and JDBC drivers inspect a database with queries written for
//! PostgreSQL's own planner: schema-qualified system functions, `regclass`
//! casts, `OPERATOR(pg_catalog.~)`, `COLLATE pg_catalog.default`, correlated
//! subqueries over catalog tables. Each rewrite here keeps the meaning of
//! the statement.

use std::ops::ControlFlow;

use datafusion::common::{plan_datafusion_err, plan_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, BinaryOperator, DataType, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, Ident, JoinOperator, ObjectName, ObjectNamePart, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, Statement as SqlStatement,
    TableFactor, TableWithJoins, Value, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::catalog::{self, Catalog};

/// Who a statement is being rewritten for.
pub struct Client<'a> {
    pub user: &'a str,
    pub database: &'a str,
}

/// The schema unqualified names resolve to.
const DEFAULT_SCHEMA: &str = "public";

/// Functions that produce a row even over no input, so a query selecting
/// them is not empty just because its tables are.
const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "array_agg",
    "string_agg",
    "bool_and",
    "bool_or",
    "every",
    "json_agg",
    "jsonb_agg",
];

pub fn rewrite(statement: Statement, client: &Client, catalog: &Catalog) -> Result<Statement> {
    let Statement::Statement(mut statement) = statement else {
        return Ok(statement);
    };
    if let SqlStatement::ShowVariable { variable } = statement.as_ref()
        && let Some(select) = show_setting(variable)?
    {
        return Ok(select);
    }
    let mut rewriter = Rewriter { client, catalog };
    match VisitMut::visit(&mut statement, &mut rewriter) {
        ControlFlow::Continue(()) => Ok(Statement::Statement(statement)),
        ControlFlow::Break(error) => Err(error),
    }
}

/// `SHOW <postgres setting>` as the single-row query that answers it.
/// `None` for names that are the engine's own (`SHOW datafusion.*`, `ALL`).
fn show_setting(variable: &[Ident]) -> Result<Option<Statement>> {
    let words: Vec<String> = variable
        .iter()
        .map(|ident| ident.value.to_ascii_lowercase())
        .collect();
    let name = match words.join(" ").as_str() {
        "transaction isolation level" => "transaction_isolation".to_string(),
        "time zone" => "timezone".to_string(),
        _ => words.join("."),
    };
    let Some(value) = catalog::setting(&name) else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT {} AS {}",
        literal(value),
        Ident::with_quote('"', name)
    );
    let statement = DFParser::parse_sql_with_dialect(&sql, &PostgreSqlDialect {})?
        .pop_front()
        .ok_or_else(|| plan_datafusion_err!("could not build the answer to SHOW"))?;
    Ok(Some(statement))
}

fn literal(text: &str) -> Expr {
    Expr::value(Value::SingleQuotedString(text.to_string()))
}

fn null() -> Expr {
    Expr::value(Value::Null)
}

/// Parses `sql` as an expression. Used to build replacement expressions
/// from text rather than assembling syntax-tree nodes by hand.
fn expression(sql: &str) -> Result<Expr> {
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
        .map_err(|error| plan_datafusion_err!("rewriting catalog query: {error}"))
}

fn lower_parts(name: &ObjectName) -> Option<Vec<String>> {
    name.0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.to_ascii_lowercase())
        })
        .collect()
}

/// The name of a catalog table that `name` refers to, with or without the
/// `pg_catalog` qualifier.
fn catalog_table(name: &ObjectName) -> Option<String> {
    match lower_parts(name)?.as_slice() {
        [table] if catalog::is_catalog_table(table) => Some(table.clone()),
        [schema, table] if schema == catalog::SCHEMA && catalog::is_catalog_table(table) => {
            Some(table.clone())
        }
        _ => None,
    }
}

/// Drops a leading `pg_catalog.`, returning the bare lower-case name.
fn unqualified(name: &ObjectName) -> Option<String> {
    match lower_parts(name)?.as_slice() {
        [name] => Some(name.clone()),
        [schema, name] if schema == catalog::SCHEMA => Some(name.clone()),
        _ => None,
    }
}

struct Rewriter<'a> {
    client: &'a Client<'a>,
    catalog: &'a Catalog,
}

impl VisitorMut for Rewriter<'_> {
    type Break = DataFusionError;

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<Self::Break> {
        if let Some(table) = catalog_table(relation) {
            // Catalog tables are found without a search path, and the one
            // listing databases shows the name this client connected to.
            let table = if table == "pg_database" {
                Ident::with_quote('"', catalog::database_table(&table, self.client.database))
            } else {
                Ident::new(table)
            };
            *relation = ObjectName(vec![
                ObjectNamePart::Identifier(Ident::new(catalog::SCHEMA)),
                ObjectNamePart::Identifier(table),
            ]);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        name_identity_columns(select);
        rename_columns_repeated_by_wildcard(select);
        ControlFlow::Continue(())
    }

    // After the children, so a rewrite sees operands already rewritten.
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let original = std::mem::replace(expr, null());
        match self.expr(original) {
            Ok(rewritten) => {
                *expr = rewritten;
                ControlFlow::Continue(())
            }
            Err(error) => ControlFlow::Break(error),
        }
    }
}

impl Rewriter<'_> {
    fn expr(&self, expr: Expr) -> Result<Expr> {
        Ok(match expr {
            // OPERATOR(pg_catalog.~) and friends are the built-in operators.
            Expr::BinaryOp {
                left,
                op: BinaryOperator::PGCustomBinaryOperator(parts),
                right,
            } => {
                let Some(op) = parts.last().and_then(|symbol| builtin_operator(symbol)) else {
                    return plan_err!("unsupported operator OPERATOR({})", parts.join("."));
                };
                Expr::BinaryOp { left, op, right }
            }
            // Text is compared bytewise whatever collation is named.
            Expr::Collate { expr, .. } => *expr,
            Expr::Function(mut function) => {
                let Some(name) = unqualified(&function.name) else {
                    return Ok(Expr::Function(function));
                };
                match (name.as_str(), &function.args) {
                    ("current_database" | "current_catalog", _) => literal(self.client.database),
                    // Not bare `user`: unlike in PostgreSQL it is not reserved
                    // here, and is a common column name.
                    ("current_user" | "session_user" | "current_role", _) => {
                        literal(self.client.user)
                    }
                    ("current_schema", _) => literal(DEFAULT_SCHEMA),
                    // ARRAY(subquery) over nothing is an empty array. Callers
                    // concatenate it or join it into text, where a NULL list
                    // behaves the same.
                    ("array", FunctionArguments::Subquery(query)) if is_empty(query) => {
                        expression("CAST(NULL AS TEXT[])")?
                    }
                    _ => {
                        function.name =
                            ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]);
                        Expr::Function(function)
                    }
                }
            }
            Expr::Cast {
                kind,
                expr,
                data_type,
                format,
            } => match type_name(&data_type).as_deref() {
                Some("regclass") => match expr.as_ref() {
                    Expr::Value(value) => match &value.value {
                        Value::SingleQuotedString(name) => {
                            expression(&self.catalog.relation_oid(name).to_string())?
                        }
                        _ => *expr,
                    },
                    _ => expression(&format!("pg_relation_name({expr})"))?,
                },
                Some("regtype") => expression(&format!("pg_type_name({expr})"))?,
                // The other object-name types are compared as text, against
                // names the catalog stores without a schema.
                Some(
                    "regproc" | "regprocedure" | "regoper" | "regoperator" | "regnamespace"
                    | "regrole" | "regconfig" | "regdictionary",
                ) => {
                    let expr = match *expr {
                        Expr::Value(value) => match value.value {
                            Value::SingleQuotedString(name) => {
                                literal(name.strip_prefix("pg_catalog.").unwrap_or(&name))
                            }
                            _ => Expr::Value(value),
                        },
                        other => other,
                    };
                    Expr::Cast {
                        kind,
                        expr: Box::new(expr),
                        data_type: DataType::Text,
                        format,
                    }
                }
                _ => Expr::Cast {
                    kind,
                    expr,
                    data_type: standard_type(data_type),
                    format,
                },
            },
            // A subquery over a table that is always empty has no rows.
            Expr::Subquery(query) if is_empty(&query) => null(),
            Expr::Subquery(mut query) => {
                single_row_aggregate(&mut query)?;
                Expr::Subquery(query)
            }
            Expr::Exists { subquery, negated } if is_empty(&subquery) => {
                Expr::value(Value::Boolean(negated))
            }
            Expr::InSubquery {
                subquery, negated, ..
            } if is_empty(&subquery) => Expr::value(Value::Boolean(negated)),
            Expr::Value(mut value) => {
                // The tokenizer has already resolved the escapes of E'...'.
                if let Value::EscapedStringLiteral(text) = value.value {
                    value.value = Value::SingleQuotedString(text);
                }
                Expr::Value(value)
            }
            other => other,
        })
    }
}

/// The functions that say who and where the session is. They are answered
/// with literals, since only the connection knows.
const IDENTITY_FUNCTIONS: &[&str] = &[
    "current_database",
    "current_catalog",
    "current_user",
    "session_user",
    "current_role",
    "current_schema",
];

/// Gives each bare identity function in a select list the column name
/// PostgreSQL would: the function's own. Without it they would all be
/// named after the literal that replaces them.
fn name_identity_columns(select: &mut Select) {
    let mut used: Vec<String> = Vec::new();
    for item in &mut select.projection {
        let SelectItem::UnnamedExpr(Expr::Function(function)) = item else {
            continue;
        };
        let Some(name) = unqualified(&function.name) else {
            continue;
        };
        if !IDENTITY_FUNCTIONS.contains(&name.as_str()) {
            continue;
        }
        let repeats = used.iter().filter(|other| **other == name).count();
        used.push(name.clone());
        let alias = match repeats {
            0 => name,
            _ => format!("{name}_{repeats}"),
        };
        if let SelectItem::UnnamedExpr(expr) =
            std::mem::replace(item, SelectItem::Wildcard(Default::default()))
        {
            *item = SelectItem::ExprWithAlias {
                expr,
                alias: Ident::new(alias),
            };
        }
    }
}

/// Renames `t.column` in `SELECT t.column, t.* ...`.
///
/// Catalog browsers select a table's oid next to all its columns.
/// PostgreSQL returns the column twice; the planner refuses duplicate
/// names. The explicit copy gets a numbered name, so the result keeps its
/// shape and a lookup by name still finds the column.
fn rename_columns_repeated_by_wildcard(select: &mut Select) {
    let wildcard_tables: Vec<String> = select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
                lower_parts(name).map(|parts| parts.join("."))
            }
            _ => None,
        })
        .collect();
    if wildcard_tables.is_empty() {
        return;
    }
    for item in &mut select.projection {
        let SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) = item else {
            continue;
        };
        let Some((column, table)) = parts.split_last() else {
            continue;
        };
        let table = table
            .iter()
            .map(|ident| ident.value.to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join(".");
        if !wildcard_tables.contains(&table) {
            continue;
        }
        let alias = Ident::new(format!("{}_1", column.value));
        if let SelectItem::UnnamedExpr(expr) =
            std::mem::replace(item, SelectItem::Wildcard(Default::default()))
        {
            *item = SelectItem::ExprWithAlias { expr, alias };
        }
    }
}

fn builtin_operator(symbol: &str) -> Option<BinaryOperator> {
    Some(match symbol {
        "~" => BinaryOperator::PGRegexMatch,
        "~*" => BinaryOperator::PGRegexIMatch,
        "!~" => BinaryOperator::PGRegexNotMatch,
        "!~*" => BinaryOperator::PGRegexNotIMatch,
        "=" => BinaryOperator::Eq,
        "<>" | "!=" => BinaryOperator::NotEq,
        "<" => BinaryOperator::Lt,
        "<=" => BinaryOperator::LtEq,
        ">" => BinaryOperator::Gt,
        ">=" => BinaryOperator::GtEq,
        "||" => BinaryOperator::StringConcat,
        _ => return None,
    })
}

/// The lower-case name of a type written as an identifier, such as
/// `regclass`, `pg_catalog.text` or `"char"`.
fn type_name(data_type: &DataType) -> Option<String> {
    match data_type {
        DataType::Regclass => Some("regclass".to_string()),
        DataType::Custom(name, modifiers) if modifiers.is_empty() => unqualified(name),
        _ => None,
    }
}

/// PostgreSQL's internal type names as the standard types the engine has.
fn standard_type(data_type: DataType) -> DataType {
    if let DataType::Array(ArrayElemTypeDef::SquareBracket(element, size)) = data_type {
        return DataType::Array(ArrayElemTypeDef::SquareBracket(
            Box::new(standard_type(*element)),
            size,
        ));
    }
    match type_name(&data_type).as_deref() {
        Some("text" | "name" | "char" | "bpchar" | "varchar" | "cstring") => DataType::Text,
        Some("oid" | "int4" | "xid" | "cid") => DataType::Integer(None),
        Some("int2") => DataType::SmallInt(None),
        Some("int8") => DataType::BigInt(None),
        Some("bool") => DataType::Boolean,
        Some("float4") => DataType::Real,
        Some("float8") => DataType::DoublePrecision,
        _ => data_type,
    }
}

/// Whether `query` can be seen to return no rows: it selects, without
/// aggregating, from a join that an always-empty catalog table empties.
fn is_empty(query: &Query) -> bool {
    query.with.is_none() && is_empty_body(&query.body)
}

fn is_empty_body(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => {
            let grouped = match &select.group_by {
                GroupByExpr::Expressions(expressions, _) => !expressions.is_empty(),
                GroupByExpr::All(_) => true,
            };
            // Ungrouped aggregates return a row even over no input.
            (grouped || !select.projection.iter().any(aggregates))
                && (select.from.iter().any(joins_to_nothing) || requires_null_column(select))
        }
        SetExpr::Query(query) => is_empty(query),
        SetExpr::SetOperation {
            left, op, right, ..
        } => match op {
            SetOperator::Union => is_empty_body(left) && is_empty_body(right),
            SetOperator::Intersect => is_empty_body(left) || is_empty_body(right),
            SetOperator::Except | SetOperator::Minus => is_empty_body(left),
        },
        _ => false,
    }
}

/// The select whose projection names a query's output columns.
fn first_select(body: &SetExpr) -> Option<&Select> {
    match body {
        SetExpr::Select(select) => Some(select),
        SetExpr::Query(query) => first_select(&query.body),
        SetExpr::SetOperation { left, .. } => first_select(left),
        _ => None,
    }
}

/// Whether `item` calls an aggregate function of its own select, as
/// opposed to inside a subquery.
fn aggregates(item: &impl Visit) -> bool {
    struct Finder {
        subquery_depth: usize,
    }

    impl Visitor for Finder {
        type Break = ();

        fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.subquery_depth += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.subquery_depth -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Function(function)
                    if self.subquery_depth == 0
                        && unqualified(&function.name)
                            .is_some_and(|name| AGGREGATES.contains(&name.as_str())) =>
                {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }

    item.visit(&mut Finder { subquery_depth: 0 }).is_break()
}

fn joins_to_nothing(table: &TableWithJoins) -> bool {
    let mut empty = is_empty_table(&table.relation);
    for join in &table.joins {
        let right_empty = is_empty_table(&join.relation);
        empty = match &join.join_operator {
            JoinOperator::Join(_) | JoinOperator::Inner(_) | JoinOperator::CrossJoin(_) => {
                empty || right_empty
            }
            // An outer join keeps the rows of its preserved side.
            JoinOperator::Left(_) | JoinOperator::LeftOuter(_) => empty,
            JoinOperator::Right(_) | JoinOperator::RightOuter(_) => right_empty,
            _ => false,
        };
    }
    empty
}

fn is_empty_table(table: &TableFactor) -> bool {
    match table {
        // unnest() of a list that is always NULL produces nothing.
        TableFactor::UNNEST { array_exprs, .. } => array_exprs.iter().all(always_null),
        TableFactor::Table {
            name,
            args: Some(arguments),
            ..
        } => is_unnest(name) && function_arguments(&arguments.args).all(always_null),
        TableFactor::Function { name, args, .. } => {
            is_unnest(name) && function_arguments(args).all(always_null)
        }
        TableFactor::Table { name, .. } => {
            catalog_table(name).is_some_and(|table| catalog::always_empty(&table))
        }
        TableFactor::Derived { subquery, .. } => is_empty(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => joins_to_nothing(table_with_joins),
        _ => false,
    }
}

fn is_unnest(name: &ObjectName) -> bool {
    unqualified(name).as_deref() == Some("unnest")
}

fn function_arguments(arguments: &[FunctionArg]) -> impl Iterator<Item = &Expr> {
    arguments.iter().filter_map(|argument| match argument {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
        _ => None,
    })
}

/// Whether `expr` is a catalog column that is NULL in every row.
fn always_null(expr: &Expr) -> bool {
    let column = match expr {
        Expr::Identifier(ident) => Some(ident),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    };
    column.is_some_and(|ident| catalog::always_null_column(&ident.value.to_ascii_lowercase()))
}

/// Whether every table `select` reads is a catalog table, so that catalog
/// column names in it cannot be a user's columns.
fn reads_only_catalog(select: &Select) -> bool {
    let is_catalog = |table: &TableFactor| match table {
        TableFactor::Table {
            name, args: None, ..
        } => catalog_table(name).is_some(),
        _ => false,
    };
    !select.from.is_empty()
        && select.from.iter().all(|table| {
            is_catalog(&table.relation) && table.joins.iter().all(|join| is_catalog(&join.relation))
        })
}

/// Whether `select` keeps only rows where an always-NULL catalog column is
/// not NULL, that is, none.
fn requires_null_column(select: &Select) -> bool {
    fn conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                conjuncts(left, out);
                conjuncts(right, out);
            }
            Expr::Nested(inner) => conjuncts(inner, out),
            other => out.push(other),
        }
    }

    let Some(selection) = &select.selection else {
        return false;
    };
    let mut terms = Vec::new();
    conjuncts(selection, &mut terms);
    reads_only_catalog(select)
        && terms
            .iter()
            .any(|term| matches!(term, Expr::IsNotNull(inner) if always_null(inner)))
}

/// Makes a scalar subquery over catalog tables aggregate its one output
/// column with `max`.
///
/// Clients write these subqueries expecting at most one row per outer row,
/// which PostgreSQL checks at run time. The planner needs that guarantee up
/// front to join the subquery to the outer query; over at most one row,
/// `max` returns the same value.
fn single_row_aggregate(query: &mut Query) -> Result<()> {
    if query.with.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
        return Ok(());
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(());
    };
    let ungrouped = matches!(
        &select.group_by,
        GroupByExpr::Expressions(expressions, _) if expressions.is_empty()
    );
    if !ungrouped
        || select.distinct.is_some()
        || !reads_only_catalog(select)
        || select.projection.iter().any(aggregates)
    {
        return Ok(());
    }
    if let [SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }] =
        select.projection.as_mut_slice()
    {
        *expr = expression(&format!("max({expr})"))?;
        // Ordering one row is pointless, and invalid once it is an aggregate.
        query.order_by = None;
    }
    Ok(())
}

/// The output column names of a statement that returns no rows because of
/// an always-empty catalog table, if it is such a statement.
///
/// PostgreSQL clients issue queries about features the engine lacks
/// (indexes, triggers, policies, ...) using constructs it cannot plan. Their
/// answer is known to be empty, so they can be answered without planning.
pub fn empty_result_columns(statement: &Statement) -> Option<Vec<String>> {
    let Statement::Statement(statement) = statement else {
        return None;
    };
    let SqlStatement::Query(query) = statement.as_ref() else {
        return None;
    };
    if !is_empty(query) {
        return None;
    }
    let select = first_select(&query.body)?;

    // The catalog table behind each name usable in `name.*`.
    let mut tables: Vec<(String, String)> = Vec::new();
    let mut relation_count = 0;
    for table in &select.from {
        let relations =
            std::iter::once(&table.relation).chain(table.joins.iter().map(|join| &join.relation));
        for relation in relations {
            relation_count += 1;
            if let TableFactor::Table { name, alias, .. } = relation
                && let Some(table) = catalog_table(name)
            {
                let reference = match alias {
                    Some(alias) => alias.name.value.to_ascii_lowercase(),
                    None => table.clone(),
                };
                tables.push((reference, table));
            }
        }
    }
    let all_columns = |table: &str| -> Option<Vec<String>> {
        let columns = catalog::column_names(table)?;
        Some(columns.into_iter().map(str::to_string).collect())
    };

    let mut columns = Vec::new();
    for (index, item) in select.projection.iter().enumerate() {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => columns.push(alias.value.clone()),
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => columns.push(ident.value.clone()),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                columns.push(parts.last()?.value.clone())
            }
            SelectItem::UnnamedExpr(Expr::Function(function)) => {
                columns.push(unqualified(&function.name)?)
            }
            SelectItem::UnnamedExpr(_) => columns.push(format!("column{}", index + 1)),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
                let reference = lower_parts(name)?.join(".");
                let (_, table) = tables.iter().find(|(known, _)| *known == reference)?;
                columns.extend(all_columns(table)?);
            }
            // Only a wildcard over catalog tables can be expanded here.
            SelectItem::Wildcard(_) if tables.len() == relation_count => {
                for (_, table) in &tables {
                    columns.extend(all_columns(table)?);
                }
            }
            _ => return None,
        }
    }
    Some(columns)
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    use super::*;

    fn rewritten(sql: &str) -> String {
        let ctx = SessionContext::new();
        let catalog = Catalog::install(&ctx).unwrap();
        let client = Client {
            user: "alice",
            database: "sales",
        };
        let statement = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})
            .unwrap()
            .pop_front()
            .unwrap();
        rewrite(statement, &client, &catalog).unwrap().to_string()
    }

    #[test]
    fn postgres_operators_and_collations_become_plain_sql() {
        assert_eq!(
            rewritten(
                "SELECT 1 FROM pg_catalog.pg_class c \
                 WHERE c.relname OPERATOR(pg_catalog.~) '^(orders)$' COLLATE pg_catalog.default"
            ),
            "SELECT 1 FROM pg_catalog.pg_class c WHERE c.relname ~ '^(orders)$'"
        );
    }

    #[test]
    fn system_functions_lose_their_schema_qualifier() {
        assert_eq!(
            rewritten("SELECT pg_catalog.pg_get_userbyid(c.relowner) FROM pg_class c"),
            "SELECT pg_get_userbyid(c.relowner) FROM pg_catalog.pg_class c"
        );
    }

    #[test]
    fn session_identity_becomes_literals() {
        assert_eq!(
            rewritten(
                "SELECT current_database(), current_schema() = 'public', upper(current_user)"
            ),
            "SELECT 'sales' AS current_database, 'public' = 'public', upper('alice')"
        );
    }

    #[test]
    fn database_list_is_rendered_for_the_connected_database() {
        assert_eq!(
            rewritten("SELECT d.datname FROM pg_catalog.pg_database d"),
            "SELECT d.datname FROM pg_catalog.\"pg_database@sales\" d"
        );
    }

    #[test]
    fn reg_casts_are_resolved() {
        let sql = rewritten("SELECT 'orders'::regclass, 'orders'::regclass::oid");
        let oid = sql
            .strip_prefix("SELECT ")
            .and_then(|rest| rest.split(',').next())
            .unwrap()
            .to_string();
        assert!(oid.parse::<i32>().is_ok(), "{sql}");
        assert_eq!(sql, format!("SELECT {oid}, {oid}::INTEGER"));

        assert_eq!(
            rewritten("SELECT c.oid::pg_catalog.regclass, t.oid::regtype::text FROM x c, y t"),
            "SELECT pg_relation_name(c.oid), pg_type_name(t.oid)::TEXT FROM x c, y t"
        );
        assert_eq!(
            rewritten("SELECT 'r'::\"char\", 1::pg_catalog.int8, a::oid FROM t"),
            "SELECT 'r'::TEXT, 1::BIGINT, a::INTEGER FROM t"
        );
    }

    #[test]
    fn subqueries_over_empty_catalog_tables_are_folded() {
        assert_eq!(
            rewritten(
                "SELECT a.attname, \
                   (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) \
                    FROM pg_catalog.pg_attrdef d WHERE d.adrelid = a.attrelid), \
                   EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = a.attrelid), \
                   a.attnum IN (SELECT adnum FROM pg_attrdef) \
                 FROM pg_catalog.pg_attribute a"
            ),
            "SELECT a.attname, NULL, false, false FROM pg_catalog.pg_attribute a"
        );
        // An aggregate returns a row even over nothing, so it must be kept.
        assert!(rewritten("SELECT (SELECT count(*) FROM pg_attrdef)").contains("count(*)"));
        // An outer join keeps the other side's rows.
        assert!(
            rewritten(
                "SELECT (SELECT c.relname FROM pg_class c LEFT JOIN pg_attrdef d ON true LIMIT 1)"
            )
            .contains("LEFT JOIN")
        );
    }

    #[test]
    fn identity_columns_keep_their_postgres_names() {
        assert_eq!(
            rewritten("SELECT session_user, current_user, current_user"),
            "SELECT 'alice' AS session_user, 'alice' AS current_user, 'alice' AS current_user_1"
        );
    }

    #[test]
    fn a_column_repeated_by_a_wildcard_is_renamed() {
        assert_eq!(
            rewritten("SELECT n.oid, n.*, d.description FROM pg_namespace n, pg_description d"),
            "SELECT n.oid AS oid_1, n.*, d.description \
             FROM pg_catalog.pg_namespace n, pg_catalog.pg_description d"
        );
    }

    #[test]
    fn always_null_columns_empty_what_depends_on_them() {
        // unnest() of a NULL list, and a filter no row can pass.
        assert_eq!(
            rewritten(
                "SELECT array(SELECT 'toast.' || x FROM pg_catalog.unnest(tc.reloptions) x), \
                        array(SELECT attname FROM pg_attribute WHERE attacl IS NOT NULL) \
                 FROM pg_class tc"
            ),
            "SELECT CAST(NULL AS TEXT[]), CAST(NULL AS TEXT[]) FROM pg_catalog.pg_class tc"
        );
        // The same column name in a user's table proves nothing.
        assert!(
            rewritten("SELECT array(SELECT a FROM mine WHERE attacl IS NOT NULL)").contains("mine")
        );
    }

    #[test]
    fn scalar_catalog_subqueries_are_aggregated() {
        assert_eq!(
            rewritten(
                "SELECT (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid) \
                 FROM pg_type t"
            ),
            "SELECT (SELECT max(c.relkind = 'c') FROM pg_catalog.pg_class c \
             WHERE c.oid = t.typrelid) FROM pg_catalog.pg_type t"
        );
        // Subqueries over a user's tables are left exactly as written.
        assert_eq!(
            rewritten("SELECT (SELECT o.id FROM orders o WHERE o.id = c.id) FROM customers c"),
            "SELECT (SELECT o.id FROM orders o WHERE o.id = c.id) FROM customers c"
        );
    }

    #[test]
    fn show_answers_postgres_settings_only() {
        assert_eq!(
            rewritten("SHOW transaction isolation level"),
            "SELECT 'read committed' AS \"transaction_isolation\""
        );
        assert_eq!(
            rewritten("SHOW server_version"),
            "SELECT '16.6' AS \"server_version\""
        );
        // The engine's own settings are left for it to answer.
        assert!(rewritten("SHOW datafusion.execution.batch_size").starts_with("SHOW "));
    }

    #[test]
    fn statements_known_to_be_empty_report_their_columns() {
        let columns = |sql: &str| {
            let statement = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})
                .unwrap()
                .pop_front()
                .unwrap();
            empty_result_columns(&statement)
        };
        assert_eq!(
            columns(
                "SELECT pol.polname, pol.polpermissive AS permissive, 1 \
                 FROM pg_catalog.pg_policy pol WHERE pol.polrelid = '16384'"
            ),
            Some(vec![
                "polname".to_string(),
                "permissive".to_string(),
                "column3".to_string()
            ])
        );
        // Wildcards over catalog tables expand to their columns.
        let expanded = columns(
            "SELECT i.*, c.relname FROM pg_catalog.pg_inherits i \
             JOIN pg_catalog.pg_class c ON c.oid = i.inhparent",
        )
        .unwrap();
        assert_eq!(
            expanded,
            [
                "inhrelid",
                "inhparent",
                "inhseqno",
                "inhdetachpending",
                "relname"
            ]
        );
        assert_eq!(
            columns("SELECT * FROM pg_catalog.pg_attrdef").map(|columns| columns.len()),
            Some(4)
        );
        // A derived table that is empty empties the query around it.
        assert_eq!(
            columns(
                "SELECT result.name FROM \
                 (SELECT c.relname AS name FROM pg_class c JOIN pg_index i ON c.oid = i.indrelid) \
                 result"
            ),
            Some(vec!["name".to_string()])
        );
        assert_eq!(columns("SELECT relname FROM pg_catalog.pg_class"), None);
        assert_eq!(columns("SELECT count(*) FROM pg_catalog.pg_policy"), None);
    }
}
