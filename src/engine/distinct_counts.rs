//! Several `COUNT(DISTINCT ...)` in one aggregate, computed one at a time.
//!
//! DataFusion computes `COUNT(DISTINCT a), COUNT(DISTINCT b) ... GROUP BY g`
//! by keeping a set of the values seen for each group, in each partition,
//! and then merging the sets of each group. With few groups the merge runs
//! on few cores. This rule rewrites such an aggregate into one aggregate per
//! distinct column, each of which first groups by `g` and the column, which
//! removes the duplicates in parallel across all partitions, and then counts
//! per group; the results are joined back together on `g`.
//!
//! ```text
//! SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY g
//!   =>
//! SELECT g, ca, cb
//! FROM (SELECT g, count(a) AS ca FROM (SELECT g, a FROM t GROUP BY g, a) GROUP BY g)
//! JOIN (SELECT g, count(b) AS cb FROM (SELECT g, b FROM t GROUP BY g, b) GROUP BY g)
//!   ON g IS NOT DISTINCT FROM g
//! ```
//!
//! The two give the same rows. Every side has a row for every group of the
//! input, because grouping by `g` and a column keeps the groups whose values
//! of that column are all NULL, and `count` then gives them 0, as `COUNT
//! (DISTINCT ...)` does. Groups whose key is NULL are matched to each other.
//! Without `GROUP BY`, each side has one row however many the input has.
//!
//! The rewrite reads the input once per distinct column. It applies only to
//! an aggregate made of nothing but `COUNT(DISTINCT x)` over two or more
//! different expressions, with no `FILTER`, no ordering and no grouping
//! sets; a single one is already rewritten by DataFusion.
//!
//! It is only faster when groups are few and large. With millions of small
//! groups, such as one per customer, deduplicating by group and column is
//! slower than DataFusion's sets (by 38% in one measurement). Which is the
//! case is not known when the logical plan is written, so the rule keeps
//! both plans in an [`Alternatives`] node, and when the physical plan is
//! made [`ChooseAlternative`] looks at the statistics of the input: the
//! value range of each group key bounds the number of groups, and the
//! rewrite is used only when there are enough rows per group, or no
//! grouping at all. Without statistics, DataFusion's own plan stays.

use std::fmt;
use std::sync::Arc;

use super::distinct_count_exec::{self, DistinctCountExec};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchemaRef, NullEquality, Result, internal_err};
use datafusion::execution::context::QueryPlanner;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Aggregate, Expr, Extension, JoinType, LogicalPlan, LogicalPlanBuilder, UserDefinedLogicalNode,
    UserDefinedLogicalNodeCore,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};

/// The rewrite is used when the input has at least this many rows for each
/// group there can be.
pub const MIN_ROWS_PER_GROUP: usize = 1000;

#[derive(Debug, Default)]
pub struct DistinctCounts;

impl OptimizerRule for DistinctCounts {
    fn name(&self) -> &str {
        "distinct_counts_one_at_a_time"
    }

    // The rule walks the plan itself, so that it does not descend into the
    // alternatives it has made and rewrite the original again.
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.transform_down(|node| {
            if let LogicalPlan::Extension(extension) = &node
                && extension.node.as_any().is::<Alternatives>()
            {
                return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
            }
            let LogicalPlan::Aggregate(aggregate) = &node else {
                return Ok(Transformed::no(node));
            };
            let Some(columns) = distinct_columns(aggregate) else {
                return Ok(Transformed::no(node));
            };
            let rewritten = one_at_a_time(aggregate, &columns)?;
            let alternatives = Alternatives {
                original: node,
                rewritten,
            };
            let node = LogicalPlan::Extension(Extension {
                node: Arc::new(alternatives),
            });
            Ok(Transformed::new(node, true, TreeNodeRecursion::Jump))
        })
    }
}

/// An aggregate as written, and the same rewritten; the physical planner
/// picks one.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub struct Alternatives {
    original: LogicalPlan,
    rewritten: LogicalPlan,
}

impl UserDefinedLogicalNodeCore for Alternatives {
    fn name(&self) -> &str {
        "DistinctCountAlternatives"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.original, &self.rewritten]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.original.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "DistinctCountAlternatives: as written, or one count at a time"
        )
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        let Ok([original, rewritten]) = <[LogicalPlan; 2]>::try_from(inputs) else {
            return internal_err!("DistinctCountAlternatives takes two inputs");
        };
        Ok(Self {
            original,
            rewritten,
        })
    }
}

/// Plans queries with siltdb's extension nodes.
#[derive(Debug)]
pub struct SiltQueryPlanner {
    /// See [`MIN_ROWS_PER_GROUP`].
    pub min_rows_per_group: usize,
}

impl Default for SiltQueryPlanner {
    fn default() -> Self {
        Self {
            min_rows_per_group: MIN_ROWS_PER_GROUP,
        }
    }
}

#[async_trait]
impl QueryPlanner for SiltQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let choose = ChooseAlternative {
            min_rows_per_group: self.min_rows_per_group,
        };
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(choose)])
            .create_physical_plan(logical_plan, session)
            .await
    }
}

/// Picks between the plans of an [`Alternatives`] node.
#[derive(Debug)]
pub struct ChooseAlternative {
    pub min_rows_per_group: usize,
}

#[async_trait]
impl ExtensionPlanner for ChooseAlternative {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !node.as_any().is::<Alternatives>() {
            return Ok(None);
        }
        let [original, rewritten] = physical_inputs else {
            return internal_err!("DistinctCountAlternatives takes two inputs");
        };
        if !few_large_groups(original, self.min_rows_per_group)? {
            return Ok(Some(Arc::clone(original)));
        }
        if let Some(counter) = distinct_count_exec(original)? {
            return Ok(Some(counter));
        }
        Ok(Some(Arc::clone(rewritten)))
    }
}

/// Whether the aggregate in `plan` has at least `min_rows_per_group` input
/// rows for each group it can have, judging by the statistics of its first
/// stage. Unknown counts are taken to mean no.
fn few_large_groups(plan: &Arc<dyn ExecutionPlan>, min_rows_per_group: usize) -> Result<bool> {
    if min_rows_per_group == 0 {
        return Ok(true);
    }
    let Some(first_stage) = first_aggregate_stage(plan) else {
        return Ok(false);
    };
    let keys = first_stage.group_expr().expr().len();
    if keys == 0 {
        return Ok(true);
    }
    let statistics = StatisticsContext::new().compute(first_stage, &StatisticsArgs::new())?;
    let Some(rows) = statistics.num_rows.get_value() else {
        return Ok(false);
    };
    // The keys come first among the outputs of the first stage.
    let mut groups: usize = 1;
    for column in statistics.column_statistics.iter().take(keys) {
        let (Some(min), Some(max)) = (column.min_value.get_value(), column.max_value.get_value())
        else {
            return Ok(false);
        };
        let Some(values) = max.distance(min).and_then(|range| range.checked_add(1)) else {
            return Ok(false);
        };
        // A key may also be NULL.
        let Some(product) = groups.checked_mul(values + 1) else {
            return Ok(false);
        };
        groups = product;
    }
    Ok(groups
        .checked_mul(min_rows_per_group)
        .is_some_and(|needed| needed <= *rows))
}

/// The aggregate of `plan` counted by a [`DistinctCountExec`], when the
/// counted values are of types it counts.
fn distinct_count_exec(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(first_stage) = first_aggregate_stage(plan) else {
        return Ok(None);
    };
    let input = first_stage.input();
    let group_by = first_stage.group_expr();
    if !group_by.is_single() {
        return Ok(None);
    }
    let groups: Vec<_> = group_by
        .expr()
        .iter()
        .map(|(expr, _)| Arc::clone(expr))
        .collect();
    let mut values = Vec::new();
    for aggregate in first_stage.aggr_expr() {
        let mut arguments = aggregate.expressions();
        let (Some(value), true) = (arguments.pop(), arguments.is_empty()) else {
            return Ok(None);
        };
        if !distinct_count_exec::supported(&value.data_type(&input.schema())?) {
            return Ok(None);
        }
        values.push(value);
    }
    let schema = plan.schema();
    if schema.fields().len() != groups.len() + values.len() {
        return Ok(None);
    }
    Ok(Some(Arc::new(DistinctCountExec::try_new(
        Arc::clone(input),
        groups,
        values,
        schema,
    )?)))
}

/// The aggregate that reads the input rows, at the bottom of a chain of
/// aggregate stages.
fn first_aggregate_stage(plan: &Arc<dyn ExecutionPlan>) -> Option<&AggregateExec> {
    let aggregate = plan.downcast_ref::<AggregateExec>();
    if let Some(aggregate) = aggregate
        && matches!(
            aggregate.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        )
    {
        return Some(aggregate);
    }
    plan.children().into_iter().find_map(first_aggregate_stage)
}

/// The argument of each aggregate, when the aggregate is one this rule
/// rewrites.
fn distinct_columns(aggregate: &Aggregate) -> Option<Vec<Expr>> {
    if aggregate
        .group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
    {
        return None;
    }
    let mut columns = Vec::with_capacity(aggregate.aggr_expr.len());
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(AggregateFunction {
            func,
            params:
                AggregateFunctionParams {
                    args,
                    distinct: true,
                    filter: None,
                    order_by,
                    null_treatment: None,
                },
        }) = expr
        else {
            return None;
        };
        if func.name() != "count" || !order_by.is_empty() || args.len() != 1 {
            return None;
        }
        columns.push(args[0].clone());
    }
    let mut different = columns.clone();
    different.sort_by_key(|expr| expr.schema_name().to_string());
    different.dedup();
    (different.len() >= 2).then_some(columns)
}

fn one_at_a_time(aggregate: &Aggregate, columns: &[Expr]) -> Result<LogicalPlan> {
    let groups: Vec<String> = (0..aggregate.group_expr.len())
        .map(|index| format!("__group_{index}"))
        .collect();
    let named_groups: Vec<Expr> = aggregate
        .group_expr
        .iter()
        .zip(&groups)
        .map(|(expr, name)| expr.clone().alias(name))
        .collect();

    // One side per aggregate, even when two count the same expression, so
    // that every output column has a side of its own to come from.
    let mut joined: Option<LogicalPlanBuilder> = None;
    for (index, column) in columns.iter().enumerate() {
        let side = format!("__distinct_{index}");
        let mut keys = named_groups.clone();
        keys.push(column.clone().alias("__value"));
        let deduplicated = LogicalPlanBuilder::from(aggregate.input.as_ref().clone())
            .aggregate(keys, Vec::<Expr>::new())?;
        let group_columns: Vec<Expr> = groups.iter().map(|name| plain(name)).collect();
        let count = Expr::AggregateFunction(AggregateFunction::new_udf(
            count_udaf(),
            vec![plain("__value")],
            false,
            None,
            vec![],
            None,
        ))
        .alias("__count");
        let counted = deduplicated
            .aggregate(group_columns, vec![count])?
            .alias(side.as_str())?;

        joined = Some(match joined {
            None => counted,
            Some(left) if groups.is_empty() => left.cross_join(counted.build()?)?,
            Some(left) => {
                let left_keys: Vec<Column> = groups
                    .iter()
                    .map(|name| Column::new(Some("__distinct_0"), name))
                    .collect();
                let right_keys: Vec<Column> = groups
                    .iter()
                    .map(|name| Column::new(Some(side.as_str()), name))
                    .collect();
                left.join_detailed(
                    counted.build()?,
                    JoinType::Inner,
                    (left_keys, right_keys),
                    None,
                    NullEquality::NullEqualsNull,
                )?
            }
        });
    }
    let Some(joined) = joined else {
        return datafusion::common::internal_err!("no distinct counts to rewrite");
    };

    // The same columns, under the same names, as the aggregate gave.
    let schema = aggregate.schema.clone();
    let mut outputs = Vec::with_capacity(schema.fields().len());
    for (index, (qualifier, field)) in schema.iter().enumerate() {
        let source = match index.checked_sub(groups.len()) {
            None => Column::new(Some("__distinct_0"), &groups[index]),
            Some(count) => Column::new(Some(format!("__distinct_{count}")), "__count"),
        };
        let expr = Expr::Column(source);
        outputs.push(match qualifier {
            Some(qualifier) => expr.alias_qualified(Some(qualifier.clone()), field.name()),
            None => expr.alias(field.name()),
        });
    }
    joined.project(outputs)?.build()
}

/// An unqualified column.
fn plain(name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// A context with the rule, which takes the rewrite whenever there are
    /// `min_rows_per_group` rows per group, and one without, over the same
    /// table.
    fn contexts_with(min_rows_per_group: usize) -> (SessionContext, SessionContext) {
        let with = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(DistinctCounts))
            .with_query_planner(Arc::new(SiltQueryPlanner { min_rows_per_group }))
            .build();
        let with = SessionContext::new_with_state(with);
        let without = SessionContext::new();
        // NULLs in the group keys and in the counted columns, and a group
        // whose counted values are all NULL.
        let batch = RecordBatch::try_from_iter([
            (
                "g",
                Arc::new(StringArray::from(vec![
                    Some("x"),
                    Some("x"),
                    Some("x"),
                    Some("y"),
                    Some("y"),
                    None,
                    None,
                    Some("z"),
                ])) as _,
            ),
            (
                "a",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    None,
                    Some(3),
                    Some(4),
                    Some(4),
                    None,
                ])) as _,
            ),
            (
                "b",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(2),
                    Some(3),
                    Some(3),
                    None,
                    None,
                    Some(5),
                    None,
                ])) as _,
            ),
        ])
        .unwrap();
        for ctx in [&with, &without] {
            ctx.register_batch("t", batch.clone()).unwrap();
        }
        (with, without)
    }

    /// The rewrite every time it applies.
    fn contexts() -> (SessionContext, SessionContext) {
        contexts_with(0)
    }

    async fn render(ctx: &SessionContext, sql: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    async fn plan(ctx: &SessionContext, sql: &str) -> String {
        let frame = ctx.sql(&format!("EXPLAIN {sql}")).await.unwrap();
        render_batches(frame.collect().await.unwrap())
    }

    fn render_batches(batches: Vec<RecordBatch>) -> String {
        pretty_format_batches(&batches).unwrap().to_string()
    }

    #[tokio::test]
    async fn gives_the_same_rows_as_without_the_rewrite() {
        let (with, without) = contexts();
        for sql in [
            "SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY g ORDER BY g",
            "SELECT count(DISTINCT a) AS a, count(DISTINCT b) AS b FROM t",
            "SELECT count(DISTINCT a), count(DISTINCT b) FROM t WHERE false",
            "SELECT g, count(DISTINCT a) FROM t WHERE false GROUP BY g",
            "SELECT g, count(DISTINCT a + b), count(DISTINCT a), count(DISTINCT a) AS again
             FROM t GROUP BY g ORDER BY g",
            "SELECT g, b > 2 AS big, count(DISTINCT a), count(DISTINCT b)
             FROM t GROUP BY g, b > 2 ORDER BY g, big",
            "SELECT * FROM (SELECT g, count(DISTINCT a) AS da, count(DISTINCT b) AS db
             FROM t GROUP BY g) WHERE da > 0 ORDER BY g",
        ] {
            assert_eq!(
                render(&with, sql).await,
                render(&without, sql).await,
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn applies_only_where_it_should() {
        let (with, _) = contexts();
        let rewritten = |plan: &str| plan.contains("__distinct_1");
        assert!(rewritten(
            &plan(
                &with,
                "SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY g"
            )
            .await
        ));
        for sql in [
            "SELECT g, count(DISTINCT a) FROM t GROUP BY g",
            "SELECT g, count(DISTINCT a), count(DISTINCT a) AS again FROM t GROUP BY g",
            "SELECT g, count(DISTINCT a), count(b) FROM t GROUP BY g",
            "SELECT g, count(DISTINCT a), sum(DISTINCT b) FROM t GROUP BY g",
            "SELECT g, count(DISTINCT a) FILTER (WHERE b > 1), count(DISTINCT b) FROM t GROUP BY g",
            "SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY ROLLUP (g)",
        ] {
            assert!(!rewritten(&plan(&with, sql).await), "{sql}");
        }
    }

    #[tokio::test]
    async fn statistics_decide_which_plan_runs() {
        // Eight rows: too few per group for the rewrite to pay, except where
        // there is one group.
        let (ctx, _) = contexts_with(MIN_ROWS_PER_GROUP);
        // Keys with a range: one row per group, 8 groups.
        ctx.sql("CREATE TABLE n AS SELECT a AS k, a, b FROM t")
            .await
            .unwrap();
        let physical = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let frame = ctx.sql(sql).await.unwrap();
                let plan = frame.create_physical_plan().await.unwrap();
                datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(false)
                    .to_string()
            }
        };
        for sql in [
            // Keys whose range is unknown.
            "SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY g",
            // Keys with a range, but few rows for each group.
            "SELECT k, count(DISTINCT a), count(DISTINCT b) FROM n GROUP BY k",
        ] {
            let plan = physical(sql).await;
            assert!(!plan.contains("DistinctCountExec"), "{sql}\n{plan}");
            assert!(!plan.contains("Join"), "{sql}\n{plan}");
        }
        let global = physical("SELECT count(DISTINCT a), count(DISTINCT b) FROM t").await;
        assert!(global.contains("DistinctCountExec"), "{global}");

        // With the rewrite forced, integers are counted by the operator,
        // and strings, which it does not count, one at a time and joined.
        let (forced, _) = contexts_with(0);
        let shown = |sql: &'static str| {
            let forced = forced.clone();
            async move {
                let plan = forced
                    .sql(sql)
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(false)
                    .to_string()
            }
        };
        let integers =
            shown("SELECT g, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY g").await;
        assert!(integers.contains("DistinctCountExec"), "{integers}");
        let strings =
            shown("SELECT a, count(DISTINCT g), count(DISTINCT b) FROM t GROUP BY a").await;
        assert!(
            strings.contains("Join") && !strings.contains("DistinctCountExec"),
            "{strings}"
        );
    }
}
