use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{HashMap, HashSet, Result, internal_err};
use datafusion::execution::config::SessionConfig;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::sorts::sort::SortExec;
use std::any::TypeId;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DynamicFilterMergePolicy {
    /// Wait for every planned producer task to report a complete dynamic filter, then
    /// union and forward the filter. Used for partitioned joins.
    UnionWhenAllComplete,
    /// Wait for any producer to report a complete dynamic filter and forward it.
    /// Used for collect left joins.
    ForwardFirstComplete,
    /// Intersect all updates from producers and immediately forward them. Used
    /// for TopK and Min/Max aggregate dynamic filters where intersecting updates
    /// is safe.
    IntersectOnUpdate,
}

/// [`SessionConfig`] extension mapping custom [`ExecutionPlan`] types to their
/// [`DynamicFilterMergePolicy`].
#[derive(Default, Clone)]
struct DynamicFilterMergePolicies(HashMap<TypeId, DynamicFilterMergePolicy>);

pub(crate) fn add_distributed_dynamic_filter_merge_policy<T: ExecutionPlan>(
    cfg: &mut SessionConfig,
    policy: DynamicFilterMergePolicy,
) {
    let mut policies = cfg
        .get_extension::<DynamicFilterMergePolicies>()
        .map(|v| v.as_ref().clone())
        .unwrap_or_default();
    policies.0.insert(TypeId::of::<T>(), policy);
    cfg.set_extension(Arc::new(policies));
}

/// Classifies how updates from multiple tasks producing a dynamic filter from `node`
/// can be merged.
///
/// - Any custom policy registered via
///   [`crate::DistributedExt::with_distributed_dynamic_filter_merge_policy`] takes precedence.
/// - `CollectLeft` joins broadcast an equivalent build side to every producer task, so
///   the first completed filter can be forwarded directly.
/// - TopK (`SortExec`) and MIN/MAX (`AggregateExec`) bounds are independently sound and
///   monotonic, so updates from all tasks can be intersected incrementally.
/// - Any remaining producer (such as partitioned joins) must wait for all producers to
///   complete and union their predicates.
pub(crate) fn dynamic_filter_merge_policy(
    node: &dyn ExecutionPlan,
    cfg: &SessionConfig,
) -> DynamicFilterMergePolicy {
    if let Some(policies) = cfg.get_extension::<DynamicFilterMergePolicies>() {
        let type_id = match node.downcast_delegate() {
            Some(delegate) => delegate.type_id(),
            None => node.type_id(),
        };
        if let Some(&policy) = policies.0.get(&type_id) {
            return policy;
        }
    }
    if node
        .downcast_ref::<HashJoinExec>()
        .is_some_and(|join| matches!(join.partition_mode(), PartitionMode::CollectLeft))
    {
        DynamicFilterMergePolicy::ForwardFirstComplete
    } else if node.is::<SortExec>() || node.is::<AggregateExec>() {
        DynamicFilterMergePolicy::IntersectOnUpdate
    } else {
        DynamicFilterMergePolicy::UnionWhenAllComplete
    }
}

/// A dynamic filter produced by an [`ExecutionPlan`].
#[derive(Clone)]
pub(crate) struct DiscoveredDynamicFilterProducer {
    pub(crate) id: u64,
    pub(crate) expression: Arc<dyn PhysicalExpr>,
    pub(crate) input_schema: SchemaRef,
}

/// A dynamic-filter consumer discovered in an execution plan.
#[derive(Clone)]
pub(crate) struct DiscoveredDynamicFilter {
    pub(crate) id: u64,
    pub(crate) expression: Arc<DynamicFilterPhysicalExpr>,
}

/// Finds dynamic-filter consumers in `plan`, deduplicated and ordered by expression ID.
pub(crate) fn discover_dynamic_filter_consumers(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<DiscoveredDynamicFilter>> {
    let mut consumers = HashMap::new();

    plan.apply(|node| {
        let produced_ids: HashSet<_> = node
            .dynamic_expressions_produced()
            .into_iter()
            .map(|produced| {
                let Some(id) = produced.expression_id() else {
                    return internal_err!(
                        "{}::dynamic_expressions_produced returned an expression without an expression ID",
                        node.name()
                    );
                };
                Ok(id)
            })
            .collect::<Result<_>>()?;

        node.apply_expressions(&mut |root| {
            root.apply(|expression| {
                let expression = Arc::clone(expression);
                let Ok(expression) = Arc::downcast::<DynamicFilterPhysicalExpr>(expression) else {
                    return Ok(TreeNodeRecursion::Continue);
                };

                let Some(id) = expression.expression_id() else {
                    return internal_err!(
                        "DynamicFilterPhysicalExpr did not have an expression ID"
                    );
                };
                if !produced_ids.contains(&id) {
                    consumers
                        .entry(id)
                        .or_insert_with(|| DiscoveredDynamicFilter { id, expression });
                }

                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;

    let mut consumers: Vec<_> = consumers.into_values().collect();
    consumers.sort_unstable_by_key(|consumer| consumer.id);
    Ok(consumers)
}

/// Finds dynamic-filter producers in `plan`, deduplicated and ordered by expression ID.
pub(crate) fn discover_dynamic_filter_producers(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<DiscoveredDynamicFilterProducer>> {
    let mut producers = HashMap::new();
    plan.apply(|node| {
        for expression in node.dynamic_expressions_produced() {
            if expression
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .is_none()
            {
                continue;
            }
            let Some(id) = expression.expression_id() else {
                return internal_err!("DynamicFilterPhysicalExpr did not have an expression ID");
            };
            let input_schema = dynamic_filter_producer_schema(node.as_ref())?;
            producers
                .entry(id)
                .or_insert(DiscoveredDynamicFilterProducer {
                    id,
                    expression,
                    input_schema,
                });
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let mut producers: Vec<_> = producers.into_values().collect();
    producers.sort_unstable_by_key(|producer| producer.id);
    Ok(producers)
}

/// Schema referenced by a producer's predicates, before any consumer remapping.
pub(crate) fn dynamic_filter_producer_schema(plan: &dyn ExecutionPlan) -> Result<SchemaRef> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return Ok(join.right().schema());
    }
    match plan.children().as_slice() {
        [input] => Ok(input.schema()),
        [] => Ok(plan.schema()),
        _ => internal_err!(
            "cannot determine dynamic filter producer schema for {}",
            plan.name()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::localhost::start_localhost_context;
    use crate::test_utils::parquet::register_parquet_tables;
    use crate::{
        DefaultSessionBuilder, DistributedExt, RouteTaskEvent, RouteTaskEventResponse,
        RouteTaskHandler, assert_snapshot,
    };
    use async_trait::async_trait;
    use datafusion::physical_plan::collect;
    use itertools::Itertools;
    use std::collections::BTreeSet;
    use std::fmt::Write;
    use tokio::sync::Mutex;

    #[tokio::test]
    async fn discovers_dynamic_filters_in_sql_plan() -> Result<()> {
        let display = display_query(
            r#"
                    SELECT COUNT(*)
                    FROM (
                        SELECT DISTINCT "RainToday" AS key
                        FROM weather
                    ) build
                    JOIN weather probe ON build.key = probe."RainToday"
                    JOIN (
                        SELECT DISTINCT "RainTomorrow" AS key
                        FROM weather
                    ) other_build ON other_build.key = probe."RainTomorrow"
                    WHERE probe."MinTemp" > 0
                "#,
        )
        .await?;
        assert_snapshot!(display, @r"
        Stage 5
          AggregateExec
            HashJoinExec producers=[1]
              NetworkShuffleExec
              AggregateExec
                NetworkShuffleExec
        Stage 4
          RepartitionExec
            AggregateExec
              DataSourceExec consumers=[1]
        Stage 3
          RepartitionExec
            HashJoinExec producers=[2]
              NetworkShuffleExec
              AggregateExec
                NetworkShuffleExec
        Stage 2
          RepartitionExec
            AggregateExec
              DataSourceExec consumers=[2]
        Stage 1
          RepartitionExec
            FilterExec
              DataSourceExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn discovers_consumers_across_two_shuffles() -> Result<()> {
        let display = display_query(
            r#"
                SELECT COUNT(*)
                FROM (
                    SELECT DISTINCT "RainToday" AS key
                    FROM weather
                ) build
                JOIN (
                    SELECT "RainTomorrow" AS key, SUM(n) AS total
                    FROM (
                        SELECT "RainTomorrow", "RainToday", COUNT(*) AS n
                        FROM weather
                        GROUP BY "RainTomorrow", "RainToday"
                    ) grouped
                    GROUP BY "RainTomorrow"
                ) probe ON build.key = probe.key
            "#,
        )
        .await?;
        assert_snapshot!(display, @r"
        Stage 4
          AggregateExec
            HashJoinExec producers=[1]
              AggregateExec
                NetworkShuffleExec
              ProjectionExec
                AggregateExec
                  NetworkShuffleExec
        Stage 3
          RepartitionExec
            AggregateExec
              ProjectionExec
                AggregateExec
                  NetworkShuffleExec
        Stage 2
          RepartitionExec
            AggregateExec
              DataSourceExec consumers=[1]
        Stage 1
          RepartitionExec
            AggregateExec
              DataSourceExec
        ");
        Ok(())
    }

    async fn display_query(sql: &str) -> Result<String> {
        let captured_plans = CapturePlans::default();
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let ctx = ctx
            .with_distributed_broadcast_joins(false)?
            .with_distributed_remote_dynamic_filters(true)?
            .with_distributed_route_task_handler(captured_plans.clone());
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let optimizer = &mut state.config_mut().options_mut().optimizer;
            optimizer.hash_join_single_partition_threshold = 0;
            optimizer.hash_join_single_partition_threshold_rows = 0;
        }
        register_parquet_tables(&ctx).await?;
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        collect(plan, ctx.task_ctx()).await?;
        let captured_plans = captured_plans.0.lock().await;
        display_dynamic_filter_discovery(&captured_plans)
    }

    /// Captures the first task of each stage for displaying purposes.
    #[derive(Clone, Default)]
    struct CapturePlans(Arc<Mutex<HashMap<usize, Arc<dyn ExecutionPlan>>>>);

    #[async_trait]
    impl RouteTaskHandler for CapturePlans {
        async fn handle(
            &self,
            event: RouteTaskEvent<'_>,
        ) -> Option<Result<RouteTaskEventResponse>> {
            if event.task_key.task_number == 0 {
                self.0.lock().await.insert(
                    event.task_key.stage_id,
                    Arc::clone(event.task_specialized_plan),
                );
            }
            None
        }
    }

    /// Map random dynamic filter expression ids to monotonic numbers 1, 2, 3...
    /// for stable snapshots.
    #[derive(Default)]
    struct IdNormalizer(HashMap<u64, usize>);

    impl IdNormalizer {
        fn annotation(&mut self, name: &str, ids: BTreeSet<u64>) -> Option<String> {
            (!ids.is_empty()).then(|| {
                let ids = ids
                    .into_iter()
                    .map(|id| {
                        let next = self.0.len() + 1;
                        self.0.entry(id).or_insert(next).to_string()
                    })
                    .join(", ");
                format!("{name}=[{ids}]")
            })
        }
    }

    struct DynamicFilterIds {
        consumers: BTreeSet<u64>,
        producers: BTreeSet<u64>,
    }

    fn dynamic_filter_annotations(
        node: &dyn ExecutionPlan,
        discovered: &DynamicFilterIds,
        normalizer: &mut IdNormalizer,
    ) -> Result<String> {
        let producers = node
            .dynamic_expressions_produced()
            .iter()
            .filter_map(dynamic_filter_id)
            .filter(|id| discovered.producers.contains(id))
            .collect::<BTreeSet<_>>();
        let mut consumers = BTreeSet::new();
        node.apply_expressions(&mut |root| {
            root.apply(|expression| {
                if let Some(id) = dynamic_filter_id(expression)
                    && discovered.consumers.contains(&id)
                    && !producers.contains(&id)
                {
                    consumers.insert(id);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;

        let annotations = [("consumers", consumers), ("producers", producers)]
            .into_iter()
            .filter_map(|(name, ids)| normalizer.annotation(name, ids))
            .join(" ");
        Ok(if annotations.is_empty() {
            String::new()
        } else {
            format!(" {annotations}")
        })
    }

    fn dynamic_filter_id(expression: &Arc<dyn PhysicalExpr>) -> Option<u64> {
        expression.downcast_ref::<DynamicFilterPhysicalExpr>()?;
        Some(
            expression
                .expression_id()
                .expect("dynamic filters always have an expression ID"),
        )
    }

    fn display_dynamic_filter_discovery(
        plans: &HashMap<usize, Arc<dyn ExecutionPlan>>,
    ) -> Result<String> {
        fn render(
            node: &dyn ExecutionPlan,
            depth: usize,
            discovered: &DynamicFilterIds,
            normalizer: &mut IdNormalizer,
            output: &mut String,
        ) -> Result<()> {
            writeln!(
                output,
                "{}{}{}",
                "  ".repeat(depth),
                node.name(),
                dynamic_filter_annotations(node, discovered, normalizer)?,
            )
            .expect("writing to String cannot fail");
            for child in node.children() {
                render(child.as_ref(), depth + 1, discovered, normalizer, output)?;
            }
            Ok(())
        }

        let mut output = String::new();
        let mut normalizer = IdNormalizer::default();
        for stage_id in plans.keys().sorted().rev() {
            let plan = &plans[stage_id];
            writeln!(output, "Stage {stage_id}").expect("writing to String cannot fail");
            let consumers = discover_dynamic_filter_consumers(plan)?;
            let discovered = DynamicFilterIds {
                consumers: consumers.into_iter().map(|consumer| consumer.id).collect(),
                producers: discover_dynamic_filter_producers(plan)?
                    .into_iter()
                    .map(|producer| producer.id)
                    .collect(),
            };
            render(plan.as_ref(), 1, &discovered, &mut normalizer, &mut output)?;
        }
        Ok(output)
    }
}
