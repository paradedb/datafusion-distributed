use crate::MaybeEncoded;
use crate::codec::{decode_physical_expr, encode_physical_expr, roundtrip_pb};
use crate::dynamic_filtering::{
    DiscoveredDynamicFilterProducer, DynamicFilterMergePolicy, discover_dynamic_filter_consumers,
    dynamic_filter_merge_policy,
};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{HashSet, Result, ScalarValue, internal_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use std::sync::Arc;

/// Applies a `source` dynamic filter expression to a `target` dynamic filter expression.
///
/// Copies the predicate in its original producer column space and its completion state,
/// preserving the target consumer's column mapping. Using `source.current()` instead would
/// apply the source consumer's mapping before the target's mapping.
pub(crate) fn apply_dynamic_filter_update(
    target: &Arc<DynamicFilterPhysicalExpr>,
    source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
    source_schema: &Schema,
    task_ctx: &TaskContext,
) -> Result<()> {
    let source = decode_dynamic_filter_update(source, source_schema, task_ctx)?;
    target.update_from(source.as_ref())
}

fn decode_dynamic_filter_update(
    source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
    source_schema: &Schema,
    task_ctx: &TaskContext,
) -> Result<Arc<DynamicFilterPhysicalExpr>> {
    let source = match source {
        MaybeEncoded::Decoded(source) => Arc::clone(source),
        MaybeEncoded::Encoded(_) => {
            decode_physical_expr(&source.to_proto(task_ctx)?, source_schema, task_ctx)?
        }
    };
    Arc::downcast::<DynamicFilterPhysicalExpr>(source).map_err(|_| {
        datafusion::common::internal_datafusion_err!("expected a dynamic filter update")
    })
}

/// For each dynamic filter ID in `remote_producer_ids` that is both produced by an
/// [`DynamicFilterMergePolicy::IntersectOnUpdate`] operator (`SortExec` or `AggregateExec`)
/// and consumed within `plan`, detaches the producer's [`DynamicFilterPhysicalExpr`] from
/// the consumer's in-memory state while preserving its `expression_id`.
///
/// Without detaching, applying a coordinator-merged update onto the shared consumer filter
/// would also mutate the producer's filter: the worker's producer stream would echo merged
/// filters back to the coordinator in a loop, and local producer writes would clobber
/// tighter bounds received from sibling tasks (and vice versa).
///
/// Returns the rewritten plan and the set of dynamic filter IDs that were detached and must
/// therefore be combined through [`CombinedDynamicFilter`].
pub(crate) fn isolate_intersect_dual_role_producers(
    plan: Arc<dyn ExecutionPlan>,
    remote_producer_ids: &HashSet<u64>,
    task_ctx: &Arc<TaskContext>,
) -> Result<(Arc<dyn ExecutionPlan>, HashSet<u64>)> {
    if remote_producer_ids.is_empty() {
        return Ok((plan, HashSet::new()));
    }
    let consumer_ids: HashSet<u64> = discover_dynamic_filter_consumers(&plan)?
        .into_iter()
        .map(|consumer| consumer.id)
        .collect();
    let candidate_ids: HashSet<u64> = remote_producer_ids
        .intersection(&consumer_ids)
        .copied()
        .collect();
    if candidate_ids.is_empty() {
        return Ok((plan, HashSet::new()));
    }

    let mut isolated_ids = HashSet::new();
    let transformed = plan.transform_up(|node| {
        if dynamic_filter_merge_policy(node.as_ref(), task_ctx.session_config())
            != DynamicFilterMergePolicy::IntersectOnUpdate
        {
            return Ok(Transformed::no(node));
        }

        let matching_ids: Vec<u64> = node
            .dynamic_expressions_produced()
            .into_iter()
            .filter_map(|expr| {
                expr.downcast_ref::<DynamicFilterPhysicalExpr>()?;
                let id = expr.expression_id()?;
                candidate_ids.contains(&id).then_some(id)
            })
            .collect();
        if matching_ids.is_empty() {
            return Ok(Transformed::no(node));
        }

        let children = node.children();
        if children.len() != 1 {
            return internal_err!(
                "expected single-child IntersectOnUpdate producer {}, found {} children",
                node.name(),
                children.len()
            );
        }
        let input = Arc::clone(children[0]);
        let placeholder = Arc::new(
            EmptyExec::new(input.schema())
                .with_partitions(input.output_partitioning().partition_count()),
        ) as Arc<dyn ExecutionPlan>;

        // Round-trip only this operator so it gets an independent `DynamicFilterPhysicalExpr`
        // with the same `expression_id` while all consumers in `input` keep sharing their own.
        let with_placeholder = node.replace_children(
            vec![placeholder],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )?;
        let isolated = roundtrip_pb(with_placeholder, task_ctx)?;
        let isolated = isolated.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;

        isolated_ids.extend(matching_ids);
        Ok(Transformed::yes(isolated))
    })?;

    Ok((transformed.data, isolated_ids))
}

/// Combines task-local producer updates with coordinator-merged updates from sibling tasks
/// for a single [`DynamicFilterMergePolicy::IntersectOnUpdate`] dynamic filter whose producer
/// was detached from its local consumers via [`isolate_intersect_dual_role_producers`].
///
/// Local updates take effect immediately without waiting for a coordinator round-trip, and
/// remote updates are intersected with the latest local predicate so neither source can
/// overwrite a tighter bound from the other.
pub(crate) struct CombinedDynamicFilter {
    consumer: Arc<DynamicFilterPhysicalExpr>,
    /// Un-remapped filter with the same `expression_id` as `consumer`. Writing the combined
    /// predicate to `staging` and calling `consumer.update_from(&staging)` updates
    /// `consumer`'s shared inner predicate in producer column space without mutating any
    /// consumer's `remapped_children`.
    staging: Arc<DynamicFilterPhysicalExpr>,
    local: Option<Arc<dyn PhysicalExpr>>,
    remote: Option<Arc<dyn PhysicalExpr>>,
    remote_complete: bool,
}

impl CombinedDynamicFilter {
    pub(crate) fn try_new(
        consumer: Arc<DynamicFilterPhysicalExpr>,
        producer: &DiscoveredDynamicFilterProducer,
        task_ctx: &TaskContext,
    ) -> Result<Self> {
        let proto = encode_physical_expr(&producer.expression, task_ctx)?;
        let staging = decode_physical_expr(&proto, producer.input_schema.as_ref(), task_ctx)?;
        let staging = Arc::downcast::<DynamicFilterPhysicalExpr>(staging).map_err(|_| {
            datafusion::common::internal_datafusion_err!(
                "expected decoded producer expression to be a DynamicFilterPhysicalExpr"
            )
        })?;
        Ok(Self {
            consumer,
            staging,
            local: None,
            remote: None,
            remote_complete: false,
        })
    }

    pub(crate) fn apply_local(&mut self, local_expr: Arc<dyn PhysicalExpr>) -> Result<()> {
        if self.remote_complete || is_lit_true(&local_expr) {
            return Ok(());
        }
        if self
            .local
            .as_ref()
            .is_some_and(|prev| prev.as_ref() == local_expr.as_ref())
        {
            return Ok(());
        }
        self.local = Some(local_expr);
        self.publish()
    }

    pub(crate) fn apply_remote(
        &mut self,
        source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
        source_schema: &Schema,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        if self.remote_complete {
            return Ok(());
        }
        let decoded = decode_dynamic_filter_update(source, source_schema, task_ctx)?;
        let remote_expr = decoded.current()?;
        let is_complete = decoded.is_complete();

        let mut changed = false;
        if !is_lit_true(&remote_expr)
            && self
                .remote
                .as_ref()
                .is_none_or(|prev| prev.as_ref() != remote_expr.as_ref())
        {
            self.remote = Some(remote_expr);
            changed = true;
        }
        if is_complete {
            self.remote_complete = true;
            changed = true;
        }
        if !changed {
            return Ok(());
        }
        self.publish()
    }

    fn publish(&mut self) -> Result<()> {
        if self.remote_complete {
            // Once the coordinator marks the merged filter complete, every producer (including
            // this task's local producer) has already reported its final bound into `remote`.
            if let Some(expr) = self.remote.clone().or_else(|| self.local.clone()) {
                self.staging.update(expr)?;
            }
            self.staging.mark_complete();
            return self.consumer.update_from(self.staging.as_ref());
        }

        let Some(combined) = combine_intersect(self.local.as_ref(), self.remote.as_ref()) else {
            return Ok(());
        };
        self.staging.update(combined)?;
        self.consumer.update_from(self.staging.as_ref())
    }
}

fn is_lit_true(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|lit| matches!(lit.value(), ScalarValue::Boolean(Some(true))))
}

fn combine_intersect(
    local: Option<&Arc<dyn PhysicalExpr>>,
    remote: Option<&Arc<dyn PhysicalExpr>>,
) -> Option<Arc<dyn PhysicalExpr>> {
    match (local, remote) {
        (None, None) => None,
        (Some(local), None) => Some(Arc::clone(local)),
        (None, Some(remote)) => Some(Arc::clone(remote)),
        (Some(local), Some(remote)) => {
            if expr_contains_conjunct(remote, local) {
                Some(Arc::clone(remote))
            } else {
                Some(Arc::new(BinaryExpr::new(
                    Arc::clone(local),
                    Operator::And,
                    Arc::clone(remote),
                )))
            }
        }
    }
}

fn expr_contains_conjunct(
    haystack: &Arc<dyn PhysicalExpr>,
    needle: &Arc<dyn PhysicalExpr>,
) -> bool {
    if haystack.as_ref() == needle.as_ref() {
        return true;
    }
    if let Some(binary) = haystack.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::And
    {
        return expr_contains_conjunct(binary.left(), needle)
            || expr_contains_conjunct(binary.right(), needle);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::prelude::SessionContext;

    fn gt(col: Arc<dyn PhysicalExpr>, value: i32) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(col, Operator::Gt, lit(value)))
    }

    #[test]
    fn combined_dynamic_filter_preserves_remappings_and_intersects_bounds() -> Result<()> {
        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let prod_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("x", 0));

        let base_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&prod_col)],
            lit(true),
        ));
        let expr_id = base_filter.expression_id().unwrap();

        // Two consumers sharing `base_filter`'s inner state with distinct column remappings.
        let consumer_a = Arc::downcast::<DynamicFilterPhysicalExpr>(
            Arc::clone(&base_filter).with_new_children(vec![Arc::new(Column::new("a", 2))])?,
        )
        .unwrap();
        let consumer_b = Arc::downcast::<DynamicFilterPhysicalExpr>(
            Arc::clone(&base_filter).with_new_children(vec![Arc::new(Column::new("b", 5))])?,
        )
        .unwrap();

        let producer_expr = decode_physical_expr(
            &encode_physical_expr(
                &(Arc::clone(&base_filter) as Arc<dyn PhysicalExpr>),
                &task_ctx,
            )?,
            &schema,
            &task_ctx,
        )?;
        let producer = DiscoveredDynamicFilterProducer {
            id: expr_id,
            expression: producer_expr,
            input_schema: Arc::clone(&schema),
        };

        let mut combined =
            CombinedDynamicFilter::try_new(Arc::clone(&consumer_a), &producer, &task_ctx)?;

        // 1. Local-only update applies immediately and preserves both consumers' remappings.
        combined.apply_local(gt(Arc::clone(&prod_col), 10))?;
        assert_eq!(consumer_a.current()?.to_string(), "a@2 > 10");
        assert_eq!(consumer_b.current()?.to_string(), "b@5 > 10");

        // 2. Remote update from a peer intersects with local bound.
        let make_remote = |expr: Arc<dyn PhysicalExpr>,
                           complete: bool|
         -> Result<MaybeEncoded<Arc<dyn PhysicalExpr>>> {
            let proto = encode_physical_expr(&producer.expression, &task_ctx)?;
            let remote = Arc::downcast::<DynamicFilterPhysicalExpr>(decode_physical_expr(
                &proto, &schema, &task_ctx,
            )?)
            .unwrap();
            remote.update(expr)?;
            if complete {
                remote.mark_complete();
            }
            Ok(MaybeEncoded::Decoded(remote as Arc<dyn PhysicalExpr>))
        };

        combined.apply_remote(
            &make_remote(gt(Arc::clone(&prod_col), 20), false)?,
            &schema,
            &task_ctx,
        )?;
        assert_eq!(consumer_a.current()?.to_string(), "a@2 > 10 AND a@2 > 20");
        assert_eq!(consumer_b.current()?.to_string(), "b@5 > 10 AND b@5 > 20");

        // 3. Remote update that already includes local conjunct does not duplicate local.
        let merged_10_20: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            gt(Arc::clone(&prod_col), 10),
            Operator::And,
            gt(Arc::clone(&prod_col), 20),
        ));
        combined.apply_remote(&make_remote(merged_10_20, false)?, &schema, &task_ctx)?;
        assert_eq!(consumer_a.current()?.to_string(), "a@2 > 10 AND a@2 > 20");

        // 4. Tighter local update is kept alongside remote bound without waiting for coordinator.
        combined.apply_local(gt(Arc::clone(&prod_col), 30))?;
        assert_eq!(
            consumer_a.current()?.to_string(),
            "a@2 > 30 AND a@2 > 10 AND a@2 > 20"
        );

        // 5. Final complete remote update marks consumer complete and collapses to merged bound.
        let final_merged: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            gt(Arc::clone(&prod_col), 30),
            Operator::And,
            gt(Arc::clone(&prod_col), 20),
        ));
        combined.apply_remote(&make_remote(final_merged, true)?, &schema, &task_ctx)?;
        assert!(consumer_a.is_complete());
        assert!(consumer_b.is_complete());
        assert_eq!(consumer_a.current()?.to_string(), "a@2 > 30 AND a@2 > 20");
        assert_eq!(consumer_b.current()?.to_string(), "b@5 > 30 AND b@5 > 20");

        // 6. Late local update after completion is ignored.
        combined.apply_local(gt(Arc::clone(&prod_col), 40))?;
        assert_eq!(consumer_a.current()?.to_string(), "a@2 > 30 AND a@2 > 20");
        Ok(())
    }
}
