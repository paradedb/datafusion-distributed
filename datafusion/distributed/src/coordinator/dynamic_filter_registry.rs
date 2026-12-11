use crate::dynamic_filtering::{
    DynamicFilterMergePolicy, discover_dynamic_filter_consumers, dynamic_filter_merge_policy,
    dynamic_filter_producer_schema,
};
use crate::{
    ApplyDynamicFilter, CoordinatorToWorkerMsg, MaybeEncoded, ProducedDynamicFilter, TaskKey,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{HashMap, HashSet, Result, exec_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::execution::config::SessionConfig;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr_common::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::Count;
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::{
    PhysicalBinaryExprNode, PhysicalDynamicFilterNode, PhysicalExprNode,
};
use prost::Message;
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct PlannedDynamicFilter {
    // Producer and consumer tasks for a dynamic filter.
    //
    // Note that it is not guaranteed that every task within a stage produces / consumes dynamic filters. For
    // example, a distributed union may prevent a dynamic filter from appearing in all tasks. So, we
    // store task keys rather than stage ids.
    //
    /// Registered producers and their latest accepted snapshots, if any.
    pub(super) producers: HashMap<TaskKey, Option<PhysicalDynamicFilterNode>>,
    pub(super) consumer_tasks: HashSet<TaskKey>,

    /// Populated upon task registration when a producer is found.
    ///
    /// The behavior to take when an update arrives from a producer.
    merge_mode: Option<DynamicFilterMergePolicy>,
    /// Schema of the original producer arguments, shared by all producer tasks.
    pub(super) producer_schema: Option<SchemaRef>,

    /// Populated when an update is ready to be sent to consumers.
    ///
    /// Full dynamic filter containing the merged predicate and its completion state.
    pub(super) merged: Option<PhysicalDynamicFilterNode>,
    /// Immutable snapshot shared by local and remote delivery, encoded once per change.
    merged_bytes: Option<Vec<u8>>,
}

#[derive(Default)]
pub(super) struct DynamicFilterRegistryState {
    pub(super) filters: HashMap<u64, PlannedDynamicFilter>,
    /// Track which stages have registered all of their tasks.
    pub(super) sealed_stages: HashSet<usize>,
    task_senders: HashMap<TaskKey, UnboundedSender<CoordinatorToWorkerMsg>>,
    delivered: HashSet<(u64, TaskKey)>,
}

/// Query-scoped hub for distributed dynamic filtering.
///
/// It stores the locations of dynamic filters and their runtime state. Informs the coordinator
/// - where dynamic filter updates are coming from
/// - how/if dynamic filter updates should be merged
/// - where dynamic filter updates should be forwarded
pub(crate) struct DynamicFilterRegistry {
    pub(super) state: Mutex<DynamicFilterRegistryState>,
    dynamic_filter_updates_received: Count,
    query_finished: CancellationToken,
}

impl DynamicFilterRegistry {
    pub(crate) fn new(
        metrics: &ExecutionPlanMetricsSet,
        query_finished: CancellationToken,
    ) -> Self {
        Self {
            state: Mutex::new(DynamicFilterRegistryState::default()),
            dynamic_filter_updates_received: MetricBuilder::new(metrics)
                .global_counter("dynamic_filter_updates_received"),
            query_finished,
        }
    }

    pub(crate) fn record_update_received(&self) {
        self.dynamic_filter_updates_received.add(1);
    }

    /// Registers a task's dynamic filter producers and consumers.
    ///
    /// Call this for every task in a stage before calling [`Self::remote_producer_ids`] so that
    /// sibling tasks in the same stage can discover each other's consumers for
    /// [`DynamicFilterMergePolicy::IntersectOnUpdate`] filters.
    pub(crate) fn register_task(
        &self,
        task_specialized_plan: &Arc<dyn ExecutionPlan>,
        task_key: TaskKey,
        session_config: &SessionConfig,
    ) -> Result<()> {
        let mut producers = vec![];

        task_specialized_plan.apply(|node| {
            let merge_mode = dynamic_filter_merge_policy(node.as_ref(), session_config);
            let produced_ids: HashSet<_> = node
                .dynamic_expressions_produced()
                .into_iter()
                .filter_map(|expression| {
                    expression
                        .downcast_ref::<DynamicFilterPhysicalExpr>()
                        .map(|_| expression.expression_id())
                })
                .map(|id| match id {
                    Some(id) => Ok(id),
                    None => {
                        internal_err!("DynamicFilterPhysicalExpr did not have an expression ID")
                    }
                })
                .collect::<Result<_>>()?;
            if !produced_ids.is_empty() {
                let schema = dynamic_filter_producer_schema(node.as_ref())?;
                producers.extend(
                    produced_ids
                        .iter()
                        .map(|id| (*id, merge_mode, Arc::clone(&schema))),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let consumers = discover_dynamic_filter_consumers(task_specialized_plan)?;

        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        for (id, merge_mode, producer_schema) in producers {
            let filter = state.filters.entry(id).or_default();
            if let Some(existing) = &filter.producer_schema
                && existing != &producer_schema
            {
                return internal_err!("Dynamic filter {id} has conflicting producer schemas");
            }
            filter.producer_schema.get_or_insert(producer_schema);
            filter.merge_mode = Some(match filter.merge_mode {
                Some(existing) if existing != merge_mode => {
                    return internal_err!(
                        "Dynamic filter {id} has conflicting merge modes: \
                         {existing:?} and {merge_mode:?}"
                    );
                }
                Some(existing) => existing,
                None => merge_mode,
            });
            filter.producers.entry(task_key).or_insert(None);
        }
        for consumer in consumers {
            state
                .filters
                .entry(consumer.id)
                .or_default()
                .consumer_tasks
                .insert(task_key);
        }
        Ok(())
    }

    /// Returns the dynamic filter producer IDs that `task_key` should stream to the coordinator.
    ///
    /// Input stages and all sibling tasks of `task_key.stage_id` must already be registered via
    /// [`Self::register_task`].
    ///
    /// - For [`DynamicFilterMergePolicy::IntersectOnUpdate`] (TopK and MIN/MAX), any consumer in
    ///   another task (including sibling tasks in the same stage) benefits from intersected bounds.
    /// - For other merge policies (`CollectLeft` and `Partitioned` joins), consumers in the same
    ///   stage already receive their complete task-local filter directly from their local producer.
    pub(crate) fn remote_producer_ids(&self, task_key: TaskKey) -> Vec<u64> {
        let state = self.state.lock().expect("dynamic filter registry poisoned");
        let mut remote_producer_ids = vec![];
        for (&id, filter) in &state.filters {
            if !filter.producers.contains_key(&task_key) {
                continue;
            }
            let has_remote_consumer = match filter.merge_mode {
                Some(DynamicFilterMergePolicy::IntersectOnUpdate) => filter
                    .consumer_tasks
                    .iter()
                    .any(|consumer| *consumer != task_key),
                Some(
                    DynamicFilterMergePolicy::ForwardFirstComplete
                    | DynamicFilterMergePolicy::UnionWhenAllComplete,
                )
                | None => filter
                    .consumer_tasks
                    .iter()
                    .any(|consumer| consumer.stage_id != task_key.stage_id),
            };
            if has_remote_consumer {
                remote_producer_ids.push(id);
            }
        }
        remote_producer_ids.sort_unstable();
        remote_producer_ids
    }

    pub(crate) fn register_sender(
        &self,
        task_key: TaskKey,
        sender: UnboundedSender<CoordinatorToWorkerMsg>,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        state.task_senders.insert(task_key, sender);
        state.delivered.retain(|(_, task)| *task != task_key);
        let ids = state.filters.keys().copied().collect::<Vec<_>>();
        for id in ids {
            self.dispatch(&mut state, id)?;
        }
        Ok(())
    }

    /// Mark that a stage has registered all of its tasks.
    pub(crate) fn seal_stage(&self, stage_id: usize) -> Result<()> {
        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        state.sealed_stages.insert(stage_id);
        let ids = state.filters.keys().copied().collect::<Vec<_>>();
        for id in ids {
            if Self::merge(&mut state, id) {
                self.dispatch(&mut state, id)?;
            }
        }
        Ok(())
    }

    /// Records a producer's latest dynamic-filter update and recomputes the merged filter.
    pub(crate) fn record_dynamic_filter_update(
        &self,
        task_key: TaskKey,
        report: ProducedDynamicFilter,
        task_ctx: &TaskContext,
    ) -> Result<()> {
        self.record_update_received();
        let expression = report.expression.to_proto(task_ctx)?;
        if expression.expr_id != Some(report.expression_id) {
            return exec_err!(
                "Dynamic filter {} from task {task_key:?} has mismatched expression ID {:?}",
                report.expression_id,
                expression.expr_id
            );
        }
        let Some(ExprType::DynamicFilter(dynamic_filter)) = expression.expr_type else {
            return exec_err!(
                "Expected dynamic filter expression for filter {} from task {task_key:?}",
                report.expression_id
            );
        };
        if dynamic_filter.inner_expr.is_none() {
            return exec_err!(
                "Missing inner expression for dynamic filter {} from task {task_key:?}",
                report.expression_id
            );
        }

        let mut state = self.state.lock().expect("dynamic filter registry poisoned");
        let Some(filter) = state.filters.get_mut(&report.expression_id) else {
            return exec_err!(
                "Received update for unregistered dynamic filter {} from task {task_key:?}",
                report.expression_id
            );
        };
        let Some(previous) = filter.producers.get_mut(&task_key) else {
            return exec_err!(
                "Task {task_key:?} is not a registered producer of dynamic filter {}",
                report.expression_id
            );
        };
        if (filter.merge_mode != Some(DynamicFilterMergePolicy::IntersectOnUpdate)
            && !dynamic_filter.is_complete)
            || previous
                .as_ref()
                .is_some_and(|previous| previous.is_complete || previous == dynamic_filter.as_ref())
        {
            return Ok(());
        }
        *previous = Some(*dynamic_filter);
        if Self::merge(&mut state, report.expression_id) {
            self.dispatch(&mut state, report.expression_id)?;
        }
        Ok(())
    }

    /// Merges partial dynamic filters together for the provided dynamic filter
    /// id only if there are enough updates present.
    fn merge(state: &mut DynamicFilterRegistryState, id: u64) -> bool {
        let Some(filter) = state.filters.get_mut(&id) else {
            return false;
        };
        let previous = filter.merged.as_ref();
        if previous.is_some_and(|filter| filter.is_complete) {
            return false;
        }
        let Some(mode) = filter.merge_mode else {
            return false;
        };
        let all_complete = !filter.producers.is_empty()
            && filter.producers.iter().all(|(task, report)| {
                state.sealed_stages.contains(&task.stage_id)
                    && report.as_ref().is_some_and(|report| report.is_complete)
            });
        if mode == DynamicFilterMergePolicy::UnionWhenAllComplete && !all_complete {
            return false;
        }

        let mut reports: Vec<_> = filter
            .producers
            .iter()
            .filter_map(|(task, report)| report.as_ref().map(|report| (task, report)))
            .collect();
        reports.sort_unstable_by_key(|(key, _)| (key.stage_id, key.task_number));
        if mode == DynamicFilterMergePolicy::ForwardFirstComplete {
            reports.truncate(1);
        }
        let Some((_, template)) = reports.first() else {
            return false;
        };
        let is_complete = mode == DynamicFilterMergePolicy::ForwardFirstComplete || all_complete;
        let predicates: Vec<_> = reports
            .iter()
            .filter_map(|(_, report)| report.inner_expr.as_deref().cloned())
            .collect();
        let predicates = if mode == DynamicFilterMergePolicy::IntersectOnUpdate {
            let non_trivial: Vec<_> = predicates
                .iter()
                .filter(|expr| !is_proto_lit_true(expr))
                .cloned()
                .collect();
            if non_trivial.is_empty() {
                predicates.into_iter().take(1).collect()
            } else {
                non_trivial
            }
        } else {
            predicates
        };
        let inner_expr = merge_predicates(predicates, mode).map(Box::new);
        if previous.is_some_and(|previous| {
            previous.inner_expr == inner_expr && previous.is_complete == is_complete
        }) {
            return false;
        }
        let mut merged = (*template).clone();
        merged.inner_expr = inner_expr;
        merged.is_complete = is_complete;
        // Use a synthetic generation number for the merged filter. Each partial update has it's own generation
        // is not useful here.
        merged.generation = previous.map_or(0, |previous| previous.generation + 1);
        filter.merged_bytes = Some(
            PhysicalExprNode {
                expr_id: Some(id),
                expr_type: Some(ExprType::DynamicFilter(Box::new(merged.clone()))),
            }
            .encode_to_vec(),
        );
        filter.merged = Some(merged);
        state
            .delivered
            .retain(|(expression_id, _)| *expression_id != id);
        true
    }

    // Merge and enqueue under the same lock so successive snapshots cannot overtake each other.
    // Unbounded channel sends do not wait for the network or the receiving worker.
    fn dispatch(&self, state: &mut DynamicFilterRegistryState, id: u64) -> Result<()> {
        if self.query_finished.is_cancelled() {
            return Ok(());
        }
        let Some(filter) = state.filters.get(&id) else {
            return Ok(());
        };
        let Some(expression) = &filter.merged_bytes else {
            return Ok(());
        };
        let Some(producer_schema) = &filter.producer_schema else {
            return internal_err!(
                "Dynamic filter {id} has a merged predicate but no producer schema"
            );
        };
        // For `IntersectOnUpdate`, skip echoing a task's own bound back to itself when it is
        // the only producer that has reported a non-trivial predicate so far (unless the merged
        // filter is globally complete and needs to mark consumers complete).
        let is_intersect = filter.merge_mode == Some(DynamicFilterMergePolicy::IntersectOnUpdate);
        let merged_is_complete = filter
            .merged
            .as_ref()
            .is_some_and(|merged| merged.is_complete);
        let single_reporting_producer = (is_intersect && !merged_is_complete)
            .then(|| {
                let mut reporting = filter.producers.iter().filter_map(|(task, report)| {
                    let report = report.as_ref()?;
                    let inner = report.inner_expr.as_deref()?;
                    (!is_proto_lit_true(inner)).then_some(*task)
                });
                let first = reporting.next()?;
                reporting.next().is_none().then_some(first)
            })
            .flatten();

        for &task_key in &filter.consumer_tasks {
            if state.delivered.contains(&(id, task_key)) {
                continue;
            }
            if filter.producers.contains_key(&task_key) {
                // Non-intersecting producers (joins) already push their complete task-local
                // predicate directly to task-local consumers. For intersecting producers
                // (TopK, MIN/MAX), sibling tasks share bounds through the coordinator, so we
                // only skip echoing a task's sole uncompleted report back to itself.
                if !is_intersect || single_reporting_producer == Some(task_key) {
                    continue;
                }
            }
            let Some(sender) = state.task_senders.get(&task_key) else {
                continue;
            };
            let update = CoordinatorToWorkerMsg::ApplyDynamicFilter(Box::new(ApplyDynamicFilter {
                expression_id: id,
                expression: MaybeEncoded::Encoded(expression.clone()),
                producer_schema: Arc::clone(producer_schema),
            }));
            if sender.send(update).is_err() {
                // Closing the channel is expected only once query shutdown has started.
                if !self.query_finished.is_cancelled() {
                    return exec_err!(
                        "Failed to send dynamic filter {id} to task {task_key:?}: channel closed"
                    );
                }
                return Ok(());
            }
            state.delivered.insert((id, task_key));
        }
        Ok(())
    }
}

/// Merges [`PhysicalExprNode`] together. Merge behavior (ex. AND vs OR) is determined
/// by the provided [`DynamicFilterMergePolicy`].
fn merge_predicates(
    mut predicates: Vec<PhysicalExprNode>,
    mode: DynamicFilterMergePolicy,
) -> Option<PhysicalExprNode> {
    match predicates.len() {
        0 => None,
        1 => predicates.pop(),
        _ => Some(PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::BinaryExpr(Box::new(PhysicalBinaryExprNode {
                l: None,
                r: None,
                op: if mode == DynamicFilterMergePolicy::IntersectOnUpdate {
                    "And"
                } else {
                    "Or"
                }
                .to_owned(),
                operands: predicates,
                fail_on_overflow: false,
            }))),
        }),
    }
}

fn is_proto_lit_true(expr: &PhysicalExprNode) -> bool {
    static LIT_TRUE_SCALAR_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| {
        datafusion_proto::protobuf::ScalarValue::try_from(
            &datafusion::common::ScalarValue::Boolean(Some(true)),
        )
        .expect("encoding lit(true)")
        .encode_to_vec()
    });
    matches!(
        &expr.expr_type,
        Some(ExprType::Literal(scalar)) if scalar.encode_to_vec() == *LIT_TRUE_SCALAR_BYTES
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynamic_filtering::discover_dynamic_filter_producers;
    use crate::test_utils::plans::TestPlanBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::prelude::SessionContext;
    use tokio::sync::mpsc::unbounded_channel;
    use uuid::Uuid;

    #[tokio::test]
    async fn single_task_intersect_consumer_does_not_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        assert!(!discover_dynamic_filter_producers(&plan)?.is_empty());
        assert!(!discover_dynamic_filter_consumers(&plan)?.is_empty());
        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let only_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        registry.register_task(&plan, only_task, &SessionConfig::new())?;
        assert!(registry.remote_producer_ids(only_task).is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn multi_task_intersect_consumers_enable_intra_stage_updates_and_dispatch() -> Result<()>
    {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT "MinTemp" FROM weather ORDER BY "MinTemp" DESC LIMIT 10"#)
            .await;
        let producers = discover_dynamic_filter_producers(&plan)?;
        assert_eq!(producers.len(), 1);
        let filter_id = producers[0].id;
        let producer_expr = producers[0]
            .expression
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .expect("producer is DynamicFilterPhysicalExpr");
        let sort_col = Arc::clone(producer_expr.children()[0]);

        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let query_id = Uuid::new_v4();
        let task_0 = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 0,
        };
        let task_1 = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 1,
        };
        registry.register_task(&plan, task_0, &SessionConfig::new())?;
        registry.register_task(&plan, task_1, &SessionConfig::new())?;

        // Both tasks stream updates because each has a sibling consumer in the same stage.
        assert_eq!(registry.remote_producer_ids(task_0), vec![filter_id]);
        assert_eq!(registry.remote_producer_ids(task_1), vec![filter_id]);

        let (tx0, mut rx0) = unbounded_channel();
        let (tx1, mut rx1) = unbounded_channel();
        registry.register_sender(task_0, tx0)?;
        registry.register_sender(task_1, tx1)?;
        registry.seal_stage(1)?;

        let task_ctx = SessionContext::new().task_ctx();
        let make_report = |threshold: f64, complete: bool| -> Result<ProducedDynamicFilter> {
            let proto = crate::codec::encode_physical_expr(&producers[0].expression, &task_ctx)?;
            let cloned =
                Arc::downcast::<DynamicFilterPhysicalExpr>(crate::codec::decode_physical_expr(
                    &proto,
                    producers[0].input_schema.as_ref(),
                    &task_ctx,
                )?)
                .unwrap();
            cloned.update(Arc::new(BinaryExpr::new(
                Arc::clone(&sort_col),
                Operator::Gt,
                lit(threshold),
            )))?;
            if complete {
                cloned.mark_complete();
            }
            Ok(ProducedDynamicFilter {
                expression_id: filter_id,
                expression: MaybeEncoded::Decoded(
                    cloned as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                ),
            })
        };

        // 1. Task 0 reports first: task 1 receives task 0's bound, task 0 is not echoed its own bound.
        registry.record_dynamic_filter_update(task_0, make_report(10.0, false)?, &task_ctx)?;
        assert!(rx0.try_recv().is_err());
        assert!(rx1.try_recv().is_ok());

        // 2. Task 1 reports: both tasks receive the intersected bound.
        registry.record_dynamic_filter_update(task_1, make_report(20.0, false)?, &task_ctx)?;
        assert!(rx0.try_recv().is_ok());
        assert!(rx1.try_recv().is_ok());

        // 3. Both complete: both tasks receive the completed merged filter.
        registry.record_dynamic_filter_update(task_0, make_report(15.0, true)?, &task_ctx)?;
        assert!(rx0.try_recv().is_ok());
        assert!(rx1.try_recv().is_ok());
        registry.record_dynamic_filter_update(task_1, make_report(20.0, true)?, &task_ctx)?;
        let msg0 = rx0
            .try_recv()
            .expect("task 0 receives complete merged filter");
        let msg1 = rx1
            .try_recv()
            .expect("task 1 receives complete merged filter");
        for msg in [msg0, msg1] {
            let CoordinatorToWorkerMsg::ApplyDynamicFilter(apply) = msg else {
                panic!("expected ApplyDynamicFilter");
            };
            let decoded = crate::codec::decode_physical_expr(
                &apply.expression.to_proto(&task_ctx)?,
                apply.producer_schema.as_ref(),
                &task_ctx,
            )?;
            let df = decoded
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .expect("decoded DynamicFilterPhysicalExpr");
            assert!(df.is_complete());
        }
        Ok(())
    }

    #[tokio::test]
    async fn multi_task_join_local_consumers_do_not_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(
                r#"
                    SELECT COUNT(*)
                    FROM (
                        SELECT DISTINCT "RainToday" AS key
                        FROM weather
                    ) build
                    JOIN weather probe ON build.key = probe."RainToday"
                "#,
            )
            .await;
        // Find a HashJoinExec subtree with both producer and consumer in the same stage.
        let mut join_found = false;
        plan.apply(|node| {
            if node.is::<HashJoinExec>()
                && !node.dynamic_expressions_produced().is_empty()
                && !discover_dynamic_filter_consumers(node)?.is_empty()
            {
                join_found = true;
                let registry = DynamicFilterRegistry::new(
                    &ExecutionPlanMetricsSet::new(),
                    CancellationToken::new(),
                );
                let query_id = Uuid::new_v4();
                let task_0 = TaskKey {
                    query_id,
                    stage_id: 1,
                    task_number: 0,
                };
                let task_1 = TaskKey {
                    query_id,
                    stage_id: 1,
                    task_number: 1,
                };
                registry.register_task(node, task_0, &SessionConfig::new())?;
                registry.register_task(node, task_1, &SessionConfig::new())?;
                assert!(registry.remote_producer_ids(task_0).is_empty());
                assert!(registry.remote_producer_ids(task_1).is_empty());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(join_found, "expected a HashJoinExec with local consumer");
        Ok(())
    }

    #[tokio::test]
    async fn input_stage_consumers_enable_remote_updates() -> Result<()> {
        let plan = TestPlanBuilder::new()
            .target_partitions(2)
            .physical_plan(r#"SELECT MIN("MinTemp") FROM weather WHERE "RainToday" = 'Yes'"#)
            .await;
        let producers = discover_dynamic_filter_producers(&plan)?;
        assert_eq!(producers.len(), 1);
        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let consumer_task = TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 1,
            task_number: 0,
        };
        let mut consumer_count = 0;
        plan.apply(|node| {
            if node.children().is_empty() && !discover_dynamic_filter_consumers(node)?.is_empty() {
                consumer_count += 1;
                registry.register_task(node, consumer_task, &SessionConfig::new())?;
                assert!(registry.remote_producer_ids(consumer_task).is_empty());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(consumer_count, 1);

        // Keep the local consumer too: a producer can serve both local and remote consumers.
        let producer_task = TaskKey {
            stage_id: 2,
            ..consumer_task
        };
        registry.register_task(&plan, producer_task, &SessionConfig::new())?;
        let remote_producers = registry.remote_producer_ids(producer_task);
        assert_eq!(remote_producers, vec![producers[0].id]);
        Ok(())
    }

    #[tokio::test]
    async fn custom_intersect_merge_policy_enables_intra_stage_and_cross_stage_updates()
    -> Result<()> {
        use crate::DistributedExt;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, PlanProperties, SendableRecordBatchStream,
            apply_expression_roots,
        };
        use std::fmt;

        #[derive(Debug)]
        struct CustomProducerExec {
            input: Arc<dyn ExecutionPlan>,
            filter: Arc<dyn PhysicalExpr>,
        }

        impl DisplayAs for CustomProducerExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "CustomProducerExec")
            }
        }

        impl ExecutionPlan for CustomProducerExec {
            fn name(&self) -> &str {
                "CustomProducerExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                self.input.properties()
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.input]
            }

            fn apply_expressions(
                &self,
                f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                apply_expression_roots([&self.filter], f)
            }

            fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
                vec![Arc::clone(&self.filter)]
            }

            fn with_new_children(
                self: Arc<Self>,
                mut children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(Self {
                    input: children.remove(0),
                    filter: Arc::clone(&self.filter),
                }))
            }

            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                self.input.execute(partition, context)
            }
        }

        #[derive(Debug)]
        struct CustomConsumerExec {
            input: Arc<dyn ExecutionPlan>,
            filter: Arc<dyn PhysicalExpr>,
        }

        impl DisplayAs for CustomConsumerExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "CustomConsumerExec")
            }
        }

        impl ExecutionPlan for CustomConsumerExec {
            fn name(&self) -> &str {
                "CustomConsumerExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                self.input.properties()
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.input]
            }

            fn apply_expressions(
                &self,
                f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                apply_expression_roots([&self.filter], f)
            }

            fn with_new_children(
                self: Arc<Self>,
                mut children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(Self {
                    input: children.remove(0),
                    filter: Arc::clone(&self.filter),
                }))
            }

            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                self.input.execute(partition, context)
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new(
            "score",
            DataType::Float32,
            false,
        )]));
        let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("score", 0));
        let df: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&col)],
            lit(true),
        ));
        let filter_id = df.expression_id().unwrap();

        let consumer: Arc<dyn ExecutionPlan> = Arc::new(CustomConsumerExec {
            input: Arc::new(EmptyExec::new(Arc::clone(&schema))),
            filter: Arc::clone(&df),
        });
        let combined: Arc<dyn ExecutionPlan> = Arc::new(CustomProducerExec {
            input: Arc::clone(&consumer),
            filter: Arc::clone(&df),
        });

        let query_id = Uuid::new_v4();
        let task_0 = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 0,
        };
        let task_1 = TaskKey {
            query_id,
            stage_id: 1,
            task_number: 1,
        };

        // Without custom policy registration, `CustomProducerExec` defaults to
        // `UnionWhenAllComplete` and does not enable intra-stage sharing.
        let default_registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        default_registry.register_task(&combined, task_0, &SessionConfig::new())?;
        default_registry.register_task(&combined, task_1, &SessionConfig::new())?;
        assert!(default_registry.remote_producer_ids(task_0).is_empty());

        // With `IntersectOnUpdate` registered, intra-stage sibling tasks share updates immediately
        // without waiting for completion, and cross-stage consumers receive incremental updates.
        let cfg = SessionConfig::new()
            .with_distributed_dynamic_filter_merge_policy::<CustomProducerExec>(
                DynamicFilterMergePolicy::IntersectOnUpdate,
            );
        assert_eq!(
            dynamic_filter_merge_policy(combined.as_ref(), &cfg),
            DynamicFilterMergePolicy::IntersectOnUpdate
        );

        let registry =
            DynamicFilterRegistry::new(&ExecutionPlanMetricsSet::new(), CancellationToken::new());
        let cross_stage_consumer = TaskKey {
            query_id,
            stage_id: 0,
            task_number: 0,
        };
        registry.register_task(&consumer, cross_stage_consumer, &cfg)?;
        registry.register_task(&combined, task_0, &cfg)?;
        registry.register_task(&combined, task_1, &cfg)?;
        assert_eq!(registry.remote_producer_ids(task_0), vec![filter_id]);
        assert_eq!(registry.remote_producer_ids(task_1), vec![filter_id]);

        let (tx_cross, mut rx_cross) = unbounded_channel();
        let (tx_0, mut rx_0) = unbounded_channel();
        let (tx_1, mut rx_1) = unbounded_channel();
        registry.register_sender(cross_stage_consumer, tx_cross)?;
        registry.register_sender(task_0, tx_0)?;
        registry.register_sender(task_1, tx_1)?;
        registry.seal_stage(0)?;
        registry.seal_stage(1)?;

        let task_ctx = SessionContext::new().task_ctx();
        let proto = crate::codec::encode_physical_expr(&df, &task_ctx)?;
        let report_expr = Arc::downcast::<DynamicFilterPhysicalExpr>(
            crate::codec::decode_physical_expr(&proto, schema.as_ref(), &task_ctx)?,
        )
        .unwrap();
        report_expr.update(Arc::new(BinaryExpr::new(
            Arc::clone(&col),
            Operator::Gt,
            lit(0.75_f32),
        )))?;
        registry.record_dynamic_filter_update(
            task_0,
            ProducedDynamicFilter {
                expression_id: filter_id,
                expression: MaybeEncoded::Decoded(report_expr as Arc<dyn PhysicalExpr>),
            },
            &task_ctx,
        )?;
        // Incremental update reaches both the cross-stage consumer and sibling task 1
        // immediately, without echoing back to task 0.
        assert!(rx_cross.try_recv().is_ok());
        assert!(rx_1.try_recv().is_ok());
        assert!(rx_0.try_recv().is_err());
        Ok(())
    }
}
