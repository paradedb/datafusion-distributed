use datafusion::arrow::datatypes::DataType;
use datafusion::common::test_util::batches_to_sort_string;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DataFusionError, Result, ScalarValue, SplitPoint, internal_datafusion_err, internal_err,
};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Partitioning, RangePartitioning};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, UnKnownColumn};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
};
use datafusion::prelude::{SessionContext, col};
use datafusion_distributed::test_utils::localhost::start_localhost_context;
use datafusion_distributed::test_utils::parquet::register_parquet_tables;
use datafusion_distributed::test_utils::routing::{
    ColocateAllTasksHandler, UrlEmitterRouteTaskHandler,
};
use datafusion_distributed::test_utils::testdata_path;
use datafusion_distributed::{
    DefaultSessionBuilder, DistributedConfig, DistributedExt, DistributedLeafExec,
    DistributedTaskContext, MappedWorkerSessionBuilderExt, WorkerPlanRewriteEvent,
    WorkerPlanRewriteEventResponse, display_plan_ascii,
    rewrite_distributed_plan_with_dynamic_filters,
};
use futures::StreamExt;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) struct TestQuery<'a> {
    sql: &'a str,
    expected_rows: usize,
    broadcast_joins: bool,
    one_task_per_leaf: bool,
    dynamic_task_count: bool,
    collect_dynamic_filters: bool,
    remote_dynamic_filters: bool,
    normalized_filter_hashes: bool,
}

impl<'a> TestQuery<'a> {
    pub(crate) fn new(sql: &'a str) -> Self {
        Self {
            sql,
            expected_rows: 1,
            broadcast_joins: false,
            one_task_per_leaf: false,
            dynamic_task_count: false,
            collect_dynamic_filters: true,
            remote_dynamic_filters: true,
            normalized_filter_hashes: false,
        }
    }

    /// Assert the number of rows after the query runs.
    pub(crate) fn with_expected_rows(mut self, expected_rows: usize) -> Self {
        self.expected_rows = expected_rows;
        self
    }

    /// Forces collect left joins and enables distributed broadcast joins.
    pub(crate) fn with_broadcast_joins(mut self) -> Self {
        self.broadcast_joins = true;
        self
    }

    /// Sets the desired task count to 1.
    pub(crate) fn with_one_task_per_leaf(mut self) -> Self {
        self.one_task_per_leaf = true;
        self
    }

    /// Enables the dynamic task-count planner.
    pub(crate) fn with_dynamic_task_count(mut self) -> Self {
        self.dynamic_task_count = true;
        self
    }

    /// Disables dynamic filter collection.
    pub(crate) fn without_dynamic_filter_collection(mut self) -> Self {
        self.collect_dynamic_filters = false;
        self
    }

    /// Disables distributing dynamic filters across network boundaries and asserts that
    /// the coordinator received no dynamic filter updates.
    pub(crate) fn without_remote_dynamic_filters(mut self) -> Self {
        self.remote_dynamic_filters = false;
        self
    }

    /// Adds column-independent predicate labels for comparing remapped consumers.
    pub(crate) fn with_normalized_filter_hashes(mut self) -> Self {
        self.normalized_filter_hashes = true;
        self
    }

    pub(crate) async fn execute(self) -> Result<String> {
        let (ctx, _guard, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        let mut ctx = ctx
            .with_distributed_broadcast_joins(self.broadcast_joins)?
            .with_distributed_dynamic_filter_collection(self.collect_dynamic_filters)?
            .with_distributed_remote_dynamic_filters(self.remote_dynamic_filters)?;
        ctx.set_distributed_dynamic_task_count(self.dynamic_task_count)?;
        if self.one_task_per_leaf {
            ctx = ctx.with_distributed_desired_task_count_handler(1usize);
        }
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let optimizer = &mut state.config_mut().options_mut().optimizer;
            if !self.broadcast_joins {
                // Force partitioned hash joins.
                optimizer.hash_join_single_partition_threshold = 0;
                optimizer.hash_join_single_partition_threshold_rows = 0;
            }
        }
        register_parquet_tables(&ctx).await?;
        execute_query_and_display(
            &ctx,
            self.sql,
            self.expected_rows,
            self.collect_dynamic_filters,
            self.normalized_filter_hashes,
        )
        .await
    }
}

pub(crate) async fn execute_range_partitioned_query(
    sql: &str,
    expected_rows: usize,
    colocate_tasks: bool,
) -> Result<String> {
    let (ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;
    let mut ctx = ctx
        .with_distributed_broadcast_joins(false)?
        .with_distributed_desired_task_count_handler(2usize);
    ctx = if colocate_tasks {
        ctx.with_distributed_route_task_handler(ColocateAllTasksHandler::default())
    } else {
        ctx.with_distributed_route_task_handler(UrlEmitterRouteTaskHandler)
    };
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        let options = state.config_mut().options_mut();
        options.execution.target_partitions = 2;
        options.optimizer.hash_join_single_partition_threshold = 0;
        options.optimizer.hash_join_single_partition_threshold_rows = 0;
    }

    register_range_partitioned_table(&ctx, "dim", &testdata_path("join/parquet/dim"), "d_dkey")
        .await?;
    register_range_partitioned_table(&ctx, "fact", &testdata_path("join/parquet/fact"), "f_dkey")
        .await?;

    execute_query_and_display(&ctx, sql, expected_rows, true, false).await
}

async fn register_range_partitioned_table(
    ctx: &SessionContext,
    name: &str,
    path: &str,
    partition_column: &str,
) -> Result<()> {
    let table_url = ListingTableUrl::parse(path)?;
    let output_partitioning = Partitioning::Range(RangePartitioning::try_new(
        vec![col(partition_column).sort(true, false)],
        vec![SplitPoint::new(vec![ScalarValue::Utf8(Some(
            "C".to_string(),
        ))])],
    )?);
    let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_table_partition_cols(vec![(partition_column.to_string(), DataType::Utf8)])
        .with_output_partitioning(Some(output_partitioning));
    let config = ListingTableConfig::new(table_url)
        .with_listing_options(options)
        .infer_schema(&ctx.state())
        .await?;
    ctx.register_table(name, Arc::new(ListingTable::try_new(config)?))?;
    Ok(())
}

async fn execute_query_and_display(
    ctx: &SessionContext,
    sql: &str,
    expected_rows: usize,
    collect_dynamic_filters: bool,
    normalized_filter_hashes: bool,
) -> Result<String> {
    set_dynamic_filter_pushdown(ctx, true)?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let task_ctx = ctx.task_ctx();

    let results_with_dynamic_filters = collect(Arc::clone(&plan), Arc::clone(&task_ctx)).await?;
    assert_eq!(
        results_with_dynamic_filters
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        expected_rows
    );

    set_dynamic_filter_pushdown(ctx, false)?;
    let plan_without_dynamic_filters = ctx.sql(sql).await?.create_physical_plan().await?;
    let results_without_dynamic_filters =
        collect(plan_without_dynamic_filters, ctx.task_ctx()).await?;
    assert_eq!(
        batches_to_sort_string(&results_with_dynamic_filters),
        batches_to_sort_string(&results_without_dynamic_filters),
        "query results changed when dynamic filtering was enabled",
    );

    let original_display = display_plan_ascii(plan.as_ref(), false);
    let plan_with_dynamic_filters =
        rewrite_distributed_plan_with_dynamic_filters(Arc::clone(&plan), &task_ctx).await?;
    assert_eq!(
        Arc::ptr_eq(&plan, &plan_with_dynamic_filters),
        !collect_dynamic_filters
    );
    assert_eq!(display_plan_ascii(plan.as_ref(), false), original_display);

    if !DistributedConfig::from_task_context(&task_ctx)?.remote_dynamic_filters {
        let updates = plan
            .metrics()
            .expect("DistributedExec has metrics")
            .sum(|metric| metric.value().name() == "dynamic_filter_updates_received")
            .map_or(0, |metric| metric.as_usize());
        assert_eq!(
            updates, 0,
            "expected dynamic_filter_updates_received == 0, got {updates}"
        );
    }
    display_with_dynamic_filter_labels(&plan_with_dynamic_filters, normalized_filter_hashes)
}

fn set_dynamic_filter_pushdown(ctx: &SessionContext, enabled: bool) -> Result<()> {
    let state = ctx.state_ref();
    state.write().config_mut().options_mut().set(
        "datafusion.optimizer.enable_dynamic_filter_pushdown",
        &enabled.to_string(),
    )
}

/// Encodes dynamic filter expressions in the plan deterministically for consistent snapshots.
///
/// They are encoded as `expression_id_{}_hash_{}` where expression_id is the expression id
/// of the filter (which generally denotes the producer it came from) and hash of the expression.
///
/// Both of these are normalized to be monotonic integers starting from `0` for readability,
/// assigned during a pre-order traversal of the plan.
///
/// If `normalized_filter_hashes` is non empty, then we append the suffix `_normalized_hash_{}`
/// containing the hash of the expression without column names.
fn display_with_dynamic_filter_labels(
    plan: &Arc<dyn ExecutionPlan>,
    normalized_filter_hashes: bool,
) -> Result<String> {
    let mut nodes = Vec::new();
    plan.apply(|node| {
        if let Some(leaf) = node.downcast_ref::<DistributedLeafExec>() {
            for variant in leaf.variants() {
                variant.apply(|node| {
                    nodes.push(Arc::clone(node));
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let mut expression_ids = Vec::new();
    let mut predicates = Vec::new();
    let mut normalized_predicates = Vec::new();
    let mut updates = Vec::new();
    for node in nodes {
        node.apply_expressions(&mut |root| {
            root.apply(|expression| {
                let Ok(dynamic_filter) =
                    Arc::downcast::<DynamicFilterPhysicalExpr>(expression.clone())
                else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if expression.snapshot_generation() == 1 {
                    return Ok(TreeNodeRecursion::Continue);
                }
                let Some(expression_id) = expression.expression_id() else {
                    return internal_err!("dynamic filter did not have an expression ID");
                };
                let expression_id = intern(&mut expression_ids, expression_id);
                let predicate = dynamic_filter.current()?;
                let predicate_id = intern(&mut predicates, Arc::clone(&predicate));
                let mut label = format!("expression_id_{expression_id}_hash_{predicate_id}");
                if normalized_filter_hashes {
                    let normalized_id =
                        intern(&mut normalized_predicates, normalize_columns(predicate)?);
                    label.push_str(&format!("_normalized_hash_{normalized_id}"));
                }
                updates.push((dynamic_filter, label));
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
    }
    // Read every predicate before changing any potentially shared filter state.
    for (dynamic_filter, label) in updates {
        dynamic_filter.update(Arc::new(UnKnownColumn::new(&label)))?;
    }
    Ok(display_plan_ascii(plan.as_ref(), false))
}

fn intern<T: PartialEq>(values: &mut Vec<T>, value: T) -> usize {
    values
        .iter()
        .position(|existing| existing.eq(&value))
        .unwrap_or_else(|| {
            let id = values.len();
            values.push(value);
            id
        })
}

/// Replaces every column with `column_0@0`.
fn normalize_columns(predicate: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(predicate
        .transform_down(|expression| {
            if expression.downcast_ref::<Column>().is_none() {
                return Ok(Transformed::no(expression));
            }
            Ok(Transformed::yes(
                Arc::new(Column::new("column_0", 0)) as Arc<dyn PhysicalExpr>
            ))
        })?
        .data)
}

/// Causally verifies that intra-stage `IntersectOnUpdate` dynamic filters flow from task 0 to
/// sibling task 1 before task 1 reads any input rows, that query results are exact, and that
/// update counts remain bounded (no feedback loop).
pub(crate) async fn assert_intra_stage_dynamic_filter_shared(
    sql: &str,
    expected_rows: usize,
) -> Result<()> {
    let observed_on_task_1: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let session_builder = DefaultSessionBuilder.map({
        let observed = Arc::clone(&observed_on_task_1);
        move |builder| {
            let observed = Arc::clone(&observed);
            Ok(builder
                .with_distributed_worker_plan_rewrite_handler(
                    move |event: WorkerPlanRewriteEvent<'_>| {
                        let is_task_1 = event
                            .session_config
                            .get_extension::<DistributedTaskContext>()
                            .is_some_and(|ctx| ctx.task_index == 1);
                        if !is_task_1 {
                            return Ok(WorkerPlanRewriteEventResponse::new(event.plan));
                        }
                        let observed = Arc::clone(&observed);
                        let plan = event
                            .plan
                            .transform_up(|node| {
                                if !node.children().is_empty() {
                                    return Ok(Transformed::no(node));
                                }
                                let mut consumer_df = None;
                                node.apply_expressions(&mut |root| {
                                    root.apply(|expr| {
                                        if consumer_df.is_none()
                                            && let Ok(df) = Arc::downcast::<
                                                DynamicFilterPhysicalExpr,
                                            >(expr.clone())
                                        {
                                            consumer_df = Some(df);
                                        }
                                        Ok(TreeNodeRecursion::Continue)
                                    })
                                })?;
                                let Some(consumer_df) = consumer_df else {
                                    return Ok(Transformed::no(node));
                                };
                                Ok(Transformed::yes(
                                    Arc::new(WaitForRemoteDynamicFilterExec::new(
                                        node,
                                        consumer_df,
                                        Arc::clone(&observed),
                                    ))
                                        as Arc<dyn ExecutionPlan>,
                                ))
                            })?
                            .data;
                        Ok(WorkerPlanRewriteEventResponse::new(plan))
                    },
                )
                .build())
        }
    });

    let (ctx, _guard, _) = start_localhost_context(2, session_builder).await;
    let ctx = ctx
        .with_distributed_dynamic_filter_collection(true)?
        .with_distributed_remote_dynamic_filters(true)?;
    register_parquet_tables(&ctx).await?;

    set_dynamic_filter_pushdown(&ctx, true)?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let results_with = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    assert_eq!(
        results_with.iter().map(|b| b.num_rows()).sum::<usize>(),
        expected_rows
    );

    let observed = observed_on_task_1.lock().unwrap().clone();
    assert!(
        observed.is_some(),
        "expected task 1's consumer to observe a non-trivial bound from sibling task 0 before scanning"
    );

    let updates = plan
        .metrics()
        .expect("DistributedExec has metrics")
        .sum(|metric| metric.value().name() == "dynamic_filter_updates_received")
        .map_or(0, |metric| metric.as_usize());
    assert!(
        updates > 0 && updates < 100,
        "expected bounded positive dynamic_filter_updates_received, got {updates}"
    );

    // Compare results against dynamic filtering disabled on a fresh context.
    let (baseline_ctx, _baseline_guard, _) =
        start_localhost_context(2, DefaultSessionBuilder).await;
    register_parquet_tables(&baseline_ctx).await?;
    set_dynamic_filter_pushdown(&baseline_ctx, false)?;
    let baseline_plan = baseline_ctx.sql(sql).await?.create_physical_plan().await?;
    let results_without = collect(baseline_plan, baseline_ctx.task_ctx()).await?;
    assert_eq!(
        batches_to_sort_string(&results_with),
        batches_to_sort_string(&results_without),
        "intra-stage dynamic filtering changed query results"
    );
    Ok(())
}

/// Test-only wrapper that delays executing its leaf input until the consumer dynamic filter
/// receives a non-trivial update from a sibling task.
struct WaitForRemoteDynamicFilterExec {
    input: Arc<dyn ExecutionPlan>,
    dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
    observed: Arc<Mutex<Option<String>>>,
}

impl WaitForRemoteDynamicFilterExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
        observed: Arc<Mutex<Option<String>>>,
    ) -> Self {
        Self {
            input,
            dynamic_filter,
            observed,
        }
    }
}

impl Debug for WaitForRemoteDynamicFilterExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "WaitForRemoteDynamicFilterExec")
    }
}

impl DisplayAs for WaitForRemoteDynamicFilterExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "WaitForRemoteDynamicFilterExec")
    }
}

impl ExecutionPlan for WaitForRemoteDynamicFilterExec {
    fn name(&self) -> &str {
        "WaitForRemoteDynamicFilterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            dynamic_filter: Arc::clone(&self.dynamic_filter),
            observed: Arc::clone(&self.observed),
        }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let schema = input.schema();
        let df = Arc::clone(&self.dynamic_filter);
        let observed = Arc::clone(&self.observed);
        let stream = futures::stream::once(async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let current = df.current()?;
                    if current.to_string() != "true" {
                        *observed.lock().unwrap() = Some(current.to_string());
                        break;
                    }
                    df.wait_update().await;
                }
                Ok::<_, DataFusionError>(())
            })
            .await
            .map_err(|_| {
                internal_datafusion_err!("timed out waiting for sibling dynamic filter update")
            })??;
            input.execute(partition, context)
        })
        .flat_map(move |res| match res {
            Ok(stream) => stream,
            Err(err) => Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::once(async move { Err(err) }),
            )),
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.input.schema(),
            stream,
        )))
    }
}
