use crate::common::RangePartitionLayout;
use crate::events::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, ScaleUpLeafNodeEvent,
    ScaleUpLeafNodeEventResponse,
};
use crate::execution_plans::DistributedLeafExec;
use crate::{DistributedConfig, ok_or_some_err};
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::{not_impl_err, plan_err};
use datafusion::datasource::physical_plan::{FileGroup, FileGroupPartitioner, FileScanConfig};
use datafusion::datasource::source::DataSource;
use datafusion::error::Result;
use datafusion::physical_expr::{Partitioning, RangePartitioning};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::num::NonZeroUsize;
use std::sync::Arc;

pub(crate) fn file_scan_config_desired_task_count(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let cfg = ev.session_config;
    let dse: &DataSourceExec = ev.plan.downcast_ref()?;
    let file_scan: &FileScanConfig = dse.data_source().downcast_ref()?;

    // The fork's range shuffles (`NetworkShuffleExec`) hand each consumer task a single partition
    // cut with `RangePartitioning::scale`, so range-partitioned scans must be split the same way to
    // stay co-partitioned with them. This takes precedence over upstream's `RangePartitionLayout`
    // handling below; drop it together with the fork's range shuffle once upstream's range-output
    // shuffles (datafusion-contrib/datafusion-distributed#983) land.
    if let Some(Partitioning::Range(range)) = &file_scan.output_partitioning {
        let Some(partition_count) = NonZeroUsize::new(range.partition_count()) else {
            return Some(plan_err!("invalid partition count of 0"));
        };
        return Some(Ok(DesiredTaskCountEventResponse::max(
            partition_count,
            partition_count.get(),
        )));
    }

    let target_partitions = cfg.target_partitions().max(1) as f64;
    let d_cfg = DistributedConfig::from_session_config(cfg).ok()?;

    let mut total_bytes = 0;
    for file_group in &file_scan.file_groups {
        for file in file_group.files() {
            total_bytes += file.effective_size() as usize
        }
    }

    let bytes_per_partition = d_cfg.file_scan_config_bytes_per_partition.max(1) as f64;
    let mut task_count = total_bytes as f64 / bytes_per_partition / target_partitions;
    if is_pre_partitioned(file_scan) {
        task_count = task_count.min(ev.plan.output_partitioning().partition_count() as f64);
    }

    Some(Ok(DesiredTaskCountEventResponse::soft(task_count)))
}

pub(crate) fn file_scan_config_scale_up_leaf_node(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let dse = ev.plan.downcast_ref::<DataSourceExec>()?;
    let file_scan = dse.data_source().downcast_ref::<FileScanConfig>()?;

    let partition_count = ev.plan.output_partitioning().partition_count();

    // See `file_scan_config_desired_task_count`: range scans are split to match the fork's range
    // shuffles.
    if let Some(Partitioning::Range(range)) = &file_scan.output_partitioning {
        let rebalanced = ok_or_some_err!(rebalance_range(file_scan, range, ev.task_count));
        let file_scans = rebalanced.into_iter().map(|file_groups| {
            let mut template = file_scan.clone();
            // When leaf tasks are assigned range-partitioned file groups, advertise
            // UnknownPartitioning for each task-local scan (each task holds 1 group).
            template.output_partitioning =
                Some(Partitioning::UnknownPartitioning(file_groups.len()));
            template.file_groups = file_groups;
            template
        });
        return Some(new_distributed_leaf(ev.plan, file_scans));
    }

    let is_sorted = file_scan.eq_properties().output_ordering().is_some();
    let is_pre_partitioned = is_pre_partitioned(file_scan);
    let supports_byte_range_partitioning = !file_scan.file_compression_type.is_compressed()
        && file_scan.file_source.supports_repartitioning();
    let supports_repartitioning = supports_byte_range_partitioning && !is_pre_partitioned;

    let mut file_scan_template = file_scan.clone();
    file_scan_template.file_groups.clear();
    if !is_sorted {
        // The original scan may declare per-file ordering that cannot be guaranteed
        // across every file group, so its output exposes no ordering.
        //
        // After repartitioning, some scans may regain that ordering because
        // their new groups happen to be ordered, but we need all scans to maintain
        // the same ordering, so we clear it here.
        file_scan_template.output_ordering.clear();
    }
    let mut file_scans = vec![file_scan_template; ev.task_count];

    match (is_sorted, supports_repartitioning, is_pre_partitioned) {
        (_, _, true) => {
            let Some(Partitioning::Range(range)) = &file_scan.output_partitioning else {
                return Some(not_impl_err!(
                    "Scaling up pre-partitioned file scans with {} is not supported",
                    file_scan.output_partitioning()
                ));
            };
            if file_scan.file_groups.len() != partition_count {
                return Some(plan_err!(
                    "Pre-partitioned file scan has {} file groups for {} declared partitions",
                    file_scan.file_groups.len(),
                    partition_count
                ));
            }
            // Assign contiguous partition ranges to tasks. Do not split, merge, or re-arrange
            // partitions. If a user configured their data source to be partitioned, then respect
            // that configuration.
            let layout =
                ok_or_some_err!(RangePartitionLayout::try_new(range.clone(), ev.task_count));
            for (task, scan) in file_scans.iter_mut().enumerate() {
                let slice = ok_or_some_err!(layout.task_slice(task));
                scan.output_partitioning = Some(Partitioning::Range(ok_or_some_err!(
                    slice.local_partitioning()
                )));
                scan.file_groups
                    .resize(slice.local_partition_count(), FileGroup::default());
                for global_partition in slice.global_range() {
                    if let Some(local_slot) = slice.local_slot(global_partition) {
                        scan.file_groups[local_slot] =
                            file_scan.file_groups[global_partition].clone();
                    }
                }
            }
        }
        // does not support repartitioning
        (_, false, false) => {
            let all_partitioned_files = file_scan
                .file_groups
                .iter()
                .flat_map(|file_group| file_group.iter().cloned())
                .collect::<Vec<_>>();
            let rebalanced =
                rebalance_round_robin(all_partitioned_files, partition_count * ev.task_count)
                    .into_iter()
                    .map(FileGroup::new)
                    .collect::<Vec<_>>();
            for (i, file_group) in rebalanced.into_iter().enumerate() {
                file_scans[i % ev.task_count].file_groups.push(file_group);
            }
        }
        // sorted and supports repartitioning
        (true, true, false) => {
            // Preserve each input group's order while splitting its files and byte ranges
            // across every task. Each task receives one fragment of every original group.
            for file_group in &file_scan.file_groups {
                let mut group_config = file_scan.clone();
                group_config.file_groups = vec![file_group.clone()];
                // The source decides whether byte-range splitting is supported (e.g.
                // CSV with embedded newlines must remain intact). With one input group,
                // the default splitter keeps the sequence of files and ranges intact.
                let repartitioned = ok_or_some_err!(file_scan.file_source.repartitioned(
                    ev.task_count,
                    0,
                    None,
                    &group_config,
                ));
                let mut fragments = repartitioned
                    .map(|config| config.file_groups)
                    .unwrap_or_else(|| vec![file_group.clone()]);
                if fragments.len() > ev.task_count {
                    return Some(plan_err!(
                        "File source returned {} groups for {} requested partitions",
                        fragments.len(),
                        ev.task_count
                    ));
                }
                fragments.resize(ev.task_count, FileGroup::default());
                for (file_scan, fragment) in file_scans.iter_mut().zip(fragments) {
                    file_scan.file_groups.push(fragment);
                }
            }
        }
        // not sorted and supports repartitioning
        (false, true, false) => {
            // The source may refuse byte splitting, e.g. CSV with embedded newlines.
            let rebalanced = FileGroupPartitioner::new()
                .with_target_partitions(partition_count * ev.task_count)
                .with_repartition_file_min_size(0)
                .repartition_file_groups(&file_scan.file_groups)
                .unwrap_or_else(|| file_scan.file_groups.clone());

            for (i, file_group) in rebalanced.into_iter().enumerate() {
                file_scans[i % ev.task_count].file_groups.push(file_group);
            }
        }
    }

    let distributed_leaf_result = DistributedLeafExec::try_new(
        Arc::clone(ev.plan),
        file_scans
            .into_iter()
            .map(|file_scan| DataSourceExec::from_data_source(file_scan) as _),
    );
    let distributed_leaf = ok_or_some_err!(distributed_leaf_result);

    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        distributed_leaf,
    ))))
}

fn new_distributed_leaf(
    plan: &Arc<dyn ExecutionPlan>,
    file_scans: impl IntoIterator<Item = FileScanConfig>,
) -> Result<ScaleUpLeafNodeEventResponse> {
    let distributed_leaf = DistributedLeafExec::try_new(
        Arc::clone(plan),
        file_scans
            .into_iter()
            .map(|file_scan| DataSourceExec::from_data_source(file_scan) as _),
    )?;
    Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        distributed_leaf,
    )))
}

fn rebalance_range(
    file_scan: &FileScanConfig,
    range: &RangePartitioning,
    target_tasks: usize,
) -> Result<Vec<Vec<FileGroup>>> {
    if target_tasks == 0 {
        return Ok(vec![]);
    }
    let p = file_scan.file_groups.len();
    if target_tasks > p {
        // More tasks than partitions: one partition per task, padded with empty tasks.
        let mut result = file_scan
            .file_groups
            .iter()
            .map(|fg| vec![fg.clone()])
            .collect::<Vec<_>>();
        result.resize(target_tasks, vec![FileGroup::default()]);
        return Ok(result);
    }
    if target_tasks == 1 {
        let all_files = file_scan
            .file_groups
            .iter()
            .flat_map(|fg| fg.iter().cloned())
            .collect::<Vec<_>>();
        return Ok(vec![vec![FileGroup::new(all_files)]]);
    }

    // Derive cut points aligned with RangePartitioning::scale boundaries.
    let mut cuts = if let Some(scaled) = range.scale(target_tasks)
        && scaled.split_points().len() == target_tasks - 1
        && scaled
            .split_points()
            .iter()
            .all(|sp| range.split_points().contains(sp))
    {
        let mut cuts = Vec::with_capacity(target_tasks - 1);
        for sp in scaled.split_points().iter() {
            let pos = range
                .split_points()
                .iter()
                .position(|s| s == sp)
                .expect("verified above");
            cuts.push(pos + 1);
        }
        cuts
    } else {
        (1..target_tasks)
            .map(|k| ((k * (p - 1)) / target_tasks) + 1)
            .collect::<Vec<_>>()
    };
    cuts.push(p);

    let mut result = Vec::with_capacity(target_tasks);
    let mut start = 0;
    for end in cuts {
        let task_files = file_scan.file_groups[start..end]
            .iter()
            .flat_map(|fg| fg.iter().cloned())
            .collect::<Vec<_>>();
        result.push(vec![FileGroup::new(task_files)]);
        start = end;
    }
    Ok(result)
}

fn is_pre_partitioned(file_scan: &FileScanConfig) -> bool {
    matches!(
        file_scan.output_partitioning(),
        Partitioning::Hash(_, _) | Partitioning::Range(_)
    )
}

fn rebalance_round_robin<T>(items: Vec<T>, target_groups: usize) -> Vec<Vec<T>> {
    let mut groups = (0..target_groups)
        .map(|_| Vec::new())
        .collect::<Vec<Vec<T>>>();
    for (idx, item) in items.into_iter().enumerate() {
        groups[idx % target_groups].push(item);
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DistributedExt;
    use crate::events::DesiredTaskCountHandlers;
    use crate::test_utils::parquet::register_parquet_tables;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::error::DataFusionError;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, SplitPoint};
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn test_first_desired_task_count_handler_wins() -> Result<(), DataFusionError> {
        let cfg = SessionConfig::new()
            .with_distributed_desired_task_count_handler(desired_ten)
            .with_distributed_desired_task_count_handler(desired_twenty);

        let plan = make_data_source_exec().await?;
        let response = DesiredTaskCountHandlers::handle(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .await
        .expect("a handler should respond")?;
        assert_eq!(response.task_count.as_usize(), 10);
        Ok(())
    }

    #[tokio::test]
    async fn test_desired_task_count_handlers_continue_until_some() -> Result<(), DataFusionError> {
        let cfg = SessionConfig::new()
            .with_distributed_desired_task_count_handler(no_desired_task_count)
            .with_distributed_desired_task_count_handler(desired_thirty);

        let plan = make_data_source_exec().await?;
        let response = DesiredTaskCountHandlers::handle(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .await
        .expect("a handler should respond")?;
        assert_eq!(response.task_count.as_usize(), 30);
        Ok(())
    }

    #[tokio::test]
    async fn test_file_scan_config_desired_task_count_handler() -> Result<(), DataFusionError> {
        let plan = make_data_source_exec().await?;
        let bytes_per_partition = total_scan_bytes(&plan).div_ceil(3);
        let mut cfg = SessionConfig::new();
        cfg.options_mut().execution.target_partitions = 1;
        cfg.set_distributed_option_extension(DistributedConfig::default());
        cfg.set_distributed_file_scan_config_bytes_per_partition(bytes_per_partition)?;

        let response = file_scan_config_desired_task_count(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .expect("a file scan should be recognized")?;
        assert_eq!(response.task_count.as_usize(), 3);
        Ok(())
    }

    #[test]
    fn test_rebalance_round_robin_fixes_group_boundary_skew() {
        let groups = rebalance_round_robin((0..8).collect(), 5);
        assert_eq!(
            groups.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 2, 1, 1]
        );
    }

    #[test]
    fn test_rebalance_round_robin_pads_with_empty_groups() {
        let groups = rebalance_round_robin(vec![10, 20, 30], 5);
        assert_eq!(
            groups.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![1, 1, 1, 0, 0]
        );
    }

    async fn make_test_range_file_scan()
    -> Result<(FileScanConfig, RangePartitioning), DataFusionError> {
        let plan = make_data_source_exec().await?;
        let dse = plan.downcast_ref::<DataSourceExec>().unwrap();
        let file_scan = dse.data_source().downcast_ref::<FileScanConfig>().unwrap();

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("date", 0)),
            Default::default(),
        )])
        .unwrap();
        let splits = vec![
            SplitPoint::new(vec![ScalarValue::Utf8(Some("B".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("C".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("D".to_string()))]),
        ];
        let range = RangePartitioning::try_new_with_samples(ordering, splits, 4).unwrap();

        let mut range_file_scan = file_scan.clone();
        range_file_scan.file_groups = vec![
            FileGroup::new(vec![PartitionedFile::new("a", 10)]),
            FileGroup::new(vec![PartitionedFile::new("b", 10)]),
            FileGroup::new(vec![PartitionedFile::new("c", 10)]),
            FileGroup::new(vec![PartitionedFile::new("d", 10)]),
        ];
        range_file_scan.output_partitioning = Some(Partitioning::Range(range.clone()));
        Ok((range_file_scan, range))
    }

    #[tokio::test]
    async fn test_rebalance_range_even_distribution() -> Result<(), DataFusionError> {
        let (file_scan, range) = make_test_range_file_scan().await?;
        let result = rebalance_range(&file_scan, &range, 2).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].len(), 1);
        assert_eq!(result[1].len(), 1);
        assert_eq!(result[0][0].files().len(), 2);
        assert_eq!(result[1][0].files().len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_rebalance_range_scale_three_from_four() -> Result<(), DataFusionError> {
        let (file_scan, range) = make_test_range_file_scan().await?;
        let result = rebalance_range(&file_scan, &range, 3).unwrap();
        assert_eq!(result.len(), 3);
        // RangePartitioning::scale(3) downsamples to {A, B}, {C}, {D}
        assert_eq!(result[0][0].files().len(), 2);
        assert_eq!(result[1][0].files().len(), 1);
        assert_eq!(result[2][0].files().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_rebalance_range_pads_tasks_beyond_partitions() -> Result<(), DataFusionError> {
        let (file_scan, range) = make_test_range_file_scan().await?;
        let result = rebalance_range(&file_scan, &range, 5).unwrap();
        assert_eq!(
            result
                .iter()
                .map(|groups| groups.iter().map(|g| g.len()).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            vec![vec![1], vec![1], vec![1], vec![1], vec![0]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_file_scan_config_desired_task_count_range() -> Result<(), DataFusionError> {
        let (file_scan, _) = make_test_range_file_scan().await?;
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(file_scan);
        let cfg = SessionConfig::new();
        let response = file_scan_config_desired_task_count(DesiredTaskCountEvent {
            plan: &plan,
            session_config: &cfg,
        })
        .expect("should handle range scan")?;
        assert_eq!(
            response.task_count,
            crate::events::TaskCountAnnotation::max(NonZeroUsize::new(4).unwrap(), 4)
        );
        Ok(())
    }

    fn total_scan_bytes(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let dse = plan.downcast_ref::<DataSourceExec>().unwrap();
        let file_scan = dse.data_source().downcast_ref::<FileScanConfig>().unwrap();
        file_scan
            .file_groups
            .iter()
            .flat_map(|file_group| file_group.files())
            .map(|file| file.effective_size() as usize)
            .sum()
    }

    async fn make_data_source_exec() -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let ctx = SessionContext::new();
        register_parquet_tables(&ctx).await?;
        let mut plan = ctx
            .sql("SELECT * FROM weather")
            .await?
            .create_physical_plan()
            .await?;
        while !plan.children().is_empty() {
            plan = Arc::clone(plan.children()[0]);
        }
        Ok(plan)
    }

    fn desired_ten(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(10)))
    }

    fn desired_twenty(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(20)))
    }

    fn no_desired_task_count(
        _: DesiredTaskCountEvent,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        None
    }

    fn desired_thirty(_: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
        Some(Ok(DesiredTaskCountEventResponse::soft(30)))
    }

    #[tokio::test]
    async fn test_scale_up_leaf_node_range_partitioning_downgrades_to_unknown()
    -> Result<(), DataFusionError> {
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::{
            LexOrdering, PhysicalSortExpr, RangePartitioning, SplitPoint,
        };

        let plan = make_data_source_exec().await?;
        let dse = plan.downcast_ref::<DataSourceExec>().unwrap();
        let file_scan = dse.data_source().downcast_ref::<FileScanConfig>().unwrap();

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(datafusion::physical_expr::expressions::Column::new(
                "date", 0,
            )),
            Default::default(),
        )])
        .unwrap();
        let splits = vec![
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-01-01".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-06-01".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-12-01".to_string()))]),
        ];
        let range = RangePartitioning::try_new_with_samples(ordering, splits, 4).unwrap();

        let mut range_file_scan = file_scan.clone();
        range_file_scan.file_groups = vec![
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ];
        range_file_scan.output_partitioning = Some(Partitioning::Range(range));
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(range_file_scan);

        let cfg = SessionConfig::new();
        let response = file_scan_config_scale_up_leaf_node(ScaleUpLeafNodeEvent {
            plan: &plan,
            task_count: 2,
            session_config: &cfg,
        })
        .expect("should handle file scan")?;

        let leaf = response
            .plan
            .downcast_ref::<DistributedLeafExec>()
            .expect("should be DistributedLeafExec");
        assert_eq!(leaf.variants().len(), 2);
        for input in leaf.variants() {
            let input_dse = input.downcast_ref::<DataSourceExec>().unwrap();
            let input_scan = input_dse
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap();
            assert_eq!(input_scan.file_groups.len(), 1);
            assert!(
                matches!(
                    input_scan.output_partitioning,
                    Some(Partitioning::UnknownPartitioning(1))
                ),
                "expected UnknownPartitioning(1), got {:?}",
                input_scan.output_partitioning
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_scale_up_leaf_node_range_partitioning_scale_to_three_tasks()
    -> Result<(), DataFusionError> {
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::{
            LexOrdering, PhysicalSortExpr, RangePartitioning, SplitPoint,
        };

        let plan = make_data_source_exec().await?;
        let dse = plan.downcast_ref::<DataSourceExec>().unwrap();
        let file_scan = dse.data_source().downcast_ref::<FileScanConfig>().unwrap();

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(datafusion::physical_expr::expressions::Column::new(
                "date", 0,
            )),
            Default::default(),
        )])
        .unwrap();
        let splits = vec![
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-01-01".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-06-01".to_string()))]),
            SplitPoint::new(vec![ScalarValue::Utf8(Some("2022-12-01".to_string()))]),
        ];
        let range = RangePartitioning::try_new_with_samples(ordering, splits, 4).unwrap();

        let mut range_file_scan = file_scan.clone();
        range_file_scan.file_groups = vec![
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ];
        range_file_scan.output_partitioning = Some(Partitioning::Range(range));
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(range_file_scan);

        let cfg = SessionConfig::new();
        let response = file_scan_config_scale_up_leaf_node(ScaleUpLeafNodeEvent {
            plan: &plan,
            task_count: 3,
            session_config: &cfg,
        })
        .expect("should handle file scan")?;

        let leaf = response
            .plan
            .downcast_ref::<DistributedLeafExec>()
            .expect("should be DistributedLeafExec");
        assert_eq!(leaf.variants().len(), 3);
        for input in leaf.variants() {
            let input_dse = input.downcast_ref::<DataSourceExec>().unwrap();
            let input_scan = input_dse
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap();
            assert_eq!(input_scan.file_groups.len(), 1);
            assert!(
                matches!(
                    input_scan.output_partitioning,
                    Some(Partitioning::UnknownPartitioning(1))
                ),
                "expected UnknownPartitioning(1), got {:?}",
                input_scan.output_partitioning
            );
        }
        Ok(())
    }
}
