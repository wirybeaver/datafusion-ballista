// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Executor-local row-group access plans for Parquet readers probing join Blooms.
use super::{PendingFilterKind, PendingRuntimeFilterExpr, RuntimeFilterBloomExpr};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, ScalarValue, Statistics, internal_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    CachedParquetFileReaderFactory, ParquetAccessPlan, ParquetFileMetrics,
    ParquetFileReaderFactory, ParquetRowSelection, RowGroupAccessPlanFilter,
};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, ParquetSource};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderMetadata;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, IsNullExpr, lit};
use datafusion::physical_expr::{PhysicalExpr, conjunction, split_conjunction};
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_plan::metrics::{
    Count, MetricBuilder, MetricsSet, SplitMetrics,
};
use datafusion::physical_plan::stream::{BatchSplitStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::fmt::{self, Formatter};
use std::sync::Arc;

#[derive(Debug)]
struct RowGroupScan {
    scan: DataSourceExec,
    file_template: FileScanConfig,
    filters: Vec<Arc<dyn PhysicalExpr>>,
}

/// Decorate only a reader that owns a row-level Bloom predicate. This runs
/// after task deserialization, when pending predicates have their job handle.
pub fn with_runtime_row_group_pruning(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let scan = plan.downcast_ref::<DataSourceExec>()?;
    let files = scan.data_source().downcast_ref::<FileScanConfig>()?;
    let parquet = files.file_source.downcast_ref::<ParquetSource>()?;
    if files.limit.is_some()
        || files.expr_adapter_factory.is_some()
        || !parquet.table_parquet_options().global.pruning
    {
        return None;
    }
    let predicate = files.file_source.exact_filter()?;
    let file_columns = files.file_schema().fields();
    let filters: Vec<_> = split_conjunction(&predicate)
        .into_iter()
        .filter(|expr| {
            let key = if let Some(bloom) = expr.downcast_ref::<RuntimeFilterBloomExpr>() {
                if bloom.bounds.is_none() {
                    return false;
                }
                &bloom.key
            } else if let Some(pending) = expr.downcast_ref::<PendingRuntimeFilterExpr>()
            {
                if pending.kind != PendingFilterKind::Bloom {
                    return false;
                }
                &pending.key
            } else {
                return false;
            };
            key.downcast_ref::<Column>().is_some_and(|c| {
                file_columns
                    .get(c.index())
                    .is_some_and(|field| field.name() == c.name())
            })
        })
        .cloned()
        .collect();
    (!filters.is_empty()).then(|| {
        let mut file_template = files.clone();
        file_template.file_groups = vec![];
        Arc::new(RowGroupScan {
            scan: scan.clone(),
            file_template,
            filters,
        }) as _
    })
}

impl DisplayAs for RowGroupScan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        self.scan.fmt_as(t, f)
    }
}

impl ExecutionPlan for RowGroupScan {
    fn name(&self) -> &str {
        "DataSourceExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.scan.apply_expressions(f)
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("A Parquet scan is a leaf")
        }
    }
    fn partition_statistics(&self, p: Option<usize>) -> Result<Arc<Statistics>> {
        self.scan.data_source().partition_statistics(p)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.scan.metrics()
    }
    fn execute(
        &self,
        part: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut files = self.file_template.clone();
        let original = self
            .scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        let source = files.file_source.downcast_ref::<ParquetSource>().unwrap();
        let metrics = files.file_source.metrics().clone();
        let pruned = MetricBuilder::new(&metrics)
            .counter("runtime_minmax_row_groups_pruned", part);
        let factory = match source.parquet_file_reader_factory() {
            Some(f) => f.clone(),
            None => {
                let factory = Arc::new(CachedParquetFileReaderFactory::new(
                    ctx.runtime_env().object_store(&files.object_store_url)?,
                    ctx.runtime_env().cache_manager.get_file_metadata_cache(),
                ));
                files.file_source = Arc::new(
                    source
                        .clone()
                        .with_parquet_file_reader_factory(factory.clone()),
                );
                factory
            }
        };
        let filters = self.filters.clone();
        let ordered = self.scan.properties().output_ordering().is_some()
            || !files.output_ordering.is_empty();
        let group = files
            .file_source
            .reorder_files(original.file_groups[part].clone().into_inner());
        let batch_size = ctx.session_config().batch_size();
        // Each inner scan opens just one file on the original partition.
        files
            .file_groups
            .resize_with(part + 1, || FileGroup::new(vec![]));
        let scan = Arc::new(PartitionScan {
            files,
            part,
            ctx,
            pruned,
            filters,
            factory,
            ordered,
        });
        let opener = scan.clone();
        let stream = stream::iter(group)
            .then(move |file| scan.clone().file_plans(file))
            .try_flatten()
            .and_then(move |file| futures::future::ready(opener.open(file)))
            .try_flatten();
        let stream = Box::pin(RecordBatchStreamAdapter::new(self.schema(), stream));
        Ok(Box::pin(BatchSplitStream::new(
            stream,
            batch_size,
            SplitMetrics::new(&metrics, part),
        )))
    }
}

struct PartitionScan {
    files: FileScanConfig,
    part: usize,
    ctx: Arc<TaskContext>,
    pruned: Count,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    factory: Arc<dyn ParquetFileReaderFactory>,
    ordered: bool,
}

enum Bounds<'a> {
    Pending,
    Unavailable,
    Ready(
        &'a Arc<dyn PhysicalExpr>,
        &'a (ScalarValue, ScalarValue),
        bool,
    ),
}

fn bounds(expr: &Arc<dyn PhysicalExpr>) -> Bounds<'_> {
    if let Some(b) = expr.downcast_ref::<RuntimeFilterBloomExpr>() {
        return b.bounds.as_ref().map_or(Bounds::Unavailable, |v| {
            Bounds::Ready(&b.key, v, b.has_null)
        });
    }
    let p = expr.downcast_ref::<PendingRuntimeFilterExpr>().unwrap();
    match p.filter.received() {
        None => Bounds::Pending,
        Some(f) if f.in_values.is_none() => {
            f.bounds.as_ref().map_or(Bounds::Unavailable, |v| {
                Bounds::Ready(&p.key, v, f.has_null)
            })
        }
        Some(_) => Bounds::Unavailable,
    }
}

// Rebind against the actual file schema. Partition/virtual columns, missing
// fields and schema conversions have no directly comparable physical bounds.
fn range_expr(
    key: &Arc<dyn PhysicalExpr>,
    range: &(ScalarValue, ScalarValue),
    has_null: bool,
    schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let name = key.downcast_ref::<Column>()?.name();
    let index = schema.index_of(name).ok()?;
    let dtype = schema.field(index).data_type();
    let bound_type = range.0.data_type();
    if range.1.data_type() != bound_type
        || (&bound_type != dtype && !(bound_type.is_string() && dtype.is_string()))
    {
        return None;
    }
    // Parquet UTF8 and Arrow view strings have identical ordering.
    let (min, max) = (range.0.cast_to(dtype).ok()?, range.1.cast_to(dtype).ok()?);
    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, index));
    let range = conjunction([
        Arc::new(BinaryExpr::new(col.clone(), Operator::GtEq, lit(min)))
            as Arc<dyn PhysicalExpr>,
        Arc::new(BinaryExpr::new(col.clone(), Operator::LtEq, lit(max))),
    ]);
    Some(if has_null {
        Arc::new(BinaryExpr::new(
            range,
            Operator::Or,
            Arc::new(IsNullExpr::new(col)),
        ))
    } else {
        range
    })
}

impl PartitionScan {
    fn open(&self, file: PartitionedFile) -> Result<SendableRecordBatchStream> {
        let mut config = self.files.clone();
        config.file_groups[self.part] = FileGroup::new(vec![file]);
        config.open(self.part, self.ctx.clone())
    }

    async fn file_plans(
        self: Arc<Self>,
        file: PartitionedFile,
    ) -> Result<BoxStream<'static, Result<PartitionedFile>>> {
        let unchanged = |file| Ok(stream::iter([Ok(file)]).boxed());
        // Respect externally supplied selections and schema overrides.
        if file.extension::<ParquetRowSelection>().is_some()
            || file.arrow_schema.is_some()
            || self
                .filters
                .iter()
                .all(|f| matches!(bounds(f), Bounds::Unavailable))
        {
            return unchanged(file);
        }
        let source = self
            .files
            .file_source
            .downcast_ref::<ParquetSource>()
            .unwrap();
        let opts = &source.table_parquet_options().global;
        let options =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
        let metrics = self.files.file_source.metrics();
        let mut reader = self.factory.create_reader(
            self.part,
            file.clone(),
            file.metadata_size_hint,
            metrics,
        )?;
        let Ok(metadata) = reader.get_metadata(Some(&options)).await else {
            return unchanged(file);
        };
        let Ok(arrow) = ArrowReaderMetadata::try_new(metadata.clone(), options) else {
            return unchanged(file);
        };
        let schema = arrow.schema().clone();
        let n = metadata.num_row_groups();
        let initial = file
            .extension::<ParquetAccessPlan>()
            .cloned()
            .unwrap_or_else(|| ParquetAccessPlan::new_all(n));
        if initial.len() != n {
            return unchanged(file);
        }
        let mut access = RowGroupAccessPlanFilter::new(initial);
        if let Some(range) = &file.range {
            access.prune_by_range(
                metadata.row_groups(),
                range,
                opts.row_group_range_assignment,
            );
        }
        let mut remaining = access.build();
        let mut waiting = self.filters.clone();
        let mut window_size = 1;
        let mut finished = false;
        let next_file = move || {
            if finished {
                return None;
            }
            let mut predicates = vec![];
            waiting.retain(|expr| match bounds(expr) {
                Bounds::Pending => true,
                Bounds::Unavailable => false,
                Bounds::Ready(key, r, nulls) => {
                    if let Some(p) = range_expr(key, r, nulls, &schema) {
                        predicates.push(p)
                    }
                    false
                }
            });
            if !predicates.is_empty() {
                remaining =
                    self.prune(remaining.clone(), &metadata, schema.clone(), predicates);
            }
            let next = remaining.row_group_index_iter().next()?;
            // Native scans with a promised order can reverse or sort groups;
            // keep their complete access plan so the reader preserves that order.
            if waiting.is_empty() || self.ordered {
                finished = true;
                return Some(Ok(file.clone().with_extension(remaining.clone())));
            }
            // Start immediately with one group. If delivery stays pending, grow
            // the read window so a large file needs only logarithmically many opens.
            let mut window = ParquetAccessPlan::new_none(n);
            for index in next..n.min(next + window_size) {
                window.set(index, remaining.inner()[index].clone());
                remaining.skip(index);
            }
            window_size *= 2;
            Some(Ok(file.clone().with_extension(window)))
        };
        Ok(stream::iter(std::iter::from_fn(next_file)).boxed())
    }

    fn prune(
        &self,
        access: ParquetAccessPlan,
        metadata: &ParquetMetaData,
        schema: SchemaRef,
        predicates: Vec<Arc<dyn PhysicalExpr>>,
    ) -> ParquetAccessPlan {
        let Some(pred) = PruningPredicateBuilder::new()
            .with_file_schema(schema.clone())
            .build(conjunction(predicates))
        else {
            return access;
        };
        let before = access.row_group_index_iter().count();
        let mut plan = RowGroupAccessPlanFilter::new(access);
        let metrics =
            ParquetFileMetrics::new(self.part, "runtime_minmax", &Default::default());
        plan.prune_by_statistics_with_metadata(&schema, metadata, &pred, &metrics);
        self.pruned.add(before - plan.remaining_row_group_count());
        plan.build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::datasource::physical_plan::FileScanConfigBuilder;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn pending_scan_reads_multiple_groups_per_open() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..128))],
        )?;
        let file = tempfile::NamedTempFile::new()?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(8))
            .build();
        let mut writer =
            ArrowWriter::try_new(file.reopen()?, schema.clone(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;

        let pending = PendingRuntimeFilterExpr::new(
            Arc::new(Column::new("k", 0)),
            0,
            PendingFilterKind::Bloom,
        );
        let parquet = ParquetSource::new(schema)
            .with_predicate(Arc::new(pending))
            .with_pushdown_filters(true);
        let scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet),
        )
        .with_file(PartitionedFile::new(
            file.path().to_string_lossy(),
            file.as_file().metadata()?.len(),
        ))
        .with_batch_size(Some(8))
        .build();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        let scan = with_runtime_row_group_pruning(&plan).unwrap();
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(2));
        let batches: Vec<_> = scan.execute(0, ctx.task_ctx())?.try_collect().await?;
        assert!(batches.iter().all(|b| b.num_rows() <= 2));
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            128
        );
        let opens = scan
            .metrics()
            .unwrap()
            .sum_by_name("files_opened")
            .unwrap()
            .as_usize();
        assert!(
            opens <= 5,
            "opened one file {opens} times for 16 row groups"
        );
        Ok(())
    }
}
