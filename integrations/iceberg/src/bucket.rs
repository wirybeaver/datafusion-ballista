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

//! Plan Iceberg bucket groups from the files of one pinned snapshot.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use ballista_core::config::BallistaConfig;
use ballista_core::execution_plans::plan_algebra::{
    PartitionSliceableResolver, slice_by_global_partition,
};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{
    HashMap, Result, Statistics, exec_datafusion_err, exec_err, not_impl_err,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{
    PartitionMapping, Partitioning, PartitioningRelationship, PhysicalExprRef,
    PhysicalPartitioning, expressions::Column,
};
use datafusion::physical_plan::ExecutionPlan;
use futures::stream::BoxStream;
use iceberg::scan::FileScanTask;
use iceberg::spec::{Literal, PrimitiveLiteral, Transform};
use iceberg::table::Table;
use iceberg_datafusion::codec::FileScanTaskProviderCodec;
use iceberg_datafusion::read::{
    EagerFileScanTaskProvider, FileScanTaskProvider, FileScanTaskProviderBuilder,
    FileScanTaskProviderContext, IcebergDataSource,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Layout {
    buckets: u32,
    ids: Vec<Option<u32>>,
}

/// Only integer and long keys are accepted. Iceberg hashes both as little-endian i64.
#[derive(Debug, Clone)]
struct IcebergBucketPartitioning {
    keys: Vec<PhysicalExprRef>,
    layout: Arc<Layout>,
}

impl fmt::Display for IcebergBucketPartitioning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "IcebergBucket({}, buckets={})",
            self.keys[0], self.layout.buckets
        )
    }
}

impl PhysicalPartitioning for IcebergBucketPartitioning {
    fn keys(&self) -> &[PhysicalExprRef] {
        &self.keys
    }
    fn partition_count(&self) -> usize {
        self.layout.ids.len()
    }
    fn with_keys(&self, keys: Vec<PhysicalExprRef>) -> Arc<dyn PhysicalPartitioning> {
        Arc::new(Self {
            keys,
            layout: Arc::clone(&self.layout),
        })
    }
    fn relationship(
        &self,
        target: &dyn PhysicalPartitioning,
    ) -> PartitioningRelationship {
        use PartitioningRelationship::{Equal, SourceFiner, Unproven};
        let Some(other) = target.downcast_ref::<Self>() else {
            return Unproven;
        };
        if self.layout == other.layout {
            return Equal;
        }
        let (n, m) = (self.layout.buckets, other.layout.buckets);
        if n < m {
            return other.relationship(self).reverse();
        }
        if n == m || !n.is_multiple_of(m) {
            return Unproven;
        }
        let slots: HashMap<_, _> = other
            .layout
            .ids
            .iter()
            .copied()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        let Some(fine_to_coarse) = self
            .layout
            .ids
            .iter()
            .map(|id| slots.get(&id.map(|bucket| bucket % m)).copied())
            .collect::<Option<Vec<_>>>()
        else {
            return Unproven;
        };
        SourceFiner(PartitionMapping { fine_to_coarse })
    }
    fn select_partitions(&self, indices: &[usize]) -> Result<Partitioning> {
        Ok(Partitioning::Custom(Arc::new(self.slice(indices)?)))
    }
}

impl IcebergBucketPartitioning {
    fn slice(&self, indices: &[usize]) -> Result<Self> {
        let ids = slice_by_global_partition(
            &self.layout.ids,
            indices,
            "Iceberg",
            "bucket IDs",
        )?;
        Ok(Self {
            keys: self.keys.clone(),
            layout: Arc::new(Layout {
                buckets: self.layout.buckets,
                ids,
            }),
        })
    }
}

#[derive(Debug)]
struct BucketTasks {
    files: Arc<EagerFileScanTaskProvider>,
    partitioning: IcebergBucketPartitioning,
}

impl BucketTasks {
    fn new(groups: Vec<Vec<FileScanTask>>, key: Column, layout: Layout) -> Result<Self> {
        if groups.len() != layout.ids.len() || layout.buckets == 0 {
            return exec_err!("Invalid Iceberg bucket layout");
        }
        Ok(Self {
            files: Arc::new(EagerFileScanTaskProvider::try_new(groups)?),
            partitioning: IcebergBucketPartitioning {
                keys: vec![Arc::new(key)],
                layout: Arc::new(layout),
            },
        })
    }
}

impl FileScanTaskProvider for BucketTasks {
    fn partitioning(&self) -> Partitioning {
        Partitioning::Custom(Arc::new(self.partitioning.clone()))
    }
    fn open(
        self: Arc<Self>,
        partition: usize,
        ctx: FileScanTaskProviderContext<'_>,
    ) -> Result<BoxStream<'static, Result<FileScanTask>>> {
        Arc::clone(&self.files).open(partition, ctx)
    }
    fn partition_statistics(
        &self,
        partition: Option<usize>,
        schema: &Schema,
    ) -> Result<Statistics> {
        self.files.partition_statistics(partition, schema)
    }
    fn fmt_as(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ", layout={}", self.partitioning)
    }
}

pub(crate) async fn plan_files(
    state: &dyn Session,
    table: &Table,
    snapshot: Option<i64>,
    schema: &SchemaRef,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Arc<dyn FileScanTaskProvider>> {
    let tasks = FileScanTaskProviderBuilder::new(
        state.task_ctx(),
        table.clone(),
        Arc::clone(schema),
    )
    .with_snapshot_id(snapshot)
    .with_filters(filters)
    .build()
    .await?;
    let Some(config) = state.config_options().extensions.get::<BallistaConfig>() else {
        return Ok(tasks);
    };
    if !config.storage_partition_join_enabled()
        || config.storage_join_fallback()?.is_some()
        || limit.is_some()
    {
        return Ok(tasks);
    }
    let Some(eager) =
        (tasks.as_ref() as &dyn Any).downcast_ref::<EagerFileScanTaskProvider>()
    else {
        return Ok(tasks);
    };
    let spec = table.metadata().default_partition_spec();
    let [field] = spec.fields() else {
        return Ok(tasks);
    };
    let Transform::Bucket(count @ 1..=65536) = field.transform else {
        return Ok(tasks);
    };
    let Some(column) = table
        .metadata()
        .current_schema()
        .field_by_id(field.source_id)
    else {
        return Ok(tasks);
    };
    let Ok(index) = schema.index_of(&column.name) else {
        return Ok(tasks);
    };
    if !matches!(
        schema.field(index).data_type(),
        DataType::Int32 | DataType::Int64
    ) {
        return Ok(tasks);
    }
    let mut groups = vec![Vec::new(); count as usize + 1];
    for task in eager.tasks() {
        // A previous partition spec may still have live files in this snapshot.
        if task.partition_spec().map(|s| s.spec_id()) != Some(spec.spec_id())
            || task.schema().field_by_name(&column.name).map(|f| f.id)
                != Some(field.source_id)
        {
            return Ok(Arc::clone(&tasks));
        }
        let slot = match task.partition().and_then(|p| p.fields().first()) {
            Some(Some(Literal::Primitive(PrimitiveLiteral::Int(id))))
                if (0..count as i32).contains(id) =>
            {
                *id as usize
            }
            Some(None) => count as usize,
            _ => return Ok(Arc::clone(&tasks)),
        };
        groups[slot].push(task.clone());
    }
    let layout = Layout {
        buckets: count,
        ids: (0..count).map(Some).chain([None]).collect(),
    };
    Ok(Arc::new(BucketTasks::new(
        groups,
        Column::new(&column.name, index),
        layout,
    )?))
}

/// The upstream codec transports schema, file IO and limits. Only the custom
/// provider payload needs the task-local bucket labels and file groups.
#[derive(Debug)]
pub(crate) struct BucketCodec;

#[derive(Serialize, Deserialize)]
struct BucketWire<G> {
    name: String,
    index: usize,
    layout: Arc<Layout>,
    groups: G,
}

impl FileScanTaskProviderCodec for BucketCodec {
    fn try_encode(
        &self,
        provider: &dyn FileScanTaskProvider,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        let Some(tasks) = (provider as &dyn Any).downcast_ref::<BucketTasks>() else {
            return not_impl_err!("Expected an eager or bucketed Iceberg scan");
        };
        let key = tasks.partitioning.keys[0].downcast_ref::<Column>().unwrap();
        let wire = BucketWire {
            name: key.name().to_owned(),
            index: key.index(),
            layout: Arc::clone(&tasks.partitioning.layout),
            groups: tasks.files.groups(),
        };
        rmp_serde::encode::write_named(buf, &wire)
            .map_err(|e| exec_datafusion_err!("Cannot encode Iceberg bucket tasks: {e}"))
    }
    fn try_decode(
        &self,
        buf: &[u8],
        _ctx: &TaskContext,
    ) -> Result<Arc<dyn FileScanTaskProvider>> {
        let wire: BucketWire<Vec<Vec<FileScanTask>>> = rmp_serde::from_slice(buf)
            .map_err(|e| {
                exec_datafusion_err!("Cannot decode Iceberg bucket tasks: {e}")
            })?;
        Ok(Arc::new(BucketTasks::new(
            wire.groups,
            Column::new(&wire.name, wire.index),
            Arc::unwrap_or_clone(wire.layout),
        )?))
    }
}

#[derive(Debug)]
pub(crate) struct IcebergResolver(Option<Arc<dyn PartitionSliceableResolver>>);

fn source(plan: &Arc<dyn ExecutionPlan>) -> Option<&IcebergDataSource> {
    plan.downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref()
}

impl IcebergResolver {
    pub(crate) fn new(
        previous: Option<Arc<dyn PartitionSliceableResolver>>,
    ) -> Arc<Self> {
        Arc::new(Self(previous))
    }
}

impl PartitionSliceableResolver for IcebergResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        indices: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        let Some(scan) = source(plan) else {
            return self
                .0
                .as_ref()?
                .restrict_to_partitions(plan, children, indices);
        };
        let provider = scan.file_scan_task_provider() as &dyn Any;
        let restricted = if let Some(tasks) = provider.downcast_ref::<BucketTasks>() {
            slice_by_global_partition(tasks.files.groups(), indices, "Iceberg", "files")
                .and_then(|groups| {
                    Ok(Arc::new(BucketTasks {
                        files: Arc::new(EagerFileScanTaskProvider::try_new(groups)?),
                        partitioning: tasks.partitioning.slice(indices)?,
                    }) as Arc<dyn FileScanTaskProvider>)
                })
        } else {
            let tasks = provider.downcast_ref::<EagerFileScanTaskProvider>()?;
            slice_by_global_partition(tasks.groups(), indices, "Iceberg", "files")
                .and_then(EagerFileScanTaskProvider::try_new)
                .map(|p| Arc::new(p) as Arc<dyn FileScanTaskProvider>)
        };
        Some(
            restricted
                .and_then(|p| scan.with_file_scan_task_provider(p))
                .map(DataSourceExec::from_data_source)
                .map(|p| p as _),
        )
    }

    fn regroup(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        mapping: &PartitionMapping,
        target: &dyn PhysicalPartitioning,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(scan) = source(plan) else {
            return match &self.0 {
                Some(prev) => prev.regroup(plan, mapping, target),
                None => Ok(None),
            };
        };
        if scan.fetch().is_some() {
            return Ok(None);
        }
        let Some(tasks) =
            (scan.file_scan_task_provider() as &dyn Any).downcast_ref::<BucketTasks>()
        else {
            return Ok(None);
        };
        let Some(coarse) = target.downcast_ref::<IcebergBucketPartitioning>() else {
            return Ok(None);
        };
        let mut groups = vec![Vec::new(); coarse.partition_count()];
        for (files, &slot) in tasks.files.groups().iter().zip(&mapping.fine_to_coarse) {
            groups[slot].extend_from_slice(files);
        }
        let provider = BucketTasks {
            files: Arc::new(EagerFileScanTaskProvider::try_new(groups)?),
            partitioning: IcebergBucketPartitioning {
                keys: tasks.partitioning.keys.clone(),
                layout: Arc::clone(&coarse.layout),
            },
        };
        Ok(Some(DataSourceExec::from_data_source(
            scan.with_file_scan_task_provider(Arc::new(provider))?,
        )))
    }
}
