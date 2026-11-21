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

//! Advisory placement of complete storage groups; task bookkeeping is shared
//! with the ordinary scheduler, including retries and resource accounting.

use super::stage_has_input_collapse;
use crate::state::execution_stage::RunningStage;
use ballista_core::{JobId, serde::protobuf::AvailableVcores};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::{physical_plan::FileScanConfig, source::DataSourceExec};
use datafusion::physical_expr::GroupedPartitioning;
use datafusion::physical_plan::Partitioning;

pub(super) fn trace_enabled() -> bool {
    log::log_enabled!(log::Level::Debug)
}

pub(super) fn pick(
    budgets: &[&mut AvailableVcores],
    members: &[&str],
    stage: &RunningStage,
    job_id: &JobId,
) -> Option<(usize, usize)> {
    let group = stage.pending.front()?;
    let keys = stage.bucket_affinity.get_or_init(|| affinity_groups(stage));
    let available = budgets.iter().enumerate().filter(|(_, b)| b.vcores > 0);
    let Some(keys) = keys else {
        let (index, _) =
            available.max_by_key(|(_, b)| (b.vcores, b.executor_id.as_str()))?;
        return Some((index, usize::MAX));
    };

    let score = |id: &str| *blake3::keyed_hash(&keys[group], id.as_bytes()).as_bytes();
    let (index, executor) =
        available.max_by_key(|(_, b)| (score(&b.executor_id), b.executor_id.as_str()))?;

    // The unconstrained preference is only needed to explain fallback.
    if !members.is_empty() {
        let preferred = members.iter().copied().max_by_key(|id| (score(id), *id));
        let reason = if preferred == Some(executor.executor_id.as_str()) {
            "preferred"
        } else if budgets
            .iter()
            .any(|b| Some(b.executor_id.as_str()) == preferred)
        {
            "preferred-capacity-exhausted"
        } else {
            "preferred-ineligible"
        };
        log::debug!(
            "bucket-affinity job={job_id} stage={} group={group} preferred={preferred:?} executor={} reason={reason}",
            stage.stage_id,
            executor.executor_id
        );
    }
    Some((index, 1))
}

fn affinity_groups(stage: &RunningStage) -> Option<Vec<[u8; 32]>> {
    if stage_has_input_collapse(&stage.plan) {
        return None;
    }
    let mut layout: Option<&GroupedPartitioning> = None;
    let mut sources = Vec::new();
    let traversal = stage
        .plan
        .apply(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(TreeNodeRecursion::Stop);
            };
            let Some(Partitioning::Grouped(grouped)) = &config.output_partitioning else {
                return Ok(TreeNodeRecursion::Stop);
            };
            if grouped.partition_count() != stage.pending.total_partitions()
                || layout.is_some_and(|other| !other.compatible_layout(grouped))
            {
                return Ok(TreeNodeRecursion::Stop);
            }
            layout = Some(grouped);
            let store = blake3::hash(config.object_store_url.as_str().as_bytes());
            for file in config.file_groups.iter().flat_map(|group| group.iter()) {
                let mut hash = blake3::Hasher::new_keyed(store.as_bytes());
                hash.update(&file.object_meta.size.to_le_bytes());
                hash.update(file.object_meta.location.as_ref().as_bytes());
                sources.push(*hash.finalize().as_bytes());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("affinity plan visitor is infallible");
    if traversal == TreeNodeRecursion::Stop {
        return None;
    }

    // Input order can change when the optimizer swaps build and probe.
    let layout = layout?;
    sources.sort_unstable();
    let scheme = blake3::hash(layout.scheme().as_bytes());
    let namespace = blake3::keyed_hash(scheme.as_bytes(), sources.as_flattened());
    Some(
        layout
            .group_ids()
            .iter()
            .map(|id| *blake3::keyed_hash(namespace.as_bytes(), id).as_bytes())
            .collect(),
    )
}
