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

use crate::cluster::memory::InMemoryClusterState;
use crate::cluster::{BoundTask, ClusterState};
use crate::config::TaskDistributionPolicy;
use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::execution_graph::{ExecutionGraph, TaskDescription};
use crate::state::task_builder::restrict_plan_to_partitions;
use crate::state::task_manager::JobInfoCache;
use crate::test_utils::{mock_completed_task, mock_executor};
use ballista_core::JobId;
use ballista_core::config::{
    BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES, BALLISTA_STORAGE_PARTITION_JOIN,
    BALLISTA_STORAGE_PARTITION_JOIN_DIVISOR,
};
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::scheduler::ExecutorData;
use ballista_core::storage_partitioning::{
    BucketFile, BucketedParquetManifest, BucketedParquetTable,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::{physical_plan::FileScanConfig, source::DataSourceExec};
use datafusion::prelude::{SessionConfig, SessionContext};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

async fn cluster(workers: &[(&str, u32)]) -> InMemoryClusterState {
    let cluster = InMemoryClusterState::default();
    for &(id, available_vcores) in workers {
        cluster
            .register_executor(
                mock_executor(id.into()),
                ExecutorData {
                    executor_id: id.into(),
                    total_vcores: 16,
                    available_vcores,
                },
            )
            .await
            .unwrap();
    }
    cluster
}

async fn job(id: &JobId) -> Arc<HashMap<JobId, JobInfoCache>> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new_with_ballista()
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true)
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN_DIVISOR, true)
            .set_u64(BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES, 0)
            .with_ballista_broadcast_join_threshold_bytes(0),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    for (name, buckets) in [("a", 8), ("b", 4)] {
        let files = (0..buckets)
            .map(|bucket| BucketFile {
                path: format!("snapshot/{name}/{bucket}.parquet"),
                size: 4096,
                bucket: Some(bucket),
                num_rows: Some(32),
            })
            .collect();
        ctx.register_table(
            name,
            Arc::new(
                BucketedParquetTable::try_new(
                    schema.clone(),
                    BucketedParquetManifest {
                        object_store_url: "file://".into(),
                        key: "id".into(),
                        buckets,
                        files,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    }
    let logical = ctx
        .sql("select a.id from a join b on a.id=b.id")
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let mut graph =
        AdaptiveExecutionGraph::try_new("scheduler", id, "", &ctx, &logical, 0, None)
            .await
            .unwrap();
    assert!(graph.revive());
    Arc::new(HashMap::from([(
        id.clone(),
        JobInfoCache::new(Box::new(graph)),
    )]))
}

fn placements(tasks: &[BoundTask]) -> BTreeMap<usize, String> {
    let placements: BTreeMap<_, _> = tasks
        .iter()
        .map(|(worker, task)| {
            assert_eq!(task.global_input_partition_ids.len(), 1);
            (task.global_input_partition_ids[0], worker.clone())
        })
        .collect();
    assert_eq!(placements.len(), tasks.len(), "a group was bound twice");
    placements
}

async fn place(
    id: &str,
    workers: &[(&str, u32)],
    eligible: Option<HashSet<String>>,
) -> BTreeMap<usize, String> {
    let tasks = cluster(workers)
        .await
        .bind_schedulable_tasks(
            TaskDistributionPolicy::BucketAffinity,
            job(&id.into()).await,
            eligible,
        )
        .await
        .unwrap();
    placements(&tasks)
}

#[tokio::test]
async fn preferences_are_stable_across_jobs_and_membership_changes() {
    let original = place("first", &[("a", 16), ("b", 16)], None).await;
    assert!(original.keys().copied().eq(0..5));
    let repeated = place("repeat", &[("b", 16), ("a", 16)], None).await;
    assert_eq!(original, repeated);

    let expanded = place("expanded", &[("c", 16), ("a", 16), ("b", 16)], None).await;
    for (group, worker) in original {
        assert!(expanded[&group] == worker || expanded[&group] == "c");
    }
}

#[tokio::test]
async fn affinity_uses_only_eligible_workers_with_capacity() {
    let saturated = place("busy", &[("a", 0), ("b", 16)], None).await;
    let restricted = place(
        "limited",
        &[("a", 16), ("b", 16)],
        Some(HashSet::from(["a".into()])),
    )
    .await;
    assert!(saturated.keys().copied().eq(0..5));
    assert!(saturated.values().all(|id| id == "b"));
    assert!(restricted.keys().copied().eq(0..5));
    assert!(restricted.values().all(|id| id == "a"));
}

fn input_files(task: &TaskDescription) -> Vec<String> {
    let plan = restrict_plan_to_partitions(
        task.plan.clone(),
        &task.global_input_partition_ids,
        None,
    )
    .unwrap();
    let mut files = Vec::new();
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
            let config = scan.data_source().downcast_ref::<FileScanConfig>().unwrap();
            files.extend(
                config
                    .file_groups
                    .iter()
                    .flat_map(|group| group.iter())
                    .map(|file| file.object_meta.location.to_string()),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    files.sort_unstable();
    files
}

#[tokio::test]
async fn executor_loss_retries_the_complete_aligned_group() {
    let id: JobId = "retry".into();
    let jobs = job(&id).await;
    let cluster = cluster(&[("a", 16), ("b", 16)]).await;
    let policy = TaskDistributionPolicy::BucketAffinity;
    let original = cluster
        .bind_schedulable_tasks(policy.clone(), jobs.clone(), None)
        .await
        .unwrap();
    let files = [
        "snapshot/a/0.parquet",
        "snapshot/a/4.parquet",
        "snapshot/b/0.parquet",
    ];
    let (lost, late_task) = original
        .iter()
        .find(|(_, task)| input_files(task) == files)
        .unwrap();

    cluster.remove_executor(lost).await.unwrap();
    {
        let mut graph = jobs[&id].execution_graph.write().await;
        graph.reset_stages_on_lost_executor(lost).unwrap();
        graph.revive();
    }
    let retried = cluster
        .bind_schedulable_tasks(policy, jobs.clone(), None)
        .await
        .unwrap();
    let expected = placements(&original);
    let actual = placements(&retried);
    assert!(
        actual.keys().eq(expected
            .iter()
            .filter(|(_, worker)| *worker == lost)
            .map(|(group, _)| group))
    );
    assert!(actual.values().all(|worker| worker != lost));
    let (_, retry) = retried
        .iter()
        .find(|(_, task)| {
            task.global_input_partition_ids == late_task.global_input_partition_ids
        })
        .unwrap();
    assert_eq!(input_files(retry), files);

    // A late success from the lost executor must not complete the retry.
    let late = mock_completed_task(late_task.clone(), lost);
    let mut graph = jobs[&id].execution_graph.write().await;
    let statuses = |graph: &dyn ExecutionGraph| {
        graph.stages()[&late_task.key.stage_id]
            .task_infos()
            .unwrap()
            .iter()
            .map(|task| task.task_status.clone())
            .collect::<Vec<_>>()
    };
    let before = statuses(graph.as_ref());
    graph
        .update_task_status(&mock_executor(lost.clone()), vec![late], 4, 4)
        .unwrap();
    assert_eq!(statuses(graph.as_ref()), before);
}
