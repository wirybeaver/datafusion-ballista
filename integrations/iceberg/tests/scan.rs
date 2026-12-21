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

//! Scans Iceberg tables with standalone Ballista.

mod common;

#[cfg(test)]
mod standalone {
    use std::path::Path;
    use std::sync::Arc;

    use ballista::prelude::{SessionConfigExt, SessionContextExt};
    use ballista_core::config::{
        BALLISTA_ADAPTIVE_PLANNER_ENABLED, BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK,
    };
    use ballista_iceberg::register_iceberg;
    use datafusion::error::Result;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion::{assert_batches_eq, assert_batches_sorted_eq};

    use crate::common::{assert_standalone_scans, catalog_table, insert, memory_catalog};

    #[tokio::test]
    async fn should_scan_latest_and_older_versions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert_standalone_scans(memory_catalog(dir.path()).await).await
    }

    // A known limitation: a view stores its planned query, and tables are
    // pinned when a query is planned.
    #[tokio::test]
    async fn should_keep_a_views_version() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new_with_ballista())
            .with_default_features()
            .build();
        let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;
        ctx.register_table("t", Arc::new(catalog_table(&catalog).await))?;

        insert(&catalog, "(1, 'a')").await;
        ctx.sql("CREATE VIEW v AS SELECT * FROM t").await?;
        insert(&catalog, "(2, 'b')").await;

        let result = ctx.sql("SELECT * FROM v").await?.collect().await?;
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "+----+------+",
        ];
        assert_batches_eq!(expected, &result);

        Ok(())
    }

    /// Standalone Ballista over `ns.t` holding `(1, 'a'), (2, 'b')`, splitting
    /// every stage into one task per partition, so each branch of a union runs
    /// in a task of its own.
    async fn split_stage_context(dir: &Path, adaptive: bool) -> Result<SessionContext> {
        let catalog = memory_catalog(dir).await;
        insert(&catalog, "(1, 'a'), (2, 'b')").await;
        let config = SessionConfig::new_with_ballista()
            .set_str(BALLISTA_ADAPTIVE_PLANNER_ENABLED, &adaptive.to_string())
            .set_str(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, "1");
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;
        ctx.register_table("t", Arc::new(catalog_table(&catalog).await))?;
        Ok(ctx)
    }

    const UNION: &str = "SELECT id, name FROM t UNION ALL SELECT id, name FROM t";

    #[tokio::test]
    async fn should_union_scans_on_a_split_stage() -> Result<()> {
        let dir = tempfile::tempdir()?;
        for adaptive in [false, true] {
            let ctx = split_stage_context(dir.path(), adaptive).await?;
            let expected = [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 1  | a    |",
                "| 1  | a    |",
                "| 2  | b    |",
                "| 2  | b    |",
                "+----+------+",
            ];

            let result = ctx.sql(UNION).await?.collect().await?;
            assert_batches_sorted_eq!(expected, &result);

            let sorted = format!("{UNION} ORDER BY id");
            let result = ctx.sql(&sorted).await?.collect().await?;
            assert_batches_eq!(expected, &result);
        }
        Ok(())
    }

    type Tables = Vec<(&'static str, Arc<iceberg_datafusion::IcebergTableProvider>)>;

    async fn write_bucket_tables(dir: &Path, rows: &str) -> Result<Tables> {
        use iceberg::spec::{
            NestedField, PartitionSpec, PrimitiveType, Schema, Transform, Type,
        };
        use iceberg::{NamespaceIdent, TableCreation, TableIdent};
        use iceberg_datafusion::{IcebergTableProvider, to_datafusion_error};

        let catalog = memory_catalog(dir).await;
        let writer = SessionContext::new();
        let mut tables = Vec::new();
        let ns = NamespaceIdent::new("ns".to_owned());
        for (name, count) in [("items", 8), ("orders", 4)] {
            let schema = Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                ])
                .build()
                .map_err(to_datafusion_error)?;
            let spec = PartitionSpec::builder(schema.clone())
                .add_partition_field("id", "id_bucket", Transform::Bucket(count))
                .and_then(|builder| builder.build())
                .map_err(to_datafusion_error)?;
            let creation = TableCreation::builder()
                .name(name.into())
                .schema(schema)
                .partition_spec(spec.into_unbound())
                .build();
            catalog
                .create_table(&ns, creation)
                .await
                .map_err(to_datafusion_error)?;
            let provider = Arc::new(
                IcebergTableProvider::from_catalog(
                    catalog.clone(),
                    TableIdent::new(ns.clone(), name.into()),
                )
                .await?,
            );
            writer.register_table(name, provider.clone())?;
            writer
                .sql(&format!("INSERT INTO {name} {rows}"))
                .await?
                .collect()
                .await?;
            tables.push((name, provider));
        }

        Ok(tables)
    }

    async fn join_context(tables: &Tables, enabled: bool) -> Result<SessionContext> {
        use ballista_core::config::{
            BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES,
            BALLISTA_STORAGE_PARTITION_JOIN, BALLISTA_STORAGE_PARTITION_JOIN_REGROUP,
        };
        let config = SessionConfig::new_with_ballista()
            .with_target_partitions(12)
            .set_str(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, "1")
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, enabled)
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN_REGROUP, true)
            .set_u64(BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES, 0)
            .with_ballista_broadcast_join_threshold_bytes(0)
            .with_ballista_broadcast_join_threshold_rows(0);
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;
        for (name, provider) in tables {
            ctx.register_table(*name, provider.clone())?;
        }
        Ok(ctx)
    }

    async fn explain(ctx: &SessionContext, sql: &str) -> Result<String> {
        let plan = ctx.sql(&format!("EXPLAIN {sql}")).await?.collect().await?;
        Ok(datafusion::common::test_util::batches_to_string(&plan))
    }

    #[tokio::test]
    async fn bucket_join_uses_manifest_groups_across_split_tasks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let tables = write_bucket_tables(
            dir.path(),
            "VALUES (12), (15), (18), (13), (13), (NULL)",
        )
        .await?;
        let ctx = join_context(&tables, true).await?;
        // 12 and 18 belong to bucket 4, 15 to bucket 0. All three must
        // reach bucket 0 of the four-bucket input. Duplicate 13 joins four times.
        let sql = "SELECT i.id FROM items i JOIN orders o ON i.id = o.id";
        let plan = explain(&ctx, sql).await?;
        assert!(plan.contains("selected: aligned 9/5 groups"), "{plan}");
        let equal =
            explain(&ctx, "SELECT i.id FROM items i JOIN items j ON i.id = j.id").await?;
        assert!(
            equal.contains("selected: compatible storage groups"),
            "{equal}"
        );
        let rows = ctx.sql(sql).await?.collect().await?;
        assert_batches_sorted_eq!(
            [
                "+----+", "| id |", "+----+", "| 12 |", "| 13 |", "| 13 |", "| 13 |",
                "| 13 |", "| 15 |", "| 18 |", "+----+"
            ],
            &rows
        );
        Ok(())
    }

    /// Local end-to-end comparison on the same immutable Iceberg files.
    #[tokio::test]
    #[ignore = "manual timing run"]
    async fn benchmark_bucket_join() -> Result<()> {
        use datafusion::common::test_util::batches_to_string;
        use std::time::Instant;

        let dir = tempfile::tempdir()?;
        let tables = write_bucket_tables(
            dir.path(),
            "SELECT nullif(id, 0) AS id FROM range(65536) AS t(id)",
        )
        .await?;
        let off = join_context(&tables, false).await?;
        let on = join_context(&tables, true).await?;
        let sql = "SELECT count(*), sum(i.id) FROM items i JOIN orders o ON i.id = o.id";
        let baseline = explain(&off, sql).await?;
        let aligned = explain(&on, sql).await?;
        assert!(baseline.contains("Hash(["), "{baseline}");
        assert!(
            aligned.contains("selected: aligned 9/5 groups")
                && !aligned.contains("Hash(["),
            "{aligned}"
        );

        let run = async |ctx: &SessionContext| ctx.sql(sql).await?.collect().await;
        let expected = batches_to_string(&run(&off).await?);
        assert_eq!(batches_to_string(&run(&on).await?), expected);
        for enabled in [false, true, true, false] {
            let ctx = if enabled { &on } else { &off };
            let start = Instant::now();
            let results = run(ctx).await?;
            let elapsed = start.elapsed();
            assert_eq!(batches_to_string(&results), expected);
            println!("SPJ={enabled} elapsed={elapsed:?}");
        }
        Ok(())
    }
}
