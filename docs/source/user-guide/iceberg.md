<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Iceberg (experimental)

The `ballista-iceberg` crate (`integrations/iceberg`) lets Ballista scan
[Apache Iceberg](https://iceberg.apache.org/) tables. On top of
[iceberg-datafusion](https://github.com/apache/datafusion-iceberg), it adds the
codecs that send Iceberg tables and scans between the client, the scheduler and
the executors.

This integration uses DataFusion 56 and the Ballista crates in the same
checkout. It has a separate Cargo workspace and lockfile in `integrations/iceberg`.
Follow the [DataFusion 56 setup](storage-partition-joins.md#testing-with-datafusion-56)
and use the same override in both workspaces.

```shell
uv run dev/configure_storage_partition_join.py ../datafusion-d100
cargo test --manifest-path integrations/iceberg/Cargo.toml --config .local/spj-cargo.toml \
  --profile ci --features scheduler,executor --test scan --test codec --test flight_sql
```

Iceberg support is experimental. Its behavior and API may change.

## Usage

Ready the session with `register_iceberg`, then mount an Iceberg catalog:

```rust
use std::sync::Arc;

use ballista::prelude::{SessionConfigExt, SessionContextExt};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use ballista_iceberg::register_iceberg;
use iceberg_datafusion::IcebergCatalogProvider;

let state = SessionStateBuilder::new()
    .with_config(SessionConfig::new_with_ballista())
    .with_default_features()
    .build();
let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;

ctx.register_catalog("rest", Arc::new(IcebergCatalogProvider::catalog_builder(catalog).build().await?));
ctx.sql("SELECT * FROM rest.ns.t").await?.show().await?;
```

For a single live table, use `IcebergTableProvider::from_catalog(catalog, ident)`.
For a historical snapshot use `IcebergTableProvider::from_table(table, Some(snapshot_id))`.

## Bucketed storage partition joins

Enable [storage partition joins](storage-partition-joins.md) and optional
regrouping in the session before calling `register_iceberg`.

```rust
let config = SessionConfig::new_with_ballista()
    .set_bool("ballista.optimizer.storage_partition_join", true)
    .set_bool("ballista.optimizer.storage_partition_join_regroup", true);
```

Iceberg's `bucket(N, k)` hashes `k` and reduces the masked hash modulo `N`.
The scheduler reads the resulting bucket IDs from the manifest. For the
same integer key, buckets 0 and 4 of an 8-bucket table both match bucket 0
of a 4-bucket table because `bucket(8, k) % 4 = bucket(4, k)`. The resolver regroups
file tasks on the finer side and sends each executor only its assigned groups.
The original Iceberg reader applies deletes and predicates.

The prototype accepts one integer or long bucket transform with 1 to 65,536
buckets. It keeps an extra slot for NULL, so 8 and 4 buckets appear as 9 and 5
groups in `EXPLAIN`. The minimum partition setting includes that slot. Missing
keys, mixed partition specs, and unsupported transforms use ordinary scans.

For a local comparison on two 65,536-row tables, run the optional benchmark.
It warms both configurations and compares output for four timed queries in
off, on, on, off order.

```shell
cargo test --manifest-path integrations/iceberg/Cargo.toml --config .local/spj-cargo.toml \
  --profile ci --test scan -- benchmark_bucket_join --ignored --nocapture
```

## SQL clients

Flight SQL clients (JDBC, ADBC, BI tools) send SQL to the scheduler, which plans
it, so they hold no catalog. To let them query Iceberg tables, mount catalogs
on the scheduler with `SchedulerConfigExt::with_iceberg` (the `scheduler`
feature), which also adds the Iceberg codecs:

```rust
use ballista_iceberg::SchedulerConfigExt;

let rest = IcebergCatalogProvider::catalog_builder(catalog).build().await?;
let config = SchedulerConfig::default()
    .with_flight_sql(true)
    .with_iceberg([("rest", Arc::new(rest) as _)]);
```

Executors add the codecs with `ExecutorProcessConfigExt::with_iceberg` (the
`executor` feature):

```rust
use ballista_iceberg::ExecutorProcessConfigExt;

let config = ExecutorProcessConfig::default().with_iceberg();
```

Both keep any codecs the config already has, and the scheduler keeps its
session builder, mounting the catalogs on each session it builds. Call each
once, passing the scheduler every catalog: a second call adds the codecs
again, so the scheduler's would no longer match the executors'. A client can
then run `SELECT * FROM rest.ns.t`. Tables are pinned the same way as on the
client, while the scheduler plans the query.

## How it works

Ballista sends the client's plan to the scheduler, and each stage's plan to
the executors, as bytes. The codecs replace each live Iceberg table with one
version of it: the location of its metadata file and its serialized `FileIO`.
Metadata files never change, so every node rebuilds exactly that version.

- **A catalog-backed table** is pinned to the version its catalog serves when
  the client plans the query. DataFusion looks up each table a query names
  once, so every scan of it, such as each side of a self-join, reads that
  version, and each new query reads the latest one.
- **A static table** is sent as the version it holds.
- **A scan** carries the file tasks planned for the pinned snapshot, including
  the selected groups and bucket labels. The scheduler lists files during
  planning. Serialized task size grows with the files assigned to the task.

Only the node that plans a query talks to a catalog: the client, or the
scheduler for SQL clients. Executors never need catalog configuration.

## Combining with other table formats

`register_iceberg` and `with_iceberg` add the Iceberg codecs after the codecs
already set, with `ComposedLogicalExtensionCodec` and DataFusion's
`ComposedPhysicalExtensionCodec` (see
[Combining Codecs](extending-components.md#combining-codecs)). To read tables
of another format too, such as Delta, set its codecs first: on the session's
`SessionConfig` before calling `register_iceberg`, and on `SchedulerConfig` and
`ExecutorProcessConfig` before calling `with_iceberg`. Clients, the scheduler
and executors must all set the same codecs in the same order.

## Limitations

- **Reads only.** `INSERT INTO` an Iceberg table fails with "isn't supported
  on Ballista yet".
- **No metadata tables.** Tables such as `t$snapshots` can't be sent to the
  scheduler yet.
- **No encrypted tables.** A table with `encryption.key-id` set fails to load
  on the scheduler and executors, which have no key management client.
- **Storage credentials travel in plain text.** Each table's serialized
  `FileIO` includes them, so the links between client, scheduler and executors
  must be trusted.
- **A view keeps the version from when it was created.** DataFusion stores a
  view as a planned query, and tables are pinned when a query is planned. The
  same goes for a `DataFrame` or a Flight SQL prepared statement run more than
  once: each run reads the version from when it was planned. To read newer
  commits, recreate the view or plan the query again.
- **A separately deployed scheduler and executors** must link
  `ballista-iceberg` and be readied with `with_iceberg` (see
  [SQL clients](#sql-clients)). The tests cover standalone mode and an
  in-process scheduler serving Flight SQL.
- **`ctx.catalog(name)` returns a wrapper.** `register_iceberg` wraps each
  catalog to pin its tables, so the result doesn't downcast to the type you
  registered. Keep the `Arc` you registered to reach it.
