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

//! Use iceberg-datafusion's task codec for distributed scans.
use ballista_core::serde::BallistaPhysicalExtensionCodec;
use datafusion_proto::physical_plan::{
    ComposedPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use iceberg::Runtime;
pub use iceberg_datafusion::codec::IcebergPhysicalCodec;
use std::sync::Arc;

pub(crate) fn after(
    codec: Option<Arc<dyn PhysicalExtensionCodec>>,
) -> Arc<dyn PhysicalExtensionCodec> {
    let base =
        codec.unwrap_or_else(|| Arc::new(BallistaPhysicalExtensionCodec::default()));
    let iceberg = IcebergPhysicalCodec::new(Runtime::new(&crate::wire::RUNTIME))
        .with_file_scan_task_provider_codec(Arc::new(crate::bucket::BucketCodec));
    Arc::new(ComposedPhysicalExtensionCodec::new(vec![
        base,
        Arc::new(iceberg),
    ]))
}
