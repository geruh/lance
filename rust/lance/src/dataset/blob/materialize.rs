// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::{FutureExt, future::BoxFuture};
use lance_core::{Result, datatypes::Schema};
use lance_table_runtime::blob as runtime;
use lance_table_runtime::fragment::FragmentReadContext;

use crate::Dataset;

pub use runtime::{
    BlobMaterializationAdmission, BlobMaterializationContext, MaterializedBlobBatch,
    blob_v2_descriptor_schema, public_blob_v2_binary_output_schema, schema_has_blob_v2_binary_view,
    split_batch_by_bytes,
};

pub fn materialize_blob_v2_binary_batch_with_admission_on_context<'a>(
    read_ctx: &'a FragmentReadContext,
    output_schema: &'a Schema,
    batch: RecordBatch,
    context: &'a Arc<BlobMaterializationContext>,
    admission: BlobMaterializationAdmission,
) -> BoxFuture<'a, Result<MaterializedBlobBatch>> {
    async move {
        let manifest = read_ctx.manifest().ok_or_else(|| {
            lance_core::Error::internal("FragmentReadContext missing manifest for blob v2 read")
        })?;
        runtime::materialize_blob_v2_binary_batch_with_admission_on_storage(
            read_ctx.storage(),
            manifest,
            output_schema,
            batch,
            context,
            admission,
        )
        .await
    }
    .boxed()
}

pub fn materialize_blob_v2_binary_batch_with_admission<'a>(
    dataset: &'a Arc<Dataset>,
    output_schema: &'a Schema,
    batch: RecordBatch,
    context: &'a Arc<BlobMaterializationContext>,
    admission: BlobMaterializationAdmission,
) -> BoxFuture<'a, Result<MaterializedBlobBatch>> {
    async move {
        let read_ctx = dataset.table_view().read_context();
        materialize_blob_v2_binary_batch_with_admission_on_context(
            &read_ctx,
            output_schema,
            batch,
            context,
            admission,
        )
        .await
    }
    .boxed()
}
