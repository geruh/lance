// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::{FutureExt, future::BoxFuture};
use lance_core::{Result, datatypes::Schema};
use lance_table_runtime::blob as runtime;

use crate::dataset::ReadState;

pub use runtime::{
    BlobMaterializationAdmission, BlobMaterializationContext, MaterializedBlobBatch,
    blob_v2_descriptor_schema, public_blob_v2_binary_output_schema, schema_has_blob_v2_binary_view,
    split_batch_by_bytes,
};

pub fn materialize_blob_v2_binary_batch_with_admission_on_snapshot<'a>(
    snapshot: &'a Arc<ReadState>,
    output_schema: &'a Schema,
    batch: RecordBatch,
    context: &'a Arc<BlobMaterializationContext>,
    admission: BlobMaterializationAdmission,
) -> BoxFuture<'a, Result<MaterializedBlobBatch>> {
    async move {
        runtime::materialize_blob_v2_binary_batch_with_admission_on_storage(
            snapshot.storage(),
            snapshot.manifest(),
            output_schema,
            batch,
            context,
            admission,
        )
        .await
    }
    .boxed()
}
