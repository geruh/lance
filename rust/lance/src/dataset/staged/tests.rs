// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::dataset::write::WriteProgressFn;
use crate::dataset::{InsertBuilder, MergeInsertBuilder, WhenMatched, WhenNotMatched};
use crate::index::DatasetIndexExt;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, Int32Array, record_batch};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_table::format::RowIdMeta;
use lance_table::rowids::{RowIdSequence, write_row_ids};
use rstest::rstest;

fn id_batch(ids: impl IntoIterator<Item = i32>) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef;
    RecordBatch::try_from_iter([("id", ids)]).unwrap()
}

async fn ids(dataset: &Dataset) -> Vec<i32> {
    let batch = dataset.scan().try_into_batch().await.unwrap();
    let mut ids = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    ids
}

fn fragment_ids(dataset: &Dataset) -> Vec<u64> {
    dataset
        .manifest
        .fragments
        .iter()
        .map(|fragment| fragment.id)
        .collect()
}

fn staged_fragment_ids(state: &StagedReadState) -> Vec<u64> {
    state
        .read_ctx
        .fragments()
        .iter()
        .map(|fragment| fragment.id)
        .collect()
}

async fn staged_ids(state: &StagedReadState) -> Vec<i32> {
    let batch = Scanner::from_read_state(
        state.read_ctx.clone(),
        state.catalog.clone(),
        state.caches.clone(),
        state.history.clone(),
    )
    .try_into_batch()
    .await
    .unwrap();
    let mut ids = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    ids
}

async fn write_staged_append_for_test(
    tx: &StagedTransaction,
    batches: Vec<RecordBatch>,
    params: &WriteParams,
) -> WrittenFragments {
    let runtime_params = into_runtime_write_params(params.clone());
    let storage = tx.base.table_state.to_storage();
    let seed_table = tx.base.table_view().to_table();
    let seed_hook = LanceWriteSeedHook::new(tx.base.session.clone());
    let wm = tx.state.changes.working_manifest();
    let write_schema = wm.effective_write_schema().unwrap();
    let base_paths = wm.effective_base_paths();
    let target = AppendTarget {
        storage: &storage,
        schema: write_schema.as_ref(),
        base_paths: base_paths.as_ref(),
        data_storage_format: wm.data_storage_format(),
        uses_stable_row_ids: wm.uses_stable_row_ids(),
        writer_feature_flags: wm.writer_feature_flags(),
        seed_table: Some(&seed_table),
        seed_hook: Some(&seed_hook),
        seed_collector: None,
    };
    write_uncommitted_append_fragments(target, batches, &runtime_params)
        .await
        .unwrap()
}

async fn table_with_staged_append(uri: &str) -> (Dataset, StagedTransaction) {
    let dataset = InsertBuilder::new(uri)
        .with_params(&WriteParams {
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![id_batch(0..4)])
        .await
        .unwrap();
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![id_batch([10, 11])]).await.unwrap();
    (dataset, tx)
}

mod append;
mod correctness_audit;
mod delete_update;
mod mem_wal;
mod merge_insert;
mod narrow_primitives;
mod validation_internals;
