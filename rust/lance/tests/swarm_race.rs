// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Race a prepared embedding replacement with a real competing publication.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, RecordBatch, RecordBatchIterator, record_batch};
use futures::stream;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, WriteParams};
use lance::index::DatasetIndexExt;
use lance::{Dataset, Result};
use lance_core::utils::address::RowAddress;
use lance_index::{IndexType, scalar::ScalarIndexParams};
use lance_io::object_store::ObjectStore;
use lance_io::utils::tracking_store::IoStats;
use lance_table::format::{IndexMetadata, Manifest, Transaction as TableTransaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::LsmConfig;
use object_store::path::Path;
use tokio::sync::Notify;

#[derive(Debug)]
struct PauseReplacement {
    inner: Arc<dyn CommitHandler>,
    prepared: Notify,
    resume: Notify,
    versions: Mutex<Vec<u64>>,
    conflicts: AtomicUsize,
}

#[lance_derive::async_trait]
impl CommitHandler for PauseReplacement {
    fn is_manifest_write_once(&self) -> bool {
        self.inner.is_manifest_write_once()
    }

    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &ObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        let first = {
            let mut versions = self.versions.lock().unwrap();
            versions.push(manifest.version);
            versions.len() == 1
        };
        if first {
            self.prepared.notify_one();
            self.resume.notified().await;
        }
        let result = self
            .inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await;
        if matches!(result, Err(CommitError::CommitConflict)) {
            self.conflicts.fetch_add(1, Ordering::SeqCst);
        }
        result
    }
}

fn batch(start: i32, end: i32) -> RecordBatch {
    let ids = (start..end).collect::<Vec<_>>();
    let labels = ids.iter().map(|id| id + 100).collect::<Vec<_>>();
    let embeddings = ids.iter().map(|id| id + 1000).collect::<Vec<_>>();
    record_batch!(
        ("id", Int32, ids),
        ("label", Int32, labels),
        ("embedding", Int32, embeddings)
    )
    .unwrap()
}

async fn fixture(uri: &str, lsm: bool) -> Result<(Transaction, Vec<String>)> {
    let data = batch(0, 16);
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(data.clone())], data.schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await?;
    dataset.delete("id IN (1, 6, 9, 14)").await?;
    for name in ["embedding", "label"] {
        let index = dataset
            .create_index(
                &[name],
                IndexType::BTree,
                Some(name.into()),
                &ScalarIndexParams::default(),
                true,
            )
            .await?;
        assert_eq!(
            index.fragment_bitmap.unwrap().iter().collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
    }

    let mut packs = vec![];
    if lsm {
        dataset
            .upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_micro_table_bytes: 0,
                leaf_entries: 1,
                sst_leaves: 1,
                ..Default::default()
            }))
            .await?;
        let root = dataset
            .lsm_reader()
            .load_superblock(dataset.manifest())
            .await?
            .superblock
            .frag_root
            .unwrap();
        for (id, pack) in root.l2_packs.into_iter().enumerate() {
            assert_eq!((pack.min_frag_id, pack.max_frag_id), (id as u64, id as u64));
            packs.push(pack.object.unwrap().relative_path);
        }
        assert_eq!(packs.len(), 4);
    }
    // Stage using a separate session. A cached fragment here must not mask
    // an accidental full inventory load during the actual commit.
    let fragments = dataset.resolve_file_fragments().await?;
    assert_eq!(fragments[2].id(), 2);
    let replacement = fragments[2]
        .write_columns(
            stream::iter([Ok(record_batch!((
                "embedding",
                Int32,
                [10008, 10009, 10010, 10011]
            ))?)]),
            &dataset.schema().project(&["embedding"])?,
        )
        .await?;
    Ok((
        Transaction::new(
            dataset.version_id(),
            Operation::DataReplacement {
                replacements: vec![replacement],
                data_change: true,
            },
            None,
        ),
        packs,
    ))
}

fn touched_packs(io: &IoStats, packs: &[String]) -> Vec<usize> {
    packs
        .iter()
        .enumerate()
        .filter_map(|(id, path)| {
            io.requests
                .iter()
                .any(|request| request.path.as_ref().ends_with(path))
                .then_some(id)
        })
        .collect()
}

fn values(batch: &RecordBatch, name: &str) -> Vec<i32> {
    let col = batch[name].as_primitive::<Int32Type>();
    assert_eq!(col.null_count(), 0);
    col.values().to_vec()
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    rows: RecordBatch,
    coverage: BTreeMap<String, Vec<u32>>,
}

async fn verify(snapshot: &Dataset, step: usize) -> Result<Snapshot> {
    let ids = (0..if step == 0 { 16 } else { 20 })
        .filter(|id| ![1, 6, 9, 14].contains(id))
        .collect::<Vec<i32>>();
    let labels = ids.iter().map(|id| id + 100).collect::<Vec<_>>();
    let embeddings = ids
        .iter()
        .map(|id| {
            if step == 2 && (8..12).contains(id) {
                id + 10000
            } else {
                id + 1000
            }
        })
        .collect::<Vec<_>>();

    assert_eq!(snapshot.count_rows(None).await?, ids.len());
    let rows = snapshot.scan().try_into_batch().await?;
    assert_eq!(values(&rows, "id"), ids);
    assert_eq!(values(&rows, "label"), labels);
    assert_eq!(values(&rows, "embedding"), embeddings);
    let narrow = snapshot
        .scan()
        .project(&["id", "label"])?
        .try_into_batch()
        .await?;
    assert_eq!(values(&narrow, "id"), ids);
    assert_eq!(values(&narrow, "label"), labels);

    // Every interior boundary in reverse order, then repeated offsets
    // spanning the updated fragment and the appended tail.
    let offsets = (0..ids.len() as u64)
        .rev()
        .chain([5, 6, 7, 6, ids.len() as u64 - 1])
        .collect::<Vec<_>>();
    let addresses = offsets
        .iter()
        .map(|offset| {
            let id = ids[*offset as usize] as u32;
            u64::from(RowAddress::new_from_parts(id / 4, id % 4))
        })
        .collect::<Vec<_>>();
    let by_offset = snapshot.take(&offsets, snapshot.schema().clone()).await?;
    let by_address = snapshot
        .take_rows(&addresses, snapshot.schema().clone())
        .await?;
    assert_eq!(by_address, by_offset);
    for field in ["id", "label", "embedding"] {
        let expected = values(&rows, field);
        assert_eq!(
            values(&by_offset, field),
            offsets
                .iter()
                .map(|i| expected[*i as usize])
                .collect::<Vec<_>>()
        );
    }

    let fragments = snapshot.resolve_fragments().await?;
    assert_eq!(fragments.len(), if step == 0 { 4 } else { 5 });
    for (id, fragment) in fragments.iter().enumerate() {
        assert_eq!(fragment.id, id as u64);
        assert_eq!(fragment.physical_rows, Some(4));
        assert_eq!(fragment.num_rows(), Some(if id == 4 { 4 } else { 3 }));
    }
    let segments = snapshot.load_indices().await?;
    assert_eq!(segments.len(), 2);
    let coverage = segments
        .iter()
        .map(|segment| {
            (
                segment.name.clone(),
                segment
                    .fragment_bitmap
                    .as_ref()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(coverage["label"], [0, 1, 2, 3]);
    assert_eq!(
        coverage["embedding"],
        if step == 2 {
            vec![0, 1, 3]
        } else {
            vec![0, 1, 2, 3]
        }
    );
    Ok(Snapshot { rows, coverage })
}

async fn race(lsm: bool) -> Result<Vec<Snapshot>> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let (transaction, packs) = fixture(uri, lsm).await?;
    let original = transaction.read_version;
    let loser = Arc::new(Dataset::open(uri).await?);
    let writer = loser.object_store(None).await?;
    let gate = Arc::new(PauseReplacement {
        inner: loser.commit_handler(),
        prepared: Notify::new(),
        resume: Notify::new(),
        versions: Mutex::default(),
        conflicts: AtomicUsize::new(0),
    });
    let mut winner = Dataset::open(uri).await?;
    let appender = winner.object_store(None).await?;
    writer.io_stats_incremental();
    appender.io_stats_incremental();
    let replacement = CommitBuilder::new(loser)
        .with_commit_handler(gate.clone())
        .with_max_retries(2)
        .execute(transaction);
    tokio::pin!(replacement);
    tokio::select! {
        () = gate.prepared.notified() => {}
        early = &mut replacement => panic!("replacement failed to reach publication gate: {early:?}"),
    }
    let data = batch(16, 20);
    winner
        .append(
            RecordBatchIterator::new([Ok(data.clone())], data.schema()),
            None,
        )
        .await?;
    assert_eq!(winner.version_id(), original + 1);
    let append_io = appender.io_stats_incremental();
    assert!(
        touched_packs(&append_io, &packs).is_empty(),
        "{append_io:?}"
    );
    gate.resume.notify_one();
    let latest = replacement.await?;
    let commit_io = writer.io_stats_incremental();
    assert_eq!(*gate.versions.lock().unwrap(), [original + 1, original + 2]);
    assert_eq!(gate.conflicts.load(Ordering::SeqCst), 1);
    assert_eq!(latest.version_id(), original + 2);
    if lsm {
        assert_eq!(touched_packs(&commit_io, &packs), [2], "{commit_io:?}");
    }

    let mut history = vec![];
    for step in 0..3 {
        let version = original + step as u64;
        let cold = Dataset::open(uri).await?.checkout_version(version).await?;
        assert_eq!(cold.version_id(), version);
        assert_eq!(cold.is_manifest_lsm(), lsm);
        let reader = cold.object_store(None).await?;
        reader.io_stats_incremental();
        let observed = verify(&cold, step).await?;
        let scan_io = reader.io_stats_incremental();
        if lsm && step == 0 {
            assert_eq!(touched_packs(&scan_io, &packs), [0, 1, 2, 3], "{scan_io:?}");
        }
        let warm = cold.checkout_version(version).await?;
        assert_eq!(verify(&warm, step).await?, observed);
        history.push(observed);
    }
    // Repeat through the latest handle's session in reverse order to catch
    // cache entries incorrectly shared across different versions.
    for step in (0..3).rev() {
        let historical = latest.checkout_version(original + step as u64).await?;
        assert_eq!(verify(&historical, step).await?, history[step]);
    }
    Ok(history)
}

#[tokio::test]
async fn prepared_replacement_loses_publication_to_append() -> Result<()> {
    let flat = race(false).await?;
    assert_eq!(race(true).await?, flat);
    Ok(())
}

#[tokio::test]
async fn unavailable_required_pack_does_not_publish() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let (transaction, packs) = fixture(uri, true).await?;
    let original = transaction.read_version;
    let source = Arc::new(Dataset::open(uri).await?);
    let target = dir.path().join(&packs[2]);
    let hidden = dir.path().join("unavailable.sst");
    std::fs::rename(&target, &hidden)?;
    let result = CommitBuilder::new(source).execute(transaction).await;
    std::fs::rename(&hidden, &target)?;
    let err = result.unwrap_err();
    assert!(err.is_not_found(), "{err}");
    assert!(err.to_string().contains(".sst"), "{err}");
    let fresh = Dataset::open(uri).await?;
    assert_eq!(fresh.version_id(), original);
    verify(&fresh, 0).await?;
    Ok(())
}
