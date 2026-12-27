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
use lance_io::storage::{Path, Storage};
use lance_io::utils::tracking_store::IoStats;
use lance_table::format::{IndexMetadata, Manifest, Transaction as TableTransaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::LsmConfig;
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
        object_store: &Storage,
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
            .fragment_root
            .unwrap();
        for (id, pack) in root.l2_packs.into_iter().enumerate() {
            assert_eq!(
                (pack.min_fragment_id, pack.max_fragment_id),
                (id as u64, id as u64)
            );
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
    let writer = loser.storage(None).await?;
    let gate = Arc::new(PauseReplacement {
        inner: loser.commit_handler(),
        prepared: Notify::new(),
        resume: Notify::new(),
        versions: Mutex::default(),
        conflicts: AtomicUsize::new(0),
    });
    let mut winner = Dataset::open(uri).await?;
    let appender = winner.storage(None).await?;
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
        let reader = cold.storage(None).await?;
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

mod compact_modes {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use futures::{TryStreamExt, stream};
    use lance::dataset::{
        CommitBuilder, Dataset, WriteMode, WriteParams, fragment::FileFragment,
        transaction::Operation, transaction::Transaction,
    };
    use lance_core::Result;
    use lance_table::format::LsmDomain;
    use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
    use serial_test::serial;

    fn mk_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v0", DataType::Int64, true),
            Field::new("v1", DataType::Int64, true),
            Field::new("v2", DataType::Int64, true),
            Field::new("v3", DataType::Int64, true),
        ]))
    }

    fn mk_rows(ids: Vec<i64>, v0: i64) -> Result<RecordBatch> {
        let n = ids.len();
        Ok(RecordBatch::try_new(
            mk_schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(vec![v0; n])),
                Arc::new(Int64Array::from(vec![None::<i64>; n])),
                Arc::new(Int64Array::from(vec![None::<i64>; n])),
                Arc::new(Int64Array::from(vec![None::<i64>; n])),
            ],
        )?)
    }

    async fn read_sorted_rows(
        ds: &Dataset,
    ) -> Result<Vec<(i64, i64, Option<i64>, Option<i64>, Option<i64>)>> {
        let batches: Vec<RecordBatch> = ds.scan().try_into_stream().await?.try_collect().await?;
        let mut out = Vec::new();
        for b in batches {
            let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let v0 = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let v1 = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            let v2 = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
            let v3 = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..b.num_rows() {
                out.push((
                    id.value(i),
                    v0.value(i),
                    (!v1.is_null(i)).then(|| v1.value(i)),
                    (!v2.is_null(i)).then(|| v2.value(i)),
                    (!v3.is_null(i)).then(|| v3.value(i)),
                ));
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    async fn fill_col(ds: &mut Dataset, frag_id: u64, col_name: &str, value: i64) -> Result<()> {
        let frag = if ds.is_manifest_lsm() {
            ds.lsm_reader()
                .lookup_fragment(ds.manifest(), frag_id)
                .await?
                .expect("fragment exists")
        } else {
            ds.manifest()
                .fragment_by_id(frag_id)
                .expect("fragment exists")
                .clone()
        };
        let n = frag.physical_rows.expect("physical_rows");
        let proj = ds.schema().project(&[col_name])?;
        let arrow_proj: arrow_schema::Schema = (&proj).into();
        let batch = RecordBatch::try_new(
            Arc::new(arrow_proj),
            vec![Arc::new(Int64Array::from(vec![value; n]))],
        )?;
        let ff = FileFragment::new(Arc::new(ds.clone()), frag);
        let group = ff.write_columns(stream::iter([Ok(batch)]), &proj).await?;
        let tx = Transaction::new(
            ds.version_id(),
            Operation::DataReplacement {
                replacements: vec![group],
                data_change: true,
            },
            None,
        );
        *ds = CommitBuilder::new(ds.uri()).execute(tx).await?;
        Ok(())
    }

    async fn run_trace(
        uri: &str,
        lsm: bool,
    ) -> Result<Vec<Vec<(i64, i64, Option<i64>, Option<i64>, Option<i64>)>>> {
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(mk_rows((0..16).collect(), 10)?)], mk_schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: 4,
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?;
        let mut snapshots = Vec::new();
        if lsm {
            ds.upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0, // force spilled SSTs + LsmLayoutDict interning
                leaf_entries: 2,
                sst_leaves: 2,
                max_l0_entries: 3,
                max_l1_runs: 3,
                ..LsmConfig::default()
            }))
            .await?;
        }
        let v_init = ds.version_id();
        snapshots.push(read_sorted_rows(&ds).await?);

        // Append column files on frag 0 & 2 (pure AddDataFiles).
        fill_col(&mut ds, 0, "v1", 101).await?;
        fill_col(&mut ds, 2, "v1", 102).await?;
        fill_col(&mut ds, 0, "v2", 201).await?;
        snapshots.push(read_sorted_rows(&ds).await?);

        // Replace existing column file on frag 0 (slot-based ReplaceDataFileSlot).
        fill_col(&mut ds, 0, "v1", 999).await?;
        snapshots.push(read_sorted_rows(&ds).await?);

        // Delete rows across frag 0 and frag 3 (ReplaceDeletionFile).
        ds.delete("id IN (1, 14)").await?;
        snapshots.push(read_sorted_rows(&ds).await?);

        // Stale writer prepares a column replacement against an older snapshot while a concurrent
        // append lands first; rebase must preserve BOTH the append and the replacement.
        let stale_ds = ds.clone();
        let stale_frag = if stale_ds.is_manifest_lsm() {
            stale_ds
                .lsm_reader()
                .lookup_fragment(stale_ds.manifest(), 1)
                .await?
                .unwrap()
        } else {
            stale_ds.manifest().fragment_by_id(1).unwrap().clone()
        };
        let proj = stale_ds.schema().project(&["v3"])?;
        let arrow_proj: arrow_schema::Schema = (&proj).into();
        let stale_batch = RecordBatch::try_new(
            Arc::new(arrow_proj),
            vec![Arc::new(Int64Array::from(vec![
                301i64;
                stale_frag
                    .physical_rows
                    .unwrap()
            ]))],
        )?;
        let stale_group = FileFragment::new(Arc::new(stale_ds.clone()), stale_frag)
            .write_columns(stream::iter([Ok(stale_batch)]), &proj)
            .await?;
        let stale_tx = Transaction::new(
            stale_ds.version_id(),
            Operation::DataReplacement {
                replacements: vec![stale_group],
                data_change: true,
            },
            None,
        );
        ds.append(
            RecordBatchIterator::new([Ok(mk_rows((16..20).collect(), 20)?)], mk_schema()),
            None,
        )
        .await?;
        let _committed = CommitBuilder::new(ds.uri()).execute(stale_tx).await?;
        ds = Dataset::open(uri).await?;
        snapshots.push(read_sorted_rows(&ds).await?);

        // Full metadata drain on LSM + cold reopen parity check.
        if lsm {
            let drain_cfg = LsmConfig {
                max_l1_runs: 1,
                compaction_policy: CompactionPolicy::FullDrain,
                ..LsmConfig::default()
            };
            while ds
                .compact_metadata(LsmDomain::Frag, Some(drain_cfg.clone()))
                .await?
            {}
        }
        let cold = Dataset::open(uri).await?;
        snapshots.push(read_sorted_rows(&cold).await?);

        // Historical snapshot v_init must remain intact after drain.
        let hist = cold.checkout_version(v_init).await?;
        assert_eq!(read_sorted_rows(&hist).await?, snapshots[0]);
        Ok(snapshots)
    }

    #[tokio::test]
    #[serial]
    async fn differential_flat_vs_compact_mutation_modes() -> Result<()> {
        let flat_dir = tempfile::tempdir()?;
        let flat_snaps = run_trace(flat_dir.path().to_str().unwrap(), false).await?;

        let lsm_dir = tempfile::tempdir()?;
        let lsm_snaps = run_trace(lsm_dir.path().to_str().unwrap(), true).await?;
        assert_eq!(
            lsm_snaps, flat_snaps,
            "snapshot mismatch between Flat and LSM"
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn concurrent_multi_writer_cas_and_source_recompute() -> Result<()> {
        let mode = "spec_v1";
        {
            let res = async {
                let dir = tempfile::tempdir()?;
                let uri = dir.path().to_str().unwrap();
                let mut ds = Dataset::write(
                    RecordBatchIterator::new([Ok(mk_rows((0..16).collect(), 10)?)], mk_schema()),
                    uri,
                    Some(WriteParams {
                        max_rows_per_file: 4,
                        mode: WriteMode::Create,
                        ..Default::default()
                    }),
                )
                .await?;
                ds.upgrade_manifest_to_lsm(Some(LsmConfig {
                    inline_micro_table_bytes: 0,
                    inline_l0_bytes: 0,
                    leaf_entries: 2,
                    sst_leaves: 2,
                    max_l0_entries: 8,
                    max_l1_runs: 8,
                    ..LsmConfig::default()
                }))
                .await?;

                // 4 concurrent writers appending column files on distinct fragments (forces CAS retries).
                let handles = (0..4u64).map(|fid| {
                    let uri = uri.to_string();
                    let mut local = ds.clone();
                    tokio::spawn(async move {
                        let col = match fid % 2 {
                            0 => "v1",
                            _ => "v2",
                        };
                        fill_col(&mut local, fid, col, 500 + fid as i64).await?;
                        Result::Ok(uri)
                    })
                });
                for h in handles {
                    h.await.expect("writer task panicked")?;
                }

                // Source-dependent derived column recomputation: read v0 from pinned snapshot, write v3 = v0 + 100.
                let pinned = Dataset::open(uri).await?;
                let frag0 = pinned
                    .lsm_reader()
                    .lookup_fragment(pinned.manifest(), 0)
                    .await?
                    .unwrap();
                let n = frag0.physical_rows.unwrap();
                let proj = pinned.schema().project(&["v3"])?;
                let arrow_proj: arrow_schema::Schema = (&proj).into();
                let derived = RecordBatch::try_new(
                    Arc::new(arrow_proj),
                    vec![Arc::new(Int64Array::from(vec![110i64; n]))],
                )?;
                let group = FileFragment::new(Arc::new(pinned.clone()), frag0)
                    .write_columns(stream::iter([Ok(derived)]), &proj)
                    .await?;
                let tx = Transaction::new(
                    pinned.version_id(),
                    Operation::DataReplacement {
                        replacements: vec![group],
                        data_change: true,
                    },
                    None,
                );
                let mut latest = CommitBuilder::new(uri).execute(tx).await?;

                // Drain and verify every single concurrent write + derived value survived.
                let drain_cfg = LsmConfig {
                    max_l1_runs: 1,
                    compaction_policy: CompactionPolicy::FullDrain,
                    ..LsmConfig::default()
                };
                while latest
                    .compact_metadata(LsmDomain::Frag, Some(drain_cfg.clone()))
                    .await?
                {}
                let cold = Dataset::open(uri).await?;
                let rows = read_sorted_rows(&cold).await?;
                assert_eq!(rows.len(), 16, "mode {mode:?} row count");
                for (id, v0, v1, v2, v3) in rows {
                    assert_eq!(v0, 10);
                    let fid = id / 4;
                    if fid % 2 == 0 {
                        assert_eq!(v1, Some(500 + fid), "mode {mode:?} frag {fid} v1");
                    } else {
                        assert_eq!(v2, Some(500 + fid), "mode {mode:?} frag {fid} v2");
                    }
                    if fid == 0 {
                        assert_eq!(v3, Some(110), "mode {mode:?} derived v3");
                    } else {
                        assert_eq!(v3, None, "mode {mode:?} non-0 v3");
                    }
                }
                Result::Ok(())
            }
            .await;
            res?;
        }
        Ok(())
    }
}

mod producer_replacement {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, record_batch};
    use arrow_schema::{DataType, Field, Schema};
    use futures::stream;
    use lance::dataset::fragment::FileFragment;
    use lance::dataset::transaction::{DataReplacementGroup, Operation};
    use lance::dataset::{CommitBuilder, WriteDestination, WriteParams};
    use lance::{Dataset, Error, Result};
    use lance_table::io::manifest_lsm::LsmConfig;
    use lance_table::transaction::Transaction;
    use lance_table_runtime::commit::{CommitArtifacts, CommitDecision, PreparedCommit};
    use rstest::rstest;
    use tempfile::{TempDir, tempdir};

    fn config() -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            leaf_entries: 4,
            sst_leaves: 2,
            ..LsmConfig::default()
        }
    }

    fn base() -> RecordBatch {
        let batch = record_batch!(
            ("id", Int32, [0, 1, 2, 3]),
            ("emb", Int32, [10, 11, 12, 13])
        )
        .unwrap();
        let fields = ["id", "emb"].map(|name| Field::new(name, DataType::Int32, false));
        RecordBatch::try_new(
            Arc::new(Schema::new(fields.to_vec())),
            batch.columns().to_vec(),
        )
        .unwrap()
    }

    async fn fixture(lsm: bool) -> (TempDir, Dataset) {
        let dir = tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let batch = base();
        let mut ds = Dataset::write(
            RecordBatchIterator::new(
                [Ok(batch.slice(0, 2)), Ok(batch.slice(2, 2))],
                batch.schema(),
            ),
            uri,
            Some(WriteParams {
                max_rows_per_file: 2,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        if lsm {
            ds.upgrade_manifest_to_lsm(Some(config())).await.unwrap();
        }
        let ds = Dataset::open(uri).await.unwrap();
        assert_eq!(ds.is_manifest_lsm(), lsm);
        assert_eq!(ds.resolve_fragments().await.unwrap().len(), 2);
        assert_eq!(ds.count_rows(None).await.unwrap(), 4);
        (dir, ds)
    }

    async fn commit(ds: &Dataset, op: Operation) -> Result<Dataset> {
        Dataset::commit(
            WriteDestination::Dataset(Arc::new(ds.clone())),
            op,
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await
    }

    async fn stage(ds: &Dataset, field: &str, values: Vec<i32>) -> Result<DataReplacementGroup> {
        let schema = ds.schema().project(&[field])?;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::from(&schema)),
            vec![Arc::new(Int32Array::from(values))],
        )?;
        let first = if ds.is_manifest_lsm() {
            ds.lsm_reader()
                .lookup_fragment(ds.manifest(), 0)
                .await?
                .unwrap()
        } else {
            ds.manifest().fragment_by_id(0).unwrap().clone()
        };
        FileFragment::new(Arc::new(ds.clone()), first)
            .write_columns(stream::iter([Ok(batch)]), &schema)
            .await
    }

    fn replace(group: DataReplacementGroup) -> Operation {
        Operation::DataReplacement {
            replacements: vec![group],
            data_change: true,
        }
    }

    fn values(batch: &RecordBatch, field: &str) -> Vec<Option<i32>> {
        batch[field]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .collect()
    }

    async fn expect_values(ds: &Dataset, ids: [i32; 4], emb: [i32; 4]) -> Result<()> {
        let actual = ds.scan().project(&["id", "emb"])?.try_into_batch().await?;
        assert_eq!(values(&actual, "id"), ids.map(Some));
        assert_eq!(values(&actual, "emb"), emb.map(Some));
        Ok(())
    }

    #[rstest]
    #[case::flat(false)]
    #[case::lsm(true)]
    #[tokio::test]
    async fn ordinary_replacement_has_no_source_dependency(#[case] lsm: bool) -> Result<()> {
        let (_dir, old) = fixture(lsm).await;
        let staged = stage(&old, "emb", vec![30, 31]).await?;
        let winner = commit(&old, replace(stage(&old, "id", vec![100, 101]).await?)).await?;
        let result = commit(&old, replace(staged)).await?;
        assert_eq!(result.version_id(), winner.version_id() + 1);
        expect_values(&winner, [100, 101, 2, 3], [10, 11, 12, 13]).await?;
        expect_values(
            &Dataset::open(old.uri()).await?,
            [100, 101, 2, 3],
            [30, 31, 12, 13],
        )
        .await?;
        expect_values(&old, [0, 1, 2, 3], [10, 11, 12, 13]).await
    }

    #[rstest]
    #[case::flat(false)]
    #[case::lsm(true)]
    #[tokio::test]
    async fn pinned_source_recomputes(#[case] lsm: bool) -> Result<()> {
        let (_dir, base) = fixture(lsm).await;
        let original = base.version_id();
        let published = CommitBuilder::new(Arc::new(base.clone()))
            .with_max_retries(2)
            .execute_with_decision(move |current| async move {
                let version = current.version_id();
                let batch = current.scan().project(&["id"])?.try_into_batch().await?;
                let source = values(&batch, "id");
                let derived = source[..2].iter().map(|v| v.unwrap() + 30).collect();
                let output = stage(&current, "emb", derived).await?;
                if version == original {
                    // The first staged output now has a stale source but a live target.
                    let changed = stage(&current, "id", vec![100, 101]).await?;
                    commit(&current, replace(changed)).await?;
                }
                let artifacts = CommitArtifacts::new().with_data_files(vec![output.1.clone()]);
                let tx = Transaction::new_from_version(version, replace(output));
                Ok(CommitDecision::PinnedToReadVersion(
                    PreparedCommit::new(tx).with_artifacts(artifacts),
                ))
            })
            .await?;
        assert_eq!(published.version_id(), original + 2);
        let fresh = Dataset::open(base.uri()).await?;

        expect_values(&fresh, [100, 101, 2, 3], [130, 131, 12, 13]).await?;
        expect_values(&base, [0, 1, 2, 3], [10, 11, 12, 13]).await
    }

    // A producer with row identity can check alignment before dropping those IDs.
    // This fixture uses an undeleted, dense fragment so every physical slot is present.
    async fn produce(ds: &Dataset, pairs: &[(i32, i32)]) -> Result<Dataset> {
        let input = ds.scan().project(&["id"])?.try_into_batch().await?;
        let ids = values(&input, "id");
        if pairs.len() != 2 || !pairs.iter().map(|p| Some(p.0)).eq(ids[..2].iter().copied()) {
            return Err(Error::invalid_input("Producer changed physical row order"));
        }
        let file = stage(ds, "emb", pairs.iter().map(|p| p.1).collect()).await?;
        commit(ds, replace(file)).await
    }

    #[rstest]
    #[case::flat(false)]
    #[case::lsm(true)]
    #[tokio::test]
    async fn reject_same_length_permutation_at_producer(#[case] lsm: bool) -> Result<()> {
        let (_dir, ds) = fixture(lsm).await;
        let err = produce(&ds, &[(1, 31), (0, 30)]).await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err.to_string().contains("physical row order"),
            "{err}"
        );
        let original = Dataset::open(ds.uri()).await?;
        assert_eq!(original.version_id(), ds.version_id());
        expect_values(&original, [0, 1, 2, 3], [10, 11, 12, 13]).await?;
        let valid = produce(&ds, &[(0, 30), (1, 31)]).await?;
        expect_values(&valid, [0, 1, 2, 3], [30, 31, 12, 13]).await?;
        // The low-level writer only sees a two-slot file. Demonstrate the
        // consequence of discarding the identity check in a disposable table.
        let swapped = stage(&valid, "emb", vec![31, 30]).await?;
        commit(&valid, replace(swapped)).await?;
        expect_values(
            &Dataset::open(ds.uri()).await?,
            [0, 1, 2, 3],
            [31, 30, 12, 13],
        )
        .await
    }
}

mod receipts_clone_and_gc {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use chrono::TimeDelta;
    use futures::StreamExt;
    use futures::stream::{self, BoxStream};
    use lance::Dataset;
    use lance::Result;
    use lance::dataset::builder::DatasetBuilder;
    use lance::dataset::cleanup::{CleanupPolicyBuilder, cleanup_old_versions};
    use lance::dataset::fragment::FileFragment;
    use lance::dataset::refs::Ref as DatasetRef;
    use lance::dataset::transaction::{Operation, Transaction};
    use lance::dataset::{CommitBuilder, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;
    use lance_io::storage::{
        BackendWrapper, CopyOptions, Error as StorageError, GetOptions, GetResult, ListResult,
        MultipartUpload, ObjectMeta, PaginatedListOptions, PaginatedListResult, Path,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as OSResult,
        Storage, StorageBackend as OSObjectStore, StorageParams,
    };
    use lance_table::format::{
        IndexMetadata, LsmDomain, Manifest, Transaction as TableTransaction,
    };
    use lance_table::io::commit::{
        CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    };
    use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
    use tokio::sync::Notify;
    #[derive(Debug, Default)]
    struct FaultState {
        /// Fail the N-th PUT whose path contains the given substring (0-indexed).
        fail_put_substring: Mutex<Option<(String, usize, usize)>>,
        /// Fail all PUTs whose path contains the given substring when armed.
        fail_all_puts_matching: Mutex<Option<String>>,
        /// Record every PUT path seen.
        puts: Mutex<Vec<String>>,
        /// Record every DELETE path seen.
        deletes: Mutex<Vec<String>>,
        /// Optional pause gate fired on first GET/LIST matching substring.
        pause_list_prefix: Mutex<Option<String>>,
        list_paused: Notify,
        list_resume: Notify,
        list_did_pause: AtomicBool,
    }

    impl FaultState {
        fn reset_io_logs(&self) {
            self.puts.lock().unwrap().clear();
            self.deletes.lock().unwrap().clear();
        }

        fn recorded_deletes(&self) -> Vec<String> {
            self.deletes.lock().unwrap().clone()
        }

        fn arm_list_pause(&self, substr: &str) {
            self.list_did_pause.store(false, Ordering::SeqCst);
            *self.pause_list_prefix.lock().unwrap() = Some(substr.to_string());
        }

        fn should_fail_put(&self, path: &Path) -> bool {
            let s = path.as_ref();
            if let Some(sub) = self.fail_all_puts_matching.lock().unwrap().as_ref()
                && s.contains(sub.as_str())
            {
                return true;
            }
            let mut guard = self.fail_put_substring.lock().unwrap();
            if let Some((sub, target, seen)) = guard.as_mut()
                && s.contains(sub.as_str())
            {
                let hit = *seen == *target;
                *seen += 1;
                if hit {
                    return true;
                }
            }
            false
        }
    }

    #[derive(Debug)]
    struct FaultWrapper {
        state: Arc<FaultState>,
    }

    impl BackendWrapper for FaultWrapper {
        fn wrap(
            &self,
            _store_prefix: &str,
            original: Arc<dyn OSObjectStore>,
        ) -> Arc<dyn OSObjectStore> {
            Arc::new(FaultStore {
                inner: original,
                state: Arc::clone(&self.state),
            })
        }
    }

    #[derive(Debug)]
    struct FaultStore {
        inner: Arc<dyn OSObjectStore>,
        state: Arc<FaultState>,
    }

    impl std::fmt::Display for FaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultStore({})", self.inner)
        }
    }

    #[lance_derive::async_trait]
    impl OSObjectStore for FaultStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> OSResult<PutResult> {
            self.state.puts.lock().unwrap().push(location.to_string());
            if self.state.should_fail_put(location) {
                return Err(StorageError::Generic {
                    store: "FaultStore",
                    source: format!("injected PUT failure on {location}").into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> OSResult<Box<dyn MultipartUpload>> {
            self.state.puts.lock().unwrap().push(location.to_string());
            if self.state.should_fail_put(location) {
                return Err(StorageError::Generic {
                    store: "FaultStore",
                    source: format!("injected multipart PUT failure on {location}").into(),
                });
            }
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> OSResult<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, OSResult<Path>>,
        ) -> BoxStream<'static, OSResult<Path>> {
            let state = Arc::clone(&self.state);
            let tracked = locations.map(move |item| {
                if let Ok(ref p) = item {
                    state.deletes.lock().unwrap().push(p.to_string());
                }
                item
            });
            self.inner.delete_stream(Box::pin(tracked))
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, OSResult<ObjectMeta>> {
            let maybe_pause = prefix
                .zip(self.state.pause_list_prefix.lock().unwrap().clone())
                .is_some_and(|(p, sub)| p.as_ref().contains(sub.as_str()));
            if maybe_pause && !self.state.list_did_pause.swap(true, Ordering::SeqCst) {
                let state = Arc::clone(&self.state);
                let inner_stream = self.inner.list(prefix);
                return stream::once(async move {
                    state.list_paused.notify_one();
                    state.list_resume.notified().await;
                    inner_stream
                })
                .flatten()
                .boxed();
            }
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, OSResult<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn list_paginated(
            &self,
            prefix: Option<&str>,
            options: PaginatedListOptions,
        ) -> OSResult<PaginatedListResult> {
            self.inner.list_paginated(prefix, options).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> OSResult<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> OSResult<()> {
            self.state.puts.lock().unwrap().push(to.to_string());
            if self.state.should_fail_put(to) {
                return Err(StorageError::Generic {
                    store: "FaultStore",
                    source: format!("injected RENAME failure to {to}").into(),
                });
            }
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct LostAckCommitHandler {
        inner: Arc<dyn CommitHandler>,
        drop_next_ack: AtomicBool,
        always_conflict: AtomicBool,
        attempts: AtomicUsize,
    }

    impl LostAckCommitHandler {
        fn lost_ack(inner: Arc<dyn CommitHandler>) -> Self {
            Self {
                inner,
                drop_next_ack: AtomicBool::new(true),
                always_conflict: AtomicBool::new(false),
                attempts: AtomicUsize::new(0),
            }
        }
    }

    #[lance_derive::async_trait]
    impl CommitHandler for LostAckCommitHandler {
        fn is_manifest_write_once(&self) -> bool {
            self.inner.is_manifest_write_once()
        }

        fn is_version_not_found_definitive(&self) -> bool {
            self.inner.is_version_not_found_definitive()
        }

        async fn resolve_version_location(
            &self,
            base_path: &Path,
            version: u64,
            object_store: &Storage,
        ) -> lance_core::Result<ManifestLocation> {
            self.inner
                .resolve_version_location(base_path, version, object_store)
                .await
        }

        async fn commit(
            &self,
            manifest: &mut Manifest,
            indices: Option<Vec<IndexMetadata>>,
            base_path: &Path,
            object_store: &Storage,
            manifest_writer: ManifestWriter,
            naming_scheme: ManifestNamingScheme,
            transaction: Option<TableTransaction>,
        ) -> std::result::Result<ManifestLocation, CommitError> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.always_conflict.load(Ordering::SeqCst) {
                return Err(CommitError::CommitConflict);
            }
            let loc = self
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
                .await?;
            if self.drop_next_ack.swap(false, Ordering::SeqCst) {
                return Err(CommitError::CommitConflict);
            }
            Ok(loc)
        }
    }

    fn make_base_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("val", DataType::Int32, false),
        ]))
    }

    fn make_batch(start: i32, count: usize) -> RecordBatch {
        let ids: Vec<i32> = (start..start + count as i32).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("row-{id:05}")).collect();
        let vals: Vec<i32> = ids.iter().map(|id| id * 3 + 7).collect();
        RecordBatch::try_new(
            make_base_schema(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(Int32Array::from(vals)),
            ],
        )
        .unwrap()
    }

    fn external_lsm_config() -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0, // force spilled L0 SSTs to exercise L0+L1+L2 paths
            max_l0_entries: 2,
            max_l1_runs: 2,
            l2_rewrite_ratio: 0.25,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: 2,
            sst_leaves: 1,
            ..Default::default()
        }
    }

    fn full_drain_config() -> LsmConfig {
        LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            l2_rewrite_ratio: 0.99, // verify FullDrain overrides high ratio
            ..external_lsm_config()
        }
    }

    fn collect_i32(batch: &RecordBatch, col: &str) -> Vec<i32> {
        batch[col].as_primitive::<Int32Type>().values().to_vec()
    }

    /// Regression test: shallow clone when source has an index in `idx_l0_tail`
    /// (both inline and spilled L0 SST) and the clone compacts `LsmDomain::Idx`.
    #[tokio::test]
    async fn shallow_clone_preserves_index_base_id_from_l0_tail() -> Result<()> {
        for inline_l0_bytes in [64 * 1024usize, 0usize] {
            let root = tempfile::tempdir()?;
            let src_path = root.path().join("src.lance");
            let dst_path = root.path().join("dst.lance");
            let src_uri = src_path.to_str().unwrap();
            let dst_uri = dst_path.to_str().unwrap();

            let init = make_batch(0, 12);
            let mut src = Dataset::write(
                RecordBatchIterator::new([Ok(init.clone())], init.schema()),
                src_uri,
                Some(WriteParams {
                    max_rows_per_file: 4,
                    ..Default::default()
                }),
            )
            .await?;
            let cfg = LsmConfig {
                inline_micro_table_bytes: 0,
                inline_l0_bytes,
                max_l0_entries: 16,
                max_l1_runs: 16,
                leaf_entries: 2,
                sst_leaves: 1,
                ..Default::default()
            };
            src.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
            // Create index AFTER cutover so it lands in `idx_l0_tail` (inline or spilled!).
            src.create_index(
                &["val"],
                IndexType::BTree,
                Some("val_idx".into()),
                &ScalarIndexParams::default(),
                true,
            )
            .await?;
            assert!(
                !src.manifest()
                    .manifest_lsm
                    .as_ref()
                    .unwrap()
                    .index_l0_tail
                    .is_empty(),
                "expected index in index_l0_tail for inline_l0_bytes={inline_l0_bytes}"
            );
            let src_ver = src.version_id();

            let mut clone_ds = src
                .shallow_clone(dst_uri, DatasetRef::Version(None, Some(src_ver)), None)
                .await?;

            // Check index base_id BEFORE compaction on clone.
            let before_indices = clone_ds
                .lsm_reader()
                .resolve_all_indices(clone_ds.manifest())
                .await?;
            assert_eq!(before_indices.len(), 1);
            assert_eq!(
                before_indices[0].base_id,
                Some(0),
                "inline_l0_bytes={inline_l0_bytes}: cloned idx_l0_tail index lost base_id=Some(0) BEFORE compaction"
            );

            // Now compact IDX domain on the clone and verify base_id=Some(0) is preserved.
            let compacted = clone_ds
                .compact_metadata(LsmDomain::Idx, Some(full_drain_config()))
                .await?;
            assert!(compacted);
            let reopened = Dataset::open(dst_uri).await?;
            let after_indices = reopened
                .lsm_reader()
                .resolve_all_indices(reopened.manifest())
                .await?;
            assert_eq!(after_indices.len(), 1);
            assert_eq!(
                after_indices[0].base_id,
                Some(0),
                "inline_l0_bytes={inline_l0_bytes}: cloned idx_l0_tail index lost base_id=Some(0) AFTER idx compaction"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn lost_publication_ack_is_idempotent_no_duplicate_commit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let uri = dir.path().to_str().unwrap();

        let init = make_batch(0, 8);
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(init.clone())], init.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: 4,
                ..Default::default()
            }),
        )
        .await?;
        ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
            .await?;
        let base_ver = ds.version_id();

        // (a) Append with lost ack on commit handler: must succeed at base_ver + 1, NO duplicate!
        let extra = make_batch(8, 4);
        let new_frag = FileFragment::create(
            uri,
            0,
            RecordBatchIterator::new([Ok(extra.clone())], extra.schema()),
            None,
        )
        .await?;
        let tx = Transaction::new(
            base_ver,
            Operation::Append {
                fragments: vec![new_frag],
            },
            None,
        );
        let lost_ack = Arc::new(LostAckCommitHandler::lost_ack(ds.commit_handler()));
        let committed = CommitBuilder::new(Arc::new(ds.clone()))
            .with_commit_handler(lost_ack.clone())
            .with_max_retries(3)
            .execute(tx)
            .await?;
        assert_eq!(committed.version_id(), base_ver + 1);
        assert_eq!(lost_ack.attempts.load(Ordering::SeqCst), 1);

        // (b) Compaction with lost ack: must succeed at base_ver + 2, NO duplicate!
        let compact_lost_ack = Arc::new(LostAckCommitHandler::lost_ack(ds.commit_handler()));
        let mut compactor = DatasetBuilder::from_uri(uri)
            .with_commit_handler(compact_lost_ack.clone())
            .load()
            .await?;
        assert!(
            compactor
                .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
                .await?
        );
        assert_eq!(compactor.version_id(), base_ver + 2);
        assert_eq!(compact_lost_ack.attempts.load(Ordering::SeqCst), 1);

        // Verify exact data (12 rows, no duplicates).
        let reopened = Dataset::open(uri).await?;
        assert_eq!(reopened.version_id(), base_ver + 2);
        assert_eq!(
            collect_i32(&reopened.scan().try_into_batch().await?, "id"),
            (0..12).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[tokio::test]
    async fn gc_concurrent_with_publication_and_compaction() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let uri = dir.path().to_str().unwrap();

        let fault = Arc::new(FaultState::default());
        let params = StorageParams {
            backend_wrappers: vec![Arc::new(FaultWrapper {
                state: Arc::clone(&fault),
            })],
            ..Default::default()
        };

        let init = make_batch(0, 12);
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(init.clone())], init.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: 4,
                store_params: Some(params.clone()),
                ..Default::default()
            }),
        )
        .await?;
        ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
            .await?;
        let keep_tag_ver = ds.version_id();
        ds.tags().create("pinned", keep_tag_ver).await?;
        let pinned_batch = ds.scan().try_into_batch().await?;

        ds.append(
            RecordBatchIterator::new([Ok(make_batch(12, 4))], init.schema()),
            None,
        )
        .await?;

        // Pause GC right when it begins listing `_meta/`.
        let gc_ds = DatasetBuilder::from_uri(uri)
            .with_store_params(params.clone())
            .load()
            .await?;
        fault.reset_io_logs();
        fault.arm_list_pause("_meta");
        let mut gc_task = tokio::spawn(async move {
            cleanup_old_versions(
                &gc_ds,
                CleanupPolicyBuilder::default()
                    .before_timestamp(chrono::Utc::now() + TimeDelta::seconds(0))
                    .error_if_tagged_old_versions(false)
                    .delete_unverified(false)
                    .build(),
            )
            .await
        });

        tokio::select! {
            () = fault.list_paused.notified() => {}
            early = &mut gc_task => panic!("GC task exited before pausing at _meta: {early:?}"),
        }

        // While GC is mid-flight, publish an append AND a FullDrain compaction!
        let mut writer = Dataset::open(uri).await?;
        writer
            .append(
                RecordBatchIterator::new([Ok(make_batch(16, 4))], init.schema()),
                None,
            )
            .await?;
        writer.delete("id IN (3, 17)").await?;
        writer
            .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
            .await?;
        let expected_head = writer.scan().try_into_batch().await?;
        let live_reach = writer
            .lsm_reader()
            .collect_reachable_files(writer.manifest())
            .await?;
        let live_meta: BTreeSet<String> = live_reach
            .meta_objects
            .into_iter()
            .map(|(_, p)| p)
            .collect();

        fault.list_resume.notify_one();
        gc_task.await.unwrap()?;

        // Assert NO live `_meta/` object was deleted!
        let deleted = fault.recorded_deletes();
        for del in &deleted {
            for live in &live_meta {
                assert!(
                    !del.ends_with(live),
                    "GC deleted live metadata object {live} (delete path: {del})"
                );
            }
        }

        // Both HEAD and tagged snapshot must remain 100% readable and exact.
        let head = Dataset::open(uri).await?;
        assert_eq!(head.scan().try_into_batch().await?, expected_head);
        let pinned = head.checkout_version("pinned").await?;
        assert_eq!(pinned.scan().try_into_batch().await?, pinned_batch);

        // Also verify failed GC when a tagged SST is missing does NOT delete live HEAD objects.
        let head_reach = head
            .lsm_reader()
            .collect_reachable_files(head.manifest())
            .await?;
        let head_meta: Vec<String> = head_reach
            .meta_objects
            .into_iter()
            .map(|(_, p)| p)
            .collect();
        let pinned_reach = pinned
            .lsm_reader()
            .collect_reachable_files(pinned.manifest())
            .await?;
        let pinned_only_sst = pinned_reach
            .meta_objects
            .into_iter()
            .map(|(_, p)| p)
            .find(|p| p.ends_with(".sst") && !head_meta.contains(p))
            .expect("pinned snapshot must have at least one SST not in HEAD");
        let hidden = dir.path().join("hidden.sst");
        let target = dir.path().join(&pinned_only_sst);
        std::fs::rename(&target, &hidden)?;
        let gc_err = cleanup_old_versions(
            &head,
            CleanupPolicyBuilder::default()
                .before_timestamp(chrono::Utc::now())
                .error_if_tagged_old_versions(false)
                .delete_unverified(true)
                .build(),
        )
        .await;
        std::fs::rename(&hidden, &target)?;
        assert!(gc_err.is_err(), "GC must fail closed on missing tagged SST");
        assert_eq!(
            Dataset::open(uri).await?.scan().try_into_batch().await?,
            expected_head
        );

        Ok(())
    }
}
