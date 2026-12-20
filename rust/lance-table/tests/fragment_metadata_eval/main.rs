// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental fragment metadata layout prototypes and `FragmentSource`
//! independence test.
//!
//! Prototypes compared against flat v3 manifests and `#9726` `FragmentTree`:
//! - `lsm_model`: local spec-based model of the proposed Manifest LSM design
//!   (not Xuanwo's actual implementation).
//! - `packed_tree`: `#9726`-style bounded-depth buffered tree using packed Zstd
//!   binary-row slabs, per-slab layout dictionaries, cached directories, and a
//!   separate `idx` domain.
//! - `flat_leaf_dir`: 1-level packed leaf directory with a bounded delta tail.

mod fixture;
mod flat_leaf_dir;
mod lsm_model;
mod packed;
mod packed_tree;
mod store;

use std::collections::HashMap;
use std::sync::Arc;

use futures::TryStreamExt;
use lance_core::cache::LanceCache;
use lance_io::object_store::ObjectStore as LanceObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_table::format::{Fragment, ManifestBuildConfig};
use lance_table::fragment_metadata::{
    FragmentTree, FragmentTreeConfig, InventoryRetention, PublicationPolicy, TouchedFragments,
    TreeContext,
};
use lance_table::fragment_source::FragmentSource;
use lance_table::transaction::action::{
    Action, AddDataFile, AddFragment, AddFragmentParts, FieldRef, Ref, UserStep, WorkingManifest,
};
use object_store::path::Path;
use roaring::RoaringBitmap;

use crate::fixture::{
    make_fragments, make_indices, make_manifest, make_replacement_fragment, make_schema,
};
use crate::flat_leaf_dir::FlatLeafDir;
use crate::lsm_model::ManifestLsm;
use crate::packed_tree::PackedBufferedTree;
use crate::store::CountingStore;

/// Build a `TreeContext` backed directly by a `CountingStore`.
fn make_tree_ctx(store: &Arc<CountingStore>, cache_mb: Option<usize>) -> TreeContext {
    let os: Arc<dyn object_store::ObjectStore> =
        Arc::clone(store) as Arc<dyn object_store::ObjectStore>;
    let lance_store = Arc::new(LanceObjectStore::new(
        os,
        url::Url::parse("memory:///").unwrap(),
        None,
        None,
        false,
        false,
        16,
        0,
        None,
    ));
    let scheduler = ScanScheduler::new(
        Arc::clone(&lance_store),
        SchedulerConfig::default_for_testing(),
    );
    let mut ctx = TreeContext::new(lance_store, Path::from("eval"), scheduler);
    if let Some(mb) = cache_mb {
        ctx = ctx.with_cache(LanceCache::with_capacity(mb * 1024 * 1024));
    }
    ctx
}

/// Verify that flat manifests, `#9726` `FragmentTree`, the spec-based LSM
/// model, the packed buffered tree, and the 1-level flat leaf directory all
/// plug behind `FragmentSource` and run the same `WorkingManifest` sparse
/// apply and finalization flow without requiring a second transaction engine.
#[tokio::test]
async fn fragment_source_layout_independence() {
    let num_frags = 1000usize;
    let num_cols = 20usize;
    let schema = make_schema(num_cols);
    let frags = make_fragments(num_frags, num_cols);
    let indices = make_indices(num_frags, num_cols);
    let query_ids: RoaringBitmap = [0u32, 7, 42, 500, 999].into_iter().collect();

    let flat_src = FragmentSource::from_flat(Arc::new(frags.clone()), Some(999));

    let store_a = CountingStore::new_memory();
    let ctx_a = make_tree_ctx(&store_a, Some(16));
    let tree_a = Arc::new(
        FragmentTree::build(
            ctx_a,
            FragmentTreeConfig::default(),
            frags.clone(),
            1,
            PublicationPolicy::default(),
            InventoryRetention::Discard,
        )
        .await
        .expect("build FragmentTree"),
    );
    let src_tree = FragmentSource::from_tree(tree_a);

    let store_lsm = CountingStore::new_memory();
    let lsm = Arc::new(
        ManifestLsm::build(
            store_lsm,
            &schema,
            frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await,
    );
    let src_lsm = FragmentSource::from_external(lsm.clone());

    let store_packed = CountingStore::new_memory();
    let packed_tree = Arc::new(
        PackedBufferedTree::build(
            store_packed,
            &schema,
            frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await,
    );
    let src_packed = FragmentSource::from_external(packed_tree);

    let store_dir = CountingStore::new_memory();
    let leaf_dir =
        Arc::new(FlatLeafDir::build(store_dir, &schema, frags.clone(), indices.clone(), 1).await);
    let src_dir = FragmentSource::from_external(leaf_dir);

    let sources = [
        ("Flat", flat_src),
        ("FragmentTree", src_tree),
        ("LsmModel", src_lsm),
        ("PackedTree", src_packed),
        ("FlatLeafDir", src_dir),
    ];

    let mut expected_ids = None;
    let mut expected_summary = None;

    for (name, src) in &sources {
        let sum = src.summary();
        let got = src.get_many(&query_ids).await.expect("get_many");
        let got_ids: Vec<u64> = got.iter().map(|f| f.id).collect();
        assert_eq!(got_ids, vec![0, 7, 42, 500, 999], "{name} get_many order");

        let scanned: Vec<Vec<Fragment>> = src
            .scan_batches(Some(500), 128)
            .try_collect()
            .await
            .expect("scan_batches");
        let scan_ids: Vec<u64> = scanned.into_iter().flatten().map(|f| f.id).collect();
        assert_eq!(scan_ids.len(), 500, "{name} scan_batches count");
        assert_eq!(scan_ids[0], 500, "{name} scan_batches start");
        assert_eq!(scan_ids[499], 999, "{name} scan_batches end");
        assert!(
            scan_ids.windows(2).all(|w| w[0] < w[1]),
            "{name} scan_batches strictly ascending"
        );

        if let Some(es) = expected_summary {
            assert_eq!(sum, es, "{name} summary mismatch");
        } else {
            expected_summary = Some(sum);
        }
        if let Some(ref ei) = expected_ids {
            assert_eq!(&scan_ids, ei, "{name} scan_ids mismatch");
        } else {
            expected_ids = Some(scan_ids);
        }

        let mut base_manifest = make_manifest(&schema, vec![], 1);
        base_manifest.max_fragment_id = sum.next_fragment_id.and_then(|n| n.checked_sub(1));
        base_manifest.max_allocated_field_id = Some((num_cols - 1) as i32);
        base_manifest.writer_feature_flags |=
            lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
        let mut touched = TouchedFragments::default();
        let existing_0 = src
            .get_many(&[0u32].into_iter().collect())
            .await
            .unwrap()
            .pop()
            .unwrap();
        touched.ids.insert(0);
        touched.fragments.insert(0, existing_0);
        let cfg = ManifestBuildConfig::default();
        let wm = WorkingManifest::at_read_version_sparse(
            Arc::new(base_manifest),
            Arc::new(touched),
            vec![],
            &cfg,
        )
        .expect("at_read_version_sparse");
        let add = AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(0),
            physical_rows: 1000,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            clustering_id: None,
            metadata: Arc::new(HashMap::new()),
            data_change: true,
        });
        let mut df = make_replacement_fragment(1000, num_cols, 999)
            .files
            .remove(0);
        df.fields = Arc::from(vec![]);
        df.base_id = None;
        let field_refs: Vec<FieldRef> = (0..num_cols as i32).map(FieldRef::Committed).collect();
        let add_file = AddDataFile::try_new_unchecked(Ref::Local(0), df, field_refs, None, true)
            .expect("add_data_file");
        let step = UserStep::new(
            "append",
            vec![Action::AddFragment(add), Action::AddDataFile(add_file)],
        );
        let wm = wm.apply_step_checked(&step).expect("apply append");
        let staged = wm.fragment_source(src.clone());
        let with_new = staged
            .get_many(&[0u32, 1000u32].into_iter().collect())
            .await
            .expect("staged get_many");
        let ids: Vec<u64> = with_new.iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![0, 1000], "{name} staged overlay failed");
        let sparse_res = wm.finish_sparse(None, None).expect("finish_sparse");
        assert_eq!(
            sparse_res.manifest.max_fragment_id,
            Some(1000),
            "{name} max_fragment_id"
        );
        let _ = sparse_res.fragment_changes;
    }

    // Track fractional `order_key` redirection separately from `frag_id` lookup.
    let mut relocated = (*lsm).clone();
    relocated.relocate_fragment_order_key(500, 0, 1);
    assert_eq!(relocated.fidx_len(), 1);
}
