// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Streaming metadata construction and complete per-pack readback.
//! Data files are represented by unique descriptors. No payloads are produced.

use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use lance_core::{Result, datatypes::Schema, deepsize::DeepSizeOf};
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_table::format::{DataFile, DataStorageFormat, Fragment, Manifest, pb};
use lance_table::io::manifest_lsm::{
    LsmManifestReader,
    sst::{recompute_global_leaf_prefix_sums, write_frag_base_packs},
};
use prost::Message;
use serde_json::json;
use std::collections::HashMap;
use std::io::Write;
use std::num::NonZero;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

fn fragment(id: u64, templates: &[DataFile]) -> Fragment {
    let mut f = Fragment::new(id);
    f.physical_rows = Some(1);
    f.files = templates
        .iter()
        .enumerate()
        .map(|(column, template)| {
            let mut file = template.clone();
            let key = (u128::from(id) << 32) | column as u128;
            // An odd multiplier permutes fixed-width integers. Identical inputs
            // have identical UUID-like paths across every trial.
            let name = Uuid::from_u128(key.overflowing_mul(0xa5e73b8748821017c39456bc09daa943).0);
            file.path = format!("{id:013x}-{name}.lance");
            file
        })
        .collect();
    f
}

#[tokio::test]
async fn verify_every_descriptor() -> Result<()> {
    let count = std::env::var("SWARM_F").map_or(97, |v| v.parse::<usize>().unwrap());
    let width = std::env::var("SWARM_D").map_or(10, |v| v.parse::<usize>().unwrap());
    assert!((1..=1_000_000).contains(&count) && (1..=1000).contains(&width));
    let leaf = (8192 / width).clamp(1, 2048);
    let leaves_per_pack = 32;
    let capacity = leaf * leaves_per_pack;
    let schema = ArrowSchema::new(
        (0..width)
            .map(|i| Field::new(format!("column_{i}"), DataType::Int32, false))
            .collect::<Vec<_>>(),
    );
    let shell = Manifest::new(
        Schema::try_from(&schema)?,
        Arc::new(vec![]),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    let templates = (0..width)
        .map(|i| {
            DataFile::new(
                "x.lance".to_owned(),
                vec![i as i32],
                vec![0],
                ConcreteFileVersion::V2_2,
                NonZero::new(8192),
                None,
            )
        })
        .collect::<Vec<_>>();
    let mut root = pb::FragDomainRoot::default();
    let mut verified = 0_u64;
    let mut bytes = 0_u64;
    let mut peak = 0_usize;
    let start = Instant::now();
    let mut log = std::env::var("SWARM_SCALE_OUT").ok().map(|p| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .unwrap()
    });
    for first in (0..count).step_by(capacity) {
        let end = count.min(first + capacity);
        let (store, base) = ObjectStore::from_uri("memory://").await?;
        let input = (first..end)
            .map(|id| fragment(id as u64, &templates))
            .collect::<Vec<_>>();
        let (mut packs, mut leaves) =
            write_frag_base_packs(&store, &base, 1, &input, leaf, leaves_per_pack).await?;
        assert_eq!(packs.len(), 1);
        let pack = packs.pop().unwrap();
        bytes += pack.object.as_ref().unwrap().file_size_bytes;
        let reader = LsmManifestReader::new(store, base);
        let output = reader
            .read_all_frag_base_pack(&shell, None, &pack, &leaves.iter().collect::<Vec<_>>())
            .await?;
        assert_eq!(output.len(), input.len());
        peak = peak.max(output.deep_size_of());
        for (expected, actual) in input.iter().zip(&output) {
            assert_eq!(expected, actual);
            verified += actual.files.len() as u64;
        }
        for l in &mut leaves {
            l.pack_idx = u32::try_from(root.l2_packs.len()).unwrap();
        }
        root.l2_leaves.extend(leaves);
        root.l2_packs.push(pack);
        if (root.l2_packs.len().is_multiple_of(100) || end == count)
            && let Some(out) = log.as_mut()
        {
            writeln!(
                out,
                "{}",
                json!({"phase":"stream","f":count,"d":width,"through":end,"verified":verified,"bytes":bytes,"ms":start.elapsed().as_millis()})
            )?;
        }
    }
    recompute_global_leaf_prefix_sums(&mut root.l2_leaves)?;
    let mut cursor = 0_u64;
    let mut offset = 0;
    for l in &root.l2_leaves {
        let pack = &root.l2_packs[l.pack_idx as usize];
        if l.min_frag_id == pack.min_frag_id {
            offset = 0;
        }
        assert!(l.min_frag_id >= pack.min_frag_id && l.max_frag_id <= pack.max_frag_id);
        assert_eq!(l.offset, offset);
        offset = l.offset.checked_add(u64::from(l.length)).unwrap();
        assert!(offset <= pack.object.as_ref().unwrap().file_size_bytes);
        assert_eq!(l.min_frag_id, cursor);
        assert_eq!(l.visible_rows_prefix_sum, cursor);
        cursor += u64::from(l.num_entries);
        assert_eq!(l.max_frag_id + 1, cursor);
    }
    let sb = pb::LsmSuperblock {
        frag_root: Some(root),
        ..Default::default()
    };
    lance_table::format::manifest_lsm::validate_superblock(&sb)?;
    let root = sb.frag_root.as_ref().unwrap();
    assert_eq!(cursor, count as u64);
    assert_eq!(verified, (width * count) as u64);
    if let Some(out) = log.as_mut() {
        writeln!(
            out,
            "{}",
            json!({"phase":"verified","f":count,"d":width,"verified":verified,"bytes":bytes,"packs":root.l2_packs.len(),"leaves":root.l2_leaves.len(),"directory_wire":root.encoded_len(),"peak_decoded_pack":peak,"leaf_capacity":leaf,"ms":start.elapsed().as_millis()})
        )?;
    }
    Ok(())
}
