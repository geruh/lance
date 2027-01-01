// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use lance_core::Error;

use crate::format::{LsmDomain, pb};
use crate::transaction::{CompactFlush, CompactMerge, Operation, Transaction};

/// A reader that scans history decodes transactions it may not need, so a
/// malformed one must be an error the reader can skip past, not a panic.
#[test]
fn test_update_with_invalid_compacted_sstable_is_an_error() {
    let message = pb::Transaction {
        operation: Some(pb::transaction::Operation::Update(
            pb::transaction::Update {
                compacted_sstables: vec![pb::CompactedSsTable {
                    shard_id: None,
                    generation: 1,
                }],
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let error = Transaction::try_from(message).unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(error.to_string().contains("Missing shard_id"), "{error}");
}

#[test]
fn test_compact_metadata_proto_roundtrip_and_validation() {
    let valid_ops = [
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: Some(CompactFlush {
                from_seq: 1,
                to_seq: 3,
            }),
            merge: None,
        },
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: None,
            merge: Some(CompactMerge {
                min_seq: 0,
                max_seq: 0,
            }),
        },
        Operation::CompactMetadata {
            domain: LsmDomain::Idx,
            flush: None,
            merge: Some(CompactMerge {
                min_seq: 2,
                max_seq: 3,
            }),
        },
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: Some(CompactFlush {
                from_seq: 2,
                to_seq: 4,
            }),
            merge: Some(CompactMerge {
                min_seq: 1,
                max_seq: 4,
            }),
        },
    ];
    for op in valid_ops {
        let tx = Transaction::new(4, op, None);
        let proto = pb::Transaction::try_from(&tx).unwrap();
        let decoded = Transaction::try_from(proto).unwrap();
        assert_eq!(decoded, tx);
    }

    let make_pb = |read_version: u64,
                   flush: Option<pb::compact_metadata::Flush>,
                   merge: Option<pb::compact_metadata::Merge>| pb::Transaction {
        read_version,
        uuid: "compact-invalid".to_string(),
        operation: Some(pb::transaction::Operation::CompactMetadata(
            pb::CompactMetadata {
                domain: pb::LsmDomain::Fragment as i32,
                flush,
                merge,
            },
        )),
        ..Default::default()
    };

    // Neither flush nor merge set.
    assert!(Transaction::try_from(make_pb(5, None, None)).is_err());

    // flush.from_seq >= flush.to_seq.
    assert!(
        Transaction::try_from(make_pb(
            5,
            Some(pb::compact_metadata::Flush {
                from_seq: 3,
                to_seq: 3,
            }),
            None,
        ))
        .is_err()
    );
    assert!(
        Transaction::try_from(make_pb(
            5,
            Some(pb::compact_metadata::Flush {
                from_seq: 4,
                to_seq: 3,
            }),
            None,
        ))
        .is_err()
    );

    // flush.to_seq > read_version.
    assert!(
        Transaction::try_from(make_pb(
            3,
            Some(pb::compact_metadata::Flush {
                from_seq: 2,
                to_seq: 4,
            }),
            None,
        ))
        .is_err()
    );

    // Invalid merge range: half-zero or min > max.
    for (min_seq, max_seq) in [(0, 2), (2, 0), (4, 2)] {
        assert!(
            Transaction::try_from(make_pb(
                5,
                None,
                Some(pb::compact_metadata::Merge { min_seq, max_seq }),
            ))
            .is_err()
        );
    }

    // Both set with merge.max_seq > flush.to_seq.
    assert!(
        Transaction::try_from(make_pb(
            5,
            Some(pb::compact_metadata::Flush {
                from_seq: 1,
                to_seq: 3,
            }),
            Some(pb::compact_metadata::Merge {
                min_seq: 1,
                max_seq: 4,
            }),
        ))
        .is_err()
    );
}
