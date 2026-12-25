//! Conformance and parity tests proving [`InMemoryStore`] directly implements
//! [`SnapshotStore<Vec<u8>, Version>`], [`SnapshotStore<Vec<u8>, InMemoryAllPos>`],
//! [`CheckpointStore<Vec<u8>, Version>`], and [`CheckpointStore<Vec<u8>, InMemoryAllPos>`]
//! alongside [`RawEventStore`], [`WakeSource`], and [`PolicyInbox`], with isolated
//! namespaces per store role.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "integration test assertions"
)]

use std::num::NonZeroU32;
use std::sync::Arc;

use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::Store;
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore,
    CheckpointWrite,
};
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::store::RawEventStore;
use mnesis_store::wake::WakeSource;

mod version_snapshots {
    use super::*;

    mnesis_store_testing::conformance_snapshot! {
        factory: || async { (InMemoryStore::new(), ()) },
        positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
        extremes: (Version::new(1).unwrap(), Version::new(u64::MAX).unwrap()),
    }
}

mod all_pos_snapshots {
    use super::*;

    mnesis_store_testing::conformance_snapshot! {
        factory: || async { (InMemoryStore::new(), ()) },
        positions: (InMemoryAllPos::new(5).unwrap(), InMemoryAllPos::new(9).unwrap()),
        extremes: (InMemoryAllPos::INITIAL, InMemoryAllPos::new(u64::MAX).unwrap()),
    }
}

/// Shared multi-backend trait intersection (`InMemoryStore`, `FjallStore`, `PostgresStore`)
/// consumed by downstream aggregate/projection hosts (`selo-dev`, `SnapshottedLogs`).
const fn assert_shared_three_backend_bounds<B>()
where
    B: RawEventStore
        + WakeSource
        + PolicyInbox
        + SnapshotStore<Vec<u8>, Version>
        + CheckpointStore<Vec<u8>, B::AllPosition>
        + Send
        + Sync
        + 'static,
{
}

/// Full state-persistence surface supported directly on [`InMemoryStore`].
const fn assert_inmemory_full_state_bounds<B>()
where
    B: RawEventStore
        + WakeSource
        + PolicyInbox
        + SnapshotStore<Vec<u8>, Version>
        + SnapshotStore<Vec<u8>, B::AllPosition>
        + CheckpointStore<Vec<u8>, Version>
        + CheckpointStore<Vec<u8>, B::AllPosition>
        + Send
        + Sync
        + 'static,
{
}

const fn assert_wrapped_state<T, P>()
where
    P: Copy + Ord + Send + Sync + 'static,
    T: SnapshotStore<Vec<u8>, P> + CheckpointStore<Vec<u8>, P>,
{
}

#[test]
fn inmemory_store_satisfies_unified_backend_bounds_and_wrappers() {
    assert_shared_three_backend_bounds::<InMemoryStore>();
    assert_inmemory_full_state_bounds::<InMemoryStore>();
    assert_wrapped_state::<&InMemoryStore, Version>();
    assert_wrapped_state::<&InMemoryStore, InMemoryAllPos>();
    assert_wrapped_state::<Store<InMemoryStore>, Version>();
    assert_wrapped_state::<Store<InMemoryStore>, InMemoryAllPos>();
    assert_wrapped_state::<Arc<InMemoryStore>, Version>();
    assert_wrapped_state::<Arc<InMemoryStore>, InMemoryAllPos>();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CollidingDisplayBinaryId {
    raw: Vec<u8>,
}

impl core::fmt::Display for CollidingDisplayBinaryId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("same-display-label")
    }
}

impl AsRef<[u8]> for CollidingDisplayBinaryId {
    fn as_ref(&self) -> &[u8] {
        &self.raw
    }
}

#[tokio::test]
async fn binary_ids_with_identical_display_never_collide_across_snapshots_or_checkpoints() {
    let store = InMemoryStore::new();
    let schema = NonZeroU32::MIN;
    let id_a = CollidingDisplayBinaryId {
        raw: vec![0xff, 0x00, 0x01],
    };
    let id_b = CollidingDisplayBinaryId {
        raw: vec![0xff, 0x00, 0x02],
    };
    assert_eq!(id_a.to_string(), id_b.to_string());
    assert_ne!(id_a.as_ref(), id_b.as_ref());

    // 1. SnapshotStore<Vec<u8>, Version>
    SnapshotStore::<Vec<u8>, Version>::commit(
        &store,
        &id_a,
        schema,
        Version::new(3).unwrap(),
        &vec![0xaa],
    )
    .await
    .unwrap();
    SnapshotStore::<Vec<u8>, Version>::commit(
        &store,
        &id_b,
        schema,
        Version::new(7).unwrap(),
        &vec![0xbb],
    )
    .await
    .unwrap();

    // 2. SnapshotStore<Vec<u8>, InMemoryAllPos>
    SnapshotStore::<Vec<u8>, InMemoryAllPos>::commit(
        &store,
        &id_a,
        schema,
        InMemoryAllPos::new(13).unwrap(),
        &vec![0xca],
    )
    .await
    .unwrap();
    SnapshotStore::<Vec<u8>, InMemoryAllPos>::commit(
        &store,
        &id_b,
        schema,
        InMemoryAllPos::new(17).unwrap(),
        &vec![0xcb],
    )
    .await
    .unwrap();

    // 3. CheckpointStore<Vec<u8>, Version>
    let rev_ver_a = CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
        &store,
        &id_a,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: Version::new(23).unwrap(),
            state: &vec![0xda],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    let rev_ver_b = CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
        &store,
        &id_b,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: Version::new(27).unwrap(),
            state: &vec![0xdb],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();

    // 4. CheckpointStore<Vec<u8>, InMemoryAllPos>
    let rev_all_a = CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
        &store,
        &id_a,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: InMemoryAllPos::new(33).unwrap(),
            state: &vec![0xea],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    let rev_all_b = CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
        &store,
        &id_b,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: InMemoryAllPos::new(37).unwrap(),
            state: &vec![0xeb],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        SnapshotStore::<Vec<u8>, Version>::hydrate(&store, &id_a, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: Version::new(3).unwrap(),
            state: vec![0xaa],
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, Version>::hydrate(&store, &id_b, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: Version::new(7).unwrap(),
            state: vec![0xbb],
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, InMemoryAllPos>::hydrate(&store, &id_a, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: InMemoryAllPos::new(13).unwrap(),
            state: vec![0xca],
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, InMemoryAllPos>::hydrate(&store, &id_b, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: InMemoryAllPos::new(17).unwrap(),
            state: vec![0xcb],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &id_a, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev_ver_a,
            position: Version::new(23).unwrap(),
            state: vec![0xda],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &id_b, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev_ver_b,
            position: Version::new(27).unwrap(),
            state: vec![0xdb],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &id_a, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev_all_a,
            position: InMemoryAllPos::new(33).unwrap(),
            state: vec![0xea],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &id_b, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev_all_b,
            position: InMemoryAllPos::new(37).unwrap(),
            state: vec![0xeb],
        }
    );
}

#[tokio::test]
async fn snapshot_and_checkpoint_namespaces_remain_strictly_disjoint_and_enforce_optimistic_revisions()
 {
    let store = InMemoryStore::new();
    let key = StreamKey::from_slice(b"shared-stream-key");
    let schema = NonZeroU32::MIN;

    let rev1 = CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
        &store,
        &key,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: Version::new(10).unwrap(),
            state: &vec![1, 2, 3],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    assert_eq!(rev1.get(), 1);

    let all_rev1 = CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
        &store,
        &key,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: InMemoryAllPos::new(42).unwrap(),
            state: &vec![9, 9],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    assert_eq!(all_rev1.get(), 1);

    // Overwriting aggregate and `$all` snapshots on the exact same key must never
    // overwrite each other or bypass either checkpoint namespace.
    SnapshotStore::<Vec<u8>, Version>::commit(
        &store,
        &key,
        schema,
        Version::new(99).unwrap(),
        &vec![0xfe],
    )
    .await
    .unwrap();
    SnapshotStore::<Vec<u8>, InMemoryAllPos>::commit(
        &store,
        &key,
        schema,
        InMemoryAllPos::new(500).unwrap(),
        &vec![0xdc],
    )
    .await
    .unwrap();

    // Hydrate all 4 namespaces directly to prove 4-way disjointness.
    assert_eq!(
        SnapshotStore::<Vec<u8>, Version>::hydrate(&store, &key, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: Version::new(99).unwrap(),
            state: vec![0xfe],
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, InMemoryAllPos>::hydrate(&store, &key, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: InMemoryAllPos::new(500).unwrap(),
            state: vec![0xdc],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &key, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev1,
            position: Version::new(10).unwrap(),
            state: vec![1, 2, 3],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &key, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: all_rev1,
            position: InMemoryAllPos::new(42).unwrap(),
            state: vec![9, 9],
        }
    );

    // Advance both checkpoints to rev 2.
    let rev2 = CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
        &store,
        &key,
        CheckpointWrite {
            expected: Some(rev1),
            schema_version: schema,
            position: Version::new(20).unwrap(),
            state: &vec![2, 3, 4],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    assert_eq!(rev2.get(), 2);

    let all_rev2 = CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
        &store,
        &key,
        CheckpointWrite {
            expected: Some(all_rev1),
            schema_version: schema,
            position: InMemoryAllPos::new(84).unwrap(),
            state: &vec![8, 8],
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    assert_eq!(all_rev2.get(), 2);

    // Stale revision (`Some(rev1)`) and duplicate create (`None`) must return exact
    // `CheckpointRejection::Conflict` without mutating either checkpoint or either snapshot.
    assert!(matches!(
        CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
            &store,
            &key,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: schema,
                position: Version::new(30).unwrap(),
                state: &vec![7, 7, 7],
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        Err(CheckpointError::Rejected(CheckpointRejection::Conflict {
            expected: Some(expected),
            actual: Some(actual),
        })) if expected == rev1 && actual == rev2
    ));
    assert!(matches!(
        CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
            &store,
            &key,
            CheckpointWrite {
                expected: None,
                schema_version: schema,
                position: Version::new(30).unwrap(),
                state: &vec![7, 7, 7],
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        Err(CheckpointError::Rejected(CheckpointRejection::Conflict {
            expected: None,
            actual: Some(actual),
        })) if actual == rev2
    ));
    assert!(matches!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
            &store,
            &key,
            CheckpointWrite {
                expected: Some(all_rev1),
                schema_version: schema,
                position: InMemoryAllPos::new(120).unwrap(),
                state: &vec![6, 6],
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        Err(CheckpointError::Rejected(CheckpointRejection::Conflict {
            expected: Some(expected),
            actual: Some(actual),
        })) if expected == all_rev1 && actual == all_rev2
    ));
    assert!(matches!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
            &store,
            &key,
            CheckpointWrite {
                expected: None,
                schema_version: schema,
                position: InMemoryAllPos::new(120).unwrap(),
                state: &vec![6, 6],
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        Err(CheckpointError::Rejected(CheckpointRejection::Conflict {
            expected: None,
            actual: Some(actual),
        })) if actual == all_rev2
    ));

    // Non-increasing checkpoint position with current revision must also fail closed.
    assert!(matches!(
        CheckpointStore::<Vec<u8>, Version>::commit_checkpoint(
            &store,
            &key,
            CheckpointWrite {
                expected: Some(rev2),
                schema_version: schema,
                position: Version::new(20).unwrap(),
                state: &vec![4, 5, 6],
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        Err(CheckpointError::Rejected(
            CheckpointRejection::NonIncreasingPosition
        ))
    ));

    // Re-verify all 4 namespaces remained uncorrupted after all rejected writes.
    assert_eq!(
        SnapshotStore::<Vec<u8>, Version>::hydrate(&store, &key, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: Version::new(99).unwrap(),
            state: vec![0xfe],
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, InMemoryAllPos>::hydrate(&store, &key, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: InMemoryAllPos::new(500).unwrap(),
            state: vec![0xdc],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &key, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev2,
            position: Version::new(20).unwrap(),
            state: vec![2, 3, 4],
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &key, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: all_rev2,
            position: InMemoryAllPos::new(84).unwrap(),
            state: vec![8, 8],
        }
    );
}
