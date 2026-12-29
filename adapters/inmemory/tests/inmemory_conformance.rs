//! `InMemoryStore` conformance against the executable store contract —
//! every check delegated to the `mnesis-store-testing` kit (#281).

#![allow(clippy::unwrap_used, reason = "tests")]
#![allow(clippy::expect_used, reason = "tests")]
#![allow(clippy::missing_panics_doc, reason = "tests")]

use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemorySnapshotStore, InMemoryStore};

mnesis_store_testing::conformance! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_atomic_append! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_snapshot! {
    factory: || async { (InMemorySnapshotStore::<Vec<u8>, Version>::new(), ()) },
    positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
    extremes: (Version::new(1).unwrap(), Version::new(u64::MAX).unwrap()),
}

mnesis_store_testing::conformance_command_inbox! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_policy_inbox! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_state_table! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_table_batches! {
    factory: || async { (InMemoryStore::new(), ()) },
    positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
}

// This store cannot close, so every call still answers. What remains of the laws
// is that the prepared writes commit once and are visible.
mnesis_store_testing::conformance_commit_certainty! {
    open: || async { (InMemoryStore::new(), ()) },
    close: |store: InMemoryStore, (): ()| async move { (store, ()) },
    reopen: |store: InMemoryStore, (): ()| async move { (store, ()) },
    answers_after_close: &[
        "get_entry",
        "scan_entries",
        "scan_expired_entries",
        "read_policy",
        "commit_table_batch",
        "commit_table_batches",
        "append",
        "commit_checkpoint",
        "read_stream",
        "read_all",
        "open_stream",
        "hydrate_checkpoint",
        "hydrate",
        "register",
    ],
    positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
}

mnesis_store_testing::conformance_all_watermark! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mod atomic_projection_all_pos {
    use super::*;

    mnesis_store_testing::conformance_atomic_projection! {
        factory: || async { (InMemoryStore::new(), ()) },
        positions: (InMemoryAllPos::new(5).unwrap(), InMemoryAllPos::new(9).unwrap()),
    }
}

mod atomic_projection_version {
    use super::*;

    mnesis_store_testing::conformance_atomic_projection! {
        factory: || async { (InMemoryStore::new(), ()) },
        positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
    }
}
