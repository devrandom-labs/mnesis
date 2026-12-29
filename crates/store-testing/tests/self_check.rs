//! The kit's own red/green loop against `InMemoryStore`, driven through the
//! same macros adapters use — so the macros themselves are under test.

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

// In-memory "reopen" hands back the same store — validates the kit's closure
// plumbing only; fjall/postgres prove real persistence.
mnesis_store_testing::conformance_lifecycle! {
    open: || async { (InMemoryStore::new(), ()) },
    reopen: |store: InMemoryStore, (): ()| async move { (store, ()) },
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
    positions: (InMemoryAllPos::new(5).unwrap(), InMemoryAllPos::new(9).unwrap()),
}

mnesis_store_testing::conformance_atomic_projection! {
    factory: || async { (InMemoryStore::new(), ()) },
    positions: (InMemoryAllPos::new(5).unwrap(), InMemoryAllPos::new(9).unwrap()),
}

mnesis_store_testing::conformance_all_watermark! {
    factory: || async { (InMemoryStore::new(), ()) },
}

mnesis_store_testing::conformance_state_table_lifecycle! {
    open: || async { (InMemoryStore::new(), ()) },
    reopen: |store: InMemoryStore, (): ()| async move { (store, ()) },
}

#[path = "self_check/inbox.rs"]
mod inbox;

#[path = "self_check/table.rs"]
mod table;

#[path = "self_check/certainty.rs"]
mod certainty;
