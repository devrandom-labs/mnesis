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
