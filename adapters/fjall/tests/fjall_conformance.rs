//! `mnesis-fjall::FjallStore` conformance against the executable store
//! contract — every check delegated to the `mnesis-store-testing` kit (#281).
//!
//! `open_fresh` is shared by the base matrix and the lifecycle checks: the
//! kit's context slot `C` carries the `TempDir` so the on-disk directory
//! stays alive for exactly as long as the `FjallStore` that reads it, and
//! the lifecycle `reopen` closure drops the store, then reopens the SAME
//! `dir.path()` — proving real persistence (fjall is the kit's first
//! persistent adapter; `InMemoryStore`'s "reopen" only exercises plumbing).

#![allow(clippy::unwrap_used, reason = "tests")]
#![allow(clippy::expect_used, reason = "tests")]
#![allow(clippy::missing_panics_doc, reason = "tests")]

use mnesis::Version;
use mnesis_fjall::{FjallStore, GlobalSeq};
use tempfile::TempDir;

async fn open_fresh() -> (FjallStore, TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FjallStore::builder(dir.path().join("db"))
        .open()
        .expect("open fjall store");
    (store, dir)
}

async fn close_and_reopen(store: FjallStore, dir: TempDir) -> (FjallStore, TempDir) {
    store.close().await.expect("close fjall worker and engine");
    let reopened = FjallStore::builder(dir.path().join("db"))
        .open()
        .expect("reopen fjall store");
    (reopened, dir)
}

mnesis_store_testing::conformance! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_atomic_append! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_snapshot! {
    factory: open_fresh,
    positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
    extremes: (Version::new(1).unwrap(), Version::new(u64::MAX).unwrap()),
}

mnesis_store_testing::conformance_lifecycle! {
    open: open_fresh,
    reopen: close_and_reopen,
}

mnesis_store_testing::conformance_command_inbox! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_policy_inbox! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_state_table! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_all_watermark! {
    factory: open_fresh,
}

mnesis_store_testing::conformance_state_table_lifecycle! {
    open: open_fresh,
    reopen: close_and_reopen,
}

#[cfg(feature = "projection")]
mod table_batches {
    use super::{Version, open_fresh};

    mnesis_store_testing::conformance_table_batches! {
        factory: open_fresh,
        positions: (Version::new(1).unwrap(), Version::new(3).unwrap()),
    }
}

#[cfg(feature = "projection")]
mod atomic_projection_version {
    use super::{Version, open_fresh};

    mnesis_store_testing::conformance_atomic_projection! {
        factory: open_fresh,
        positions: (Version::new(1).unwrap(), Version::new(3).unwrap()),
    }
}

#[cfg(feature = "projection")]
mod atomic_projection_global_seq {
    use super::{GlobalSeq, open_fresh};

    mnesis_store_testing::conformance_atomic_projection! {
        factory: open_fresh,
        positions: (GlobalSeq::new(1).unwrap(), GlobalSeq::new(3).unwrap()),
    }
}
