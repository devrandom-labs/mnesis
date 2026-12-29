//! Every error enum picks its variant from the adapter error's provenance.

#![allow(clippy::unwrap_used, reason = "tests")]

use mnesis_store::checkpoint::CheckpointError;
use mnesis_store::inbox::InboxError;
use mnesis_store::table::{TableBatchesError, TableError};
use mnesis_store::{AppendError, ErrorProvenance, StoreError};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?}")]
struct Reported(ErrorProvenance);

impl StoreError for Reported {
    fn provenance(&self) -> ErrorProvenance {
        self.0
    }
}

#[test]
fn a_call_that_never_reached_storage_is_not_applied() {
    let source = || Reported(ErrorProvenance::NotApplied);
    assert!(matches!(
        AppendError::from_store(source()),
        AppendError::NotApplied(kept) if kept == source()
    ));
    assert!(matches!(
        CheckpointError::from_store(source()),
        CheckpointError::NotApplied(kept) if kept == source()
    ));
    assert!(matches!(
        InboxError::from_store(source()),
        InboxError::NotApplied(kept) if kept == source()
    ));
    assert!(matches!(
        TableError::from_store(source()),
        TableError::NotApplied(kept) if kept == source()
    ));
    assert!(matches!(
        TableBatchesError::from_store(source()),
        TableBatchesError::NotApplied(kept) if kept == source()
    ));
}

#[test]
fn anything_else_stays_a_store_error() {
    let source = || Reported(ErrorProvenance::Store);
    assert!(matches!(
        AppendError::from_store(source()),
        AppendError::Store(kept) if kept == source()
    ));
    assert!(matches!(
        CheckpointError::from_store(source()),
        CheckpointError::Store(kept) if kept == source()
    ));
    assert!(matches!(
        InboxError::from_store(source()),
        InboxError::Store(kept) if kept == source()
    ));
    assert!(matches!(
        TableError::from_store(source()),
        TableError::Store(kept) if kept == source()
    ));
    assert!(matches!(
        TableBatchesError::from_store(source()),
        TableBatchesError::Store(kept) if kept == source()
    ));
}
