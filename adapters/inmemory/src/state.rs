//! Snapshot and checkpoint persistence directly on [`InMemoryStore`].
//!
//! Each impl delegates to the standalone store that owns its namespace, so the
//! persistence rules live only in [`InMemorySnapshotStore`] and
//! [`InMemoryCheckpointStore`].
//!
//! [`InMemorySnapshotStore`]: crate::InMemorySnapshotStore
//! [`InMemoryCheckpointStore`]: crate::InMemoryCheckpointStore

use std::num::{NonZeroU32, NonZeroU64};

use mnesis::{Id, Version};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::state::{Hydrated, SnapshotStore};

use crate::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};

macro_rules! state_impls {
    ($position:ty, $snapshots:ident, $checkpoints:ident) => {
        impl SnapshotStore<Vec<u8>, $position> for InMemoryStore {
            type Error = InMemoryStoreError;

            async fn hydrate(
                &self,
                id: &impl Id,
                schema_version: NonZeroU32,
            ) -> Result<Hydrated<Vec<u8>, $position>, Self::Error> {
                let Ok(hydrated) = self.$snapshots.hydrate(id, schema_version).await;
                Ok(hydrated)
            }

            async fn commit(
                &self,
                id: &impl Id,
                schema_version: NonZeroU32,
                position: $position,
                state: &Vec<u8>,
            ) -> Result<(), Self::Error> {
                let Ok(()) = self
                    .$snapshots
                    .commit(id, schema_version, position, state)
                    .await;
                Ok(())
            }
        }

        impl CheckpointStore<Vec<u8>, $position> for InMemoryStore {
            type Error = InMemoryStoreError;

            async fn hydrate_checkpoint(
                &self,
                id: &impl Id,
                schema_version: NonZeroU32,
            ) -> Result<CheckpointHydrated<Vec<u8>, $position>, Self::Error> {
                let Ok(hydrated) = self
                    .$checkpoints
                    .hydrate_checkpoint(id, schema_version)
                    .await;
                Ok(hydrated)
            }

            async fn commit_checkpoint(
                &self,
                id: &impl Id,
                write: CheckpointWrite<'_, Vec<u8>, $position>,
            ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
                Ok(self.$checkpoints.replace(id, write).await?)
            }
        }
    };
}

state_impls!(Version, version_snapshots, version_checkpoints);
state_impls!(InMemoryAllPos, all_snapshots, all_checkpoints);
