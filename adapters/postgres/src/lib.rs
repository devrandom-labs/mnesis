//! PostgreSQL-backed event store adapter for mnesis.
// `PostgresError` and `AppendError<PostgresError>` are intentionally
// stack-allocated (using `ErrorId` array-strings) for IoT targets — same
// rationale as `FjallError`. The large-Err lint fires at every return site;
// suppress it crate-wide.
#![allow(
    clippy::result_large_err,
    reason = "PostgresError is intentionally stack-allocated (~208 bytes) for IoT targets; same rationale as FjallError"
)]
//!
//! Implements [`RawEventStore`](mnesis_store::RawEventStore) +
//! [`WakeSource`](mnesis_store::wake::WakeSource) over `sqlx`-postgres, with
//! `LISTEN/NOTIFY` wake and a `pg_snapshot_xmin` watermark on the `$all` read.
//! Its [`AllPosition`](mnesis_store::AllPosition) is the composite
//! [`PgAllPos`] `(history, txid, seq)` (the #213 ordering decision, made correct by
//! construction via the #266 adapter-defined-position seam). The second
//! adapter, written to validate the adapter contract before the 1.0 freeze.

mod builder;
mod durability;
mod error;
mod hex;
mod history;
mod limits;
mod page;
mod position;
mod schema;
mod session;
mod store;
mod wake;

pub use builder::{PostgresPoolConfig, PostgresPoolSize};
pub use error::PostgresError;
pub use history::History;
pub use limits::Limits;
pub use position::PgAllPos;
pub use session::{PostgresSessionLimits, PostgresSessionLimitsError};
pub use store::{PostgresStore, WHOLE_TABLE_LOCK_ABOVE_KEYS};
