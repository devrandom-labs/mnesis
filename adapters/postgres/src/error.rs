use mnesis::ErrorId;
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::{ErrorProvenance, StoreError};
use sqlx::error::DatabaseError;

use crate::History;

/// Errors produced by the postgres event store adapter.
///
/// Distinct failure domains (CLAUDE rule 3); diagnostic fields use
/// [`ErrorId`] to stay allocation-light on error paths.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresError {
    /// Explicit migration failed; inspect the source before repairing or retrying.
    #[error("postgres migration failed: {0}")]
    Migration(#[source] sqlx::migrate::MigrateError),

    /// Runtime opening never repairs or changes an incompatible schema.
    #[error("incompatible postgres schema: {reason}")]
    Schema { reason: ErrorId<128> },

    /// A cursor or projection position belongs to another event history.
    #[error(
        "position history {actual:?} differs from database history {expected:?}; rebuild the consumer"
    )]
    HistoryMismatch { expected: History, actual: History },

    /// Copied physical metadata cannot identify this cluster/database.
    #[error(
        "database history metadata is incompatible with this Postgres database; use logical event reimport"
    )]
    DatabaseHistory,

    /// Stored xid8 values cannot belong to this cluster's visible history.
    #[error(
        "stored events contain future transaction IDs; use logical event reimport and rebuild projections"
    )]
    FutureTransaction,

    /// A row exceeds the configured read/write byte ceiling. No row is skipped.
    #[error("row requires {actual} bytes, exceeding configured limit {limit}")]
    RowLimit { actual: i64, limit: i64 },

    /// Caller-provided byte lengths cannot be represented or added safely.
    #[error("input row byte count overflow")]
    SizeOverflow {
        #[source]
        source: Option<std::num::TryFromIntError>,
    },

    /// The shared pool cannot accommodate both LISTEN and a data query.
    #[error("pool capacity {actual} cannot accommodate the listener and data queries")]
    PoolCapacity { actual: u32 },

    /// An asynchronous or unsafe native setting cannot receive durable acknowledgement.
    #[error("postgres setting {setting}=off cannot provide the durable write profile")]
    Durability { setting: ErrorId<32> },

    /// The server clock reads before 1970, so it has no state-table expiry tick.
    #[error("postgres server clock reads before the UNIX epoch")]
    ServerClock(#[source] std::num::TryFromIntError),

    /// A session of the caller's pool leaves a wait unlimited. Apply
    /// [`PostgresSessionLimits`](crate::PostgresSessionLimits) in its
    /// `after_connect`.
    #[error("postgres setting {setting}=0 leaves store calls without a deadline")]
    SessionLimits {
        /// The disabled PostgreSQL setting.
        setting: &'static str,
    },

    /// A `sqlx`/postgres I/O, connection, or query error.
    #[error("postgres error: {0}")]
    Sqlx(#[source] sqlx::Error),

    /// COMMIT may have succeeded. Reconcile durable state before a new decision;
    /// this outcome never proves that retrying the same command is safe.
    #[error("commit outcome unknown; reconcile before retrying: {0}")]
    CommitUnknown(#[source] sqlx::Error),

    /// A persisted row decoded into bytes that fail envelope validation.
    #[error("envelope integrity error in stream '{stream_id}' at version {version}")]
    EnvelopeCorrupt {
        stream_id: ErrorId,
        version: u64,
        #[source]
        source: EnvelopeError,
    },

    /// A stored row has an out-of-range / corrupt scalar (e.g. `global_seq` <= 0,
    /// version <= 0, `schema_version` == 0).
    #[error("corrupt row in stream '{stream_id}': {reason}")]
    CorruptRow {
        stream_id: ErrorId,
        reason: ErrorId<128>,
    },

    /// Building the canonical wire frame for a row failed.
    #[error("wire frame build failed in stream '{stream_id}' at version {version}: {reason}")]
    Frame {
        stream_id: ErrorId,
        version: u64,
        reason: ErrorId<128>,
    },

    /// Wake registration over `LISTEN/NOTIFY` failed.
    #[error("listen/notify wake setup failed: {0}")]
    Wake(#[source] sqlx::Error),

    /// Explicit close was requested while other store clones were still live.
    #[error("cannot close postgres store: {count} handles remain, including this one")]
    OutstandingHandles { count: usize },

    /// The notification listener stopped unexpectedly; retain its task failure.
    #[error("listener task failed: {0}")]
    ListenerTask(#[source] tokio::task::JoinError),

    /// A consistent export request could not be admitted to its closed view.
    #[cfg(feature = "export")]
    #[error("export request unavailable: {0}")]
    ExportRequest(#[source] tokio::sync::mpsc::error::SendError<()>),

    /// The view stopped before returning the requested page or startup result.
    #[cfg(feature = "export")]
    #[error("export reply unavailable: {0}")]
    ExportReply(#[source] tokio::sync::oneshot::error::RecvError),

    /// The export owner stopped unexpectedly; retain its task failure.
    #[cfg(feature = "export")]
    #[error("export task failed: {0}")]
    ExportTask(#[source] tokio::task::JoinError),
}

impl PostgresError {
    /// Only explicit server rollbacks prove rejection while awaiting COMMIT.
    /// In particular class 40 includes `40003` (completion unknown).
    pub(crate) fn commit(source: sqlx::Error) -> Self {
        if let sqlx::Error::Database(error) = &source {
            let code = error.code();
            if code
                .as_deref()
                .is_some_and(|value| value.starts_with("23") || matches!(value, "40001" | "40P01"))
            {
                #[cfg(feature = "tracing")]
                tracing::debug!(name: "mnesis.postgres.commit", outcome = "rejected",
                    sqlstate = ?code);
                return Self::Sqlx(source);
            }
        }
        #[cfg(feature = "tracing")]
        tracing::warn!(name: "mnesis.postgres.commit", outcome = "unknown",
            "reconcile durable state before deciding whether to retry");
        Self::CommitUnknown(source)
    }
}

/// Conditions that end a transaction without a commit and can pass by
/// themselves. Everything else, such as a missing table, a refused privilege or
/// `40003` (completion unknown), is lasting or uncertain. Codes are from
/// [Appendix A](https://www.postgresql.org/docs/current/errcodes-appendix.html).
fn is_passing_sqlstate(code: &str) -> bool {
    // Class 08: connection exception.
    code.starts_with("08")
        || matches!(
            code,
            "25P03" // idle_in_transaction_session_timeout
                | "40001" // serialization_failure
                | "40P01" // deadlock_detected
                | "53300" // too_many_connections
                | "55P03" // lock_not_available, including lock_timeout
                | "57014" // query_canceled, including statement_timeout
                | "57P01" // admin_shutdown
                | "57P02" // crash_shutdown
                | "57P03" // cannot_connect_now
        )
}

/// A failure while awaiting `COMMIT` never reaches this: [`PostgresError::commit`]
/// already separated it, keeping only explicit server rollbacks as `Sqlx`.
fn sqlx_provenance(error: &sqlx::Error) -> ErrorProvenance {
    let passing = match error {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_) => true,
        sqlx::Error::Database(native) => is_passing(native.as_ref()),
        // The rest report an unexpected row, schema or configuration.
        _ => false,
    };
    if passing {
        ErrorProvenance::NotApplied
    } else {
        ErrorProvenance::Store
    }
}

fn is_passing(native: &dyn DatabaseError) -> bool {
    native.code().as_deref().is_some_and(is_passing_sqlstate)
}

impl StoreError for PostgresError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Sqlx(source) | Self::Wake(source) => sqlx_provenance(source),
            // Lasting or uncertain: repeating the same call cannot cure overflow,
            // row limits, schema/history mismatches, or an unknown commit.
            Self::SizeOverflow { .. }
            | Self::Migration(_)
            | Self::Schema { .. }
            | Self::HistoryMismatch { .. }
            | Self::DatabaseHistory
            | Self::FutureTransaction
            | Self::RowLimit { .. }
            | Self::PoolCapacity { .. }
            | Self::Durability { .. }
            | Self::ServerClock(_)
            | Self::SessionLimits { .. }
            | Self::CommitUnknown(_)
            | Self::EnvelopeCorrupt { .. }
            | Self::CorruptRow { .. }
            | Self::Frame { .. }
            | Self::OutstandingHandles { .. }
            | Self::ListenerTask(_) => ErrorProvenance::Store,
            #[cfg(feature = "export")]
            Self::ExportRequest(_) | Self::ExportReply(_) | Self::ExportTask(_) => {
                ErrorProvenance::Store
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, reason = "test code")]
mod tests {
    use std::borrow::Cow;
    use std::error::Error;
    use std::fmt;
    use std::io;

    use mnesis_store::checkpoint::CheckpointError;
    use mnesis_store::inbox::InboxError;
    use mnesis_store::{AppendError, TableBatchesError, TableError};
    use sqlx::error::ErrorKind;

    use super::*;

    /// A server error carrying only its SQLSTATE.
    #[derive(Debug)]
    struct Refused(&'static str);

    impl fmt::Display for Refused {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl Error for Refused {}

    impl DatabaseError for Refused {
        fn message(&self) -> &str {
            self.0
        }
        fn code(&self) -> Option<Cow<'_, str>> {
            Some(Cow::Borrowed(self.0))
        }
        fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    fn refused(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(Refused(code)))
    }

    const PASSING: [&str; 16] = [
        "08000", "08001", "08003", "08004", "08006", "08007", "08P01", "25P03", "40001", "40P01",
        "53300", "55P03", "57014", "57P01", "57P02", "57P03",
    ];

    /// Every other code of Appendix A, as shipped in PostgreSQL 18's
    /// `errcodes.txt`.
    const LASTING: &[&str] = &[
        "00000", "01000", "0100C", "01008", "01003", "01007", "01006", "01004", "01P01", "02000",
        "02001", "03000", "09000", "0A000", "0B000", "0F000", "0F001", "0L000", "0LP01", "0P000",
        "0Z000", "0Z002", "10608", "20000", "21000", "22000", "2202E", "22021", "22008", "22012",
        "22005", "2200B", "22022", "22015", "2201E", "22014", "22016", "2201F", "2201G", "22018",
        "22007", "22019", "2200D", "22025", "22P06", "22010", "22023", "22013", "2201B", "2201W",
        "2201X", "2202H", "2202G", "22009", "2200C", "2200G", "22004", "22002", "22003", "2200H",
        "22026", "22001", "22011", "22027", "22024", "2200F", "22P01", "22P02", "22P03", "22P04",
        "22P05", "2200L", "2200M", "2200N", "2200S", "2200T", "22030", "22031", "22032", "22033",
        "22034", "22035", "22036", "22037", "22038", "22039", "2203A", "2203B", "2203C", "2203D",
        "2203E", "2203F", "2203G", "23000", "23001", "23502", "23503", "23505", "23514", "23P01",
        "24000", "25000", "25001", "25002", "25008", "25003", "25004", "25005", "25006", "25007",
        "25P01", "25P02", "25P04", "26000", "27000", "28000", "28P01", "2B000", "2BP01", "2D000",
        "2F000", "2F005", "2F002", "2F003", "2F004", "34000", "38000", "38001", "38002", "38003",
        "38004", "39000", "39001", "39004", "39P01", "39P02", "39P03", "3B000", "3B001", "3D000",
        "3F000", "40000", "40002", "40003", "42000", "42601", "42501", "42846", "42803", "42P20",
        "42P19", "42830", "42602", "42622", "42939", "42804", "42P18", "42P21", "42P22", "42809",
        "428C9", "42703", "42883", "42P01", "42P02", "42704", "42701", "42P03", "42P04", "42723",
        "42P05", "42P06", "42P07", "42712", "42710", "42702", "42725", "42P08", "42P09", "42P10",
        "42611", "42P11", "42P12", "42P13", "42P14", "42P15", "42P16", "42P17", "44000", "53000",
        "53100", "53200", "53400", "54000", "54001", "54011", "54023", "55000", "55006", "55P02",
        "55P04", "57000", "57P04", "57P05", "58000", "58030", "58P01", "58P02", "58P03", "F0000",
        "F0001", "HV000", "HV005", "HV002", "HV010", "HV021", "HV024", "HV007", "HV008", "HV004",
        "HV006", "HV091", "HV00B", "HV00C", "HV00D", "HV090", "HV00A", "HV009", "HV014", "HV001",
        "HV00P", "HV00J", "HV00K", "HV00Q", "HV00R", "HV00L", "HV00M", "HV00N", "P0000", "P0001",
        "P0002", "P0003", "P0004", "XX000", "XX001", "XX002",
    ];

    #[test]
    fn listed_sqlstate_is_not_applied() {
        for code in PASSING {
            assert_eq!(
                PostgresError::Sqlx(refused(code)).provenance(),
                ErrorProvenance::NotApplied,
                "{code}"
            );
        }
    }

    #[test]
    fn unlisted_sqlstate_is_store() {
        for code in LASTING {
            assert_eq!(
                PostgresError::Sqlx(refused(code)).provenance(),
                ErrorProvenance::Store,
                "{code}"
            );
        }
    }

    #[test]
    fn sqlx_error_without_a_sqlstate_follows_the_connection_rule() {
        let lost = || sqlx::Error::Io(io::Error::from(io::ErrorKind::ConnectionReset));
        for passing in [sqlx::Error::PoolTimedOut, sqlx::Error::PoolClosed, lost()] {
            assert_eq!(sqlx_provenance(&passing), ErrorProvenance::NotApplied);
        }
        for lasting in [
            sqlx::Error::RowNotFound,
            sqlx::Error::WorkerCrashed,
            sqlx::Error::ColumnNotFound("value".to_owned()),
            sqlx::Error::Protocol("unexpected message".to_owned()),
        ] {
            assert_eq!(sqlx_provenance(&lasting), ErrorProvenance::Store);
        }
        assert_eq!(
            PostgresError::Wake(lost()).provenance(),
            ErrorProvenance::NotApplied
        );
    }

    /// The same failure means something else once `COMMIT` was sent.
    #[test]
    fn commit_answer_decides_provenance() {
        for (code, expected) in [
            ("40001", ErrorProvenance::NotApplied),
            ("40P01", ErrorProvenance::NotApplied),
            ("23505", ErrorProvenance::Store),
            ("40003", ErrorProvenance::Store),
            ("55P03", ErrorProvenance::Store),
            ("57014", ErrorProvenance::Store),
            ("57P01", ErrorProvenance::Store),
        ] {
            assert_eq!(
                PostgresError::commit(refused(code)).provenance(),
                expected,
                "{code}"
            );
        }
        assert_eq!(
            PostgresError::commit(sqlx::Error::Io(io::Error::from(
                io::ErrorKind::ConnectionReset
            )))
            .provenance(),
            ErrorProvenance::Store
        );
    }

    #[test]
    fn variant_equals_provenance() {
        let passing = || PostgresError::Sqlx(sqlx::Error::PoolTimedOut);
        let lasting = || PostgresError::CommitUnknown(sqlx::Error::PoolTimedOut);
        assert!(matches!(
            TableError::from_store(passing()),
            TableError::NotApplied(_)
        ));
        assert!(matches!(
            TableError::from_store(lasting()),
            TableError::Store(_)
        ));
        assert!(matches!(
            TableBatchesError::from_store(passing()),
            TableBatchesError::NotApplied(_)
        ));
        assert!(matches!(
            TableBatchesError::from_store(lasting()),
            TableBatchesError::Store(_)
        ));
        assert!(matches!(
            CheckpointError::from_store(passing()),
            CheckpointError::NotApplied(_)
        ));
        assert!(matches!(
            CheckpointError::from_store(lasting()),
            CheckpointError::Store(_)
        ));
        assert!(matches!(
            AppendError::from_store(passing()),
            AppendError::NotApplied(_)
        ));
        assert!(matches!(
            AppendError::from_store(lasting()),
            AppendError::Store(_)
        ));
        assert!(matches!(
            InboxError::from_store(passing()),
            InboxError::NotApplied(_)
        ));
        assert!(matches!(
            InboxError::from_store(lasting()),
            InboxError::Store(_)
        ));
    }

    /// Verify `PostgresError` satisfies the bounds required by `RawEventStore::Error`.
    #[test]
    fn satisfies_error_send_sync_static() {
        fn assert_bounds<T: std::error::Error + Send + Sync + 'static>() {}
        assert_bounds::<PostgresError>();
    }

    /// Defensive boundary: an over-long stream id in the `ErrorId<64>` field
    /// renders truncated and `…`-suffixed through the error's `Display`.
    #[test]
    fn corrupt_row_display_truncates_overlong_stream_id() {
        let err = PostgresError::CorruptRow {
            stream_id: ErrorId::from_display(&"s".repeat(200)),
            reason: ErrorId::from_display(&"bad version"),
        };
        let msg = err.to_string();
        assert!(msg.contains('…'), "display must signal truncation: {msg}");
        assert!(!msg.contains(&"s".repeat(100)));
    }
}
