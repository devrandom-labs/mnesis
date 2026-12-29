//! Exhaustive unit, boundary, `proptest`, and handle-forwarding tests for
//! `mnesis_store::table` and `mnesis_store::store::AllWatermarkStore`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test assertions"
)]

use core::error::Error as _;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::ops::Bound;
use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::store::{AllWatermarkStore, Store};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ClockSource, CommittedBatch, EntryExpiry,
    EntryHead, ExpectedEntry, ExpiredCursor, ExpiryTick, KeyCondition, KeyConflict,
    MAX_TABLE_BATCH_CONDITIONS, MAX_TABLE_BATCH_MUTATIONS, MAX_TABLE_ID_LEN, MAX_TABLE_KEY_LEN,
    MAX_TABLE_SCAN_BYTES, MAX_TABLE_SCAN_LIMIT, ManualClock, ScanLimit, ScanLimitError,
    ScopedTableBatch, StateTableStore, TableBatch, TableBatchBuildError, TableBatchBuilder,
    TableBatchesError, TableError, TableIdError, TableKey, TableKeyError, TableMutation,
    TableRange, TableRangeError, TableRejection, check_all, check_all_at, validate_table_id,
};
use mnesis_store::{PendingBatch, StreamKey};
use proptest::prelude::*;

#[test]
fn table_constants_match_portable_contract() {
    assert_eq!(MAX_TABLE_ID_LEN, 4096);
    assert_eq!(MAX_TABLE_KEY_LEN, 1024);
    assert_eq!(MAX_TABLE_BATCH_CONDITIONS, 512);
    assert_eq!(MAX_TABLE_BATCH_MUTATIONS, 512);
    assert_eq!(MAX_TABLE_SCAN_LIMIT, 4096);
    assert_eq!(MAX_TABLE_SCAN_BYTES, 16 * 1024 * 1024);
}

#[test]
fn validate_table_id_enforces_exact_length_boundaries() {
    let empty = StreamKey::from_slice(b"");
    assert_eq!(validate_table_id(&empty), Err(TableIdError::Empty));
    assert_eq!(
        TableIdError::Empty.to_string(),
        "state table id must not be empty"
    );

    let one = StreamKey::from_slice(&[0x00]);
    assert_eq!(validate_table_id(&one), Ok([0x00].as_slice()));

    let exact_max = vec![0xAB; MAX_TABLE_ID_LEN];
    let max_id = StreamKey::from_slice(&exact_max);
    assert_eq!(validate_table_id(&max_id), Ok(exact_max.as_slice()));

    let over = StreamKey::from_slice(&vec![0xCD; MAX_TABLE_ID_LEN + 1]);
    let err = validate_table_id(&over).unwrap_err();
    assert_eq!(
        err,
        TableIdError::TooLong {
            actual: MAX_TABLE_ID_LEN + 1,
        }
    );
    assert_eq!(
        err.to_string(),
        "state table id length 4097 exceeds maximum 4096"
    );
}

#[test]
fn table_key_constructors_conversions_and_boundaries() {
    assert_eq!(TableKey::try_from_slice(b""), Err(TableKeyError::Empty));
    assert_eq!(
        TableKey::try_from_bytes(Bytes::new()),
        Err(TableKeyError::Empty)
    );
    assert_eq!(
        TableKey::try_from(b"".as_slice()),
        Err(TableKeyError::Empty)
    );
    assert_eq!(
        TableKey::try_from(Vec::<u8>::new()),
        Err(TableKeyError::Empty)
    );
    assert_eq!(TableKey::try_from(Bytes::new()), Err(TableKeyError::Empty));
    assert_eq!(
        TableKeyError::Empty.to_string(),
        "state table key must not be empty"
    );

    let one = TableKey::try_from_slice(&[0x7F]).unwrap();
    assert_eq!(one.as_bytes(), &[0x7F]);
    assert_eq!(one.as_ref(), &[0x7F]);
    assert_eq!(one.into_bytes(), Bytes::from_static(&[0x7F]));

    let raw_max = vec![0xFE; MAX_TABLE_KEY_LEN];
    let k_slice = TableKey::try_from_slice(&raw_max).unwrap();
    let k_vec = TableKey::try_from(raw_max.clone()).unwrap();
    let k_bytes = TableKey::try_from(Bytes::from(raw_max)).unwrap();
    assert_eq!(k_slice, k_vec);
    assert_eq!(k_vec, k_bytes);
    assert_eq!(k_slice.as_bytes().len(), MAX_TABLE_KEY_LEN);

    let mut set = HashSet::new();
    assert!(set.insert(k_slice));
    assert!(!set.insert(k_bytes));
    assert!(
        TableKey::try_from_slice(&[0x00]).unwrap() < TableKey::try_from_slice(&[0x80]).unwrap()
    );

    let raw_over = vec![0x01; MAX_TABLE_KEY_LEN + 1];
    let expected_err = TableKeyError::TooLong {
        actual: MAX_TABLE_KEY_LEN + 1,
    };
    assert_eq!(TableKey::try_from_slice(&raw_over), Err(expected_err));
    assert_eq!(
        TableKey::try_from_bytes(Bytes::from(raw_over.clone())),
        Err(expected_err)
    );
    assert_eq!(TableKey::try_from(raw_over), Err(expected_err));
    assert_eq!(
        expected_err.to_string(),
        "state table key length 1025 exceeds maximum 1024"
    );
}

#[test]
fn table_key_debug_redacts_control_chars_and_truncates_strictly_above_eight_bytes() {
    let control = TableKey::try_from_slice(&[0x00, b'\n', b'\r', 0x1B, 0x7F]).unwrap();
    let formatted = format!("{control:?}");
    assert_eq!(formatted, "TableKey(len=5, 0x000a0d1b7f)");
    assert!(!formatted.contains('\n'));
    assert!(!formatted.contains('\r'));
    assert!(!formatted.contains('\x1b'));
    assert!(!formatted.contains('\0'));

    let seven = TableKey::try_from_slice(&[1, 2, 3, 4, 5, 6, 7]).unwrap();
    assert_eq!(format!("{seven:?}"), "TableKey(len=7, 0x01020304050607)");

    let eight = TableKey::try_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
    assert_eq!(
        format!("{eight:?}"),
        "TableKey(len=8, 0x0102030405060708)",
        "exact 8-byte key must not include ellipsis"
    );

    let nine = TableKey::try_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9]).unwrap();
    assert_eq!(
        format!("{nine:?}"),
        "TableKey(len=9, 0x0102030405060708…)",
        "9-byte key must truncate after 8 bytes with ellipsis"
    );
}

#[test]
fn scan_limit_and_expiry_tick_boundaries() {
    assert_eq!(ScanLimit::new(0), Err(ScanLimitError::Zero));
    assert_eq!(
        ScanLimitError::Zero.to_string(),
        "state table scan limit must be non-zero"
    );

    let min = ScanLimit::new(1).unwrap();
    assert_eq!(min.get().get(), 1);
    assert_eq!(ScanLimit::MAX.get().get(), MAX_TABLE_SCAN_LIMIT);
    assert_eq!(ScanLimit::new(MAX_TABLE_SCAN_LIMIT), Ok(ScanLimit::MAX));
    assert!(min < ScanLimit::MAX);

    let over = ScanLimit::new(MAX_TABLE_SCAN_LIMIT + 1).unwrap_err();
    assert_eq!(
        over,
        ScanLimitError::TooLarge {
            requested: MAX_TABLE_SCAN_LIMIT + 1,
        }
    );
    assert_eq!(over.to_string(), "state table scan limit 4097 exceeds 4096");

    assert_eq!(ExpiryTick::from_raw(0).as_raw(), 0);
    assert_eq!(ExpiryTick::from_raw(42).as_raw(), 42);
    assert_eq!(ExpiryTick::from_raw(u64::MAX).as_raw(), u64::MAX);
    assert!(ExpiryTick::from_raw(1) < ExpiryTick::from_raw(2));

    let c1 = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(10),
        key: TableKey::try_from_slice(b"a").unwrap(),
    };
    let c2 = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(10),
        key: TableKey::try_from_slice(b"b").unwrap(),
    };
    let c3 = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(11),
        key: TableKey::try_from_slice(b"a").unwrap(),
    };
    assert!(c1 < c2 && c2 < c3);
}

#[test]
fn table_range_new_covers_every_bound_combination_and_contains() {
    let a = TableKey::try_from_slice(&[0x10]).unwrap();
    let mid = TableKey::try_from_slice(&[0x20]).unwrap();
    let b = TableKey::try_from_slice(&[0x30]).unwrap();

    let all = TableRange::all();
    assert_eq!(all.start(), &Bound::Unbounded);
    assert_eq!(all.end(), &Bound::Unbounded);
    assert!(all.contains(&a) && all.contains(&b));
    assert_eq!(
        TableRange::new(Bound::Unbounded, Bound::Unbounded).unwrap(),
        all
    );

    assert_valid_range_bounds(&a, &mid, &b);
    assert_rejected_range_bounds(&a, &b);
}

fn assert_valid_range_bounds(a: &TableKey, mid: &TableKey, b: &TableKey) {
    let r_unb_inc = TableRange::new(Bound::Unbounded, Bound::Included(a.clone())).unwrap();
    assert!(r_unb_inc.contains(a) && !r_unb_inc.contains(b));

    let r_unb_exc = TableRange::new(Bound::Unbounded, Bound::Excluded(b.clone())).unwrap();
    assert!(r_unb_exc.contains(a) && !r_unb_exc.contains(b));

    let r_inc_unb = TableRange::new(Bound::Included(b.clone()), Bound::Unbounded).unwrap();
    assert!(!r_inc_unb.contains(a) && r_inc_unb.contains(b));

    let r_exc_unb = TableRange::new(Bound::Excluded(a.clone()), Bound::Unbounded).unwrap();
    assert!(!r_exc_unb.contains(a) && r_exc_unb.contains(b));

    let r_inc_inc =
        TableRange::new(Bound::Included(a.clone()), Bound::Included(b.clone())).unwrap();
    assert!(r_inc_inc.contains(a) && r_inc_inc.contains(mid) && r_inc_inc.contains(b));

    let r_point = TableRange::new(Bound::Included(a.clone()), Bound::Included(a.clone())).unwrap();
    assert_eq!(r_point.start(), &Bound::Included(a.clone()));
    assert_eq!(r_point.end(), &Bound::Included(a.clone()));
    assert!(r_point.contains(a) && !r_point.contains(mid));

    let r_inc_exc =
        TableRange::new(Bound::Included(a.clone()), Bound::Excluded(b.clone())).unwrap();
    assert!(r_inc_exc.contains(a) && r_inc_exc.contains(mid) && !r_inc_exc.contains(b));

    let r_exc_inc =
        TableRange::new(Bound::Excluded(a.clone()), Bound::Included(b.clone())).unwrap();
    assert!(!r_exc_inc.contains(a) && r_exc_inc.contains(mid) && r_exc_inc.contains(b));

    let r_exc_exc =
        TableRange::new(Bound::Excluded(a.clone()), Bound::Excluded(b.clone())).unwrap();
    assert!(!r_exc_exc.contains(a) && r_exc_exc.contains(mid) && !r_exc_exc.contains(b));
}

fn assert_rejected_range_bounds(a: &TableKey, b: &TableKey) {
    assert_eq!(
        TableRangeError.to_string(),
        "state table range bounds are inverted or provably empty"
    );
    let invalid_pairs = [
        (Bound::Included(b.clone()), Bound::Included(a.clone())),
        (Bound::Included(a.clone()), Bound::Excluded(a.clone())),
        (Bound::Included(b.clone()), Bound::Excluded(a.clone())),
        (Bound::Excluded(a.clone()), Bound::Included(a.clone())),
        (Bound::Excluded(b.clone()), Bound::Included(a.clone())),
        (Bound::Excluded(a.clone()), Bound::Excluded(a.clone())),
        (Bound::Excluded(b.clone()), Bound::Excluded(a.clone())),
    ];
    for (start, end) in invalid_pairs {
        assert_eq!(TableRange::new(start, end), Err(TableRangeError));
    }
}

#[test]
fn table_range_prefix_handles_empty_trailing_ff_all_ff_and_max_key_len() {
    assert_eq!(TableRange::prefix(b"").unwrap(), TableRange::all());

    let trailing_ff = TableRange::prefix(&[0x10, 0xFF]).unwrap();
    assert_eq!(
        trailing_ff.start(),
        &Bound::Included(TableKey::try_from_slice(&[0x10, 0xFF]).unwrap())
    );
    assert_eq!(
        trailing_ff.end(),
        &Bound::Excluded(TableKey::try_from_slice(&[0x11]).unwrap())
    );
    assert!(!trailing_ff.contains(&TableKey::try_from_slice(&[0x10, 0xFE]).unwrap()));
    assert!(trailing_ff.contains(&TableKey::try_from_slice(&[0x10, 0xFF]).unwrap()));
    assert!(trailing_ff.contains(&TableKey::try_from_slice(&[0x10, 0xFF, 0xFF]).unwrap()));
    assert!(!trailing_ff.contains(&TableKey::try_from_slice(&[0x11]).unwrap()));

    let two_ff = TableRange::prefix(&[0xFF, 0xFF]).unwrap();
    assert_eq!(
        two_ff.start(),
        &Bound::Included(TableKey::try_from_slice(&[0xFF, 0xFF]).unwrap())
    );
    assert_eq!(two_ff.end(), &Bound::Unbounded);
    assert!(!two_ff.contains(&TableKey::try_from_slice(&[0xFF, 0xFE]).unwrap()));
    assert!(two_ff.contains(&TableKey::try_from_slice(&[0xFF, 0xFF]).unwrap()));
    assert!(two_ff.contains(&TableKey::try_from_slice(&[0xFF, 0xFF, 0x00]).unwrap()));

    let max_all_ff = vec![0xFF; MAX_TABLE_KEY_LEN];
    let r_max_ff = TableRange::prefix(&max_all_ff).unwrap();
    assert_eq!(
        r_max_ff.start(),
        &Bound::Included(TableKey::try_from_slice(&max_all_ff).unwrap())
    );
    assert_eq!(r_max_ff.end(), &Bound::Unbounded);

    let max_zeros = vec![0x00; MAX_TABLE_KEY_LEN];
    let r_max_zeros = TableRange::prefix(&max_zeros).unwrap();
    let mut expected_end = vec![0x00; MAX_TABLE_KEY_LEN];
    expected_end[MAX_TABLE_KEY_LEN - 1] = 0x01;
    assert_eq!(
        r_max_zeros.end(),
        &Bound::Excluded(TableKey::try_from(expected_end).unwrap())
    );

    assert_eq!(
        TableRange::prefix(&vec![0xFF; MAX_TABLE_KEY_LEN + 1]),
        Err(TableKeyError::TooLong {
            actual: MAX_TABLE_KEY_LEN + 1,
        })
    );
    assert_eq!(
        TableRange::prefix(&vec![0x01; MAX_TABLE_KEY_LEN + 1]),
        Err(TableKeyError::TooLong {
            actual: MAX_TABLE_KEY_LEN + 1,
        })
    );
}

#[test]
fn table_batch_builder_boundaries_counts_and_duplicate_conditions() {
    let empty = TableBatch::builder();
    assert_eq!(empty.conditions_len(), 0);
    assert_eq!(empty.mutations_len(), 0);
    let built_empty = empty.build().unwrap();
    assert_eq!(built_empty, TableBatch::default());
    assert!(built_empty.conditions().is_empty() && built_empty.mutations().is_empty());

    let mut exact = TableBatchBuilder::new();
    for i in 0..u16::try_from(MAX_TABLE_BATCH_CONDITIONS).unwrap() {
        let k = TableKey::try_from_slice(&i.to_be_bytes()).unwrap();
        exact.expect(k, ExpectedEntry::Absent);
    }
    let same_key = TableKey::try_from_slice(b"shared").unwrap();
    for _ in 0..MAX_TABLE_BATCH_MUTATIONS {
        exact.put(same_key.clone(), Bytes::new(), None);
    }
    assert_eq!(exact.conditions_len(), MAX_TABLE_BATCH_CONDITIONS);
    assert_eq!(exact.mutations_len(), MAX_TABLE_BATCH_MUTATIONS);
    let built_exact = exact.clone().build().unwrap();
    assert_eq!(built_exact.conditions().len(), MAX_TABLE_BATCH_CONDITIONS);
    assert_eq!(built_exact.mutations().len(), MAX_TABLE_BATCH_MUTATIONS);

    let mut too_many_conds = exact.clone();
    too_many_conds.expect(
        TableKey::try_from_slice(b"extra").unwrap(),
        ExpectedEntry::Present,
    );
    assert_eq!(
        too_many_conds.build(),
        Err(TableBatchBuildError::TooManyConditions {
            count: MAX_TABLE_BATCH_CONDITIONS + 1,
        })
    );

    let mut too_many_muts = exact;
    too_many_muts.delete(same_key.clone());
    assert_eq!(
        too_many_muts.build(),
        Err(TableBatchBuildError::TooManyMutations {
            count: MAX_TABLE_BATCH_MUTATIONS + 1,
        })
    );

    let mut dup = TableBatch::builder();
    let other = TableKey::try_from_slice(b"other").unwrap();
    dup.expect(same_key.clone(), ExpectedEntry::Absent)
        .expect(other, ExpectedEntry::Present)
        .expect(same_key.clone(), ExpectedEntry::Revision(NonZeroU64::MIN))
        .delete_range(TableRange::all());
    assert_eq!(dup.conditions_len(), 3);
    assert_eq!(dup.mutations_len(), 1);
    let dup_err = dup.build().unwrap_err();
    assert_eq!(
        dup_err,
        TableBatchBuildError::DuplicateConditionKey { key: same_key }
    );
    assert!(dup_err.to_string().contains("duplicate precondition"));
}

#[test]
fn table_batch_preserves_declaration_order_and_error_chains() {
    let k1 = TableKey::try_from_slice(b"k1").unwrap();
    let k2 = TableKey::try_from_slice(b"k2").unwrap();
    let mut b = TableBatch::builder();
    b.expect(k1.clone(), ExpectedEntry::Present)
        .put(
            k1.clone(),
            Bytes::from_static(b"v"),
            Some(ExpiryTick::from_raw(9)),
        )
        .delete(k2.clone())
        .delete_range(TableRange::all());
    let batch = b.build().unwrap();
    assert_eq!(
        batch.conditions(),
        &[KeyCondition {
            key: k1.clone(),
            expected: ExpectedEntry::Present,
        }]
    );
    assert_eq!(
        batch.mutations(),
        &[
            TableMutation::Put {
                key: k1.clone(),
                value: Bytes::from_static(b"v"),
                expiry: Some(EntryExpiry::AtTick(ExpiryTick::from_raw(9))),
            },
            TableMutation::Delete { key: k2 },
            TableMutation::DeleteRange {
                range: TableRange::all(),
            },
        ]
    );

    let rej = TableRejection::Conflict {
        first: KeyConflict {
            key: k1,
            expected: ExpectedEntry::Absent,
            actual: Some(NonZeroU64::MIN),
        },
        rest: Vec::new(),
    };
    let tbl_err: TableError<TableRangeError> = TableError::from(rej);
    assert!(tbl_err.to_string().contains("state table key conflict"));
    let store_err: TableError<TableRangeError> = TableError::Store(TableRangeError);
    assert!(store_err.source().is_some());

    let atomic_tbl: AtomicCheckpointError<TableRangeError> = TableBatchesError::TableRejected {
        table: StreamKey::from_slice(b"orders"),
        rejection: TableRejection::RevisionOverflow,
    }
    .into();
    assert!(atomic_tbl.source().is_some());
    assert!(
        atomic_tbl
            .to_string()
            .contains("revision counter overflowed")
    );

    let atomic_store: AtomicCheckpointError<TableRangeError> =
        TableBatchesError::Store(TableRangeError).into();
    assert!(atomic_store.source().is_some());
    let atomic_ckpt: AtomicCheckpointError<TableRangeError> =
        AtomicCheckpointError::from(CheckpointRejection::RevisionOverflow);
    assert!(
        atomic_ckpt
            .to_string()
            .contains("checkpoint revision overflow")
    );
}

#[test]
fn store_expiry_precondition_uses_the_store_reading_at_an_inclusive_boundary() {
    let condition = KeyCondition {
        key: TableKey::try_from_slice(b"k").unwrap(),
        expected: ExpectedEntry::AbsentOrStoreExpired,
    };
    let row = |expires_at: Option<u64>| {
        Some(EntryHead {
            revision: NonZeroU64::MIN,
            expires_at: expires_at.map(ExpiryTick::from_raw),
        })
    };
    let refused = Err(KeyConflict {
        key: condition.key.clone(),
        expected: ExpectedEntry::AbsentOrStoreExpired,
        actual: Some(NonZeroU64::MIN),
    });
    let max = u64::MAX;
    for (actual, now, holds) in [
        (None, 0, true),
        (row(None), max, false),
        (row(Some(0)), 0, true),
        (row(Some(1)), 0, false),
        (row(Some(1)), 1, true),
        (row(Some(10)), 9, false),
        (row(Some(10)), 11, true),
        (row(Some(max)), max - 1, false),
        (row(Some(max)), max, true),
    ] {
        let expected = if holds { Ok(()) } else { refused.clone() };
        let store_now = ExpiryTick::from_raw(now);
        assert_eq!(
            condition.check_at(actual, store_now),
            expected,
            "{actual:?} at {now}"
        );
        assert_eq!(
            check_all_at(std::slice::from_ref(&condition), store_now, |_| {
                Ok::<_, TableRejection>(actual)
            })
            .is_ok(),
            holds
        );
    }

    // Without a store clock, only a row that expired at tick 0 counts as dead.
    let live = row(Some(1));
    assert_eq!(condition.check(live), refused);
    assert!(check_all(&[condition], |_| Ok::<_, TableRejection>(live)).is_err());
}

#[test]
fn expiry_resolves_against_the_store_clock_and_never_wraps() {
    let at = ExpiryTick::from_raw;
    let ttl = |ms| NonZeroU64::new(ms).unwrap();
    assert_eq!(EntryExpiry::from(at(7)), EntryExpiry::AtTick(at(7)));
    for raw in [0, 1, u64::MAX - 1, u64::MAX] {
        assert_eq!(
            EntryExpiry::AtTick(at(raw)).resolve(at(u64::MAX)),
            Ok(at(raw))
        );
    }
    for (now, ms, expires_at) in [
        (0, 1, 1),
        (1_000, 250, 1_250),
        (0, u64::MAX, u64::MAX),
        (u64::MAX - 1, 1, u64::MAX),
    ] {
        assert_eq!(
            EntryExpiry::AfterMs(ttl(ms)).resolve(at(now)),
            Ok(at(expires_at))
        );
    }
    for (now, ms) in [(1, u64::MAX), (u64::MAX, 1)] {
        let overflow = TableRejection::ExpiryOverflow {
            store_now: at(now),
            ttl_ms: ttl(ms),
        };
        assert_eq!(
            EntryExpiry::AfterMs(ttl(ms)).resolve(at(now)),
            Err(overflow.clone())
        );
        assert_eq!(
            overflow.to_string(),
            format!("state table expiry overflowed: {ms} ms after store tick {now}")
        );
        assert_eq!(overflow.conflicts().count(), 0);
    }
}

#[test]
fn builder_records_either_kind_of_expiry() {
    let key = TableKey::try_from_slice(b"k").unwrap();
    let tick = ExpiryTick::from_raw(9);
    let after = EntryExpiry::AfterMs(NonZeroU64::MIN);
    let mut builder = TableBatch::builder();
    builder
        .put(key.clone(), Bytes::new(), None)
        .put(key.clone(), Bytes::new(), Some(tick))
        .put_expiring(key.clone(), Bytes::new(), tick.into())
        .put_expiring(key.clone(), Bytes::new(), after);
    let put = |expiry| TableMutation::Put {
        key: key.clone(),
        value: Bytes::new(),
        expiry,
    };
    assert_eq!(
        builder.build().unwrap().mutations(),
        [
            put(None),
            put(Some(EntryExpiry::AtTick(tick))),
            put(Some(EntryExpiry::AtTick(tick))),
            put(Some(after)),
        ]
    );
}

#[test]
fn manual_clock_moves_only_when_told_and_stops_at_the_last_tick() {
    let clock = ManualClock::new(5);
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(5));
    assert_eq!(clock.advance_ms(0), ExpiryTick::from_raw(5));
    assert_eq!(clock.advance_ms(10), ExpiryTick::from_raw(15));
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(15));
    clock.set_ms(u64::MAX - 1);
    assert_eq!(clock.advance_ms(1), ExpiryTick::from_raw(u64::MAX));
    assert_eq!(clock.advance_ms(1), ExpiryTick::from_raw(u64::MAX));
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(u64::MAX));
    clock.set_ms(0);
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(0));
}

#[test]
fn precondition_holds_exactly_for_its_row_states() {
    let key = TableKey::try_from_slice(b"k").unwrap();
    let head = |revision, expires_at: Option<u64>| {
        Some(EntryHead {
            revision: NonZeroU64::new(revision).unwrap(),
            expires_at: expires_at.map(ExpiryTick::from_raw),
        })
    };
    let states = [None, head(1, None), head(2, Some(10))];
    let claim = |tick| ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(tick));
    let cases = [
        (ExpectedEntry::Absent, [true, false, false]),
        (ExpectedEntry::Present, [false, true, true]),
        (
            ExpectedEntry::Revision(NonZeroU64::MIN),
            [false, true, false],
        ),
        (claim(0), [true, false, false]),
        (claim(9), [true, false, false]),
        (claim(10), [true, false, true]),
        (claim(u64::MAX), [true, false, true]),
    ];
    for (expected, holds) in cases {
        let condition = KeyCondition {
            key: key.clone(),
            expected,
        };
        for (actual, held) in states.into_iter().zip(holds) {
            let outcome = if held {
                Ok(())
            } else {
                Err(KeyConflict {
                    key: key.clone(),
                    expected,
                    actual: actual.map(|row| row.revision),
                })
            };
            assert_eq!(
                condition.check(actual),
                outcome,
                "{expected:?} on {actual:?}"
            );
        }
    }
}

#[tokio::test]
async fn forwarding_impls_delegate_all_state_table_atomic_and_watermark_methods() {
    let raw_for_ref = InMemoryStore::new();
    let ref_store: &InMemoryStore = &raw_for_ref;
    let arc_store = Arc::new(InMemoryStore::new());
    let wrapped_store = Store::new(InMemoryStore::new());

    verify_handle_delegation(&ref_store).await;
    verify_handle_delegation(&arc_store).await;
    verify_handle_delegation(&wrapped_store).await;

    verify_all_pos_atomic_delegation(&ref_store, b"all-ref").await;
    verify_all_pos_atomic_delegation(&arc_store, b"all-arc").await;
    verify_all_pos_atomic_delegation(&wrapped_store, b"all-store").await;
}

async fn verify_all_pos_atomic_delegation<H>(handle: &H, label: &[u8])
where
    H: AtomicProjectionStore<InMemoryAllPos>,
{
    let ckpt_id = StreamKey::from_slice(label);
    let table_id = StreamKey::from_slice(label);
    let mut b = TableBatch::builder();
    b.put(
        TableKey::try_from_slice(b"ap").unwrap(),
        Bytes::from_static(b"ok"),
        None,
    );
    let batch = b.build().unwrap();
    let state = b"ap-state".to_vec();
    let rev = handle
        .commit_checkpoint_with_tables(
            &ckpt_id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: InMemoryAllPos::INITIAL,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &table_id,
                batch: &batch,
            }],
        )
        .await
        .unwrap();
    assert_eq!(rev, NonZeroU64::MIN);
}

async fn verify_handle_delegation<H>(handle: &H)
where
    H: StateTableStore + AtomicProjectionStore<Version> + AllWatermarkStore,
{
    let table = StreamKey::from_slice(b"delegated-table");
    let key = TableKey::try_from_slice(b"row-1").unwrap();
    let mut put = TableBatch::builder();
    put.put(
        key.clone(),
        Bytes::from_static(b"payload"),
        Some(ExpiryTick::from_raw(10)),
    );
    let committed: CommittedBatch = handle
        .commit_table_batch(&table, &put.build().unwrap())
        .await
        .unwrap();
    let rev = committed.last_revision.unwrap();

    let got = handle.get_entry(&table, &key).await.unwrap().unwrap();
    assert_eq!(got.revision, rev);
    assert_eq!(got.value.as_ref(), b"payload");

    let page = handle
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].key, key);

    let expired = handle
        .scan_expired_entries(&table, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(expired.entries.len(), 1);
    assert_eq!(expired.entries[0].key, key);

    verify_batches_delegation(handle).await;
    verify_atomic_and_watermark_delegation(handle).await;
}

async fn verify_batches_delegation<H: StateTableStore>(handle: &H) {
    // The default would answer `None`, so this also proves the call is forwarded.
    assert_eq!(handle.point_lock_keys(), Some(NonZeroUsize::MAX));
    let tables = [b"batches-one", b"batches-two"].map(|name| StreamKey::from_slice(name));
    let key = TableKey::try_from_slice(b"row").unwrap();
    let mut put = TableBatch::builder();
    put.put(key.clone(), Bytes::from_static(b"v"), None);
    let batch = put.build().unwrap();
    let committed = handle
        .commit_table_batches(&tables.each_ref().map(|table| ScopedTableBatch {
            table,
            batch: &batch,
        }))
        .await
        .unwrap();
    assert_eq!(committed.len(), 2);
    for (table, result) in tables.iter().zip(committed) {
        let row = handle.get_entry(table, &key).await.unwrap().unwrap();
        assert_eq!(result.last_revision, Some(row.revision));
    }
}

async fn verify_atomic_and_watermark_delegation<H>(handle: &H)
where
    H: AtomicProjectionStore<Version> + AllWatermarkStore,
{
    let ckpt_id = StreamKey::from_slice(b"delegated-ckpt");
    let proj_table = StreamKey::from_slice(b"delegated-proj-table");
    let mut b = TableBatch::builder();
    b.put(
        TableKey::try_from_slice(b"pk").unwrap(),
        Bytes::from_static(b"pv"),
        None,
    );
    let batch = b.build().unwrap();
    let state = b"ckpt-bytes".to_vec();
    let ckpt_rev = handle
        .commit_checkpoint_with_tables(
            &ckpt_id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: Version::INITIAL,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &proj_table,
                batch: &batch,
            }],
        )
        .await
        .unwrap();
    let hydrated =
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(handle, &ckpt_id, NonZeroU32::MIN)
            .await
            .unwrap();
    assert_eq!(
        hydrated,
        CheckpointHydrated::Found {
            revision: ckpt_rev,
            position: Version::INITIAL,
            state,
        }
    );
    assert!(
        handle
            .get_entry(&proj_table, &TableKey::try_from_slice(b"pk").unwrap())
            .await
            .unwrap()
            .is_some()
    );

    assert_eq!(handle.await_readable_head().await.unwrap(), None);
    let env = pending_envelope(Version::INITIAL)
        .event_type("E")
        .payload(b"x".as_slice())
        .build()
        .unwrap();
    let pos = handle
        .append(
            &StreamKey::from_slice(b"wm-stream"),
            None,
            PendingBatch::of(&env),
        )
        .await
        .unwrap();
    assert_eq!(handle.await_readable_head().await.unwrap(), Some(pos));
}

fn edge_byte() -> impl Strategy<Value = u8> {
    prop_oneof![
        3 => Just(0x00_u8),
        3 => Just(0xFF_u8),
        2 => Just(0x7F_u8),
        2 => Just(0x80_u8),
        2 => Just(b'\n'),
        4 => any::<u8>(),
    ]
}

proptest! {
    #[test]
    fn prop_prefix_range_contains_iff_starts_with(
        prefix in proptest::collection::vec(edge_byte(), 0..=12),
        candidate in proptest::collection::vec(edge_byte(), 1..=16),
    ) {
        let range = TableRange::prefix(&prefix).unwrap();
        let key = TableKey::try_from(candidate.clone()).unwrap();
        prop_assert_eq!(
            range.contains(&key),
            candidate.starts_with(&prefix),
            "prefix={:?}, candidate={:?}, range={:?}",
            prefix,
            candidate,
            range,
        );
    }

    #[test]
    fn prop_table_key_debug_is_ascii_printable_or_ellipsis_only(
        raw in proptest::collection::vec(edge_byte(), 1..=32),
    ) {
        let key = TableKey::try_from(raw.clone()).unwrap();
        let dbg = format!("{key:?}");
        let expected_prefix = format!("TableKey(len={}, 0x", raw.len());
        prop_assert!(dbg.starts_with(&expected_prefix));
        prop_assert_eq!(dbg.ends_with("…)"), raw.len() > 8);
        prop_assert!(dbg.chars().all(|c| !c.is_control()));
    }

    #[test]
    fn prop_validate_table_id_and_key_length_contracts(len in 0_usize..=4200_usize) {
        let buf = vec![b'a'; len];
        let id = StreamKey::from_slice(&buf);
        match len {
            0 => prop_assert_eq!(validate_table_id(&id), Err(TableIdError::Empty)),
            1..=MAX_TABLE_ID_LEN => prop_assert_eq!(validate_table_id(&id).unwrap().len(), len),
            _ => prop_assert_eq!(validate_table_id(&id), Err(TableIdError::TooLong { actual: len })),
        }
        match len {
            0 => prop_assert_eq!(TableKey::try_from_slice(&buf), Err(TableKeyError::Empty)),
            1..=MAX_TABLE_KEY_LEN => prop_assert_eq!(TableKey::try_from_slice(&buf).unwrap().as_bytes().len(), len),
            _ => prop_assert_eq!(TableKey::try_from_slice(&buf), Err(TableKeyError::TooLong { actual: len })),
        }
    }

    #[test]
    fn prop_scan_limit_contract(n in 0_usize..=4200_usize) {
        match n {
            0 => prop_assert_eq!(ScanLimit::new(n), Err(ScanLimitError::Zero)),
            1..=MAX_TABLE_SCAN_LIMIT => prop_assert_eq!(ScanLimit::new(n).unwrap().get().get(), n),
            _ => prop_assert_eq!(ScanLimit::new(n), Err(ScanLimitError::TooLarge { requested: n })),
        }
    }
}
