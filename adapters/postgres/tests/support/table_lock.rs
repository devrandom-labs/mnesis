//! The advisory lock ids of state tables, derived apart from the adapter so that
//! a test holding one proves the adapter waits for the documented id.

/// The id of a whole table, or of one of its keys.
pub fn lock_id(table: &[u8], key: Option<&[u8]>) -> i64 {
    let sized = |bytes: &[u8]| {
        let len = u32::try_from(bytes.len()).unwrap().to_le_bytes();
        [len.as_slice(), bytes].concat()
    };
    let input = key.map_or_else(
        || [vec![0], sized(table)].concat(),
        |raw| [vec![1], sized(table), sized(raw)].concat(),
    );
    let digest = blake3::derive_key("mnesis.state_entries.lock.v1", &input);
    i64::from_le_bytes(*digest.first_chunk().unwrap())
}
