//! Raw access to the Midnight preprod fixtures in `tests/midnight/`: real
//! blocks and the transaction one of them carries.
//!
//! This module uses only fixture files and JSON/hex parsing, so both the
//! integration test helpers and the unit tests that need the transaction
//! bytes can include it without depending on Oura's types.

use serde_json::Value;

/// Bytes from hex, with or without `0x`.
pub fn unhex(text: &str) -> Vec<u8> {
    hex::decode(text.trim().trim_start_matches("0x")).unwrap()
}

/// The fixture blocks. Each one has its `height`, its `hash`, the node's
/// answer to `chain_getBlock` for it, the block as the chain stores it
/// under `raw`, and its runtime events under `events`: the node's answer
/// to `state_getStorage` for `System.Events` in the block's state.
pub fn preprod_blocks() -> Vec<Value> {
    serde_json::from_str(include_str!("../midnight/preprod_blocks.json")).unwrap()
}

/// The fixture block at `height`.
pub fn preprod_block(height: u64) -> Value {
    preprod_blocks()
        .into_iter()
        .find(|block| block["height"] == height)
        .unwrap()
}

/// The Midnight transaction of the fixture block at height 3379902, a
/// Ledger 9 transaction, as its extrinsic 3 holds it: the extrinsic ends
/// with the transaction, which starts with its serialization tag.
pub fn preprod_transaction() -> Vec<u8> {
    let block = preprod_block(3379902);
    let extrinsic = unhex(
        block["chain_getBlock"]["block"]["extrinsics"][3]
            .as_str()
            .unwrap(),
    );
    let tag = b"midnight:transaction[";
    let start = extrinsic
        .windows(tag.len())
        .position(|window| window == tag)
        .unwrap();

    extrinsic[start..].to_vec()
}
