//! Constructed Ledger 9 transactions, built with the Ledger 9 crates from
//! the real Ledger 9 preprod transaction, which makes two contract calls and
//! one Dust spend, and moves no coins.

use std::time::Duration;

use midnight_base_crypto::signatures::SigningKey;
use midnight_coin_structure as coin_structure;
use midnight_ledger_v9 as ledger;
use midnight_onchain_runtime as onchain_runtime;
use midnight_storage as storage;
use midnight_transient_crypto as transient_crypto;
use midnight_zswap as zswap;

use ledger::structure::SignatureVerifyingKey;

use crate::common::midnight::preprod_transaction;

/// The signature of a Ledger 9 transaction: Schnorr or ECDSA.
type Signature = ledger::structure::Signature;

/// The ledger version the tests read.
const LEDGER_VERSION: u32 = 9;

/// The segment of the real transaction's intent that makes its two calls.
const SEGMENT: u16 = 59864;

/// How many calls that intent makes.
const CALLS: usize = 2;

/// The entry point the first of them calls.
const ENTRY_POINT: &str = "submitNative";

/// The segment of the real transaction's intent that makes its Dust spend.
const DUST_SEGMENT: u16 = 1;

/// How many items the real transaction holds: its two intents, its two
/// calls and its Dust spend.
const REAL_ITEMS: usize = 5;

/// What the real transaction's one Dust spend offers for the fees.
const REAL_FEE: u128 = 994745061203658;

/// The real Ledger 9 transaction's bytes.
fn real_bytes() -> Vec<u8> {
    preprod_transaction()
}

/// A key that signs for unshielded coins and Dust registrations.
fn key() -> SignatureVerifyingKey {
    SignatureVerifyingKey::Schnorr(SigningKey::from_bytes(&[1; 32]).unwrap().verifying_key())
}

// The same file is the body of `v8` and `v9`, on purpose: see its header.
#[allow(clippy::duplicate_mod)]
#[path = "shared.rs"]
mod shared;

use shared::*;

#[test]
fn a_small_transaction_that_repeats_one_action_a_million_times_is_refused_quickly() {
    // 4,096 copies of the real first action in each of 256 intents: 1,048,576
    // actions, in a few kilobytes, as the ledger shares what repeats. The
    // Ledger 9 crates check each distinct storage node once, so the reader
    // decodes it, and refuses it from the lengths of its lists, before it
    // walks one.
    let actions = repeated(real_action(), 4096);
    let bytes = standard_bytes(with_intents(SEGMENT, 100..356, |intent| {
        intent.actions = actions.clone()
    }));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(
        refused(&read, TOO_MANY_ITEMS),
        "{:?}",
        read.map(|tx| tx.contract_actions.len())
    );
    assert!(took < Duration::from_secs(2), "took {took:?}");
}
