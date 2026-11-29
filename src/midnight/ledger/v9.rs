//! Ledger 9 transactions, read with the Ledger 9 crates. Their tag is
//! `transaction[v12](signature[v2],proof,pedersen-schnorr[v1])`.

use midnight_coin_structure as coin_structure;
use midnight_ledger_v9 as ledger;
use midnight_storage as storage;
use midnight_transient_crypto as transient_crypto;
use midnight_zswap as zswap;

/// The signature of a Ledger 9 transaction: Schnorr or ECDSA.
type Signature = ledger::structure::Signature;

/// The ledger version this module reads.
const LEDGER_VERSION: u32 = 9;

// The same file is the body of `v8` and `v9`, on purpose: see its header.
#[allow(clippy::duplicate_mod)]
#[path = "read.rs"]
mod read;

pub(super) use read::{read, tag};
