//! Reading Midnight transactions built in these tests, not taken from the
//! chain: `oura::midnight::ledger::read` on what the real preprod
//! transactions' bytes do not have, such as coins, deployments and claims,
//! and on hostile ones.
//!
//! The tests have one real transaction of each ledger version Oura reads.
//! Each test here takes one, changes it with that ledger version's own crates,
//! writes it with the ledger's own serializer, and reads the bytes back. The
//! keys, proofs and signatures in them are stand-ins: the reader reads a
//! transaction, and does not validate it.
//!
//! The tests that hold for every ledger version are written once, in
//! `midnight_ledger_constructed/shared.rs`, and compiled into the module of
//! each version, `v8` and `v9`, which names its version's crates, its real
//! transaction and what the tests need to know about it. Each module also
//! holds the tests that hold for its version alone.

#![cfg(feature = "midnight")]

mod common;

#[path = "midnight_ledger_constructed/v8.rs"]
mod v8;

#[path = "midnight_ledger_constructed/v9.rs"]
mod v9;
