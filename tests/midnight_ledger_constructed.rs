//! Reading Midnight transactions built in these tests, not taken from the
//! chain: `oura::midnight::ledger::read` on what the real preprod
//! transactions' bytes do not have, such as coins, deployments and claims,
//! and on hostile ones.
//!
//! The tests have one real Ledger 9 transaction. Each test here takes it,
//! changes it with the Ledger 9 crates, writes it with the ledger's own
//! serializer, and reads the bytes back. The keys, proofs and signatures in
//! them are stand-ins: the reader reads a transaction, and does not validate
//! it.
//!
//! The tests live in `midnight_ledger_constructed/shared.rs` and
//! `midnight_ledger_constructed/v9.rs`, compiled into the `v9` module, which
//! names the Ledger 9 crates, its real transaction and what the tests need to
//! know about it.

#![cfg(feature = "midnight")]

mod common;

#[path = "midnight_ledger_constructed/v8.rs"]
mod v8;

#[path = "midnight_ledger_constructed/v9.rs"]
mod v9;
