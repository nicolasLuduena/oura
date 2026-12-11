//! Ledger 8 transactions, read with the Ledger 8 crates. Their tag is
//! `transaction[v9](signature[v1],proof,pedersen-schnorr[v1])`. A network
//! wrote them until its Ledger 9 fork. Contract events as typed records came
//! with Ledger 9, and the Ledger 8 ledger keeps what a call logs as a value
//! of no event type, which the reader does not read: see [`LOGGED`].
//!
//! The Ledger 8 crates keep what they decode in the same store as the
//! Ledger 9 crates: both versions of `midnight-storage` are built on the one
//! `midnight-storage-core` that the two sets share, and it keeps one store
//! per process. It keys each value by its hash and its Rust type, and the two
//! versions' types are different Rust types, so neither version takes the
//! other's values for its own.
//!
//! The Ledger 8 storage crate lacks one guard the Ledger 9 one has. A
//! transaction is a graph of storage nodes in which identical subtrees are
//! written once. As it decodes a list, the Ledger 8 crate checks the list by
//! walking every item, and every node of the tree the list is kept in, once
//! for each place the node appears; the Ledger 9 crate checks each distinct
//! node once. A list of 2^60 copies of one coin takes a few hundred bytes,
//! and the Ledger 8 crate would walk it for thousands of years. So before
//! the Ledger 8 crates see a transaction, [`read`] counts, from the node list
//! alone, how many nodes its graph has written out in full, and refuses one
//! with more than [`MAX_WRITTEN_OUT_NODES`].

use midnight_coin_structure_v8 as coin_structure;
use midnight_ledger_v8 as ledger;
use midnight_onchain_runtime_v8 as onchain_runtime;
use midnight_serialize::Deserializable;
use midnight_storage_v8 as storage;
use midnight_transient_crypto_v8 as transient_crypto;
use midnight_zswap_v8 as zswap;

use onchain_runtime::state::{AlignedValueChecked, StateValue};
use storage::arena::TopoSortedNodes;
use storage::DefaultDB;

use crate::midnight::viewing_key::ViewingKey;

use super::events::Log;
use super::Transaction;

/// The signature of a Ledger 8 transaction: Schnorr only.
type Signature = midnight_base_crypto::schnorr::Signature;

/// A value a transcript pushes.
type Pushed = StateValue<DefaultDB, AlignedValueChecked>;

/// The ledger version this module reads.
const LEDGER_VERSION: u32 = 8;

/// The most nodes a Ledger 8 transaction's graph may have written out in
/// full, each node counted once for each place it appears: 1 Mi.
///
/// In a transaction where no node with children appears twice, that count
/// is at most its nodes plus its references from a node to a child, and the
/// node list gives each node and each reference a byte at least. So any such
/// transaction of up to 1 MiB, the most the ledger allows a transaction at
/// launch, is within it.
///
/// A transaction within it can still make the Ledger 8 crates walk up to
/// that many nodes. The costliest is one long list of copies of one coin,
/// about two nodes a copy, which they check copy by copy. Measured on a
/// release build, that takes about 0.18 µs a node: a 9 KB transaction just
/// within the limit, a list of 508,352 copies, takes 0.19 s to read, and
/// about 20 times that on a debug build.
const MAX_WRITTEN_OUT_NODES: u64 = 1 << 20;

// The same file is the body of `v8` and `v9`, on purpose: see its header.
#[allow(clippy::duplicate_mod)]
#[path = "read.rs"]
mod read;

pub(super) use read::tag;

/// Reads a Ledger 8 transaction, tag included, or says why it cannot.
pub(super) fn read(bytes: &[u8], viewing_key: Option<&ViewingKey>) -> Result<Transaction, String> {
    within_written_out_size(bytes)?;
    read::read(bytes, viewing_key)
}

/// What a `log` logs, in this ledger version: nothing the reader reads.
///
/// The Ledger 8 ledger keeps each value a call logs as it is. Contract
/// events, with a version, a type and a layout for each type, came with
/// Ledger 9, so the reader gives a Ledger 8 transaction no events, and no
/// count of the `log` operations that gave none.
const LOGGED: Option<fn(&Pushed) -> Log> = None;

/// Whether the graph of storage nodes that `bytes` holds after its tag has
/// at most [`MAX_WRITTEN_OUT_NODES`] nodes written out in full. The node list
/// gives each node's children before the node, and the root last, so one
/// pass counts each node's size written out from its children's.
fn within_written_out_size(bytes: &[u8]) -> Result<(), String> {
    let (_, mut graph) = super::split_tag(bytes).ok_or("the bytes do not start with a tag")?;

    let graph = TopoSortedNodes::deserialize(&mut graph, 0).map_err(|error| error.to_string())?;

    let mut written_out: Vec<u64> = Vec::with_capacity(graph.nodes.len());

    for (at, node) in graph.nodes.iter().enumerate() {
        let mut size = 1u64;

        for child in &node.child_indices {
            let child = usize::try_from(*child)
                .ok()
                .and_then(|child| written_out.get(child))
                .ok_or_else(|| format!("its node {at} has a child that does not come before it"))?;
            size = size.saturating_add(*child);
        }

        written_out.push(size);
    }

    match written_out.last() {
        Some(size) if *size > MAX_WRITTEN_OUT_NODES => Err(format!(
            "its storage nodes come to over {MAX_WRITTEN_OUT_NODES} written out in full, which no \
             transaction the ledger allows that repeats no subtree reaches"
        )),
        _ => Ok(()),
    }
}
