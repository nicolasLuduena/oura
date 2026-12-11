//! Speaks to a Midnight node and reads its data.
//!
//! Midnight is a Substrate chain. A node serves its blocks over a JSON-RPC API
//! on a WebSocket. This module knows that API, the shape of a block, and how
//! to read a block's extrinsics and runtime events with the runtime
//! metadata, how to read a Midnight transaction with the Midnight ledger
//! (`ledger`), how a transaction fared, from its extrinsic's runtime events
//! (`outcome`), how to read the viewing keys and shielded addresses that
//! decrypt shielded outputs (`viewing_key`), and nothing about Oura's
//! pipeline: no stages, chain events or records. The pipeline side lives in `sources::json_rpc`,
//! `filters::midnight` and `framework::midnight`.
//!
//! What is checked: each block's header is rebuilt from the node's answer and
//! must hash to the block hash asked for, so the header, and with it the
//! chain of parents, is verified. The extrinsics are not checked against the
//! header's extrinsics root, nor the runtime events against its state root:
//! they are trusted from the node.

mod block;
mod bounds;
pub mod ledger;
mod metadata;
mod network;
pub mod outcome;
mod rpc;
mod trail;
pub mod viewing_key;

/// The node's pallet for Midnight transactions, as its runtime metadata names
/// it: its `send_mn_transaction` call carries one, and its events say how the
/// transaction fared.
pub const MIDNIGHT_PALLET: &str = "Midnight";

/// Substrate's own pallet, as the runtime metadata names it: its events say
/// whether each extrinsic went through.
pub const SYSTEM_PALLET: &str = "System";

pub use block::{parse_hash, Block, BlockRef, Hash, Header};
pub use metadata::{Call, Event, Extrinsic, Metadata, Phase};
pub use network::{Network, WrongNetwork};
pub use rpc::Client;
pub use trail::{
    find_start, rejoin, Found, Place, Rejoin, RejoinError, StartOnNode, Step, TooDeep, Trail,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("connection to the node failed: {0}")]
    Connection(String),

    #[error("the node rejected `{method}`: {message}")]
    Rejected { method: String, message: String },

    #[error("unexpected answer from the node: {0}")]
    Shape(String),
}

/// Bytes that cannot be read as what they should be: a block, an extrinsic or
/// the runtime metadata.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub String);
