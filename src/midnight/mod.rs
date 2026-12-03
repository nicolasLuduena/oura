//! Reads Midnight blocks with the runtime metadata that built them.
//!
//! This is the chain-specific core, not the pipeline. It knows the shape of a
//! block, how to read its extrinsics and runtime events with the runtime
//! metadata, and nothing about Oura's stages or records.

mod block;
mod bounds;
pub mod ledger;
mod metadata;
pub mod outcome;

/// The node's pallet for Midnight transactions, as its runtime metadata names
/// it: its `send_mn_transaction` call carries one, and its events say how the
/// transaction fared.
pub const MIDNIGHT_PALLET: &str = "Midnight";

/// Substrate's own pallet, as the runtime metadata names it: its events say
/// whether each extrinsic went through.
pub const SYSTEM_PALLET: &str = "System";
mod network;
mod rpc;
mod trail;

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
