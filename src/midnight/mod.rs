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

/// The node's pallet for system transactions, as its runtime metadata names
/// it: its `send_mn_system_transaction` call carries one, and its
/// `SystemTransactionApplied` event reports the hash it applied.
pub const MIDNIGHT_SYSTEM_PALLET: &str = "MidnightSystem";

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

    #[error("the node rejected `{method}` with code {code}: {message}")]
    Rejected {
        method: String,
        code: i64,
        message: String,
    },

    /// The node no longer has what the call asked for, as for a state or a
    /// block it pruned, and asking again cannot help.
    #[error("the node no longer has what `{method}` asked for: {message}")]
    Gone { method: String, message: String },

    #[error("unexpected answer from the node: {0}")]
    Shape(String),
}

impl Error {
    /// Whether asking the node again cannot help. The JSON-RPC codes for a
    /// request it cannot parse, does not accept, or has no method for say the
    /// source and the node disagree about the call, which a retry does not
    /// change; every other answer, such as a block it cannot serve yet, may.
    pub fn is_permanent(&self) -> bool {
        match self {
            Error::Rejected { code, .. } => {
                matches!(*code, -32700 | -32600 | -32601 | -32602)
            }
            Error::Gone { .. } => true,
            _ => false,
        }
    }
}

/// Bytes that cannot be read as what they should be: a block, an extrinsic or
/// the runtime metadata.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub String);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_error_says_what_failed() {
        let error = Error::Connection("the socket closed".into());

        assert_eq!(
            error.to_string(),
            "connection to the node failed: the socket closed"
        );
    }

    #[test]
    fn only_a_request_the_node_cannot_accept_is_permanent() {
        let rejected = |code| Error::Rejected {
            method: "chain_getBlock".into(),
            code,
            message: String::new(),
        };

        // Parse error, invalid request, no such method, invalid params.
        for code in [-32700, -32600, -32601, -32602] {
            assert!(rejected(code).is_permanent(), "{code}");
        }

        // A server error, such as a state the node has pruned: the answer may
        // change, so the source asks again.
        assert!(!rejected(-32000).is_permanent());
        assert!(!rejected(-32603).is_permanent());

        assert!(Error::Gone {
            method: "state_getStorage".into(),
            message: "State already discarded".into(),
        }
        .is_permanent());

        assert!(!Error::Connection("closed".into()).is_permanent());
        assert!(!Error::Shape("odd answer".into()).is_permanent());
    }

    #[test]
    fn a_rejection_names_the_method_and_what_the_node_said() {
        let error = Error::Rejected {
            method: "state_getStorage".into(),
            code: -32000,
            message: "the state has been pruned".into(),
        };

        assert_eq!(
            error.to_string(),
            "the node rejected `state_getStorage` with code -32000: the state has been pruned"
        );
    }
}
