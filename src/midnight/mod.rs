//! Reads Midnight blocks with the runtime metadata that built them.
//!
//! This is the chain-specific core, not the pipeline. It knows the shape of a
//! block, how to read its extrinsics and runtime events with the runtime
//! metadata, and nothing about Oura's stages or records.

mod block;
mod bounds;
mod metadata;

pub use block::{parse_hash, Block, BlockRef, Hash, Header};
pub use metadata::{Call, Event, Extrinsic, Metadata, Phase};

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

#[cfg(test)]
mod tests {
    use super::*;

    /// The fixture entry of the preprod block at `height`.
    pub(super) fn fixture(height: u64) -> serde_json::Value {
        let blocks: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/midnight/preprod_blocks.json")).unwrap();

        blocks
            .into_iter()
            .find(|block| block["height"] == height)
            .unwrap()
    }

    /// The hash of the fixture block at `height`.
    pub(super) fn fixture_hash(height: u64) -> Hash {
        parse_hash(fixture(height)["hash"].as_str().unwrap()).unwrap()
    }

    #[test]
    fn a_connection_error_says_what_failed() {
        let error = Error::Connection("the socket closed".into());

        assert_eq!(
            error.to_string(),
            "connection to the node failed: the socket closed"
        );
    }

    #[test]
    fn a_rejection_names_the_method_and_what_the_node_said() {
        let error = Error::Rejected {
            method: "state_getStorage".into(),
            message: "the state has been pruned".into(),
        };

        assert_eq!(
            error.to_string(),
            "the node rejected `state_getStorage`: the state has been pruned"
        );
    }
}
