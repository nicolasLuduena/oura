//! Midnight records: the data a Midnight pipeline carries

use serde_json::{json, Map, Value as JsonValue};

use crate::midnight::Hash;

#[derive(Debug, Clone)]
pub enum Record {
    /// A block as the chain stores it, with the runtime version that built
    /// it. The source sends these.
    RawBlock(RawBlock),

    /// The runtime metadata of one runtime version, which raw blocks of that
    /// version are read with. The source sends it ahead of the first block
    /// that needs it.
    Metadata(RuntimeMetadata),

    /// A block read with its runtime's metadata. The `ParseBlock` filter
    /// makes these from raw blocks.
    ParsedBlock(Block),
}

/// A block as the chain stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBlock {
    /// The spec version of the runtime that built the block: the metadata of
    /// this version reads it.
    pub runtime_version: u32,
    /// The SCALE-encoded header, the number of extrinsics, then each
    /// extrinsic with its length in front.
    pub bytes: Vec<u8>,
}

/// The metadata of one runtime version, as the node gives it for
/// `state_getMetadata`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeMetadata {
    pub runtime_version: u32,
    pub bytes: Vec<u8>,
}

/// A block read with its runtime's metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct Block {
    pub header: Header,
    /// The block's extrinsics, in block order.
    pub extrinsics: Vec<Extrinsic>,
}

/// The header fields of a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub height: u64,
    pub hash: Hash,
    pub parent_hash: Hash,
    pub state_root: Hash,
    pub extrinsics_root: Hash,
    /// The spec version of the runtime that built the block.
    pub runtime_version: u32,
}

/// An extrinsic of a block, and the call it makes.
#[derive(Debug, Clone, PartialEq)]
pub struct Extrinsic {
    /// Where the extrinsic is in its block, from 0.
    pub index: u32,
    /// The call the extrinsic makes, or why it could not be read. An
    /// extrinsic the metadata cannot read stays in its block with its bytes,
    /// so that one such extrinsic does not stop the pipeline.
    pub call: Result<Call, String>,
    /// The extrinsic as the block holds it: its length, then the extrinsic.
    pub bytes: Vec<u8>,
}

/// The call an extrinsic makes, read with the runtime's metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    /// The pallet the call belongs to, such as `Midnight`.
    pub pallet: String,
    /// The call, such as `send_mn_transaction`.
    pub name: String,
    /// The call's arguments by name.
    pub args: Map<String, JsonValue>,
    /// Whether the extrinsic carries a signature.
    pub signed: bool,
}

impl From<Header> for JsonValue {
    fn from(header: Header) -> Self {
        json!({
            "height": header.height,
            "hash": hex::encode(header.hash),
            "parent_hash": hex::encode(header.parent_hash),
            "state_root": hex::encode(header.state_root),
            "extrinsics_root": hex::encode(header.extrinsics_root),
            "runtime_version": header.runtime_version,
        })
    }
}

/// An extrinsic that could not be read has `null` for its pallet, call,
/// arguments and signature, and says why under `error`. One that could has
/// no `error`.
impl From<Extrinsic> for JsonValue {
    fn from(extrinsic: Extrinsic) -> Self {
        let hex = hex::encode(extrinsic.bytes);

        match extrinsic.call {
            Ok(call) => json!({
                "index": extrinsic.index,
                "pallet": call.pallet,
                "call": call.name,
                "args": call.args,
                "signed": call.signed,
                "hex": hex,
            }),
            Err(error) => json!({
                "index": extrinsic.index,
                "pallet": null,
                "call": null,
                "args": null,
                "signed": null,
                "hex": hex,
                "error": error,
            }),
        }
    }
}

impl From<Record> for JsonValue {
    fn from(value: Record) -> Self {
        match value {
            Record::RawBlock(x) => json!({
                "runtime_version": x.runtime_version,
                "hex": hex::encode(x.bytes),
            }),
            Record::Metadata(x) => json!({
                "runtime_version": x.runtime_version,
                "metadata": hex::encode(x.bytes),
            }),
            Record::ParsedBlock(x) => json!({
                "header": JsonValue::from(x.header),
                "extrinsics": x
                    .extrinsics
                    .into_iter()
                    .map(JsonValue::from)
                    .collect::<Vec<_>>(),
            }),
        }
    }
}
