//! Midnight: the settings and records of a Midnight pipeline

use serde::{de, Deserialize, Deserializer};
use serde_json::{json, Map, Value as JsonValue};

use crate::midnight::{Hash, Network};

/// The Midnight network a pipeline follows: the `[chain]` block under
/// `name = "midnight"`.
///
/// `type` names the network, and has no default. The source checks that the
/// node is on this network, so a pipeline that names the network it means
/// catches a node of another one. `type = "custom"` is any other network,
/// such as a private one, known by the hash of its genesis block, given in
/// hex in `genesis_hash`. No other key is read, so a key `[chain]` does not
/// use is refused rather than ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainConfig(pub Network);

/// The values `type` takes, as an error lists them.
fn networks() -> String {
    let known: Vec<_> = Network::KNOWN
        .iter()
        .map(|network| format!("\"{network}\""))
        .collect();

    format!("{} or \"{}\"", known.join(", "), Network::CUSTOM)
}

impl<'de> Deserialize<'de> for ChainConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let settings = Map::<String, JsonValue>::deserialize(deserializer)?;

        let Some(name) = settings.get("type") else {
            return Err(de::Error::custom(format!(
                "[chain] name = \"midnight\" needs [chain] type, the Midnight network to \
                 follow: {}",
                networks()
            )));
        };

        // The built-in network `type` names, or `None` for a custom one.
        let known = match name.as_str() {
            Some(Network::CUSTOM) => None,
            other => match other.and_then(Network::known) {
                Some(network) => Some(network),
                None => {
                    return Err(de::Error::custom(format!(
                        "unknown Midnight network {name} in [chain] type, expected {}",
                        networks()
                    )))
                }
            },
        };

        for key in settings.keys() {
            match (key.as_str(), known) {
                ("type", _) | ("genesis_hash", None) => {}
                ("genesis_hash", Some(network)) => {
                    return Err(de::Error::custom(format!(
                        "[chain] genesis_hash is only read with type = \"{}\": Midnight \
                         {network}'s genesis block is built in",
                        Network::CUSTOM
                    )))
                }
                (key, _) => {
                    return Err(de::Error::custom(format!(
                        "unknown key `{key}` in [chain] under name = \"midnight\": it reads \
                         type, and genesis_hash with type = \"{}\"",
                        Network::CUSTOM
                    )))
                }
            }
        }

        if let Some(network) = known {
            return Ok(ChainConfig(network));
        }

        let genesis_hash = match settings.get("genesis_hash") {
            Some(JsonValue::String(text)) => text,
            None => {
                return Err(de::Error::custom(format!(
                    "[chain] type = \"{}\" needs [chain] genesis_hash, the hash of the \
                     network's genesis block in hex",
                    Network::CUSTOM
                )))
            }
            Some(other) => {
                return Err(de::Error::custom(format!(
                    "{other} in [chain] genesis_hash is not a Midnight block hash: expected 32 \
                     bytes in hex"
                )))
            }
        };

        let hash = crate::midnight::parse_hash(genesis_hash).ok_or_else(|| {
            de::Error::custom(format!(
                "`{genesis_hash}` in [chain] genesis_hash is not a Midnight block hash: expected \
                 32 bytes in hex"
            ))
        })?;

        Ok(ChainConfig(Network::Custom(hash)))
    }
}

pub use crate::midnight::{Event, Phase};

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

    /// A Midnight transaction as its block holds it. The `SplitBlock` filter
    /// makes these from parsed blocks.
    RawTransaction(RawTransaction),
}

/// A Midnight transaction as its block holds it: the bytes of the
/// `midnight_tx` argument of a `Midnight.send_mn_transaction` extrinsic.
/// The event's point is the point of its block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTransaction {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// When the block was made, in milliseconds since the Unix epoch, as its
    /// `Timestamp.set` extrinsic says, or `None` when the block has no such
    /// extrinsic, or has one whose `now` argument could not be read.
    pub block_time: Option<u64>,
    /// The transaction, which says which ledger version it is in. It starts
    /// with the text `midnight:transaction[`.
    pub bytes: Vec<u8>,
}

/// A block as the chain stores it, and the runtime events it recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBlock {
    /// The spec version of the runtime that built the block: the metadata of
    /// this version reads it, and its events.
    pub runtime_version: u32,
    /// The SCALE-encoded header, the number of extrinsics, then each
    /// extrinsic with its length in front.
    pub bytes: Vec<u8>,
    /// The block's runtime events: the SCALE-encoded value of
    /// `System.Events` in the chain's state after the block. They are not in
    /// the block's bytes. A state that holds no events is an empty list,
    /// `[0x00]`.
    pub events: Vec<u8>,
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
    /// The block's runtime events, in the order the chain recorded them, or
    /// why there are none: they could not be read, or the node gave none for
    /// a block with extrinsics. They are read all at once, so events that
    /// cannot be read give none, and the block still comes with its header
    /// and extrinsics. An event's place in the list is its `index` in JSON.
    pub events: Result<Vec<Event>, String>,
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

impl Call {
    /// Whether this is the call `name` of `pallet`, such as
    /// `call.is("Midnight", "send_mn_transaction")`.
    pub fn is(&self, pallet: &str, name: &str) -> bool {
        self.pallet == pallet && self.name == name
    }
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

/// The event at `index` among its block's events. `phase` names the phase as
/// Substrate does, and `extrinsic` is the index of the extrinsic the event
/// belongs to, or `null` for an event recorded as the block starts or ends.
fn event_json(index: usize, event: Event) -> JsonValue {
    let (phase, extrinsic) = match event.phase {
        Phase::Initialization => ("Initialization", None),
        Phase::ApplyExtrinsic(index) => ("ApplyExtrinsic", Some(index)),
        Phase::Finalization => ("Finalization", None),
    };

    json!({
        "index": index,
        "phase": phase,
        "extrinsic": extrinsic,
        "pallet": event.pallet,
        "event": event.name,
        "fields": event.fields,
        "topics": event.topics.into_iter().map(hex::encode).collect::<Vec<_>>(),
    })
}

/// Events the filter could not give are `null`, with why under `events_error`.
/// Readable ones have no `events_error`.
impl From<Block> for JsonValue {
    fn from(block: Block) -> Self {
        let mut json = json!({
            "header": JsonValue::from(block.header),
            "extrinsics": block
                .extrinsics
                .into_iter()
                .map(JsonValue::from)
                .collect::<Vec<_>>(),
        });

        match block.events {
            Ok(events) => {
                json["events"] = events
                    .into_iter()
                    .enumerate()
                    .map(|(i, e)| event_json(i, e))
                    .collect();
            }
            Err(error) => {
                json["events"] = JsonValue::Null;
                json["events_error"] = error.into();
            }
        }

        json
    }
}

impl From<Record> for JsonValue {
    fn from(value: Record) -> Self {
        match value {
            Record::RawBlock(x) => json!({
                "runtime_version": x.runtime_version,
                "hex": hex::encode(x.bytes),
                "events": hex::encode(x.events),
            }),
            Record::Metadata(x) => json!({
                "runtime_version": x.runtime_version,
                "metadata": hex::encode(x.bytes),
            }),
            Record::ParsedBlock(x) => x.into(),
            Record::RawTransaction(x) => json!({
                "extrinsic": x.extrinsic,
                "block_time": x.block_time,
                "hex": hex::encode(x.bytes),
            }),
        }
    }
}
