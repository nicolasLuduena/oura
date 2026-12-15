//! Midnight's pipeline records.
//!
//! The source sends a raw block and the runtime metadata that reads it. The
//! `MidnightParseBlock` filter turns the pair into a parsed block: the header
//! fields, the call each extrinsic makes, and the runtime events the block
//! recorded. Transactions and contract events arrive with the filters that
//! make them.

use serde_json::{json, Map, Value as JsonValue};

pub use crate::midnight::{Event, Phase};

/// A block as the chain stores it, with the runtime version that built it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBlock {
    /// The spec version of the runtime that built the block.
    pub runtime_version: u32,
    /// The SCALE-encoded header, the number of extrinsics, then each
    /// extrinsic with its length in front.
    pub bytes: Vec<u8>,
    /// The SCALE-encoded value of `System.Events` after the block.
    pub events: Vec<u8>,
}

/// The metadata of one runtime version.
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
    /// why the runtime event list could not be read as a whole.
    pub events: Result<Vec<Event>, String>,
}

/// The header fields of a block. The header's digest logs other than the
/// runtime version are not part of the record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub height: u64,
    pub hash: [u8; 32],
    pub parent_hash: [u8; 32],
    pub state_root: [u8; 32],
    pub extrinsics_root: [u8; 32],
    /// The spec version of the runtime that built the block.
    pub runtime_version: u32,
}

/// An extrinsic of a block, and the call it makes.
#[derive(Debug, Clone, PartialEq)]
pub struct Extrinsic {
    /// Where the extrinsic is in its block, from 0.
    pub index: u32,
    /// The call the extrinsic makes, or why it could not be read.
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

/// Which kind of transaction a raw transaction carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionKind {
    /// A transaction a user submitted with `Midnight.send_mn_transaction`.
    Regular,
    /// A system transaction the runtime applied with
    /// `MidnightSystem.send_mn_system_transaction`.
    System,
}

impl TransactionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::System => "system",
        }
    }
}

/// A Midnight transaction as its block holds it: the bytes of the
/// `midnight_tx` argument of a `Midnight.send_mn_transaction` extrinsic, or
/// the `midnight_system_tx` argument of a
/// `MidnightSystem.send_mn_system_transaction` extrinsic, with the runtime
/// events of that extrinsic.
#[derive(Debug, Clone, PartialEq)]
pub struct RawTransaction {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// Which kind of transaction this is.
    pub kind: TransactionKind,
    /// When the block was made, in milliseconds since the Unix epoch.
    ///
    /// It is the value of the block's first readable `Timestamp.set`
    /// extrinsic, or `None` when the block has none. It is a deliberate part
    /// of the raw transaction record, kept by the split filter even though
    /// the transaction bytes do not carry it.
    pub block_time: Option<u64>,
    /// The transaction, which says which ledger version it is in.
    pub bytes: Vec<u8>,
    /// The runtime events of the extrinsic that carries the transaction.
    pub events: ExtrinsicEvents,
}

/// An extrinsic that could have carried a Midnight transaction but whose
/// call or transaction argument could not be read.
///
/// It takes the place of the raw transaction so that a failure is visible
/// downstream instead of dropping the transaction silently.
#[derive(Debug, Clone, PartialEq)]
pub struct UnreadableTransaction {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// Which kind of transaction it was, when the call could be read.
    pub kind: Option<TransactionKind>,
    /// When the block was made, in milliseconds since the Unix epoch, as
    /// [`RawTransaction::block_time`] says.
    pub block_time: Option<u64>,
    /// Why no raw transaction could be made of the extrinsic.
    pub error: String,
    /// The runtime events of the extrinsic that carries the transaction.
    pub events: ExtrinsicEvents,
}

/// The runtime events of the extrinsic that carries a raw transaction.
#[derive(Debug, Clone, PartialEq)]
pub enum ExtrinsicEvents {
    /// The extrinsic's events, in order, each with its index among its
    /// block's events. An extrinsic with no events has an empty list.
    Read(Vec<(usize, Event)>),
    /// The block's events could not be read, and why.
    Unreadable(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    RawBlock(RawBlock),
    Metadata(RuntimeMetadata),
    ParsedBlock(Block),
    RawTransaction(RawTransaction),
    UnreadableTransaction(UnreadableTransaction),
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
            Record::RawTransaction(x) => with_events(
                json!({
                    "extrinsic": x.extrinsic,
                    "kind": x.kind.as_str(),
                    "block_time": x.block_time,
                    "hex": hex::encode(x.bytes),
                }),
                x.events,
            ),
            Record::UnreadableTransaction(x) => {
                let mut json = with_events(
                    json!({
                        "extrinsic": x.extrinsic,
                        "kind": x.kind.map(TransactionKind::as_str),
                        "block_time": x.block_time,
                    }),
                    x.events,
                );

                json["error"] = x.error.into();
                json
            }
        }
    }
}

/// Adds the events of an extrinsic to a record's JSON, or why they could not
/// be read. An extrinsic with no events has an empty list.
fn with_events(mut json: JsonValue, events: ExtrinsicEvents) -> JsonValue {
    match events {
        ExtrinsicEvents::Read(events) => {
            json["events"] = events
                .into_iter()
                .map(|(index, event)| event_json(index, event))
                .collect();
        }
        ExtrinsicEvents::Unreadable(why) => {
            json["events"] = JsonValue::Null;
            json["events_error"] = why.into();
        }
    }

    json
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
/// arguments and signature, and says why under `error`.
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

/// The event at `index` among its block's events.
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn raw_block_json_has_runtime_version_bytes_and_events() {
        let record = Record::RawBlock(RawBlock {
            runtime_version: 9,
            bytes: vec![0x01, 0x02],
            events: vec![0x03],
        });

        assert_eq!(
            JsonValue::from(record),
            json!({ "runtime_version": 9, "hex": "0102", "events": "03" })
        );
    }

    fn raw_transaction(kind: TransactionKind, events: ExtrinsicEvents) -> Record {
        Record::RawTransaction(RawTransaction {
            extrinsic: 3,
            kind,
            block_time: Some(1_794_420_840_000),
            bytes: vec![0xab],
            events,
        })
    }

    #[test]
    fn a_raw_transaction_says_which_kind_it_is() {
        assert_eq!(
            JsonValue::from(raw_transaction(
                TransactionKind::Regular,
                ExtrinsicEvents::Read(vec![])
            ))["kind"],
            "regular"
        );
        assert_eq!(
            JsonValue::from(raw_transaction(
                TransactionKind::System,
                ExtrinsicEvents::Read(vec![])
            ))["kind"],
            "system"
        );
    }

    #[test]
    fn a_raw_transaction_without_events_has_an_empty_list() {
        assert_eq!(
            JsonValue::from(raw_transaction(
                TransactionKind::Regular,
                ExtrinsicEvents::Read(vec![])
            )),
            json!({
                "extrinsic": 3,
                "kind": "regular",
                "block_time": 1_794_420_840_000u64,
                "hex": "ab",
                "events": [],
            })
        );
    }

    #[test]
    fn an_unreadable_transaction_says_why_and_keeps_what_it_knows() {
        let record = Record::UnreadableTransaction(UnreadableTransaction {
            extrinsic: 3,
            kind: Some(TransactionKind::Regular),
            block_time: Some(1_794_420_840_000),
            error: "the midnight_tx argument is not bytes".into(),
            events: ExtrinsicEvents::Unreadable("the events are cut short".into()),
        });

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 3,
                "kind": "regular",
                "block_time": 1_794_420_840_000u64,
                "events": JsonValue::Null,
                "events_error": "the events are cut short",
                "error": "the midnight_tx argument is not bytes",
            })
        );
    }

    #[test]
    fn an_unreadable_transaction_whose_call_was_not_read_has_no_kind() {
        let record = Record::UnreadableTransaction(UnreadableTransaction {
            extrinsic: 1,
            kind: None,
            block_time: None,
            error: "cannot read it".into(),
            events: ExtrinsicEvents::Read(vec![]),
        });

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 1,
                "kind": JsonValue::Null,
                "block_time": JsonValue::Null,
                "events": [],
                "error": "cannot read it",
            })
        );
    }

    #[test]
    fn a_raw_transaction_whose_events_could_not_be_read_says_why() {
        let record = raw_transaction(
            TransactionKind::Regular,
            ExtrinsicEvents::Unreadable("the events are cut short".into()),
        );

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 3,
                "kind": "regular",
                "block_time": 1_794_420_840_000u64,
                "hex": "ab",
                "events": JsonValue::Null,
                "events_error": "the events are cut short",
            })
        );
    }

    #[test]
    fn metadata_json_has_runtime_version_and_metadata() {
        let record = Record::Metadata(RuntimeMetadata {
            runtime_version: 8,
            bytes: vec![0xab, 0xcd],
        });

        assert_eq!(
            JsonValue::from(record),
            json!({ "runtime_version": 8, "metadata": "abcd" })
        );
    }

    #[test]
    fn a_block_with_no_events_says_why() {
        let block = Block {
            header: Header {
                height: 1,
                hash: [0x11; 32],
                parent_hash: [0x22; 32],
                state_root: [0x33; 32],
                extrinsics_root: [0x44; 32],
                runtime_version: 9,
            },
            extrinsics: vec![],
            events: Err("events unreadable".into()),
        };

        let json = JsonValue::from(block);

        assert_eq!(json["events"], JsonValue::Null);
        assert_eq!(json["events_error"], "events unreadable");
    }
}
