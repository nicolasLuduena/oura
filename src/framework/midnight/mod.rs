//! Midnight's pipeline records.
//!
//! The source sends a raw block and the runtime metadata that reads it. The
//! `MidnightParseBlock` filter turns the pair into a parsed block: the header
//! fields, the call each extrinsic makes, and the runtime events the block
//! recorded. `MidnightSplitBlock` splits parsed blocks into raw transaction
//! and unreadable-transaction records. `MidnightParseTransaction` reads each
//! raw transaction into a transaction record and emits a contract-event record
//! for each event its contract calls log, after the transaction on apply and
//! last first before it on undo.

use std::sync::Arc;

use serde_json::{json, Map, Value as JsonValue};

pub use crate::midnight::ledger;
pub use crate::midnight::outcome::{self, Outcome, Status};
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

/// A Midnight transaction read with the Midnight ledger: what it does, as
/// its bytes say. The event's point is the point of its block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// When the block was made, as [`RawTransaction::block_time`] says.
    pub block_time: Option<u64>,
    /// What the transaction does, or why it could not be read. A transaction
    /// that cannot be read comes with its bytes and why, so that it does not
    /// stop the pipeline. Its contract events are emitted by
    /// `MidnightParseTransaction` as [`ContractEvent`] records after this
    /// one; see [`Transaction::contract_events`].
    pub details: Result<Arc<ledger::Transaction>, String>,
    /// The transaction as its block holds it.
    pub bytes: Vec<u8>,
    /// How the transaction fared, as the runtime events of its extrinsic
    /// report, and whether each thing it does took effect: see
    /// [`outcome::settle`]. A transaction that came without its extrinsic's
    /// events has the status [`Status::Unknown`] and nothing marked.
    pub outcome: Outcome,
}

impl Transaction {
    /// A record for each event the transaction's contract calls log, in
    /// order, each with whether it happened, as the transaction's outcome
    /// says. A transaction that could not be read has none, and neither has
    /// one whose events were not read. Each record shares the transaction's
    /// details, so it copies none of them.
    pub fn contract_events(&self) -> Vec<ContractEvent> {
        let Ok(details) = &self.details else {
            return vec![];
        };

        (0..details.contract_events.events().len())
            .map(|index| ContractEvent {
                extrinsic: self.extrinsic,
                block_time: self.block_time,
                transaction: details.clone(),
                index,
                applied: self.outcome.contract_events.get(index).copied().flatten(),
            })
            .collect()
    }
}

/// An event a contract call of a Midnight transaction logged, read off the
/// call's transcript: see [`ledger::ContractEvent`]. The event's point is
/// the point of its block.
///
/// It is made from its transaction, by [`Transaction::contract_events`], and
/// shares it: the contract, entry point and segment of the call that logged
/// it are read from the transaction's contract action, not copied. The
/// `MidnightParseTransaction` filter emits one record per event after the
/// transaction record on apply, and before it in reverse event order on undo.
/// Its JSON carries `extrinsic`, `block_time`, `transaction_hash`, `index`,
/// `contract_action`, `segment`, `part`, `contract`, `entry_point`,
/// `event_type`, `version`, `name`, `data` in hex, and `applied` (whether the
/// part that logged it took effect, or `null` when not settled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractEvent {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// When the block was made, as [`RawTransaction::block_time`] says.
    pub block_time: Option<u64>,
    transaction: Arc<ledger::Transaction>,
    index: usize,
    applied: Option<bool>,
}

impl ContractEvent {
    /// The transaction whose call logged the event.
    pub fn transaction(&self) -> &ledger::Transaction {
        &self.transaction
    }

    /// The event's place among the transaction's contract events, from 0.
    pub fn index(&self) -> usize {
        self.index
    }

    /// Whether the event happened: whether the part of its call that logged
    /// it took effect, or `None` when the runtime events do not settle it.
    /// See [`Outcome::contract_events`].
    pub fn applied(&self) -> Option<bool> {
        self.applied
    }

    /// The event.
    pub fn event(&self) -> &ledger::ContractEvent {
        // Made by `Transaction::contract_events`, from the events of the
        // transaction it shares, which does not change.
        &self.transaction.contract_events.events()[self.index]
    }

    /// The call that logged the event, or `None` when the transaction has
    /// no contract action at the event's `action`, which only a transaction
    /// built by hand can lack.
    pub fn action(&self) -> Option<&ledger::ContractAction> {
        let position = usize::try_from(self.event().action).ok()?;
        self.transaction.contract_actions.get(position)
    }
}

/// A Midnight system transaction read with the Midnight ledger: which
/// operation it performs, as its bytes say. The event's point is the point
/// of its block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemTransaction {
    /// The `index` of the extrinsic of the block that carries the
    /// transaction.
    pub extrinsic: u32,
    /// When the block was made, as [`RawTransaction::block_time`] says.
    pub block_time: Option<u64>,
    /// What the transaction does, or why it could not be read. A transaction
    /// that cannot be read comes with its bytes and why, so that it does not
    /// stop the pipeline.
    pub details: Result<Arc<ledger::SystemTransaction>, String>,
    /// The transaction as its block holds it.
    pub bytes: Vec<u8>,
    /// How the transaction fared, as the runtime events of its extrinsic
    /// report: see [`outcome::settle_system`]. A transaction that came
    /// without its extrinsic's events has the status [`Status::Unknown`].
    pub outcome: Outcome,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    RawBlock(RawBlock),
    Metadata(RuntimeMetadata),
    ParsedBlock(Block),
    RawTransaction(RawTransaction),
    UnreadableTransaction(UnreadableTransaction),
    Transaction(Transaction),
    SystemTransaction(SystemTransaction),
    ContractEvent(ContractEvent),
}

/// An event's contract, entry point and segment are its call's. `name` is
/// the name a `misc` event gives itself, or `null`; `data` is the event's
/// data in hex, as the ledger keeps it. `applied` is whether it happened, or
/// `null` when the runtime events do not settle it. `index` is its place
/// among the transaction's contract events, and `contract_action` is the
/// position of the call that logged it among the transaction's contract
/// actions.
impl From<ContractEvent> for JsonValue {
    fn from(record: ContractEvent) -> Self {
        let event = record.event();
        let action = record.action();

        json!({
            "extrinsic": record.extrinsic,
            "block_time": record.block_time,
            "transaction_hash": hex::encode(record.transaction().hash),
            "index": record.index(),
            "contract_action": event.action,
            "segment": action.map(|action| action.segment),
            "part": part_name(event.part),
            "contract": action.map(|action| hex::encode(action.contract)),
            "entry_point": action.and_then(|action| action.entry_point.as_deref()),
            "event_type": event.event_type.name(),
            "version": event.version,
            "name": event.name(),
            "data": hex::encode(&event.data),
            "applied": record.applied(),
        })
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
            Record::Transaction(x) => x.into(),
            Record::SystemTransaction(x) => x.into(),
            Record::ContractEvent(x) => x.into(),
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

fn part_name(part: ledger::Part) -> &'static str {
    match part {
        ledger::Part::Guaranteed => "guaranteed",
        ledger::Part::Fallible => "fallible",
    }
}

impl From<ledger::ContractAction> for JsonValue {
    fn from(action: ledger::ContractAction) -> Self {
        let kind = match action.kind {
            ledger::ActionKind::Call => "call",
            ledger::ActionKind::Deploy => "deploy",
            ledger::ActionKind::Maintain => "maintain",
        };

        json!({
            "segment": action.segment,
            "parts": action.parts.into_iter().map(part_name).collect::<Vec<_>>(),
            "kind": kind,
            "contract": hex::encode(action.contract),
            "entry_point": action.entry_point,
            "unreadable_log_count": action.unreadable_logs,
        })
    }
}

impl From<ledger::UnshieldedInput> for JsonValue {
    fn from(input: ledger::UnshieldedInput) -> Self {
        json!({
            "segment": input.segment,
            "part": part_name(input.part),
            "owner": hex::encode(input.owner),
            "token_type": hex::encode(input.token_type),
            "value": input.value.to_string(),
            "intent_hash": hex::encode(input.intent_hash),
            "output_no": input.output_no,
        })
    }
}

impl From<ledger::UnshieldedOutput> for JsonValue {
    fn from(output: ledger::UnshieldedOutput) -> Self {
        json!({
            "segment": output.segment,
            "part": part_name(output.part),
            "owner": hex::encode(output.owner),
            "token_type": hex::encode(output.token_type),
            "value": output.value.to_string(),
        })
    }
}

impl From<ledger::ShieldedOffer> for JsonValue {
    fn from(offer: ledger::ShieldedOffer) -> Self {
        json!({
            "segment": offer.segment,
            "part": part_name(offer.part),
            "inputs": offer.inputs,
            "outputs": offer.outputs,
            "transients": offer.transients,
        })
    }
}

fn kind_name(kind: &ledger::Kind) -> &'static str {
    match kind {
        ledger::Kind::Standard => "standard",
        ledger::Kind::ClaimRewards(_) => "claim_rewards",
    }
}

fn claim_json(kind: &ledger::Kind) -> JsonValue {
    let ledger::Kind::ClaimRewards(claim) = kind else {
        return JsonValue::Null;
    };

    let claim_kind = match claim.kind {
        ledger::ClaimKind::Reward => "reward",
        ledger::ClaimKind::CardanoBridge => "cardano_bridge",
    };

    json!({
        "kind": claim_kind,
        "owner": hex::encode(claim.owner),
        "value": claim.value.to_string(),
    })
}

fn dust_actions_json(dust: &ledger::DustActions) -> JsonValue {
    json!({
        "spends": dust.spends,
        "fee_offered_by_spends": dust.fee_offered_by_spends.to_string(),
        "registrations": dust.registrations,
        "fee_allowed_from_registrations": dust.fee_allowed_from_registrations.to_string(),
    })
}

/// How many contract events a transaction has: `null` when they were not
/// read for what they would cost.
fn contract_event_count(events: &ledger::ContractEvents) -> JsonValue {
    match events {
        ledger::ContractEvents::Read(events) => events.len().into(),
        ledger::ContractEvents::Refused(_) => JsonValue::Null,
    }
}

/// Each of `items` as JSON, with whether it took effect under `applied`:
/// `true` or `false`, or `null` when the runtime events do not settle it.
/// `marks` holds that for each item, in the same order.
fn marked<T: Clone + Into<JsonValue>>(items: &[T], marks: &[Option<bool>]) -> JsonValue {
    items
        .iter()
        .enumerate()
        .map(|(at, item)| {
            let mut json: JsonValue = item.clone().into();
            if let Some(object) = json.as_object_mut() {
                object.insert("applied".into(), marks.get(at).copied().flatten().into());
            }
            json
        })
        .collect()
}

fn status_name(status: &Status) -> &'static str {
    match status {
        Status::Applied => "applied",
        Status::PartlyApplied => "partly_applied",
        Status::Failed => "failed",
        Status::Unknown(_) => "unknown",
    }
}

/// The fields of a transaction the ledger reads, each with how to write it,
/// given how the transaction fared. A transaction the ledger could not read
/// has `null` for each.
#[allow(clippy::type_complexity)]
const DETAILS: [(&str, fn(&ledger::Transaction, &Outcome) -> JsonValue); 12] = [
    ("hash", |tx, _| hex::encode(tx.hash).into()),
    ("ledger_version", |tx, _| tx.ledger_version.into()),
    ("kind", |tx, _| kind_name(&tx.kind).into()),
    ("ttl", |tx, _| tx.ttl.into()),
    ("contract_actions", |tx, outcome| {
        marked(&tx.contract_actions, &outcome.contract_actions)
    }),
    ("contract_event_count", |tx, _| {
        contract_event_count(&tx.contract_events)
    }),
    ("unreadable_log_count", |tx, _| tx.unreadable_logs().into()),
    ("unshielded_inputs", |tx, outcome| {
        marked(&tx.unshielded_inputs, &outcome.unshielded_inputs)
    }),
    ("unshielded_outputs", |tx, outcome| {
        marked(&tx.unshielded_outputs, &outcome.unshielded_outputs)
    }),
    ("shielded_offers", |tx, outcome| {
        marked(&tx.shielded_offers, &outcome.shielded_offers)
    }),
    ("dust_actions", |tx, _| dust_actions_json(&tx.dust_actions)),
    ("claim", |tx, _| claim_json(&tx.kind)),
];

/// A transaction that could not be read has `null` for every field the
/// ledger reads, and says why under `error`. One that could has no `error`.
/// One whose contract events were not read says why under
/// `contract_events_error`, as a parsed block says why its events are
/// missing; one whose events were read has no `contract_events_error`.
/// `status` says how the transaction fared; an `unknown` one says why under
/// `status_error`, and any other has no `status_error`. `hash` is the hash
/// Oura computes from the transaction's bytes, and `reported_hash` the one
/// the node's runtime events report (see [`Outcome::reported_hash`]), or
/// `null`: the one hash known of a transaction that could not be read.
impl From<Transaction> for JsonValue {
    fn from(tx: Transaction) -> Self {
        let mut json = Map::new();
        json.insert("extrinsic".into(), tx.extrinsic.into());
        json.insert("block_time".into(), tx.block_time.into());
        json.insert("status".into(), status_name(&tx.outcome.status).into());
        json.insert(
            "reported_hash".into(),
            tx.outcome.reported_hash.map(hex::encode).into(),
        );

        if let Status::Unknown(why) = &tx.outcome.status {
            json.insert("status_error".into(), why.clone().into());
        }

        match tx.details {
            Ok(details) => {
                json.extend(
                    DETAILS.map(|(field, write)| (field.to_string(), write(&details, &tx.outcome))),
                );

                if let ledger::ContractEvents::Refused(why) = &details.contract_events {
                    json.insert("contract_events_error".into(), why.clone().into());
                }
            }
            Err(error) => {
                json.extend(DETAILS.map(|(field, _)| (field.to_string(), JsonValue::Null)));

                json.insert("error".into(), error.into());
            }
        }

        json.insert("hex".into(), hex::encode(tx.bytes).into());

        JsonValue::Object(json)
    }
}

/// A system transaction that could not be read has `null` for the fields the
/// ledger reads, and says why under `error`. One that could has no `error`.
/// `status` says how it fared; an `unknown` one says why under
/// `status_error`. `reported_hash` is the hash the node's runtime events
/// report, or `null`.
impl From<SystemTransaction> for JsonValue {
    fn from(tx: SystemTransaction) -> Self {
        let mut json = Map::new();
        json.insert("extrinsic".into(), tx.extrinsic.into());
        json.insert("kind".into(), "system".into());
        json.insert("block_time".into(), tx.block_time.into());
        json.insert("status".into(), status_name(&tx.outcome.status).into());
        json.insert(
            "reported_hash".into(),
            tx.outcome.reported_hash.map(hex::encode).into(),
        );

        if let Status::Unknown(why) = &tx.outcome.status {
            json.insert("status_error".into(), why.clone().into());
        }

        match tx.details {
            Ok(details) => {
                json.insert("ledger_version".into(), details.ledger_version.into());
                json.insert("variant".into(), details.variant.clone().into());
            }
            Err(error) => {
                json.insert("ledger_version".into(), JsonValue::Null);
                json.insert("variant".into(), JsonValue::Null);
                json.insert("error".into(), error.into());
            }
        }

        json.insert("hex".into(), hex::encode(tx.bytes).into());

        JsonValue::Object(json)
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

    fn ledger_details() -> ledger::Transaction {
        ledger::Transaction {
            hash: [0x42; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: Some(1_794_422_618),
            contract_actions: vec![ledger::ContractAction {
                segment: 1,
                parts: vec![ledger::Part::Guaranteed],
                kind: ledger::ActionKind::Call,
                contract: [0x33; 32],
                entry_point: Some("transfer".into()),
                unreadable_logs: Some(0),
            }],
            unshielded_inputs: vec![ledger::UnshieldedInput {
                segment: 1,
                part: ledger::Part::Guaranteed,
                owner: [1; 32],
                token_type: [2; 32],
                value: 10,
                intent_hash: [3; 32],
                output_no: 4,
            }],
            unshielded_outputs: vec![ledger::UnshieldedOutput {
                segment: 1,
                part: ledger::Part::Guaranteed,
                owner: [1; 32],
                token_type: [2; 32],
                value: 10,
            }],
            shielded_offers: vec![ledger::ShieldedOffer {
                segment: 0,
                part: ledger::Part::Guaranteed,
                inputs: 1,
                outputs: 2,
                transients: 3,
            }],
            dust_actions: ledger::DustActions {
                spends: 1,
                fee_offered_by_spends: 5,
                registrations: 0,
                fee_allowed_from_registrations: 0,
            },
            contract_events: ledger::ContractEvents::Read(vec![]),
        }
    }

    fn settled_outcome(status: Status, reported_hash: Option<[u8; 32]>) -> Outcome {
        Outcome {
            status,
            reported_hash,
            contract_actions: vec![Some(true)],
            unshielded_inputs: vec![Some(true)],
            unshielded_outputs: vec![Some(true)],
            shielded_offers: vec![Some(true)],
            contract_events: vec![],
        }
    }

    fn transaction(details: Result<ledger::Transaction, String>, outcome: Outcome) -> Record {
        Record::Transaction(Transaction {
            extrinsic: 3,
            block_time: Some(1_794_420_840_000),
            details: details.map(Arc::new),
            bytes: vec![0xab],
            outcome,
        })
    }

    #[test]
    fn a_transaction_json_has_its_details_and_status() {
        let hash = [0x42; 32];
        let record = transaction(
            Ok(ledger_details()),
            settled_outcome(Status::Applied, Some(hash)),
        );

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 3,
                "block_time": 1_794_420_840_000u64,
                "status": "applied",
                "reported_hash": hex::encode(hash),
                "hash": hex::encode(hash),
                "ledger_version": 9,
                "kind": "standard",
                "ttl": 1_794_422_618,
                "contract_actions": [{
                    "segment": 1,
                    "parts": ["guaranteed"],
                    "kind": "call",
                    "contract": hex::encode([0x33; 32]),
                    "entry_point": "transfer",
                    "unreadable_log_count": 0,
                    "applied": true,
                }],
                "contract_event_count": 0,
                "unreadable_log_count": 0,
                "unshielded_inputs": [{
                    "segment": 1,
                    "part": "guaranteed",
                    "owner": hex::encode([1; 32]),
                    "token_type": hex::encode([2; 32]),
                    "value": "10",
                    "intent_hash": hex::encode([3; 32]),
                    "output_no": 4,
                    "applied": true,
                }],
                "unshielded_outputs": [{
                    "segment": 1,
                    "part": "guaranteed",
                    "owner": hex::encode([1; 32]),
                    "token_type": hex::encode([2; 32]),
                    "value": "10",
                    "applied": true,
                }],
                "shielded_offers": [{
                    "segment": 0,
                    "part": "guaranteed",
                    "inputs": 1,
                    "outputs": 2,
                    "transients": 3,
                    "applied": true,
                }],
                "dust_actions": {
                    "spends": 1,
                    "fee_offered_by_spends": "5",
                    "registrations": 0,
                    "fee_allowed_from_registrations": "0",
                },
                "claim": JsonValue::Null,
                "hex": "ab",
            })
        );
    }

    #[test]
    fn a_transaction_json_says_why_its_status_is_unknown_and_a_failed_one_does_not() {
        let unknown = JsonValue::from(transaction(
            Ok(ledger_details()),
            settled_outcome(Status::Unknown("the events are missing".into()), None),
        ));
        assert_eq!(unknown["status"], "unknown");
        assert_eq!(unknown["status_error"], "the events are missing");
        assert_eq!(unknown["reported_hash"], JsonValue::Null);

        let failed = JsonValue::from(transaction(
            Ok(ledger_details()),
            settled_outcome(Status::Failed, Some([0x42; 32])),
        ));
        assert_eq!(failed["status"], "failed");
        assert!(failed.get("status_error").is_none());
        assert_eq!(failed["reported_hash"], hex::encode([0x42; 32]));
    }

    #[test]
    fn a_transaction_json_says_why_its_contract_events_were_refused() {
        let mut details = ledger_details();
        details.contract_events =
            ledger::ContractEvents::Refused("its transcripts are too long".into());
        details.contract_actions[0].unreadable_logs = None;

        let json = JsonValue::from(transaction(
            Ok(details),
            settled_outcome(Status::Applied, None),
        ));

        assert_eq!(json["contract_event_count"], JsonValue::Null);
        assert_eq!(json["unreadable_log_count"], JsonValue::Null);
        assert_eq!(
            json["contract_actions"][0]["unreadable_log_count"],
            JsonValue::Null
        );
        assert_eq!(
            json["contract_events_error"],
            "its transcripts are too long"
        );
        assert!(json.get("error").is_none());
    }

    #[test]
    fn an_unreadable_transaction_json_has_null_details_and_says_why() {
        let json = JsonValue::from(transaction(
            Err("the transaction is malformed: cut short".into()),
            settled_outcome(Status::Unknown("its events do not settle it".into()), None),
        ));

        assert_eq!(json["error"], "the transaction is malformed: cut short");
        assert_eq!(json["status_error"], "its events do not settle it");
        for field in [
            "hash",
            "ledger_version",
            "kind",
            "ttl",
            "contract_actions",
            "contract_event_count",
            "unreadable_log_count",
            "unshielded_inputs",
            "unshielded_outputs",
            "shielded_offers",
            "dust_actions",
            "claim",
        ] {
            assert_eq!(json[field], JsonValue::Null, "{field}");
        }
    }

    #[test]
    fn a_system_transaction_json_has_its_operation_and_status() {
        let hash = [0x42; 32];
        let record = Record::SystemTransaction(SystemTransaction {
            extrinsic: 3,
            block_time: Some(1_794_420_840_000),
            details: Ok(Arc::new(ledger::SystemTransaction {
                ledger_version: 9,
                variant: "unlock_to_treasury".into(),
            })),
            bytes: vec![0xab],
            outcome: settled_outcome(Status::Applied, Some(hash)),
        });

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 3,
                "kind": "system",
                "block_time": 1_794_420_840_000u64,
                "status": "applied",
                "reported_hash": hex::encode(hash),
                "ledger_version": 9,
                "variant": "unlock_to_treasury",
                "hex": "ab",
            })
        );
    }

    #[test]
    fn an_unreadable_system_transaction_json_has_null_details_and_says_why() {
        let record = Record::SystemTransaction(SystemTransaction {
            extrinsic: 1,
            block_time: None,
            details: Err("the transaction is malformed: cut short".into()),
            bytes: vec![0xcd],
            outcome: settled_outcome(
                Status::Unknown("its extrinsic has no System.ExtrinsicSuccess".into()),
                None,
            ),
        });

        assert_eq!(
            JsonValue::from(record),
            json!({
                "extrinsic": 1,
                "kind": "system",
                "block_time": JsonValue::Null,
                "status": "unknown",
                "status_error": "its extrinsic has no System.ExtrinsicSuccess",
                "reported_hash": JsonValue::Null,
                "ledger_version": JsonValue::Null,
                "variant": JsonValue::Null,
                "error": "the transaction is malformed: cut short",
                "hex": "cd",
            })
        );
    }
}
