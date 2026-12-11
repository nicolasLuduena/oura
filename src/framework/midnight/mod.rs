//! Midnight: the settings and records of a Midnight pipeline

use std::sync::Arc;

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

pub use crate::midnight::outcome::{self, Outcome, Status};
pub use crate::midnight::{ledger, Event, Phase};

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

    /// A Midnight transaction read with the Midnight ledger. The
    /// `ParseTransaction` filter makes these from raw transactions.
    Transaction(Transaction),

    /// An event a contract call of a Midnight transaction logged. The
    /// `ParseTransaction` filter sends these right after their transaction.
    ContractEvent(ContractEvent),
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
    /// stop the pipeline. It is shared with the transaction's
    /// [`ContractEvent`] records, which read their call from it.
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
/// it are read from the transaction's contract action, not copied.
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

/// A Midnight transaction as its block holds it: the bytes of the
/// `midnight_tx` argument of a `Midnight.send_mn_transaction` extrinsic,
/// with the runtime events of that extrinsic. The event's point is the point
/// of its block.
#[derive(Debug, Clone, PartialEq)]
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
    /// The runtime events of the extrinsic that carries the transaction,
    /// which say how the transaction fared, or why there are none.
    pub events: ExtrinsicEvents,
}

/// The runtime events of the extrinsic that carries a raw transaction.
///
/// The `SplitBlock` filter attaches them, from the parsed block: the events
/// whose phase names the extrinsic's index. They are a part of the block's
/// events, which `ParseBlock` has read within its bounds, so a transaction
/// carries no more of them than its block does.
#[derive(Debug, Clone, PartialEq)]
pub enum ExtrinsicEvents {
    /// The extrinsic's events, in the order the chain recorded them, each
    /// with its `index` among its block's events. An extrinsic always has
    /// one at least, but the list is as the block gives it.
    Read(Vec<(usize, Event)>),
    /// The block's events could not be read, and why: the parsed block's
    /// `events_error`.
    Unreadable(String),
    /// No events came with the transaction: it was not made by `SplitBlock`
    /// from a parsed block.
    Missing,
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
        let mut json = json!({
            "segment": offer.segment,
            "part": part_name(offer.part),
            "inputs": offer.inputs,
            "outputs": offer.outputs,
            "transients": offer.transients,
        });

        if let Some(details) = offer.output_details {
            json["output_details"] = details
                .into_iter()
                .map(JsonValue::from)
                .collect::<Vec<_>>()
                .into();
        }

        json
    }
}

impl From<ledger::ShieldedOutput> for JsonValue {
    fn from(output: ledger::ShieldedOutput) -> Self {
        let status = match &output.decryption {
            ledger::ShieldedDecryption::Decrypted { .. } => "decrypted",
            ledger::ShieldedDecryption::ContractOwned => "contract_owned",
            ledger::ShieldedDecryption::NoCiphertext => "no_ciphertext",
            ledger::ShieldedDecryption::NoMatchingKey => "no_key",
            ledger::ShieldedDecryption::Mismatch => "mismatch",
        };

        let mut json = json!({
            "kind": match output.kind {
                ledger::ShieldedCoinKind::Output => "output",
                ledger::ShieldedCoinKind::Transient => "transient",
            },
            "commitment": hex::encode(output.commitment),
            "contract": output.contract.map(hex::encode),
            "status": status,
        });

        if let ledger::ShieldedDecryption::Decrypted { value, token_type } = &output.decryption {
            json["value"] = value.to_string().into();
            json["token_type"] = hex::encode(token_type).into();
        }

        json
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
/// read for what they would cost, and 0 for a Ledger 8 transaction.
fn contract_event_count(events: &ledger::ContractEvents) -> JsonValue {
    match events {
        ledger::ContractEvents::Read(events) => events.len().into(),
        ledger::ContractEvents::Untyped => 0.into(),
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

/// An event's contract, entry point and segment are its call's. `name` is
/// the name a `misc` event gives itself, or `null`; `data` is the event's
/// data in hex, as the ledger keeps it. `applied` is whether it happened, or
/// `null` when the runtime events do not settle it.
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
            Record::RawTransaction(x) => {
                let mut json = json!({
                    "extrinsic": x.extrinsic,
                    "block_time": x.block_time,
                    "hex": hex::encode(x.bytes),
                });

                // As a parsed block writes its events: `null` with why
                // under `events_error` when they could not be read, and
                // `null` alone when none came with the transaction.
                match x.events {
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
                    ExtrinsicEvents::Missing => json["events"] = JsonValue::Null,
                }

                json
            }
            Record::Transaction(x) => x.into(),
            Record::ContractEvent(x) => x.into(),
        }
    }
}
