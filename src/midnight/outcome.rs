//! How a Midnight transaction fared, as the runtime events of the extrinsic
//! that carries it report.
//!
//! A transaction's bytes say what it tries to do, not what the chain did with
//! it. The node's runtime does not keep that in the transaction: it records
//! it as runtime events, while it applies the extrinsic that carries the
//! transaction. [`settle`] reads those events against the transaction's
//! description, and gives the transaction's [`Status`] and, for each thing
//! it does, whether that took effect. The events are what the node reports:
//! Oura does not check them against the block header.
//!
//! The events the rule reads, as the node records them:
//!
//! - `Midnight.TxApplied` when every part of the transaction took effect,
//!   and `Midnight.TxPartialSuccess` when the guaranteed part did and at
//!   least one fallible segment did not. Each names the transaction by its
//!   hash.
//! - `System.ExtrinsicSuccess` when the extrinsic went through, and
//!   `System.ExtrinsicFailed` when it did not. The Midnight pallet has no
//!   failure event of its own: when the ledger refuses the transaction, the
//!   extrinsic fails, the runtime takes back everything it did, its events
//!   with it, and records only `System.ExtrinsicFailed`.
//! - `Midnight.UnshieldedTokens`, the unshielded coins the transaction spent
//!   and created. The node lists the coins of the guaranteed part and of
//!   each fallible segment that took effect, and leaves out those of the
//!   segments that failed.
//!
//! The node also reports contract actions (`Midnight.ContractCall`,
//! `ContractDeploy` and `ContractMaintain`), but not in a way that says which
//! segments took effect: depending on its version, it reports every action of
//! a partly applied transaction, those of failed segments included, or none.
//! So the rule does not read them.
//!
//! The chain applies a transaction in segments. Segment 0 holds the
//! guaranteed part of every intent and the guaranteed shielded offer: if it
//! fails, the transaction fails. Then each intent's fallible part, with the
//! fallible shielded offer of the same segment, is applied in segment order,
//! and one that fails takes back only its own effects and does not stop the
//! next. So in a transaction that took effect in part, everything
//! guaranteed took effect, and everything fallible took effect if and only
//! if its segment did.

use std::collections::BTreeSet;

use serde_json::{Map, Value as Json};

use super::ledger::{Part, Transaction};
use super::{Event, MIDNIGHT_PALLET, MIDNIGHT_SYSTEM_PALLET, SYSTEM_PALLET};

/// The Midnight pallet's event for a transaction that took effect in full.
pub const TX_APPLIED: &str = "TxApplied";
/// The Midnight pallet's event for a transaction whose guaranteed part took
/// effect and at least one of whose fallible segments did not.
pub const TX_PARTIAL_SUCCESS: &str = "TxPartialSuccess";
/// The Midnight pallet's event that lists the unshielded coins a transaction
/// spent and created.
pub const UNSHIELDED_TOKENS: &str = "UnshieldedTokens";
/// The system pallet's event for a system transaction it applied.
pub const SYSTEM_TRANSACTION_APPLIED: &str = "SystemTransactionApplied";
/// The System pallet's event for an extrinsic that went through.
pub const EXTRINSIC_SUCCESS: &str = "ExtrinsicSuccess";
/// The System pallet's event for an extrinsic that failed.
pub const EXTRINSIC_FAILED: &str = "ExtrinsicFailed";

/// The fields the rule reads from the details of the Midnight pallet's
/// events: the hash `TxApplied` and `TxPartialSuccess` name, the coins
/// `UnshieldedTokens` lists as spent, and what names each coin.
const TX_HASH: &str = "tx_hash";
const SYSTEM_HASH: &str = "hash";
const SERIALIZED_SYSTEM_TRANSACTION: &str = "serialized_system_transaction";
const SPENT: &str = "spent";
const INTENT_HASH: &str = "intent_hash";
const OUTPUT_NO: &str = "output_no";

/// How a transaction fared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// Every part of it took effect.
    Applied,
    /// Its guaranteed part took effect, and at least one of its fallible
    /// segments did not.
    PartlyApplied,
    /// It is in its block, and nothing of it took effect.
    Failed,
    /// The events do not settle it, and why.
    Unknown(String),
}

/// How a transaction fared, and whether each thing it does took effect: for
/// each item of the description's list of the same name, in the same order,
/// `Some(true)` or `Some(false)`, or `None` when the events do not settle
/// it. A transaction whose description is not known has empty lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub status: Status,
    /// The transaction's hash as the node reports it: the hash its
    /// extrinsic's `Midnight.TxApplied` or `TxPartialSuccess` event names,
    /// or for a system transaction its
    /// `MidnightSystem.SystemTransactionApplied` event names for its bytes,
    /// when exactly one such event names one. `None` otherwise, or when
    /// there are no events, duplicate or conflicting events, or the event's
    /// hash cannot be read. It is what is known of the hash of a transaction
    /// whose bytes could not be read; for one whose bytes could be, the hash
    /// they hash to is the transaction's, and a reported hash that is not the
    /// same leaves the status unknown.
    pub reported_hash: Option<[u8; 32]>,
    /// Whether each contract action took effect: `Some(true)` when every part
    /// it runs in did, `Some(false)` when one of them did not, `None`
    /// otherwise. An action that runs in no part counts as guaranteed.
    pub contract_actions: Vec<Option<bool>>,
    pub unshielded_inputs: Vec<Option<bool>>,
    pub unshielded_outputs: Vec<Option<bool>>,
    pub shielded_offers: Vec<Option<bool>>,
    /// Whether each contract event happened: whether the part of its call
    /// that logged it took effect.
    pub contract_events: Vec<Option<bool>>,
}

/// How `transaction` fared, as the runtime events of the extrinsic that
/// carries it report, in the order the chain recorded them: `events`, or why
/// there are none, which leaves its status unknown. `transaction` is `None`
/// for a transaction whose bytes could not be read: its status is still
/// read from the events, but its hash cannot be checked against them.
pub fn settle(transaction: Option<&Transaction>, events: Result<&[&Event], &str>) -> Outcome {
    let status = match events {
        Ok(events) => status(transaction.map(|tx| tx.hash), events),
        Err(why) => Status::Unknown(why.to_string()),
    };
    let reported_hash = events.ok().and_then(reported_hash);

    let Some(tx) = transaction else {
        return Outcome {
            status,
            reported_hash,
            contract_actions: vec![],
            unshielded_inputs: vec![],
            unshielded_outputs: vec![],
            shielded_offers: vec![],
            contract_events: vec![],
        };
    };

    // Whether the guaranteed part took effect, and whether each fallible
    // segment did.
    let (guaranteed, segments) = match (&status, events) {
        (Status::Applied, Ok(events)) => (Some(true), applied_segments(tx, events)),
        (Status::PartlyApplied, Ok(events)) => (Some(true), partly_applied_segments(tx, events)),
        (Status::Failed, _) => (Some(false), Segments::All(false)),
        _ => (None, Segments::Unknown),
    };

    let part = |segment: u16, part: Part| match part {
        Part::Guaranteed => guaranteed,
        Part::Fallible => segments.fate(segment),
    };

    let action = |position: usize| {
        let action = tx.contract_actions.get(position)?;
        let parts = match action.parts.as_slice() {
            [] => &[Part::Guaranteed][..],
            parts => parts,
        };
        every(parts.iter().map(|&each| part(action.segment, each)))
    };

    Outcome {
        contract_actions: (0..tx.contract_actions.len()).map(action).collect(),
        unshielded_inputs: tx
            .unshielded_inputs
            .iter()
            .map(|input| part(input.segment, input.part))
            .collect(),
        unshielded_outputs: tx
            .unshielded_outputs
            .iter()
            .map(|output| part(output.segment, output.part))
            .collect(),
        shielded_offers: tx
            .shielded_offers
            .iter()
            .map(|offer| part(offer.segment, offer.part))
            .collect(),
        contract_events: tx
            .contract_events
            .events()
            .iter()
            .map(|event| {
                let position = usize::try_from(event.action).ok()?;
                let action = tx.contract_actions.get(position)?;
                part(action.segment, event.part)
            })
            .collect(),
        status,
        reported_hash,
    }
}

/// The hash the one `Midnight.TxApplied` or `TxPartialSuccess` event of
/// `events` that names a transaction hash names, or `None` when no such
/// event or more than one names one, or it names one Oura cannot read.
fn reported_hash(events: &[&Event]) -> Option<[u8; 32]> {
    let mut named = events
        .iter()
        .filter(|event| {
            is(event, MIDNIGHT_PALLET, TX_APPLIED) || is(event, MIDNIGHT_PALLET, TX_PARTIAL_SUCCESS)
        })
        .filter_map(|event| details(event)?.get(TX_HASH));

    match (named.next(), named.next()) {
        (Some(hash), None) => super::parse_hash(hash.as_str()?),
        _ => None,
    }
}

/// Whether every one of `fates` took effect: `Some(false)` when one did not,
/// `Some(true)` when each did, `None` otherwise.
fn every(fates: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    let mut all = Some(true);
    for fate in fates {
        match fate {
            Some(false) => return Some(false),
            None => all = None,
            Some(true) => {}
        }
    }
    all
}

/// Whether each fallible segment of a transaction took effect.
enum Segments {
    /// Every one did, or none did.
    All(bool),
    /// The ones the events show took effect; nothing is known of the others.
    TookEffect(BTreeSet<u16>),
    /// No one is known.
    Unknown,
}

impl Segments {
    fn fate(&self, segment: u16) -> Option<bool> {
        match self {
            Segments::All(fate) => Some(*fate),
            Segments::TookEffect(segments) => segments.contains(&segment).then_some(true),
            Segments::Unknown => None,
        }
    }
}

/// Whether `event` is the event `name` of `pallet`.
fn is(event: &Event, pallet: &str, name: &str) -> bool {
    event.pallet == pallet && event.name == name
}

/// The details of an event of the Midnight pallet. Its runtimes give each
/// event one unnamed field, a struct of the event's details, which
/// `ParseBlock` writes under `"0"`. `None` for an event of another shape.
fn details(event: &Event) -> Option<&Map<String, Json>> {
    match event.fields.get("0") {
        Some(Json::Object(details)) if event.fields.len() == 1 => Some(details),
        _ => None,
    }
}

/// How a system transaction whose bytes are `bytes` fared, as its
/// extrinsic's runtime `events` report.
///
/// A system transaction's extrinsic ends with `System.ExtrinsicSuccess` or
/// `System.ExtrinsicFailed`, like any other. When it went through, the
/// system pallet records exactly one `MidnightSystem.SystemTransactionApplied`
/// event, whose `serialized_system_transaction` is the transaction and whose
/// `hash` is its hash. An event that names another transaction, or none, or
/// duplicate or conflicting events, leave the status unknown. A failed
/// extrinsic with a `SystemTransactionApplied` event is contradictory and
/// leaves the status unknown, as a failed regular extrinsic with Midnight
/// events does.
pub fn settle_system(bytes: &[u8], events: Result<&[&Event], &str>) -> Outcome {
    let status = match events {
        Ok(events) => system_status(bytes, events),
        Err(why) => Status::Unknown(why.to_string()),
    };
    let reported_hash = events.ok().and_then(|events| system_hash(bytes, events));

    Outcome {
        status,
        reported_hash,
        contract_actions: vec![],
        unshielded_inputs: vec![],
        unshielded_outputs: vec![],
        shielded_offers: vec![],
        contract_events: vec![],
    }
}

fn system_status(bytes: &[u8], events: &[&Event]) -> Status {
    let count = |pallet: &str, name: &str| {
        events
            .iter()
            .filter(|event| is(event, pallet, name))
            .count()
    };

    let success = count(SYSTEM_PALLET, EXTRINSIC_SUCCESS);
    let failure = count(SYSTEM_PALLET, EXTRINSIC_FAILED);
    let all_applied = count(MIDNIGHT_SYSTEM_PALLET, SYSTEM_TRANSACTION_APPLIED);
    let matching = system_applied(bytes, events).len();

    match (success, failure) {
        (0, 0) => Status::Unknown(format!(
            "its extrinsic has neither a {SYSTEM_PALLET}.{EXTRINSIC_SUCCESS} nor a \
             {SYSTEM_PALLET}.{EXTRINSIC_FAILED} event"
        )),
        (0, 1) if all_applied > 0 => Status::Unknown(format!(
            "its extrinsic failed, yet has {all_applied} {MIDNIGHT_SYSTEM_PALLET}.\
             {SYSTEM_TRANSACTION_APPLIED} events, which a failed extrinsic takes back"
        )),
        (0, 1) => Status::Failed,
        (1, 0) => match all_applied {
            1 if matching == 1 => Status::Applied,
            1 => Status::Unknown(format!(
                "its extrinsic went through with a {MIDNIGHT_SYSTEM_PALLET}.\
                 {SYSTEM_TRANSACTION_APPLIED} event for another transaction"
            )),
            0 => Status::Unknown(format!(
                "its extrinsic went through with no {MIDNIGHT_SYSTEM_PALLET}.\
                 {SYSTEM_TRANSACTION_APPLIED} event for this transaction"
            )),
            other => Status::Unknown(format!(
                "its extrinsic went through with {other} {MIDNIGHT_SYSTEM_PALLET}.\
                 {SYSTEM_TRANSACTION_APPLIED} events, where one is expected"
            )),
        },
        _ => Status::Unknown(format!(
            "its extrinsic has {success} {SYSTEM_PALLET}.{EXTRINSIC_SUCCESS} and {failure} \
             {SYSTEM_PALLET}.{EXTRINSIC_FAILED} events, where one of them is expected"
        )),
    }
}

/// The `SystemTransactionApplied` events of `events` whose serialized
/// transaction is `bytes`.
fn system_applied<'a>(bytes: &[u8], events: &'a [&'a Event]) -> Vec<&'a Event> {
    let serialized = hex::encode(bytes);

    events
        .iter()
        .filter(|event| is(event, MIDNIGHT_SYSTEM_PALLET, SYSTEM_TRANSACTION_APPLIED))
        .filter(|event| {
            details(event)
                .and_then(|details| details.get(SERIALIZED_SYSTEM_TRANSACTION))
                .and_then(Json::as_str)
                == Some(serialized.as_str())
        })
        .copied()
        .collect()
}

/// The hash the one matching `SystemTransactionApplied` event reports, or
/// `None` when there is no such event, more than one `SystemTransactionApplied`
/// event, or the hash cannot be read.
fn system_hash(bytes: &[u8], events: &[&Event]) -> Option<[u8; 32]> {
    let mut applied = events
        .iter()
        .filter(|event| is(event, MIDNIGHT_SYSTEM_PALLET, SYSTEM_TRANSACTION_APPLIED));
    let event = applied.next()?;
    if applied.next().is_some() {
        return None;
    }

    let serialized = hex::encode(bytes);
    let details = details(event)?;
    if details.get(SERIALIZED_SYSTEM_TRANSACTION)?.as_str()? != serialized {
        return None;
    }

    let hash = details.get(SYSTEM_HASH)?.as_str()?;

    super::parse_hash(hash)
}

/// How a transaction whose bytes hash to `hash`, when known, fared, as its
/// extrinsic's runtime `events` report.
///
/// Every extrinsic ends with `System.ExtrinsicSuccess` or
/// `System.ExtrinsicFailed`. A Midnight transaction whose extrinsic went
/// through has exactly one of `Midnight.TxApplied` and
/// `Midnight.TxPartialSuccess`; one whose extrinsic failed has no event of
/// the Midnight pallet, as the runtime takes back every event of a call that
/// fails. Events that do not fit that, and events that name another
/// transaction than the one whose bytes the block holds, leave the status
/// unknown rather than picking one of them. Events the rule does not name,
/// of any pallet, are not read, so a runtime that adds events does not
/// change it.
fn status(hash: Option<[u8; 32]>, events: &[&Event]) -> Status {
    for event in events
        .iter()
        .filter(|event| event.pallet == MIDNIGHT_PALLET)
    {
        let name = &event.name;
        let names_its_transaction = [TX_APPLIED, TX_PARTIAL_SUCCESS].contains(&name.as_str());

        let named = match details(event).and_then(|details| details.get(TX_HASH)) {
            None if names_its_transaction => {
                return Status::Unknown(format!(
                    "its {MIDNIGHT_PALLET}.{name} event names no transaction hash"
                ))
            }
            None => continue,
            Some(named) => named,
        };

        let Some(reported) = named.as_str().and_then(super::parse_hash) else {
            return Status::Unknown(format!(
                "its {MIDNIGHT_PALLET}.{name} event names a transaction hash Oura cannot read: \
                 {named}"
            ));
        };

        if let Some(hash) = hash.filter(|hash| *hash != reported) {
            return Status::Unknown(format!(
                "its {MIDNIGHT_PALLET}.{name} event names the transaction {}, but the \
                 transaction's bytes hash to {}",
                hex::encode(reported),
                hex::encode(hash)
            ));
        }
    }

    let count = |pallet: &str, name: &str| {
        events
            .iter()
            .filter(|event| is(event, pallet, name))
            .count()
    };

    let success = count(SYSTEM_PALLET, EXTRINSIC_SUCCESS);
    let failure = count(SYSTEM_PALLET, EXTRINSIC_FAILED);
    let applied = count(MIDNIGHT_PALLET, TX_APPLIED);
    let partly = count(MIDNIGHT_PALLET, TX_PARTIAL_SUCCESS);

    match (success, failure) {
        (0, 0) => Status::Unknown(format!(
            "its extrinsic has neither a {SYSTEM_PALLET}.{EXTRINSIC_SUCCESS} nor a \
             {SYSTEM_PALLET}.{EXTRINSIC_FAILED} event"
        )),
        (0, 1) if events.iter().any(|event| event.pallet == MIDNIGHT_PALLET) => {
            Status::Unknown(format!(
                "its extrinsic failed, yet has events of the {MIDNIGHT_PALLET} pallet, which a \
                 failed extrinsic takes back"
            ))
        }
        (0, 1) => Status::Failed,
        (1, 0) => match (applied, partly) {
            (1, 0) => Status::Applied,
            (0, 1) => Status::PartlyApplied,
            _ => Status::Unknown(format!(
                "its extrinsic went through with {applied} {MIDNIGHT_PALLET}.{TX_APPLIED} and \
                 {partly} {MIDNIGHT_PALLET}.{TX_PARTIAL_SUCCESS} events, where one of them is \
                 expected"
            )),
        },
        _ => Status::Unknown(format!(
            "its extrinsic has {success} {SYSTEM_PALLET}.{EXTRINSIC_SUCCESS} and {failure} \
             {SYSTEM_PALLET}.{EXTRINSIC_FAILED} events, where one of them is expected"
        )),
    }
}

/// The coins the `UnshieldedTokens` events of `events` list as spent, each
/// as the hash of the intent that made it and its place among that intent's
/// outputs, which together name one coin. A coin the events do not give both
/// of is left out.
fn spent_coins(events: &[&Event]) -> BTreeSet<([u8; 32], u32)> {
    events
        .iter()
        .filter(|event| is(event, MIDNIGHT_PALLET, UNSHIELDED_TOKENS))
        .filter_map(|event| details(event)?.get(SPENT)?.as_array())
        .flatten()
        .filter_map(|coin| {
            let intent = super::parse_hash(coin.get(INTENT_HASH)?.as_str()?)?;
            let output_no = u32::try_from(coin.get(OUTPUT_NO)?.as_u64()?).ok()?;
            Some((intent, output_no))
        })
        .collect()
}

/// Whether every unshielded input of `tx` that runs in a part `took_effect`
/// says took effect is among the coins `spent`, as the node lists the coins
/// of every part that took effect.
fn lists_every_coin(
    tx: &Transaction,
    spent: &BTreeSet<([u8; 32], u32)>,
    took_effect: impl Fn(Part) -> bool,
) -> bool {
    tx.unshielded_inputs
        .iter()
        .filter(|input| took_effect(input.part))
        .all(|input| spent.contains(&(input.intent_hash, input.output_no)))
}

/// The fallible segments of an applied transaction: every one took effect,
/// unless the coins its extrinsic's runtime `events` list as spent leave out
/// a coin it spends, which contradicts the status. Then none is settled.
fn applied_segments(tx: &Transaction, events: &[&Event]) -> Segments {
    match lists_every_coin(tx, &spent_coins(events), |_| true) {
        true => Segments::All(true),
        false => Segments::Unknown,
    }
}

/// The fallible segments of a partly applied transaction that its
/// extrinsic's runtime `events` show took effect.
///
/// A fallible unshielded input among the coins `Midnight.UnshieldedTokens`
/// lists as spent shows that its segment took effect: the node lists only
/// the coins of the parts that took effect. A coin names the intent that
/// made it and its place among that intent's outputs, which no other coin
/// shares, so a coin a guaranteed input spends never stands for a fallible
/// one. A coin missing from the list is not taken to show that its segment
/// failed: the node's events say what took effect, and that the list is
/// complete is how the node's source builds it, not something the events
/// state. So a segment with no unshielded input listed is not settled.
///
/// Events that contradict the status settle no segment: a guaranteed coin
/// missing from the list, or every fallible segment shown to have taken
/// effect, where at least one did not.
fn partly_applied_segments(tx: &Transaction, events: &[&Event]) -> Segments {
    let spent = spent_coins(events);

    if !lists_every_coin(tx, &spent, |part| part == Part::Guaranteed) {
        return Segments::Unknown;
    }

    let took_effect: BTreeSet<u16> = tx
        .unshielded_inputs
        .iter()
        .filter(|input| input.part == Part::Fallible)
        .filter(|input| spent.contains(&(input.intent_hash, input.output_no)))
        .map(|input| input.segment)
        .collect();

    if !took_effect.is_empty() && took_effect == fallible_segments(tx) {
        return Segments::Unknown;
    }

    Segments::TookEffect(took_effect)
}

/// The segments of everything in `tx` that runs in a fallible part.
fn fallible_segments(tx: &Transaction) -> BTreeSet<u16> {
    let fallible = |part: Part| part == Part::Fallible;

    let actions = tx
        .contract_actions
        .iter()
        .filter(|action| action.parts.contains(&Part::Fallible))
        .map(|action| action.segment);
    let inputs = tx
        .unshielded_inputs
        .iter()
        .filter(|input| fallible(input.part))
        .map(|input| input.segment);
    let outputs = tx
        .unshielded_outputs
        .iter()
        .filter(|output| fallible(output.part))
        .map(|output| output.segment);
    let offers = tx
        .shielded_offers
        .iter()
        .filter(|offer| fallible(offer.part))
        .map(|offer| offer.segment);

    actions.chain(inputs).chain(outputs).chain(offers).collect()
}

/// Runtime events built as `ParseBlock` gives the events of the preprod
/// runtime, for the unit tests: each event of the Midnight pallet has one
/// unnamed field, a struct of its details, under `"0"`. They are made up;
/// the fixture blocks hold only applied transactions.
#[cfg(test)]
pub(crate) mod built {
    use serde_json::{json, Value as Json};

    use super::*;
    use crate::midnight::Phase;

    /// The event `name` of `pallet`, with `fields`, of extrinsic 3.
    pub fn event(pallet: &str, name: &str, fields: Json) -> Event {
        Event {
            phase: Phase::ApplyExtrinsic(3),
            pallet: pallet.into(),
            name: name.into(),
            fields: fields.as_object().unwrap().clone(),
            topics: vec![],
        }
    }

    /// The event `name` of the Midnight pallet, its one field a struct of
    /// `details`.
    pub fn midnight(name: &str, details: Json) -> Event {
        event(MIDNIGHT_PALLET, name, json!({ "0": details }))
    }

    fn dispatch_info() -> Json {
        json!({ "class": "Normal", "pays_fee": "Yes",
                "weight": { "proof_size": "0", "ref_time": "1" } })
    }

    pub fn tx_applied(hash: [u8; 32]) -> Event {
        midnight(TX_APPLIED, json!({ "tx_hash": hex::encode(hash) }))
    }

    pub fn tx_partial_success(hash: [u8; 32]) -> Event {
        midnight(TX_PARTIAL_SUCCESS, json!({ "tx_hash": hex::encode(hash) }))
    }

    pub fn extrinsic_success() -> Event {
        event(
            SYSTEM_PALLET,
            EXTRINSIC_SUCCESS,
            json!({ "dispatch_info": dispatch_info() }),
        )
    }

    pub fn extrinsic_failed() -> Event {
        event(
            SYSTEM_PALLET,
            EXTRINSIC_FAILED,
            json!({
                "dispatch_error": { "Module": { "index": 5, "error": "03000000" } },
                "dispatch_info": dispatch_info(),
            }),
        )
    }

    /// The system pallet's report that it applied `bytes` as the system
    /// transaction with hash `hash`.
    pub fn system_applied_event(bytes: &[u8], hash: [u8; 32]) -> Event {
        event(
            MIDNIGHT_SYSTEM_PALLET,
            SYSTEM_TRANSACTION_APPLIED,
            json!({
                "0": {
                    "hash": hex::encode(hash),
                    "serialized_system_transaction": hex::encode(bytes),
                }
            }),
        )
    }

    /// The node's report of an action of `kind`, such as `ContractCall`, on
    /// the contract `[byte; 32]`, in the transaction of hash `hash`.
    pub fn report(kind: &str, hash: [u8; 32], contract: [u8; 32]) -> Event {
        let mut address = b"midnight:contract-address[v2]:".to_vec();
        address.extend(contract);
        midnight(
            kind,
            json!({ "tx_hash": hex::encode(hash), "contract_address": hex::encode(address) }),
        )
    }

    /// The `UnshieldedTokens` event, spending the coins `spent`, each named
    /// by the hash of the intent that made it and its output number.
    pub fn unshielded_tokens(spent: &[([u8; 32], u32)]) -> Event {
        let coins: Vec<Json> = spent
            .iter()
            .map(|(intent, output_no)| {
                json!({
                    "address": hex::encode([1; 32]),
                    "token_type": hex::encode([0; 32]),
                    "intent_hash": hex::encode(intent),
                    "value": "10",
                    "output_no": output_no,
                })
            })
            .collect();
        midnight(UNSHIELDED_TOKENS, json!({ "spent": coins, "created": [] }))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::built::*;
    use super::*;
    use crate::midnight::ledger::{
        ActionKind, ContractAction, ContractEvent, ContractEvents, DustActions, EventType, Kind,
        ShieldedOffer, UnshieldedInput, UnshieldedOutput,
    };

    const HASH: [u8; 32] = [9; 32];

    fn applied() -> Event {
        tx_applied(HASH)
    }

    fn partial() -> Event {
        tx_partial_success(HASH)
    }

    fn success() -> Event {
        extrinsic_success()
    }

    fn failed() -> Event {
        extrinsic_failed()
    }

    /// The `UnshieldedTokens` event, spending outputs `outputs` of the
    /// intent `[7; 32]`.
    fn spending(outputs: &[u32]) -> Event {
        let coins: Vec<_> = outputs.iter().map(|output| ([7; 32], *output)).collect();
        unshielded_tokens(&coins)
    }

    fn call(segment: u16, parts: &[Part], contract: u8) -> ContractAction {
        ContractAction {
            segment,
            parts: parts.to_vec(),
            kind: ActionKind::Call,
            contract: [contract; 32],
            entry_point: Some("go".into()),
            unreadable_logs: Some(0),
        }
    }

    fn input(segment: u16, part: Part, intent: u8, output_no: u32) -> UnshieldedInput {
        UnshieldedInput {
            segment,
            part,
            owner: [1; 32],
            token_type: [0; 32],
            value: 10,
            intent_hash: [intent; 32],
            output_no,
        }
    }

    fn output(segment: u16, part: Part) -> UnshieldedOutput {
        UnshieldedOutput {
            segment,
            part,
            owner: [1; 32],
            token_type: [0; 32],
            value: 10,
        }
    }

    fn offer(segment: u16, part: Part) -> ShieldedOffer {
        ShieldedOffer {
            segment,
            part,
            inputs: 1,
            outputs: 1,
            transients: 0,
        }
    }

    fn logged(action: u32, part: Part) -> ContractEvent {
        ContractEvent {
            action,
            part,
            version: 1,
            event_type: EventType::Misc,
            data: vec![],
        }
    }

    /// A transaction of two intents, at segments 1 and 2, that differ in
    /// their contracts:
    ///
    /// - actions: a call of contract 10 in segment 1, guaranteed and
    ///   fallible; a call of contract 20 in segment 2, fallible; a call of
    ///   contract 30 in segment 2, guaranteed only;
    /// - an unshielded input and output in each part of each intent, the
    ///   inputs spending outputs 0 to 3 of the intent `[7; 32]`;
    /// - the guaranteed shielded offer and a fallible one at each segment;
    /// - contract events: one guaranteed and one fallible of the first call,
    ///   and one of the second.
    fn two_intents() -> Transaction {
        Transaction {
            hash: HASH,
            ledger_version: 9,
            kind: Kind::Standard,
            ttl: Some(1),
            contract_actions: vec![
                call(1, &[Part::Guaranteed, Part::Fallible], 10),
                call(2, &[Part::Fallible], 20),
                call(2, &[Part::Guaranteed], 30),
            ],
            unshielded_inputs: vec![
                input(1, Part::Guaranteed, 7, 0),
                input(1, Part::Fallible, 7, 1),
                input(2, Part::Guaranteed, 7, 2),
                input(2, Part::Fallible, 7, 3),
            ],
            unshielded_outputs: vec![
                output(1, Part::Guaranteed),
                output(1, Part::Fallible),
                output(2, Part::Guaranteed),
                output(2, Part::Fallible),
            ],
            shielded_offers: vec![
                offer(0, Part::Guaranteed),
                offer(1, Part::Fallible),
                offer(2, Part::Fallible),
            ],
            dust_actions: DustActions::default(),
            contract_events: ContractEvents::Read(vec![
                logged(0, Part::Guaranteed),
                logged(0, Part::Fallible),
                logged(1, Part::Fallible),
            ]),
        }
    }

    fn settled(events: &[Event]) -> Outcome {
        let events: Vec<&Event> = events.iter().collect();
        settle(Some(&two_intents()), Ok(&events))
    }

    /// The markers of `outcome`, as `t`, `f` and `-`, one list after the
    /// other: actions, inputs, outputs, shielded offers, contract events.
    fn marks(outcome: &Outcome) -> String {
        let mark = |marks: &[Option<bool>]| -> String {
            marks
                .iter()
                .map(|mark| match mark {
                    Some(true) => 't',
                    Some(false) => 'f',
                    None => '-',
                })
                .collect()
        };

        [
            &outcome.contract_actions,
            &outcome.unshielded_inputs,
            &outcome.unshielded_outputs,
            &outcome.shielded_offers,
            &outcome.contract_events,
        ]
        .map(|marks| mark(marks))
        .join(" ")
    }

    fn unknown(outcome: &Outcome) -> &str {
        match &outcome.status {
            Status::Unknown(why) => why,
            other => panic!("expected an unknown status, got {other:?}"),
        }
    }

    /// The marks of [`two_intents`] when it took effect in part and nothing
    /// settles a fallible segment: only its guaranteed part.
    const ONLY_GUARANTEED: &str = "--t t-t- t-t- t-- t--";

    #[test]
    fn a_transaction_the_chain_applied_took_effect_in_full() {
        let outcome = settled(&[spending(&[0, 1, 2, 3]), applied(), success()]);

        assert_eq!(outcome.status, Status::Applied);
        assert_eq!(marks(&outcome), "ttt tttt tttt ttt ttt");
    }

    #[test]
    fn an_applied_transaction_whose_spent_coins_leave_one_out_settles_no_fallible_item() {
        // The node lists every coin of an applied transaction, so a missing
        // one contradicts the status. The status stays, as the rule for it
        // is the node's own word; the fallible items are left unsettled.
        for events in [
            vec![spending(&[0, 1, 2]), applied(), success()],
            vec![applied(), success()],
        ] {
            let outcome = settled(&events);

            assert_eq!(outcome.status, Status::Applied, "{events:?}");
            assert_eq!(marks(&outcome), ONLY_GUARANTEED, "{events:?}");
        }
    }

    #[test]
    fn a_transaction_whose_extrinsic_failed_took_no_effect() {
        let outcome = settled(&[failed()]);

        assert_eq!(outcome.status, Status::Failed);
        assert_eq!(marks(&outcome), "fff ffff ffff fff fff");
    }

    #[test]
    fn a_partly_applied_transaction_without_spent_fallible_coins_marks_only_its_guaranteed_part() {
        let outcome = settled(&[spending(&[0, 2]), partial(), success()]);

        assert_eq!(outcome.status, Status::PartlyApplied);
        assert_eq!(marks(&outcome), ONLY_GUARANTEED);
    }

    #[test]
    fn a_spent_fallible_input_settles_its_segment() {
        // Output 3 of the intent `[7; 32]` is segment 2's fallible input.
        let outcome = settled(&[spending(&[0, 2, 3]), partial(), success()]);

        assert_eq!(marks(&outcome), "-tt t-tt t-tt t-t t-t");
    }

    #[test]
    fn reports_of_contract_actions_settle_nothing() {
        // One node version reports every action of a partly applied
        // transaction, those of the segments that failed included; another
        // reports none. Whatever the reports, only spent coins settle a
        // fallible segment.
        let every_action =
            || [10, 20, 30].map(|contract| report("ContractCall", HASH, [contract; 32]));

        for (coins, expected) in [
            (vec![0, 2], ONLY_GUARANTEED),
            (vec![0, 2, 1], "t-t ttt- ttt- tt- tt-"),
            (vec![0, 2, 3], "-tt t-tt t-tt t-t t-t"),
        ] {
            let mut events = every_action().to_vec();
            events.extend([spending(&coins), partial(), success()]);

            let outcome = settled(&events);

            assert_eq!(outcome.status, Status::PartlyApplied, "{coins:?}");
            assert_eq!(marks(&outcome), expected, "{coins:?}");
        }

        // Reports alone settle nothing either.
        let mut events = every_action().to_vec();
        events.extend([partial(), success()]);
        assert_eq!(marks(&settled(&events)), ONLY_GUARANTEED);
    }

    #[test]
    fn spent_coins_that_show_every_fallible_segment_took_effect_settle_none() {
        // A partly applied transaction has a fallible segment that failed,
        // so coins that show both took effect contradict the status.
        let outcome = settled(&[spending(&[0, 1, 2, 3]), partial(), success()]);

        assert_eq!(outcome.status, Status::PartlyApplied);
        assert_eq!(marks(&outcome), ONLY_GUARANTEED);
    }

    #[test]
    fn a_partly_applied_transaction_whose_spent_coins_leave_out_a_guaranteed_one_settles_none() {
        // The guaranteed part took effect, so the node lists its coins: a
        // missing one contradicts the status.
        let outcome = settled(&[spending(&[0, 3]), partial(), success()]);

        assert_eq!(marks(&outcome), ONLY_GUARANTEED);
    }

    #[test]
    fn an_action_took_effect_only_when_every_part_it_runs_in_did() {
        // The first call runs in segment 1, guaranteed and fallible. Its
        // first event is guaranteed, its second fallible.
        let first = |events: &[Event]| {
            let outcome = settled(events);
            (
                outcome.contract_actions[0],
                outcome.contract_events[0],
                outcome.contract_events[1],
            )
        };

        // Its guaranteed part took effect, and nothing settles its fallible
        // part.
        assert_eq!(
            first(&[spending(&[0, 2]), partial(), success()]),
            (None, Some(true), None)
        );
        // Both took effect.
        assert_eq!(
            first(&[spending(&[0, 1, 2]), partial(), success()]),
            (Some(true), Some(true), Some(true))
        );
        // Neither did.
        assert_eq!(first(&[failed()]), (Some(false), Some(false), Some(false)));
    }

    #[test]
    fn no_events_leave_the_status_unknown_and_nothing_marked() {
        let events: Vec<&Event> = vec![];
        let outcome = settle(Some(&two_intents()), Ok(&events));

        assert!(
            unknown(&outcome).contains("ExtrinsicSuccess"),
            "{outcome:?}"
        );
        assert_eq!(marks(&outcome), "--- ---- ---- --- ---");
    }

    #[test]
    fn events_that_could_not_be_had_leave_the_status_unknown_with_why() {
        let outcome = settle(
            Some(&two_intents()),
            Err("the block's events are unreadable"),
        );

        assert_eq!(unknown(&outcome), "the block's events are unreadable");
        assert_eq!(marks(&outcome), "--- ---- ---- --- ---");
    }

    #[test]
    fn events_that_disagree_leave_the_status_unknown() {
        for events in [
            vec![applied(), failed()],
            vec![applied(), success(), failed()],
            vec![partial(), applied(), success()],
            vec![applied(), applied(), success()],
            vec![success()],
            vec![applied()],
            vec![success(), success(), applied()],
            vec![spending(&[0]), failed()],
        ] {
            let outcome = settled(&events);

            unknown(&outcome);
            assert_eq!(marks(&outcome), "--- ---- ---- --- ---", "{events:?}");
        }
    }

    #[test]
    fn a_hash_the_events_name_that_is_not_the_transaction_s_leaves_the_status_unknown() {
        for other in [
            tx_applied([8; 32]),
            report("ContractCall", [8; 32], [10; 32]),
        ] {
            let outcome = settled(&[other, applied(), success()]);

            let why = unknown(&outcome);
            assert!(
                why.contains(&hex::encode([8; 32])) && why.contains(&hex::encode(HASH)),
                "{why}"
            );
            assert_eq!(marks(&outcome), "--- ---- ---- --- ---");
        }
    }

    #[test]
    fn a_status_event_that_names_no_readable_hash_leaves_the_status_unknown() {
        for details in [
            json!({}),
            json!({ "tx_hash": "not hex" }),
            json!({ "tx_hash": 5 }),
        ] {
            let outcome = settled(&[midnight(TX_APPLIED, details), success()]);

            unknown(&outcome);
        }

        // Details not given as the one field of the event are not read.
        let flat = event(
            MIDNIGHT_PALLET,
            TX_APPLIED,
            json!({ "tx_hash": hex::encode(HASH) }),
        );
        unknown(&settled(&[flat, success()]));
    }

    #[test]
    fn events_the_runtime_adds_later_or_of_other_pallets_are_ignored() {
        let outcome = settled(&[
            midnight("SomethingNew", json!({ "anything": [1, 2] })),
            event("Balances", "Withdraw", json!({ "amount": "5" })),
            midnight("PayoutMinted", json!({ "amount": "5", "receiver": "00" })),
            applied(),
            success(),
        ]);

        assert_eq!(outcome.status, Status::Applied);
    }

    #[test]
    fn a_transaction_whose_bytes_could_not_be_read_takes_its_status_from_the_events() {
        let events = [partial(), success()];
        let events: Vec<&Event> = events.iter().collect();

        let outcome = settle(None, Ok(&events));

        assert_eq!(outcome.status, Status::PartlyApplied);
        assert_eq!(marks(&outcome), "    ");
    }

    #[test]
    fn a_system_transaction_that_went_through_is_applied_with_its_hash() {
        let bytes = [1, 2, 3];
        let events = [system_applied_event(&bytes, HASH), extrinsic_success()];
        let events: Vec<&Event> = events.iter().collect();

        let outcome = settle_system(&bytes, Ok(&events));

        assert_eq!(outcome.status, Status::Applied);
        assert_eq!(outcome.reported_hash, Some(HASH));
    }

    #[test]
    fn a_system_transaction_whose_report_names_other_bytes_is_unknown() {
        let events = [system_applied_event(&[9, 9], HASH), extrinsic_success()];
        let events: Vec<&Event> = events.iter().collect();

        let outcome = settle_system(&[1, 2, 3], Ok(&events));

        assert!(matches!(outcome.status, Status::Unknown(_)), "{outcome:?}");
        assert_eq!(outcome.reported_hash, None);
    }

    #[test]
    fn a_failed_system_transaction_is_failed() {
        let events = [extrinsic_failed()];
        let events: Vec<&Event> = events.iter().collect();

        let outcome = settle_system(&[1, 2, 3], Ok(&events));

        assert_eq!(outcome.status, Status::Failed);
        assert_eq!(outcome.reported_hash, None);
    }

    #[test]
    fn duplicate_or_conflicting_system_applied_events_leave_the_status_unknown_and_no_hash() {
        let bytes = [1, 2, 3];
        for events in [
            vec![
                system_applied_event(&bytes, HASH),
                system_applied_event(&bytes, HASH),
                extrinsic_success(),
            ],
            vec![
                system_applied_event(&bytes, HASH),
                system_applied_event(&bytes, [8; 32]),
                extrinsic_success(),
            ],
            vec![
                system_applied_event(&bytes, HASH),
                system_applied_event(&[9, 9], [8; 32]),
                extrinsic_success(),
            ],
        ] {
            let events: Vec<&Event> = events.iter().collect();
            let outcome = settle_system(&bytes, Ok(&events));

            assert!(matches!(outcome.status, Status::Unknown(_)), "{outcome:?}");
            assert_eq!(outcome.reported_hash, None);
        }
    }

    #[test]
    fn a_failed_extrinsic_with_a_system_applied_event_is_contradictory_and_unknown() {
        let bytes = [1, 2, 3];
        let events = [extrinsic_failed(), system_applied_event(&bytes, HASH)];
        let events: Vec<&Event> = events.iter().collect();

        let outcome = settle_system(&bytes, Ok(&events));

        let why = unknown(&outcome);
        assert!(
            why.contains("failed") && why.contains("takes back"),
            "{why}"
        );
        assert_eq!(outcome.reported_hash, Some(HASH));
    }

    /// The fields of the type `id` of `types`, each with its name, if it has
    /// one, and its type, when the type is a struct.
    fn struct_fields(types: &scale_info::PortableRegistry, id: u32) -> Vec<(Option<String>, u32)> {
        match &types.resolve(id).unwrap().type_def {
            scale_info::TypeDef::Composite(composite) => composite
                .fields
                .iter()
                .map(|field| (field.name.clone(), field.ty.id))
                .collect(),
            other => panic!("expected a struct, got {other:?}"),
        }
    }

    #[test]
    fn the_preprod_runtime_has_the_events_and_fields_the_rule_reads() {
        use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
        use parity_scale_codec::Decode;
        use scale_info::TypeDef;

        let hex = include_str!("../../tests/midnight/preprod_metadata.hex");
        let bytes = hex::decode(hex.trim().trim_start_matches("0x")).unwrap();
        let metadata = RuntimeMetadataPrefixed::decode(&mut &bytes[..]).unwrap().1;

        // Each pallet with the type of its event enum.
        let (types, pallets): (_, Vec<(String, u32)>) = match metadata {
            RuntimeMetadata::V14(metadata) => (
                metadata.types,
                metadata
                    .pallets
                    .iter()
                    .filter_map(|pallet| Some((pallet.name.clone(), pallet.event.as_ref()?.ty.id)))
                    .collect(),
            ),
            RuntimeMetadata::V15(metadata) => (
                metadata.types,
                metadata
                    .pallets
                    .iter()
                    .filter_map(|pallet| Some((pallet.name.clone(), pallet.event.as_ref()?.ty.id)))
                    .collect(),
            ),
            other => panic!("metadata version {}", other.version()),
        };

        // The fields of the event `name` of `pallet`.
        let event = |pallet: &str, name: &str| {
            let (_, enum_type) = pallets
                .iter()
                .find(|(each, _)| each == pallet)
                .unwrap_or_else(|| panic!("no {pallet} pallet"));
            let TypeDef::Variant(variants) = &types.resolve(*enum_type).unwrap().type_def else {
                panic!("the events of {pallet} are not an enum");
            };
            let variant = variants
                .variants
                .iter()
                .find(|variant| variant.name == name)
                .unwrap_or_else(|| panic!("no {pallet}.{name} event"));
            variant
                .fields
                .iter()
                .map(|field| (field.name.clone(), field.ty.id))
                .collect::<Vec<_>>()
        };

        // The named fields of the details of the `pallet` event `name`: its
        // one unnamed field, as `details` reads it.
        let fields_of = |pallet: &str, name: &str| {
            let fields = event(pallet, name);
            let [(None, details)] = fields.as_slice() else {
                panic!("{pallet}.{name} has fields {fields:?}");
            };
            struct_fields(&types, *details)
        };
        let details = |name: &str| fields_of(MIDNIGHT_PALLET, name);
        let names = |fields: &[(Option<String>, u32)]| -> Vec<String> {
            fields.iter().filter_map(|(name, _)| name.clone()).collect()
        };

        for name in [TX_APPLIED, TX_PARTIAL_SUCCESS] {
            assert!(names(&details(name)).contains(&TX_HASH.into()), "{name}");
        }

        let system_details = fields_of(MIDNIGHT_SYSTEM_PALLET, SYSTEM_TRANSACTION_APPLIED);
        let system_names = names(&system_details);
        assert!(
            system_names.contains(&SYSTEM_HASH.into())
                && system_names.contains(&SERIALIZED_SYSTEM_TRANSACTION.into()),
            "{MIDNIGHT_SYSTEM_PALLET}.{SYSTEM_TRANSACTION_APPLIED}: {system_names:?}"
        );

        let tokens = details(UNSHIELDED_TOKENS);
        let (_, spent) = tokens
            .iter()
            .find(|(name, _)| name.as_deref() == Some(SPENT))
            .expect("UnshieldedTokens has no spent");
        let TypeDef::Sequence(coins) = &types.resolve(*spent).unwrap().type_def else {
            panic!("UnshieldedTokens.spent is not a list");
        };
        let coin = names(&struct_fields(&types, coins.type_param.id));
        assert!(
            coin.contains(&INTENT_HASH.into()) && coin.contains(&OUTPUT_NO.into()),
            "{coin:?}"
        );

        event(SYSTEM_PALLET, EXTRINSIC_SUCCESS);
        event(SYSTEM_PALLET, EXTRINSIC_FAILED);
    }
}
