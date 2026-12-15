//! Reads a transaction with one ledger version's crates.
//!
//! This file is the body of each ledger version's module, `v8` and `v9`,
//! compiled once in each: the module includes it with `#[path]`, and names
//! its version's crates (`ledger`, `coin_structure`, `storage`,
//! `transient_crypto`, `zswap`), its signature type and its version number,
//! which this file takes from `super`. The versions' types have the same
//! names and shape, but are different Rust types, so the same code reads
//! both. What a contract call logs is read by the version's `LOGGED`
//! function; Ledger 8 does not read its untyped logs (`LEDGER_VERSION < 9`).
//! Each module names its `system_variant`, which maps a system transaction to
//! its operation name; the tag and deserialization of system transactions are
//! the same for both versions and live here.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io;

use midnight_base_crypto::hash::PersistentHashWriter;
use midnight_serialize::{tagged_deserialize, tagged_serialize, Tagged};

use super::coin_structure::coin::UserAddress;
use super::ledger::structure::{
    ClaimKind as LedgerClaimKind, ClaimRewardsTransaction, ContractAction as LedgerAction,
    ContractCall, ContractDeploy, ProofMarker, StandardTransaction,
    Transaction as LedgerTransaction, UnshieldedOffer,
};
use super::onchain_runtime::ops::Op;
use super::onchain_runtime::result_mode::ResultModeVerify;
use super::onchain_runtime::state::{AlignedValueChecked, StateValue};
use super::storage::arena::{ArenaHash, Sp};
use super::storage::db::DB;
use super::storage::storage::Array;
use super::storage::DefaultDB;
use super::transient_crypto::commitment::PureGeneratorPedersen;
use super::transient_crypto::proofs::Proof;
use super::zswap::Offer as LedgerShieldedOffer;
use super::{Signature, LEDGER_VERSION, LOGGED};
use crate::midnight::ledger::events::{Log, Logged};
use crate::midnight::ledger::{
    contract_event_record_bytes, entry_point_name, ActionKind, Claim, ClaimKind, ContractAction,
    ContractEvent, ContractEvents, DustActions, Kind, Part, ShieldedOffer, SystemTransaction,
    Transaction, UnshieldedInput, UnshieldedOutput, MAX_CONTRACT_EVENTS, MAX_CONTRACT_EVENT_BYTES,
    MAX_HASHED_BYTES, MAX_ITEMS, MAX_LOGGED_BYTES, MAX_TRANSACTION_SIZE, MAX_TRANSCRIPT_OPS,
};

/// A transaction as the chain carries it: signed, proven and bound.
type Full = LedgerTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Standard = StandardTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Offer = UnshieldedOffer<Signature, DefaultDB>;
type CoinOffer = LedgerShieldedOffer<Proof, DefaultDB>;
type Call = Sp<ContractCall<ProofMarker, DefaultDB>, DefaultDB>;
type Operation = Op<ResultModeVerify, DefaultDB>;
type Program = Array<Operation, DefaultDB>;
type Value = StateValue<DefaultDB, AlignedValueChecked>;
type Key = ArenaHash<<DefaultDB as DB>::Hasher>;

/// The tag of a transaction of this ledger version, without `midnight:` in
/// front and the `:` after.
pub(in crate::midnight::ledger) fn tag() -> Cow<'static, str> {
    <Full as Tagged>::tag()
}

/// The tag of a system transaction of this ledger version, without
/// `midnight:` in front and the `:` after.
pub(in crate::midnight::ledger) fn system_tag() -> Cow<'static, str> {
    <super::ledger::structure::SystemTransaction as Tagged>::tag()
}

/// Reads a system transaction of this ledger version, tag included, or says
/// why it cannot.
pub(in crate::midnight::ledger) fn read_system(
    mut bytes: &[u8],
) -> Result<SystemTransaction, String> {
    let transaction: super::ledger::structure::SystemTransaction =
        tagged_deserialize(&mut bytes).map_err(|error| error.to_string())?;

    Ok(SystemTransaction {
        ledger_version: LEDGER_VERSION,
        variant: super::system_variant(&transaction).into(),
    })
}

/// Reads a transaction of this ledger version, tag included, or says why it
/// cannot.
pub(in crate::midnight::ledger) fn read(mut bytes: &[u8]) -> Result<Transaction, String> {
    let transaction: Full = tagged_deserialize(&mut bytes).map_err(|error| error.to_string())?;

    if let LedgerTransaction::Standard(standard) = &transaction {
        within_budget(standard)?;
    }

    let hash = transaction.transaction_hash().0 .0;

    match &transaction {
        LedgerTransaction::Standard(standard) => standard_transaction(hash, standard),
        LedgerTransaction::ClaimRewards(claim) => Ok(claim_transaction(hash, claim)),
    }
}

/// What is left of the [`MAX_ITEMS`] a transaction may hold.
struct Budget(usize);

impl Budget {
    /// Takes `count` items, or says the transaction holds too many.
    fn take(&mut self, count: usize) -> Result<(), String> {
        self.0 = self.0.checked_sub(count).ok_or_else(|| {
            format!(
                "it holds more than {MAX_ITEMS} intents, contract actions, coins, shielded offers \
                 and Dust actions, more than any block can hold"
            )
        })?;

        Ok(())
    }
}

/// Whether `standard` holds at most [`MAX_ITEMS`] items, counted from the
/// lengths the ledger keeps with each list, before anything walks one. The
/// ledger checks each length against the list as it reads the bytes, and
/// reads it in constant time.
fn within_budget(standard: &Standard) -> Result<(), String> {
    let mut budget = Budget(MAX_ITEMS);

    budget.take(standard.intents.size())?;
    budget.take(standard.fallible_coins.size())?;
    budget.take(usize::from(standard.guaranteed_coins.is_some()))?;

    // There are at most `MAX_ITEMS` of each now, so these walks are short.
    for (_, intent) in standard.intents() {
        budget.take(intent.actions.len())?;

        let offers = [
            &intent.guaranteed_unshielded_offer,
            &intent.fallible_unshielded_offer,
        ];
        for offer in offers.into_iter().flatten() {
            budget.take(offer.inputs.len())?;
            budget.take(offer.outputs.len())?;
        }

        if let Some(dust) = &intent.dust_actions {
            budget.take(dust.spends.len())?;
            budget.take(dust.registrations.len())?;
        }
    }

    let coin_offers = standard
        .guaranteed_coins
        .iter()
        .cloned()
        .chain(standard.fallible_coins.iter().map(|entry| entry.1.clone()));

    for offer in coin_offers {
        budget.take(offer.inputs.len())?;
        budget.take(offer.outputs.len())?;
        budget.take(offer.transient.len())?;
    }

    Ok(())
}

/// A count of items as the record gives it. A transaction within the budget
/// has far fewer than fit.
fn count(items: usize) -> Result<u32, String> {
    u32::try_from(items).map_err(|_| format!("it holds {items} items of one kind"))
}

fn claim_transaction(
    hash: [u8; 32],
    claim: &ClaimRewardsTransaction<Signature, DefaultDB>,
) -> Transaction {
    let kind = match claim.kind {
        LedgerClaimKind::Reward => ClaimKind::Reward,
        LedgerClaimKind::CardanoBridge => ClaimKind::CardanoBridge,
    };

    Transaction {
        hash,
        ledger_version: LEDGER_VERSION,
        kind: Kind::ClaimRewards(Claim {
            kind,
            owner: UserAddress::from(claim.owner.clone()).0 .0,
            value: claim.value,
        }),
        ttl: None,
        contract_actions: vec![],
        unshielded_inputs: vec![],
        unshielded_outputs: vec![],
        shielded_offers: vec![],
        dust_actions: DustActions::default(),
        contract_events: ContractEvents::Read(vec![]),
    }
}

fn standard_transaction(hash: [u8; 32], standard: &Standard) -> Result<Transaction, String> {
    let mut ttl: Option<u64> = None;
    let mut actions = Actions::default();
    let mut unshielded_inputs = vec![];
    let mut unshielded_outputs = vec![];
    let mut dust_actions = DustActions::default();

    let mut intents: Vec<_> = standard.intents().collect();
    intents.sort_by_key(|(segment, _)| *segment);

    for (segment, intent) in &intents {
        let segment = *segment;

        let intent_ttl = intent.ttl.to_secs();
        ttl = Some(ttl.map_or(intent_ttl, |earliest| earliest.min(intent_ttl)));

        let offers = [
            (Part::Guaranteed, &intent.guaranteed_unshielded_offer),
            (Part::Fallible, &intent.fallible_unshielded_offer),
        ];

        for (part, offer) in offers {
            if let Some(offer) = offer {
                unshielded(
                    segment,
                    part,
                    offer,
                    &mut unshielded_inputs,
                    &mut unshielded_outputs,
                );
            }
        }

        for action in intent.actions.iter_deref() {
            actions.push(segment, action)?;
        }

        if let Some(dust) = &intent.dust_actions {
            dust_actions.spends = dust_actions
                .spends
                .checked_add(count(dust.spends.len())?)
                .ok_or("its Dust spends are too many to count")?;
            dust_actions.registrations = dust_actions
                .registrations
                .checked_add(count(dust.registrations.len())?)
                .ok_or("its Dust registrations are too many to count")?;

            for spend in dust.spends.iter_deref() {
                dust_actions.fee_offered_by_spends = dust_actions
                    .fee_offered_by_spends
                    .checked_add(spend.v_fee)
                    .ok_or("the fees its Dust spends offer add up past 2^128")?;
            }

            for registration in dust.registrations.iter_deref() {
                dust_actions.fee_allowed_from_registrations = dust_actions
                    .fee_allowed_from_registrations
                    .checked_add(registration.allow_fee_payment)
                    .ok_or("the fees its Dust registrations allow add up past 2^128")?;
            }
        }
    }

    // A coin is named only by the intent that made it and its output number,
    // so two inputs with the same name cannot be told apart when settlement
    // decides which part took effect.
    let mut spent = BTreeSet::new();
    for input in &unshielded_inputs {
        if !spent.insert((input.intent_hash, input.output_no)) {
            return Err(format!(
                "it spends the coin with intent hash {} and output number {} more than once",
                hex::encode(input.intent_hash),
                input.output_no
            ));
        }
    }

    let mut shielded_offers = vec![];

    if let Some(offer) = &standard.guaranteed_coins {
        shielded_offers.push(shielded_offer(0, Part::Guaranteed, offer)?);
    }

    let mut fallible = standard
        .fallible_coins
        .iter()
        .map(|entry| {
            let (segment, offer) = &*entry;
            shielded_offer(**segment, Part::Fallible, offer)
        })
        .collect::<Result<Vec<_>, _>>()?;
    fallible.sort_by_key(|offer| offer.segment);
    shielded_offers.extend(fallible);

    let contract_events = contract_events(&mut actions)?;

    Ok(Transaction {
        hash,
        ledger_version: LEDGER_VERSION,
        kind: Kind::Standard,
        ttl,
        contract_actions: actions.read,
        unshielded_inputs,
        unshielded_outputs,
        shielded_offers,
        dust_actions,
        contract_events,
    })
}

/// How many shielded coins `offer`, at `segment` and in `part`, touches.
fn shielded_offer(segment: u16, part: Part, offer: &CoinOffer) -> Result<ShieldedOffer, String> {
    Ok(ShieldedOffer {
        segment,
        part,
        inputs: count(offer.inputs.len())?,
        outputs: count(offer.outputs.len())?,
        transients: count(offer.transient.len())?,
    })
}

fn unshielded(
    segment: u16,
    part: Part,
    offer: &Offer,
    inputs: &mut Vec<UnshieldedInput>,
    outputs: &mut Vec<UnshieldedOutput>,
) {
    for spend in offer.inputs.iter_deref() {
        inputs.push(UnshieldedInput {
            segment,
            part,
            owner: UserAddress::from(spend.owner.clone()).0 .0,
            token_type: spend.type_.0 .0,
            value: spend.value,
            intent_hash: spend.intent_hash.0 .0,
            output_no: spend.output_no,
        });
    }

    for output in offer.outputs.iter_deref() {
        outputs.push(UnshieldedOutput {
            segment,
            part,
            owner: output.owner.0 .0,
            token_type: output.type_.0 .0,
            value: output.value,
        });
    }
}

/// The contract actions of a transaction, as they are read.
struct Actions {
    read: Vec<ContractAction>,
    /// The calls among them, each with its position in `read`.
    calls: Vec<(usize, Call)>,
    /// How many more bytes of entry point names the record may copy. Within
    /// [`MAX_ITEMS`] calls, one long name repeated could still make a large
    /// record, and the names of a transaction's distinct calls fit in it.
    name_bytes_left: usize,
    /// How many more bytes may be hashed to make the addresses of the
    /// deployments: see [`MAX_HASHED_BYTES`].
    hash_bytes_left: usize,
}

impl Default for Actions {
    fn default() -> Self {
        Self {
            read: vec![],
            calls: vec![],
            name_bytes_left: MAX_TRANSACTION_SIZE,
            hash_bytes_left: MAX_HASHED_BYTES,
        }
    }
}

impl Actions {
    /// Reads `action`, of the intent at `segment`.
    fn push(
        &mut self,
        segment: u16,
        action: &LedgerAction<ProofMarker, DefaultDB>,
    ) -> Result<(), String> {
        let action = match action {
            LedgerAction::Call(call) => {
                let name: &[u8] = call.entry_point.as_ref();
                self.name_bytes_left =
                    self.name_bytes_left
                        .checked_sub(name.len())
                        .ok_or_else(|| {
                            format!(
                                "its entry point names take more than {MAX_TRANSACTION_SIZE} bytes"
                            )
                        })?;

                let [guaranteed, fallible] = transcripts(call);
                let parts = [
                    (Part::Guaranteed, guaranteed.is_some()),
                    (Part::Fallible, fallible.is_some()),
                ];
                self.calls.push((self.read.len(), call.clone()));

                ContractAction {
                    segment,
                    parts: parts
                        .into_iter()
                        .filter_map(|(part, runs)| runs.then_some(part))
                        .collect(),
                    kind: ActionKind::Call,
                    contract: call.address.0 .0,
                    entry_point: entry_point_name(name),
                    unreadable_logs: Some(0),
                }
            }
            LedgerAction::Deploy(deploy) => ContractAction {
                segment,
                parts: vec![Part::Fallible],
                kind: ActionKind::Deploy,
                contract: self.address(deploy)?,
                entry_point: None,
                unreadable_logs: Some(0),
            },
            LedgerAction::Maintain(update) => ContractAction {
                segment,
                parts: vec![Part::Fallible],
                kind: ActionKind::Maintain,
                contract: update.address.0 .0,
                entry_point: None,
                unreadable_logs: Some(0),
            },
        };

        self.read.push(action);

        Ok(())
    }

    /// The address of the contract `deploy` deploys, as the ledger makes
    /// it: the SHA-256 of the deployment, tag included. The deployment is
    /// written out in full to be hashed, its whole initial state with it, so
    /// the bytes are taken from what is left to hash.
    fn address(&mut self, deploy: &ContractDeploy<DefaultDB>) -> Result<[u8; 32], String> {
        let mut hasher = BoundedHasher {
            hasher: PersistentHashWriter::new(),
            left: &mut self.hash_bytes_left,
        };

        tagged_serialize(deploy, &mut hasher).map_err(|_| {
            format!("its deployments take more than {MAX_HASHED_BYTES} bytes to hash")
        })?;

        Ok(hasher.hasher.finalize().0)
    }
}

/// The transcripts `call` runs: in its guaranteed part, and in its
/// fallible part.
fn transcripts(call: &Call) -> [Option<&Program>; 2] {
    [&call.guaranteed_transcript, &call.fallible_transcript]
        .map(|transcript| transcript.as_ref().map(|transcript| &transcript.program))
}

/// Why the calls of a transaction gave no readable events.
enum EventReadError {
    /// The events are not read, and the transaction is still read without
    /// them: the reader's existing budgets.
    Refused(String),
    /// The transaction is malformed: its emitted records would exceed the
    /// explicit event caps.
    Malformed(String),
}

/// What the calls of `actions` log, as [`LOGGED`] reads it. Each `log`
/// that gives no event is counted on its call. Events that are not read
/// leave every call's count `None`. A Ledger 8 transaction reads no events
/// and leaves every count `None`. A transaction whose emitted records would
/// exceed [`MAX_CONTRACT_EVENTS`] or [`MAX_CONTRACT_EVENT_BYTES`] is an
/// error.
fn contract_events(actions: &mut Actions) -> Result<ContractEvents, String> {
    if LEDGER_VERSION < 9 {
        actions
            .read
            .iter_mut()
            .for_each(|action| action.unreadable_logs = None);
        return Ok(ContractEvents::Read(vec![]));
    }

    match read_events(actions, LOGGED) {
        Ok((events, counts)) => {
            for (position, count) in counts {
                actions.read[position].unreadable_logs = Some(count);
            }
            Ok(ContractEvents::Read(events))
        }
        Err(EventReadError::Refused(why)) => {
            actions
                .read
                .iter_mut()
                .for_each(|action| action.unreadable_logs = None);
            Ok(ContractEvents::Refused(why))
        }
        Err(EventReadError::Malformed(why)) => {
            actions
                .read
                .iter_mut()
                .for_each(|action| action.unreadable_logs = None);
            Err(why)
        }
    }
}

/// The events the calls of `actions` log, in the order the chain runs them:
/// the guaranteed parts' first, then the fallible parts', each in the order
/// of the calls, with the number of `log` operations of each call, by its
/// position, that gave no event. Or why they are not read: the transcripts
/// hold more than [`MAX_TRANSCRIPT_OPS`] operations, counted from their
/// lengths before any is walked, log more than [`MAX_LOGGED_BYTES`], or
/// their events name entry points of more than [`MAX_TRANSACTION_SIZE`] in
/// all. Or malformed when the emitted records would exceed
/// [`MAX_CONTRACT_EVENTS`] or [`MAX_CONTRACT_EVENT_BYTES`].
///
/// A value logged many times over is held once in the transaction, as one
/// `push` operation, so it is read once. An event names its call, not the
/// call's entry point, so it holds no copy of the name; but each event's
/// record is written with it, so the names the events would be written
/// with are bounded too, and the count and estimated serialized size of the
/// records are capped before they accumulate.
#[allow(clippy::type_complexity)]
fn read_events(
    actions: &Actions,
    logged: fn(&Value) -> Log,
) -> Result<(Vec<ContractEvent>, BTreeMap<usize, u32>), EventReadError> {
    let ops = actions
        .calls
        .iter()
        .flat_map(|(_, call)| transcripts(call))
        .flatten()
        .fold(0usize, |ops, program| ops.saturating_add(program.len()));

    if ops > MAX_TRANSCRIPT_OPS {
        return Err(EventReadError::Refused(format!(
            "its contract calls' transcripts hold {ops} operations, more than the \
             {MAX_TRANSCRIPT_OPS} Oura reads"
        )));
    }

    let mut events = vec![];
    let mut event_bytes = 0usize;
    let mut counts: BTreeMap<usize, u32> = BTreeMap::new();
    let mut bytes_left = MAX_LOGGED_BYTES;
    let mut named_left = MAX_TRANSACTION_SIZE;
    let mut read: BTreeMap<Key, Log> = BTreeMap::new();

    for (at, part) in [Part::Guaranteed, Part::Fallible].into_iter().enumerate() {
        for (position, call) in &actions.calls {
            let Some(program) = transcripts(call)[at] else {
                continue;
            };
            let action = u32::try_from(*position)
                .map_err(|_| EventReadError::Refused("too many contract actions".to_string()))?;
            let named = actions.read[*position]
                .entry_point
                .as_ref()
                .map_or(0, String::len);
            let count = counts.entry(*position).or_default();

            for pushed in logs(program) {
                let Some((key, value)) = pushed else {
                    *count = count.saturating_add(1);
                    continue;
                };

                let log = read.entry(key).or_insert_with(|| logged(&value));

                bytes_left = bytes_left.checked_sub(log.size).ok_or_else(|| {
                    EventReadError::Refused(format!(
                        "the values its contract calls log take more than the \
                         {MAX_LOGGED_BYTES} bytes Oura reads"
                    ))
                })?;

                match &log.logged {
                    Logged::Event {
                        version,
                        event_type,
                        data,
                    } => {
                        named_left = named_left.checked_sub(named).ok_or_else(|| {
                            EventReadError::Refused(format!(
                                "its events name entry points of more than \
                                 {MAX_TRANSACTION_SIZE} bytes in all"
                            ))
                        })?;

                        if events.len() >= MAX_CONTRACT_EVENTS {
                            return Err(EventReadError::Malformed(format!(
                                "it emits more than {MAX_CONTRACT_EVENTS} contract events"
                            )));
                        }

                        event_bytes = event_bytes
                            .checked_add(contract_event_record_bytes(data.len(), named))
                            .ok_or_else(|| {
                                EventReadError::Malformed(format!(
                                    "its contract-event records would take more than the \
                                     {MAX_CONTRACT_EVENT_BYTES} bytes Oura emits"
                                ))
                            })?;
                        if event_bytes > MAX_CONTRACT_EVENT_BYTES {
                            return Err(EventReadError::Malformed(format!(
                                "its contract-event records would take more than the \
                                 {MAX_CONTRACT_EVENT_BYTES} bytes Oura emits"
                            )));
                        }

                        events.push(ContractEvent {
                            action,
                            part,
                            version: *version,
                            event_type: *event_type,
                            data: data.clone(),
                        });
                    }
                    Logged::NotBytes => *count = count.saturating_add(1),
                    Logged::Nothing => {}
                }
            }
        }
    }

    Ok((events, counts))
}

/// Each `log` of `program`, in order: the value it logs, with the key of
/// the `push` that pushes it, or `None` when its value cannot be read
/// without running the program.
///
/// A `log` logs the value on top of the VM's stack. The value can be read
/// when the operation right before the `log` pushes it, and surely runs: no
/// `branch` or `jmp` before it may skip it, or land on the `log` without it.
/// A `branch` or `jmp` skips the operations after it, as many as it says,
/// so an operation surely runs when none before it reaches past it.
fn logs(program: &Program) -> impl Iterator<Item = Option<(Key, Value)>> + '_ {
    // The furthest operation a `branch` or `jmp` met so far may skip.
    let mut reach: Option<u64> = None;
    let mut pushed = None;

    program.iter().enumerate().filter_map(move |(at, op)| {
        let at = at as u64;
        let log = matches!(*op, Op::Log).then(|| pushed.take());

        if let Op::Branch { skip } | Op::Jmp { skip } = *op {
            let end = at + u64::from(skip);
            reach = Some(reach.map_or(end, |reach| reach.max(end)));
        }

        let surely_runs = reach.is_none_or(|reach| at > reach);
        pushed = match &*op {
            Op::Push { value, .. } if surely_runs => Some((op.hash(), value.clone())),
            _ => None,
        };

        log
    })
}

/// Hashes what is written to it, up to the bytes `left`, and fails past
/// them.
struct BoundedHasher<'a> {
    hasher: PersistentHashWriter,
    left: &'a mut usize,
}

impl io::Write for BoundedHasher<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        *self.left = self
            .left
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("too many bytes to hash"))?;

        io::Write::write(&mut self.hasher, bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
