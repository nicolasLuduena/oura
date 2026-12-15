//! Keeps only the Midnight records a rule selects, and drops the rest.
//!
//! The rule has up to three parts, each a list, and a record is kept when it
//! passes every part that is set. It passes a part when it matches one entry
//! of its list:
//!
//! - `kinds`: the record is a block (raw or parsed), a transaction (raw or
//!   read) or a contract event of a kind listed;
//! - `contracts`: the record is a transaction one of whose contract actions
//!   calls, deploys or maintains a contract listed, or a contract event one
//!   of them emitted. A transaction that could not be read passes: its
//!   actions are not known, and it may act on the contract. Any other record
//!   fails;
//! - `events`: the record is a contract event whose type or name is listed.
//!   Any other record fails.
//!
//! An `undo` is selected as the `apply` it undoes, as both carry the same
//! record. Resets always pass, and so do the runtime metadata record, which
//! `ParseBlock` needs, and records the filter does not read: those of
//! another chain, and JSON.
//!
//! The filter reads only the record it is given. A rule on contracts or
//! events needs records `ParseTransaction` made, and a rule on transactions
//! needs `SplitBlock` before it, so in the wrong place the filter drops
//! every record. It cannot see the filters around it, but each record says
//! how far it has been read: a record read to a step the rule keeps nothing
//! of shows the filter is out of place, and the first one logs a warning
//! that says where it belongs. This diagnosis and the one-time warning are
//! deliberate: they make a misplaced filter visible instead of silently
//! dropping every record.
//!
//! Settings are checked when the daemon loads: at least one of `kinds`,
//! `contracts` and `events` must be set, no set list may be empty, each
//! contract must be a 32-byte address in hex (with or without `0x`, in
//! either case), each `events` entry must be non-empty, at most
//! [`ContractEvent::NAME_SIZE`] bytes long and free of control characters,
//! and no kind in `kinds` may be ruled out by `contracts` or `events`.
//! An event entry is matched exactly against an event's type name or its
//! `Misc` version 1 name: spaces are part of the name and are allowed
//! anywhere, while control characters never occur in a name that
//! [`ContractEvent::name`] gives, so an entry with one can never match.

use std::collections::BTreeSet;

use gasket::framework::*;
use serde::Deserialize;
use tracing::warn;

use crate::framework::*;
use crate::midnight::ledger::ContractEvent;

/// A kind of Midnight record, as `kinds` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Block,
    Transaction,
    ContractEvent,
}

impl Kind {
    /// The kind's name, as `kinds` writes it.
    fn name(self) -> &'static str {
        match self {
            Kind::Block => "block",
            Kind::Transaction => "transaction",
            Kind::ContractEvent => "contract_event",
        }
    }
}

/// How far along a Midnight pipeline a record is: Midnight's filters make
/// each form from the one before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// A raw block, as the source sends it.
    RawBlock,
    /// A parsed block, which `ParseBlock` makes.
    ParsedBlock,
    /// A raw transaction, which `SplitBlock` makes.
    RawTransaction,
    /// A transaction or a contract event, which `ParseTransaction` makes.
    Read,
}

impl Step {
    /// The filters that must come before the filter for it to get records
    /// of this step, in order.
    ///
    /// Only the steps after a block are possible answers here: a rule's
    /// `steps` always holds `RawBlock` and `ParsedBlock` together, so the
    /// first kept step at or after a dropped record's step can never be a
    /// block step (see [`Rule::misplaced`]).
    fn needs(self) -> &'static str {
        match self {
            Step::RawTransaction => "ParseBlock and SplitBlock must come before it, in that order",
            Step::Read => {
                "ParseBlock, SplitBlock and ParseTransaction must come before it, in that order"
            }
            Step::RawBlock | Step::ParsedBlock => {
                unreachable!("a rule keeps both block steps together, so neither is a hint")
            }
        }
    }
}

/// What the filter selects. See the module's documentation.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Settings")]
struct Rule {
    /// The kinds of record to keep, or `None` for any kind.
    kinds: Option<Vec<Kind>>,
    /// The contracts whose transactions and contract events to keep.
    contracts: Option<Vec<[u8; 32]>>,
    /// The types or names of the contract events to keep.
    events: Option<Vec<String>>,
    /// The steps of the records the rule can keep.
    steps: BTreeSet<Step>,
}

/// What the filter does with an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Keep,
    Drop,
    /// Drop, and the filter is out of place: the record has been read to a
    /// step the rule keeps nothing of. Says where the filter belongs.
    Misplaced(&'static str),
}

/// What the filter does with `event`, under `rule`.
fn judge(rule: &Rule, event: &ChainEvent) -> Verdict {
    let record = match event {
        ChainEvent::Apply(_, record) | ChainEvent::Undo(_, record) => record,
        ChainEvent::Reset(_) => return Verdict::Keep,
    };

    match record {
        Record::Midnight(record) => rule.judge(record),
        _ => Verdict::Keep,
    }
}

/// Whether `kinds` keeps records of `kind`.
fn keeps_kind(kinds: &Option<Vec<Kind>>, kind: Kind) -> bool {
    kinds.as_ref().is_none_or(|kinds| kinds.contains(&kind))
}

impl Rule {
    /// Where the filter belongs, when it gets a record at `step`, which the
    /// rule keeps nothing of: the filters that make the first step after it
    /// that the rule keeps something of, or, when there is none, before the
    /// filter that made the record.
    fn misplaced(&self, step: Step) -> Option<&'static str> {
        if self.steps.contains(&step) {
            return None;
        }

        match self.steps.range(step..).next() {
            Some(kept) => Some(kept.needs()),
            None => Some("it keeps only blocks, so it must come before SplitBlock"),
        }
    }

    fn judge(&self, record: &midnight::Record) -> Verdict {
        let (kind, step) = match record {
            midnight::Record::Metadata(_) => return Verdict::Keep,
            midnight::Record::RawBlock(_) => (Kind::Block, Step::RawBlock),
            midnight::Record::ParsedBlock(_) => (Kind::Block, Step::ParsedBlock),
            midnight::Record::RawTransaction(_) => (Kind::Transaction, Step::RawTransaction),
            midnight::Record::UnreadableTransaction(_) => (Kind::Transaction, Step::RawTransaction),
            midnight::Record::Transaction(_) => (Kind::Transaction, Step::Read),
            midnight::Record::SystemTransaction(_) => (Kind::Transaction, Step::Read),
            midnight::Record::ContractEvent(_) => (Kind::ContractEvent, Step::Read),
        };

        let keep = keeps_kind(&self.kinds, kind)
            && self
                .contracts
                .as_ref()
                .is_none_or(|contracts| acts_on(record, contracts))
            && self
                .events
                .as_ref()
                .is_none_or(|events| is_one_of(record, events));

        match (keep, self.misplaced(step)) {
            (true, _) => Verdict::Keep,
            (false, Some(hint)) => Verdict::Misplaced(hint),
            (false, None) => Verdict::Drop,
        }
    }
}

/// Whether `record` may act on one of `contracts`: a transaction one of
/// whose contract actions names one of them, or one that could not be read,
/// whose actions are not known; or a contract event one of them emitted.
fn acts_on(record: &midnight::Record, contracts: &[[u8; 32]]) -> bool {
    match record {
        midnight::Record::Transaction(tx) => match &tx.details {
            Ok(details) => details
                .contract_actions
                .iter()
                .any(|action| contracts.contains(&action.contract)),
            Err(_) => true,
        },
        // `SplitBlock` could not read the extrinsic or its transaction
        // argument, so its kind and actions are not known, and it may act on
        // the contract.
        midnight::Record::UnreadableTransaction(_) => true,
        midnight::Record::ContractEvent(event) => event
            .action()
            .is_some_and(|action| contracts.contains(&action.contract)),
        _ => false,
    }
}

/// Whether `record` is a contract event whose type or name is one of
/// `events`.
fn is_one_of(record: &midnight::Record, events: &[String]) -> bool {
    let midnight::Record::ContractEvent(record) = record else {
        return false;
    };
    let event = record.event();

    events
        .iter()
        .any(|wanted| wanted == event.event_type.name() || Some(wanted.as_str()) == event.name())
}

/// The settings of the filter, as `[[filters]]` writes them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    kinds: Option<Vec<Kind>>,
    contracts: Option<Vec<String>>,
    events: Option<Vec<String>>,
}

impl Settings {
    /// The list other than `kinds` that rules out records of `kind`, and
    /// what that list keeps, if one does.
    fn ruled_out(&self, kind: Kind) -> Option<(&'static str, &'static str)> {
        match kind {
            Kind::Block if self.contracts.is_some() => {
                Some(("contracts", "transactions and contract events"))
            }
            Kind::Block | Kind::Transaction if self.events.is_some() => {
                Some(("events", "contract events"))
            }
            _ => None,
        }
    }

    /// The steps of the records a rule of these settings can keep: those of
    /// the kinds it keeps that the other lists do not rule out.
    fn steps(&self) -> BTreeSet<Step> {
        let keeps = |kind| keeps_kind(&self.kinds, kind) && self.ruled_out(kind).is_none();
        let mut steps = BTreeSet::new();

        if keeps(Kind::Block) {
            steps.extend([Step::RawBlock, Step::ParsedBlock]);
        }
        if keeps(Kind::Transaction) {
            // A raw transaction has no contract actions to match yet.
            if self.contracts.is_none() {
                steps.insert(Step::RawTransaction);
            }
            steps.insert(Step::Read);
        }
        if keeps(Kind::ContractEvent) {
            steps.insert(Step::Read);
        }

        steps
    }
}

/// The address of a contract, as a user pastes it: 32 bytes in hex, as a
/// record's `contract` writes it, with or without `0x`, in either case.
fn contract_address(text: &str) -> Result<[u8; 32], String> {
    let hex = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .unwrap_or(text);

    hex::decode(hex)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| {
            format!(
                "`{text}` in `contracts` is not a Midnight contract address: expected 32 bytes \
                 in hex"
            )
        })
}

/// Refuses an entry of `events` that no event's type or name can be.
fn event_entry(entry: &str) -> Result<(), String> {
    if entry.is_empty() {
        return Err(
            "\"\" in `events` is empty, and no event's type or name is, so it can never match"
                .into(),
        );
    }

    if entry.chars().any(char::is_control) {
        return Err(format!(
            "{entry:?} in `events` contains a control character, which no event's type or name \
             has, so it can never match"
        ));
    }

    if entry.len() > ContractEvent::NAME_SIZE {
        return Err(format!(
            "{entry:?} in `events` is {} bytes long, and an event's type or name is {} bytes at \
             most, so it can never match",
            entry.len(),
            ContractEvent::NAME_SIZE
        ));
    }

    Ok(())
}

/// Refuses a list that is set and empty, which would keep nothing.
fn not_empty<T>(key: &str, list: &Option<Vec<T>>) -> Result<(), String> {
    match list {
        Some(list) if list.is_empty() => Err(format!(
            "`{key}` is empty, so the Select filter would keep nothing: list at least one, or \
             leave `{key}` out"
        )),
        _ => Ok(()),
    }
}

/// The checks the settings get when `daemon.toml` loads: one list at least
/// is set, each list set has an entry, each contract is an address, each
/// entry of `events` can match some event, and each kind listed can be kept
/// under the other lists.
impl TryFrom<Settings> for Rule {
    type Error = String;

    fn try_from(settings: Settings) -> Result<Self, Self::Error> {
        if settings.kinds.is_none() && settings.contracts.is_none() && settings.events.is_none() {
            return Err(
                "the Midnight Select filter needs one rule at least: kinds, contracts or events"
                    .into(),
            );
        }

        not_empty("kinds", &settings.kinds)?;
        not_empty("contracts", &settings.contracts)?;
        not_empty("events", &settings.events)?;

        for entry in settings.events.iter().flatten() {
            event_entry(entry)?;
        }

        for &kind in settings.kinds.iter().flatten() {
            if let Some((list, keeps)) = settings.ruled_out(kind) {
                let kind = kind.name();
                return Err(format!(
                    "`{kind}` in `kinds` can never be kept: `{list}` keeps only {keeps}, so the \
                     Select filter would drop every {kind}. Leave `{kind}` out of `kinds`"
                ));
            }
        }

        let steps = settings.steps();
        let contracts = settings
            .contracts
            .map(|all| all.iter().map(|text| contract_address(text)).collect())
            .transpose()?;

        Ok(Rule {
            kinds: settings.kinds,
            contracts,
            events: settings.events,
            steps,
        })
    }
}

/// The Midnight `Select` filter, as `[[filters]]` sets it.
#[derive(Deserialize)]
#[serde(transparent)]
pub struct Config {
    rule: Rule,
}

impl Config {
    pub fn bootstrapper(self, _ctx: &Context) -> Result<Stage, Error> {
        Ok(Stage {
            rule: self.rule,
            input: Default::default(),
            output: Default::default(),
            ops_count: Default::default(),
        })
    }
}

#[derive(Stage)]
#[stage(
    name = "filter-midnight-select",
    unit = "ChainEvent",
    worker = "Worker"
)]
pub struct Stage {
    rule: Rule,

    pub input: FilterInputPort,
    pub output: FilterOutputPort,

    #[metric]
    ops_count: gasket::metrics::Counter,
}

pub struct Worker {
    /// Whether the worker has warned that the filter is out of place. It
    /// warns once.
    warned: bool,
}

impl From<&Stage> for Worker {
    fn from(_: &Stage) -> Self {
        Self { warned: false }
    }
}

gasket::impl_splitter!(|worker: Worker, stage: Stage, unit: ChainEvent| => {
    let verdict = judge(&stage.rule, unit);

    if let Verdict::Misplaced(hint) = verdict {
        if !worker.warned {
            warn!(
                "the Midnight Select filter gets records it can never keep where it is, so it \
                 drops every one: {hint}"
            );
            worker.warned = true;
        }
    }

    stage.ops_count.inc(1);

    match verdict {
        Verdict::Keep => Some(unit.clone()),
        Verdict::Drop | Verdict::Misplaced(_) => None,
    }
});

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::framework::midnight::{
        ledger, outcome, Block, ExtrinsicEvents, Header, RawBlock, RawTransaction, RuntimeMetadata,
        SystemTransaction, Transaction, TransactionKind, UnreadableTransaction,
    };

    fn point() -> Point {
        Point::Specific(7, vec![1; 32])
    }

    fn rule(settings: serde_json::Value) -> Rule {
        serde_json::from_value::<Config>(settings).unwrap().rule
    }

    /// Why the settings `settings` are refused.
    fn refused(settings: serde_json::Value) -> String {
        match serde_json::from_value::<Config>(settings) {
            Ok(config) => panic!("expected the settings to be refused, got {:?}", config.rule),
            Err(error) => error.to_string(),
        }
    }

    fn raw_block() -> midnight::Record {
        midnight::Record::RawBlock(RawBlock {
            runtime_version: 1,
            bytes: vec![],
            events: vec![0],
        })
    }

    fn parsed_block() -> midnight::Record {
        midnight::Record::ParsedBlock(Block {
            header: Header {
                height: 7,
                hash: [1; 32],
                parent_hash: [0; 32],
                state_root: [0; 32],
                extrinsics_root: [0; 32],
                runtime_version: 1,
            },
            extrinsics: vec![],
            events: Ok(vec![]),
        })
    }

    fn raw_transaction() -> midnight::Record {
        midnight::Record::RawTransaction(RawTransaction {
            extrinsic: 2,
            kind: TransactionKind::Regular,
            block_time: None,
            bytes: vec![],
            events: ExtrinsicEvents::Read(vec![]),
        })
    }

    fn system_transaction() -> midnight::Record {
        let bytes = vec![];
        let settled = outcome::settle_system(&bytes, Err("not settled"));

        midnight::Record::SystemTransaction(SystemTransaction {
            extrinsic: 2,
            block_time: None,
            details: Ok(Arc::new(ledger::SystemTransaction {
                ledger_version: 9,
                variant: "unlock_to_treasury".into(),
            })),
            bytes,
            outcome: settled,
        })
    }

    fn unreadable_split_transaction() -> midnight::Record {
        midnight::Record::UnreadableTransaction(UnreadableTransaction {
            extrinsic: 2,
            kind: Some(TransactionKind::Regular),
            block_time: None,
            error: "the midnight_tx argument is not hex-encoded bytes".into(),
            events: ExtrinsicEvents::Read(vec![]),
        })
    }

    /// A contract action of `kind` on the contract `[byte; 32]`.
    fn action(kind: ledger::ActionKind, byte: u8) -> ledger::ContractAction {
        ledger::ContractAction {
            segment: 1,
            parts: vec![ledger::Part::Guaranteed],
            kind,
            contract: [byte; 32],
            entry_point: None,
            unreadable_logs: Some(0),
        }
    }

    /// A Misc event of version 1 named `name`, logged by the contract action
    /// at `action`.
    fn named(action: u32, name: &str) -> ledger::ContractEvent {
        ledger::ContractEvent {
            action,
            part: ledger::Part::Guaranteed,
            version: 1,
            event_type: ledger::EventType::Misc,
            data: name.as_bytes().to_vec(),
        }
    }

    /// A transaction that takes `actions` and whose calls log `events`.
    fn transaction(
        actions: Vec<ledger::ContractAction>,
        events: Vec<ledger::ContractEvent>,
    ) -> Transaction {
        let details = ledger::Transaction {
            hash: [9; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: None,
            contract_actions: actions,
            unshielded_inputs: vec![],
            unshielded_outputs: vec![],
            shielded_offers: vec![],
            dust_actions: Default::default(),
            contract_events: ledger::ContractEvents::Read(events),
        };

        Transaction {
            extrinsic: 2,
            block_time: None,
            outcome: outcome::settle(Some(&details), Err("not settled")),
            details: Ok(Arc::new(details)),
            bytes: vec![],
        }
    }

    /// The transaction record of `tx`, then a record for each of its
    /// contract events.
    fn records(tx: Transaction) -> Vec<midnight::Record> {
        let events = tx.contract_events();

        std::iter::once(midnight::Record::Transaction(tx))
            .chain(events.into_iter().map(midnight::Record::ContractEvent))
            .collect()
    }

    /// One record of each kind and form: a raw block, a parsed block, a raw
    /// transaction, an unreadable split transaction, a system transaction, a
    /// transaction that calls the contract `[5; 32]`, and the event its call
    /// logs.
    fn one_of_each() -> Vec<midnight::Record> {
        let mut all = vec![
            raw_block(),
            parsed_block(),
            raw_transaction(),
            unreadable_split_transaction(),
            system_transaction(),
        ];
        all.extend(records(transaction(
            vec![action(ledger::ActionKind::Call, 5)],
            vec![named(0, "Transfer")],
        )));
        all
    }

    /// A short name for `record`'s form.
    fn form(record: &midnight::Record) -> &'static str {
        match record {
            midnight::Record::RawBlock(_) => "raw block",
            midnight::Record::Metadata(_) => "metadata",
            midnight::Record::ParsedBlock(_) => "parsed block",
            midnight::Record::RawTransaction(_) => "raw transaction",
            midnight::Record::UnreadableTransaction(_) => "unreadable transaction",
            midnight::Record::Transaction(_) => "transaction",
            midnight::Record::SystemTransaction(_) => "system transaction",
            midnight::Record::ContractEvent(_) => "contract event",
        }
    }

    /// Whether `rule` keeps `record`, applied.
    fn keeps(rule: &Rule, record: &midnight::Record) -> bool {
        judge(rule, &ChainEvent::Apply(point(), record.clone().into())) == Verdict::Keep
    }

    /// The forms of the records of `records` that `rule` keeps, applied.
    fn kept(rule: &Rule, records: Vec<midnight::Record>) -> Vec<&'static str> {
        records
            .iter()
            .filter(|record| keeps(rule, record))
            .map(form)
            .collect()
    }

    #[test]
    fn selecting_by_kind_keeps_only_those_kinds_in_every_form() {
        let blocks = rule(serde_json::json!({ "kinds": ["block"] }));
        assert_eq!(kept(&blocks, one_of_each()), ["raw block", "parsed block"]);

        let transactions = rule(serde_json::json!({ "kinds": ["transaction"] }));
        assert_eq!(
            kept(&transactions, one_of_each()),
            [
                "raw transaction",
                "unreadable transaction",
                "system transaction",
                "transaction"
            ]
        );

        let events = rule(serde_json::json!({ "kinds": ["contract_event"] }));
        assert_eq!(kept(&events, one_of_each()), ["contract event"]);

        let both = rule(serde_json::json!({ "kinds": ["transaction", "contract_event"] }));
        assert_eq!(
            kept(&both, one_of_each()),
            [
                "raw transaction",
                "unreadable transaction",
                "system transaction",
                "transaction",
                "contract event"
            ]
        );
    }

    #[test]
    fn a_system_transaction_is_a_transaction_and_never_a_contract_record() {
        let system = system_transaction();

        assert!(keeps(
            &rule(serde_json::json!({ "kinds": ["transaction"] })),
            &system
        ));
        assert!(!keeps(
            &rule(serde_json::json!({ "kinds": ["block"] })),
            &system
        ));
        assert!(!keeps(
            &rule(serde_json::json!({ "kinds": ["contract_event"] })),
            &system
        ));
        assert!(!keeps(
            &rule(serde_json::json!({ "contracts": [address(5)] })),
            &system
        ));
        assert!(!keeps(
            &rule(serde_json::json!({
                "kinds": ["transaction"],
                "contracts": [address(5)],
            })),
            &system
        ));
        assert!(!keeps(
            &rule(serde_json::json!({ "events": ["Transfer"] })),
            &system
        ));
    }

    /// The address of the contract `[byte; 32]`, in hex.
    fn address(byte: u8) -> String {
        hex::encode([byte; 32])
    }

    #[test]
    fn selecting_by_contract_keeps_the_transactions_that_call_deploy_or_maintain_it() {
        use ledger::ActionKind::{Call, Deploy, Maintain};

        let rule = rule(serde_json::json!({ "contracts": [address(5)] }));
        let taking = |actions| midnight::Record::Transaction(transaction(actions, vec![]));

        assert!(keeps(&rule, &taking(vec![action(Call, 5)])));
        assert!(keeps(&rule, &taking(vec![action(Deploy, 5)])));
        assert!(keeps(&rule, &taking(vec![action(Maintain, 5)])));
        assert!(keeps(
            &rule,
            &taking(vec![action(Call, 6), action(Maintain, 5)])
        ));

        assert!(!keeps(&rule, &taking(vec![action(Call, 6)])));
        assert!(!keeps(
            &rule,
            &taking(vec![action(Deploy, 6), action(Maintain, 7)])
        ));
        assert!(!keeps(&rule, &taking(vec![])));
    }

    /// The type and name of each contract event of `records` that `rule`
    /// keeps, and the form of any other record it keeps.
    fn kept_events(rule: &Rule, records: Vec<midnight::Record>) -> Vec<String> {
        records
            .iter()
            .filter(|record| keeps(rule, record))
            .map(|record| match record {
                midnight::Record::ContractEvent(event) => format!(
                    "{} {}",
                    event.event().event_type.name(),
                    event.event().name().unwrap_or("unnamed")
                ),
                other => form(other).to_string(),
            })
            .collect()
    }

    #[test]
    fn selecting_by_contract_keeps_the_events_it_emits_and_no_other() {
        use ledger::ActionKind::Call;

        let rule = rule(serde_json::json!({ "contracts": [address(5)] }));
        // A transaction that calls the contracts [6; 32] then [5; 32], each
        // of which emits an event.
        let tx = transaction(
            vec![action(Call, 6), action(Call, 5)],
            vec![named(0, "Six"), named(1, "Five")],
        );

        let mut all = vec![raw_block(), parsed_block(), raw_transaction()];
        all.extend(records(tx));

        assert_eq!(kept_events(&rule, all), ["transaction", "misc Five"]);
    }

    /// A transaction whose one call, to the contract `[5; 32]`, logs a Misc
    /// event named `Transfer`, a `paused` event, a Misc event of version 0
    /// whose data reads `Transfer` but which has no name, and a Misc event
    /// named `Paused`; then its records.
    fn varied_events() -> Vec<midnight::Record> {
        let typed = |event_type, version| ledger::ContractEvent {
            event_type,
            version,
            ..named(0, "Transfer")
        };

        records(transaction(
            vec![action(ledger::ActionKind::Call, 5)],
            vec![
                named(0, "Transfer"),
                typed(ledger::EventType::Paused, 1),
                typed(ledger::EventType::Misc, 0),
                named(0, "Paused"),
            ],
        ))
    }

    #[test]
    fn selecting_by_event_type_keeps_the_contract_events_of_that_type() {
        let paused = rule(serde_json::json!({ "events": ["paused"] }));
        assert_eq!(kept_events(&paused, varied_events()), ["paused unnamed"]);

        let misc = rule(serde_json::json!({ "events": ["misc"] }));
        assert_eq!(
            kept_events(&misc, varied_events()),
            ["misc Transfer", "misc unnamed", "misc Paused"]
        );
    }

    #[test]
    fn selecting_by_event_name_keeps_the_contract_events_of_that_name() {
        let transfer = rule(serde_json::json!({ "events": ["Transfer"] }));
        assert_eq!(kept_events(&transfer, varied_events()), ["misc Transfer"]);

        // A name is compared as it is written: `Paused` is a name, and not
        // the type `paused`.
        let named_paused = rule(serde_json::json!({ "events": ["Paused"] }));
        assert_eq!(kept_events(&named_paused, varied_events()), ["misc Paused"]);

        let either = rule(serde_json::json!({ "events": ["Transfer", "paused"] }));
        assert_eq!(
            kept_events(&either, varied_events()),
            ["misc Transfer", "paused unnamed"]
        );
    }

    #[test]
    fn selecting_one_event_of_one_contract_keeps_only_that_event() {
        use ledger::ActionKind::Call;

        let rule = rule(serde_json::json!({
            "contracts": [address(5)],
            "events": ["Transfer"],
        }));
        // The contracts [5; 32] and [6; 32] each emit a `Transfer` and a
        // `Mint`.
        let tx = transaction(
            vec![action(Call, 5), action(Call, 6)],
            vec![
                named(0, "Mint"),
                named(0, "Transfer"),
                named(1, "Transfer"),
                named(1, "Mint"),
            ],
        );

        let mut all = vec![raw_block(), parsed_block(), raw_transaction()];
        all.extend(records(tx));
        let kept: Vec<_> = all
            .into_iter()
            .filter(|record| keeps(&rule, record))
            .collect();

        let [midnight::Record::ContractEvent(event)] = kept.as_slice() else {
            panic!("expected one contract event, got {kept:?}");
        };
        assert_eq!(event.index(), 1);
        assert_eq!(event.event().name(), Some("Transfer"));
        assert_eq!(event.action().unwrap().contract, [5; 32]);
    }

    /// A transaction record whose bytes could not be read.
    fn unreadable() -> midnight::Record {
        midnight::Record::Transaction(Transaction {
            details: Err("the transaction is malformed".into()),
            outcome: outcome::settle(None, Err("not settled")),
            ..transaction(vec![], vec![])
        })
    }

    #[test]
    fn a_contract_rule_keeps_a_transaction_it_cannot_read_and_the_other_rules_judge_it_as_any() {
        let keeps_it = |record: &midnight::Record, settings| keeps(&rule(settings), record);

        for record in [unreadable(), unreadable_split_transaction()] {
            assert!(keeps_it(
                &record,
                serde_json::json!({ "contracts": [address(5)] })
            ));
            assert!(keeps_it(
                &record,
                serde_json::json!({
                    "contracts": [address(5)],
                    "kinds": ["transaction"],
                })
            ));
            assert!(keeps_it(
                &record,
                serde_json::json!({ "kinds": ["transaction"] })
            ));

            assert!(!keeps_it(
                &record,
                serde_json::json!({
                    "contracts": [address(5)],
                    "kinds": ["contract_event"],
                })
            ));
            assert!(!keeps_it(
                &record,
                serde_json::json!({
                    "contracts": [address(5)],
                    "events": ["Transfer"],
                })
            ));
        }
    }

    /// Settings of each rule, and of all three together.
    fn every_rule() -> Vec<Rule> {
        [
            serde_json::json!({ "kinds": ["transaction"] }),
            serde_json::json!({ "kinds": ["block"] }),
            serde_json::json!({ "contracts": [address(5)] }),
            serde_json::json!({ "events": ["Transfer"] }),
            serde_json::json!({
                "kinds": ["contract_event"],
                "contracts": [address(5)],
                "events": ["Transfer"],
            }),
        ]
        .into_iter()
        .map(rule)
        .collect()
    }

    #[test]
    fn an_undo_is_selected_as_the_apply_it_undoes() {
        let mut all = one_of_each();
        all.extend(varied_events());
        all.push(unreadable());

        for rule in every_rule() {
            for record in &all {
                let apply = judge(&rule, &ChainEvent::Apply(point(), record.clone().into()));
                let undo = judge(&rule, &ChainEvent::Undo(point(), record.clone().into()));

                assert_eq!(apply, undo, "{rule:?} on {}", form(record));
            }
        }
    }

    #[test]
    fn resets_the_metadata_and_records_of_other_chains_always_pass() {
        let metadata = midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: 1,
            bytes: vec![],
        });

        for rule in every_rule() {
            for event in [
                ChainEvent::Reset(point()),
                ChainEvent::Apply(point(), metadata.clone().into()),
                ChainEvent::Undo(point(), metadata.clone().into()),
                ChainEvent::Apply(point(), cardano::Record::CborTx(vec![1]).into()),
                ChainEvent::Apply(point(), Record::GenericJson(serde_json::json!({}))),
            ] {
                assert_eq!(judge(&rule, &event), Verdict::Keep, "{rule:?}: {event:?}");
            }
        }
    }

    /// The verdict of the rule of `settings` on `record`, applied.
    fn verdict(settings: serde_json::Value, record: midnight::Record) -> Verdict {
        judge(&rule(settings), &ChainEvent::Apply(point(), record.into()))
    }

    /// Asserts that `verdict` drops a record a filter out of place gets, and
    /// says to put `filter` before the filter or the filter before `filter`.
    fn assert_misplaced(verdict: Verdict, filter: &str) {
        match verdict {
            Verdict::Misplaced(hint) => assert!(hint.contains(filter), "{hint}"),
            other => panic!("expected a misplaced filter, got {other:?}"),
        }
    }

    #[test]
    fn a_record_read_less_far_than_any_the_rule_keeps_says_which_filter_is_missing() {
        let contract = || serde_json::json!({ "contracts": [address(5)] });
        let events = || serde_json::json!({ "events": ["Transfer"] });
        let transactions = || serde_json::json!({ "kinds": ["transaction"] });

        assert_misplaced(verdict(contract(), raw_transaction()), "ParseTransaction");
        assert_misplaced(verdict(contract(), parsed_block()), "SplitBlock");
        assert_misplaced(verdict(events(), raw_block()), "ParseBlock");
        assert_misplaced(verdict(transactions(), parsed_block()), "SplitBlock");
    }

    #[test]
    fn a_record_a_later_filter_makes_into_one_the_rule_keeps_is_misplaced_between_two_it_keeps() {
        // Between SplitBlock and ParseTransaction, a rule that keeps blocks
        // and contract events gets raw transactions, which ParseTransaction
        // would have made into contract events.
        let blocks_and_events = || serde_json::json!({ "kinds": ["block", "contract_event"] });

        assert_misplaced(
            verdict(blocks_and_events(), raw_transaction()),
            "ParseTransaction",
        );
    }

    #[test]
    fn the_hint_names_every_filter_that_must_come_before_in_order() {
        let contract = || serde_json::json!({ "contracts": [address(5)] });
        let events = || serde_json::json!({ "events": ["Transfer"] });
        let transactions = || serde_json::json!({ "kinds": ["transaction"] });
        let every =
            "ParseBlock, SplitBlock and ParseTransaction must come before it, in that order";

        for (settings, record, wanted) in [
            (contract(), raw_block(), every),
            (contract(), parsed_block(), every),
            (events(), raw_block(), every),
            (
                transactions(),
                raw_block(),
                "ParseBlock and SplitBlock must come before it, in that order",
            ),
        ] {
            match verdict(settings.clone(), record) {
                Verdict::Misplaced(hint) => assert_eq!(hint, wanted, "{settings}"),
                other => panic!("expected a misplaced filter, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_transaction_or_event_under_a_rule_that_keeps_only_blocks_says_it_comes_too_late() {
        let blocks = || serde_json::json!({ "kinds": ["block"] });
        let event = records(transaction(
            vec![action(ledger::ActionKind::Call, 5)],
            vec![named(0, "Transfer")],
        ))
        .pop()
        .unwrap();

        assert_misplaced(verdict(blocks(), raw_transaction()), "SplitBlock");
        assert_misplaced(verdict(blocks(), event), "SplitBlock");
    }

    #[test]
    fn a_record_the_rule_could_keep_in_its_place_is_only_dropped() {
        let transactions = || serde_json::json!({ "kinds": ["transaction"] });
        let contract = || serde_json::json!({ "contracts": [address(5)] });
        let elsewhere = records(transaction(
            vec![action(ledger::ActionKind::Call, 6)],
            vec![named(0, "Transfer")],
        ));

        // After ParseTransaction, a transaction rule gets contract events
        // too, and a contract rule gets the records of other contracts.
        assert_eq!(verdict(transactions(), elsewhere[1].clone()), Verdict::Drop);
        assert_eq!(verdict(contract(), elsewhere[0].clone()), Verdict::Drop);
        assert_eq!(verdict(contract(), elsewhere[1].clone()), Verdict::Drop);
    }

    #[test]
    fn a_contract_address_is_read_with_or_without_0x_in_either_case() {
        let tx = || {
            midnight::Record::Transaction(transaction(
                vec![action(ledger::ActionKind::Call, 0xab)],
                vec![],
            ))
        };

        for written in [
            "ab".repeat(32),
            "AB".repeat(32),
            format!("0x{}", "ab".repeat(32)),
            format!("0X{}", "Ab".repeat(32)),
        ] {
            let settings = serde_json::json!({ "contracts": [written] });

            assert_eq!(verdict(settings, tx()), Verdict::Keep, "{written}");
        }
    }

    #[test]
    fn a_contract_that_is_not_a_32_byte_address_is_refused() {
        for written in [
            "ab".repeat(31),
            "ab".repeat(33),
            "zz".repeat(32),
            format!("0x0x{}", "ab".repeat(32)),
            String::new(),
        ] {
            let error = refused(serde_json::json!({ "contracts": [written] }));

            assert!(error.contains(&format!("`{written}`")), "{error}");
            assert!(error.contains("32 bytes in hex"), "{error}");
        }
    }

    #[test]
    fn an_unknown_kind_is_refused_with_the_kinds() {
        let error = refused(serde_json::json!({ "kinds": ["blocks"] }));

        assert!(error.contains("blocks"), "{error}");
        for kind in ["`block`", "`transaction`", "`contract_event`"] {
            assert!(error.contains(kind), "{error}");
        }
    }

    #[test]
    fn an_unknown_key_is_refused_with_the_keys() {
        // Cardano's `Select` reads `predicate` and `skip_uncertain`.
        let error = refused(serde_json::json!({
            "predicate": "addr1",
            "skip_uncertain": true,
        }));

        assert!(error.contains("predicate"), "{error}");
        for key in ["`kinds`", "`contracts`", "`events`"] {
            assert!(error.contains(key), "{error}");
        }
    }

    #[test]
    fn settings_that_select_nothing_are_refused() {
        let error = refused(serde_json::json!({}));
        assert!(error.contains("kinds, contracts or events"), "{error}");

        for key in ["kinds", "contracts", "events"] {
            let error = refused(serde_json::json!({ key: [] }));
            assert!(error.contains(&format!("`{key}` is empty")), "{error}");
        }
    }

    #[test]
    fn settings_whose_rules_can_never_all_hold_are_refused() {
        let error = refused(serde_json::json!({
            "kinds": ["transaction"],
            "events": ["Transfer"],
        }));
        assert!(
            error.contains("`events` keeps only contract events"),
            "{error}"
        );

        let error = refused(serde_json::json!({
            "kinds": ["block"],
            "contracts": [address(5)],
        }));
        assert!(
            error.contains("`contracts` keeps only transactions and contract events"),
            "{error}"
        );
    }

    #[test]
    fn a_kind_the_other_lists_rule_out_is_refused_with_the_list_that_does() {
        for (settings, kind, list) in [
            (
                serde_json::json!({ "kinds": ["block", "transaction"], "contracts": [address(5)] }),
                "`block`",
                "`contracts` keeps only transactions and contract events",
            ),
            (
                serde_json::json!({ "kinds": ["transaction", "contract_event"], "events": ["Transfer"] }),
                "`transaction`",
                "`events` keeps only contract events",
            ),
            (
                serde_json::json!({ "kinds": ["contract_event", "block"], "events": ["Transfer"] }),
                "`block`",
                "`events` keeps only contract events",
            ),
        ] {
            let error = refused(settings.clone());

            assert!(error.contains(&format!("{kind} in `kinds`")), "{error}");
            assert!(error.contains(list), "{error}");
        }

        // The kinds the other lists leave possible load.
        rule(serde_json::json!({
            "kinds": ["transaction", "contract_event"],
            "contracts": [address(5)],
        }));
    }

    #[test]
    fn an_event_entry_that_can_never_match_is_refused() {
        for (entry, why) in [
            ("a".repeat(33), "32 bytes at most"),
            ("é".repeat(17), "32 bytes at most"),
            ("a\tb".into(), "control character"),
            ("a\nb".into(), "control character"),
            ("\u{7f}".into(), "control character"),
            ("Transfer\t".into(), "control character"),
            (String::new(), "empty"),
        ] {
            let error = refused(serde_json::json!({ "events": ["paused", entry] }));

            assert!(error.contains(&format!("{entry:?}")), "{error}");
            assert!(error.contains(why), "{error}");
        }

        // A name of the full 32 bytes can match, and spaces are part of a
        // name rather than something to remove.
        rule(serde_json::json!({
            "events": ["a".repeat(32), "é".repeat(16), " Transfer"],
        }));
    }

    #[test]
    fn an_event_entry_with_spaces_matches_that_exact_name() {
        let rule = rule(serde_json::json!({ "events": [" Transfer"] }));
        let events = records(transaction(
            vec![action(ledger::ActionKind::Call, 5)],
            vec![named(0, " Transfer"), named(0, "Transfer")],
        ));

        assert_eq!(kept_events(&rule, events), ["misc  Transfer"]);
    }
}
