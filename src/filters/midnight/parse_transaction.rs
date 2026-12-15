//! Reads raw Midnight transactions with the Midnight ledger, into
//! transaction records: what each transaction does, as its bytes say. A raw
//! regular transaction becomes a `Transaction` record followed by a
//! `ContractEvent` record for each event its contract calls log; a raw
//! system transaction becomes a `SystemTransaction` record. The transaction
//! record carries the events read off its calls' transcripts (their count,
//! unreadable logs and refusal reason), and each `ContractEvent` record
//! points back to its transaction and to the action that logged it; see
//! [`midnight::Record::ContractEvent`].
//!
//! How the chain applied the transaction comes from the runtime events, as
//! the node reports them, that `SplitBlock` attaches to it, settled by
//! [`outcome::settle`], or [`outcome::settle_system`] for a system
//! transaction: the record's status, and whether each thing it does took
//! effect. Events that do not settle the status leave it `unknown`, with why,
//! and log a warning.
//!
//! A transaction's bytes say which ledger version they are in, so the filter
//! needs nothing but the transaction. Ledger 9 and Ledger 8 are read; Ledger
//! 8's logs are untyped, so a Ledger 8 transaction emits no contract-event
//! records. A transaction whose bytes cannot be read, including one of a
//! ledger version Oura does not read, does not stop the pipeline: it goes on
//! as a transaction record with its bytes and why, and a warning names it. Its
//! hash cannot be computed then, but the one its extrinsic's status event
//! reports still comes with it, as with every transaction. So does one whose
//! contract events would cost too much to read, read without them; a
//! transaction whose emitted contract-event records would exceed the reader's
//! count or output-size caps is malformed and goes on with that error and no
//! events. One this machine could not read just now goes through the retry
//! policy instead. A dismissible retry policy can drop the unit, so an `undo`
//! can be dropped while its `apply` was sent.
//!
//! An `apply` or an `undo` of a raw transaction gives the transaction record
//! in place of the raw transaction, at the same point. On `apply` the
//! transaction record comes first, then its contract-event records in event
//! order. On `undo` they come last first, each event record before the
//! transaction record, so the undo reverses what the apply emitted. Unreadable
//! transactions, records of other kinds and resets pass through untouched.

use std::sync::Arc;

use gasket::framework::*;
use serde::Deserialize;
use tracing::warn;

use crate::framework::midnight::{
    ledger, outcome, Event, ExtrinsicEvents, Outcome, RawTransaction, Status, SystemTransaction,
    Transaction, TransactionKind,
};
use crate::framework::*;

/// What reading `read` gave for the transaction `raw` at `point`, named
/// `what` in warnings: its details, or why its bytes cannot be read. A read
/// this machine could not do just now fails the unit for a retry instead.
fn read_details<T>(
    point: &Point,
    raw: &RawTransaction,
    what: &str,
    read: Result<T, ledger::ReadError>,
) -> Result<Result<Arc<T>, String>, WorkerError> {
    match read {
        Ok(details) => Ok(Ok(Arc::new(details))),
        Err(error @ ledger::ReadError::Unavailable(_)) => {
            Err::<Result<Arc<T>, String>, ledger::ReadError>(error).or_retry()
        }
        Err(error) => {
            warn!(
                height = point.index(),
                hash = hex::encode(point.id()),
                extrinsic = raw.extrinsic,
                %error,
                "cannot read a Midnight {what}, sending it with the error"
            );
            Ok(Err(error.to_string()))
        }
    }
}

/// The transaction record of the raw transaction `raw`, at `point`, as
/// `read` from its bytes says.
///
/// Bytes that cannot be read give a record that says why, as reading them
/// again would fail again. A transaction this machine could not read just
/// now, whatever its bytes, gives no record: it fails the unit through the
/// retry policy, so that it is read again. When the retries run out, the
/// pipeline stops, or, with `dismissible` retries, drops the unit, and the
/// transaction never comes out.
fn transaction_record(
    point: &Point,
    raw: RawTransaction,
    read: Result<ledger::Transaction, ledger::ReadError>,
) -> Result<Transaction, WorkerError> {
    let details = read_details(point, &raw, "transaction", read)?;

    if let Ok(details) = &details {
        if let ledger::ContractEvents::Refused(why) = &details.contract_events {
            warn!(
                height = point.index(),
                hash = hex::encode(point.id()),
                extrinsic = raw.extrinsic,
                why,
                "the contract events of a Midnight transaction are not read, sending it \
                 without them"
            );
        }
    }

    let outcome = settled(point, &raw, details.as_deref().ok());

    Ok(Transaction {
        extrinsic: raw.extrinsic,
        block_time: raw.block_time,
        outcome,
        details,
        bytes: raw.bytes,
    })
}

/// The runtime events of `raw`'s extrinsic, or why there are none.
fn extrinsic_events(raw: &RawTransaction) -> Result<Vec<&Event>, String> {
    match &raw.events {
        ExtrinsicEvents::Read(events) => Ok(events.iter().map(|(_, event)| event).collect()),
        ExtrinsicEvents::Unreadable(why) => Err(format!(
            "the runtime events of its block could not be read: {why}"
        )),
    }
}

/// Logs a warning when `outcome` is unknown, as that means the chain did
/// something Oura does not expect or the events did not come with `raw`.
fn warn_unknown(point: &Point, raw: &RawTransaction, what: &str, outcome: &Outcome) {
    if let Status::Unknown(why) = &outcome.status {
        warn!(
            height = point.index(),
            hash = hex::encode(point.id()),
            extrinsic = raw.extrinsic,
            why,
            "the runtime events of a Midnight {what} do not say how it fared, sending it \
             with an unknown status"
        );
    }
}

/// How the transaction `raw` fared, as the runtime events it carries say,
/// with `details`, what its bytes say, when they could be read. Events that
/// came with it and do not settle its status are logged, as they mean the
/// chain did something Oura does not expect.
fn settled(point: &Point, raw: &RawTransaction, details: Option<&ledger::Transaction>) -> Outcome {
    let outcome = match extrinsic_events(raw) {
        Ok(events) => outcome::settle(details, Ok(&events)),
        Err(why) => outcome::settle(details, Err(&why)),
    };

    warn_unknown(point, raw, "transaction", &outcome);
    outcome
}

/// The record of the system transaction `raw`, at `point`, as `read` from
/// its bytes says. It has no contract events: a system transaction performs
/// one of the ledger's own operations.
fn system_record(
    point: &Point,
    raw: RawTransaction,
    read: Result<ledger::SystemTransaction, ledger::ReadError>,
) -> Result<SystemTransaction, WorkerError> {
    let details = read_details(point, &raw, "system transaction", read)?;
    let outcome = settled_system(point, &raw);

    Ok(SystemTransaction {
        extrinsic: raw.extrinsic,
        block_time: raw.block_time,
        outcome,
        details,
        bytes: raw.bytes,
    })
}

/// How the system transaction `raw` fared, as the runtime events it carries
/// say. Events that do not settle its status are logged, as they mean the
/// chain did something Oura does not expect.
fn settled_system(point: &Point, raw: &RawTransaction) -> Outcome {
    let outcome = match extrinsic_events(raw) {
        Ok(events) => outcome::settle_system(&raw.bytes, Ok(&events)),
        Err(why) => outcome::settle_system(&raw.bytes, Err(&why)),
    };

    warn_unknown(point, raw, "system transaction", &outcome);
    outcome
}

/// What a regular transaction record emits: the transaction record, then a
/// record for each contract event it carries.
fn transaction_records(transaction: Transaction) -> Vec<Record> {
    let events = transaction.contract_events();

    std::iter::once(midnight::Record::Transaction(transaction))
        .chain(events.into_iter().map(midnight::Record::ContractEvent))
        .map(Record::from)
        .collect()
}

/// What the filter sends for `event`: a raw transaction's record, in place of
/// the raw transaction, or the event itself. A regular transaction emits its
/// transaction record followed by its contract-event records; on undo the
/// order is reversed so the events go before the transaction. A system
/// transaction emits one system transaction record.
fn parse(event: ChainEvent) -> Result<Vec<ChainEvent>, WorkerError> {
    super::split_each(event, |point, record| match record {
        Record::Midnight(midnight::Record::RawTransaction(raw)) => match raw.kind {
            TransactionKind::Regular => {
                let read = ledger::read(&raw.bytes);
                let transaction = transaction_record(point, raw, read)?;

                Ok(transaction_records(transaction))
            }
            TransactionKind::System => {
                let read = ledger::read_system(&raw.bytes);
                let transaction = system_record(point, raw, read)?;

                Ok(vec![midnight::Record::SystemTransaction(transaction).into()])
            }
        },
        other => Ok(vec![other]),
    })
}

#[derive(Default, Stage)]
#[stage(
    name = "filter-parse-transaction",
    unit = "ChainEvent",
    worker = "Worker"
)]
pub struct Stage {
    pub input: FilterInputPort,
    pub output: FilterOutputPort,

    #[metric]
    ops_count: gasket::metrics::Counter,
}

#[derive(Default)]
pub struct Worker;

impl From<&Stage> for Worker {
    fn from(_: &Stage) -> Self {
        Self
    }
}

gasket::impl_splitter!(|_worker: Worker, stage: Stage, unit: ChainEvent| => {
    let output = parse(unit.clone())?;

    stage.ops_count.inc(1);

    output
});

#[derive(Default, Deserialize)]
pub struct Config {}

impl Config {
    pub fn bootstrapper(self, _ctx: &Context) -> Result<Stage, Error> {
        Ok(Stage::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ledger::ReadError;

    fn raw(kind: TransactionKind) -> RawTransaction {
        RawTransaction {
            extrinsic: 2,
            kind,
            block_time: Some(1000),
            bytes: vec![1, 2, 3],
            events: ExtrinsicEvents::Read(vec![]),
        }
    }

    fn point() -> Point {
        Point::Specific(7, vec![0; 32])
    }

    #[test]
    fn a_transaction_this_machine_could_not_read_just_now_fails_the_unit_for_a_retry() {
        let read = Err(ReadError::Unavailable("cannot start a thread".into()));

        let sent = transaction_record(&point(), raw(TransactionKind::Regular), read);

        assert!(matches!(sent, Err(WorkerError::Retry)), "{sent:?}");
    }

    #[test]
    fn a_system_transaction_this_machine_could_not_read_just_now_fails_the_unit_for_a_retry() {
        let read = Err(ReadError::Unavailable("cannot start a thread".into()));

        let sent = system_record(&point(), raw(TransactionKind::System), read);

        assert!(matches!(sent, Err(WorkerError::Retry)), "{sent:?}");
    }

    #[test]
    fn a_transaction_whose_bytes_cannot_be_read_goes_on_with_why() {
        let read = Err(ReadError::Malformed("it is cut short".into()));

        let sent = transaction_record(&point(), raw(TransactionKind::Regular), read).unwrap();

        assert_eq!(
            sent.details,
            Err("the transaction is malformed: it is cut short".into())
        );
        assert_eq!((sent.extrinsic, sent.bytes), (2, vec![1, 2, 3]));
    }

    #[test]
    fn a_system_transaction_whose_bytes_cannot_be_read_goes_on_with_why() {
        let read = Err(ReadError::Malformed("it is cut short".into()));

        let sent = system_record(&point(), raw(TransactionKind::System), read).unwrap();

        assert_eq!(
            sent.details,
            Err("the transaction is malformed: it is cut short".into())
        );
        assert_eq!((sent.extrinsic, sent.bytes), (2, vec![1, 2, 3]));
    }

    #[test]
    fn a_transaction_with_no_runtime_events_has_an_unknown_status() {
        let sent = transaction_record(
            &point(),
            raw(TransactionKind::Regular),
            Ok(ledger::Transaction {
                hash: [1; 32],
                ledger_version: 9,
                kind: ledger::Kind::Standard,
                ttl: None,
                contract_actions: vec![],
                unshielded_inputs: vec![],
                unshielded_outputs: vec![],
                shielded_offers: vec![],
                dust_actions: ledger::DustActions::default(),
                contract_events: ledger::ContractEvents::Read(vec![]),
            }),
        )
        .unwrap();

        assert!(
            matches!(&sent.outcome.status, Status::Unknown(why) if why.contains("ExtrinsicSuccess")),
            "{:?}",
            sent.outcome.status
        );
    }

    #[test]
    fn a_system_transaction_with_no_runtime_events_has_an_unknown_status() {
        let sent = system_record(
            &point(),
            raw(TransactionKind::System),
            Ok(ledger::SystemTransaction {
                ledger_version: 9,
                variant: "unlock_to_treasury".into(),
            }),
        )
        .unwrap();

        assert!(
            matches!(&sent.outcome.status, Status::Unknown(why) if why.contains("ExtrinsicSuccess")),
            "{:?}",
            sent.outcome.status
        );
    }

    /// A synthetic transaction with one call that logged two contract events.
    fn synthetic_transaction() -> Transaction {
        let event = |index: u8| ledger::ContractEvent {
            action: 0,
            part: ledger::Part::Guaranteed,
            version: 1,
            event_type: ledger::EventType::Misc,
            data: vec![b'a' + index],
        };
        let details = ledger::Transaction {
            hash: [9; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: None,
            contract_actions: vec![ledger::ContractAction {
                segment: 1,
                parts: vec![ledger::Part::Guaranteed],
                kind: ledger::ActionKind::Call,
                contract: [5; 32],
                entry_point: Some("go".into()),
                unreadable_logs: Some(0),
            }],
            unshielded_inputs: vec![],
            unshielded_outputs: vec![],
            shielded_offers: vec![],
            dust_actions: ledger::DustActions::default(),
            contract_events: ledger::ContractEvents::Read(vec![event(0), event(1)]),
        };
        let no_events: [&Event; 0] = [];
        let outcome = outcome::settle(Some(&details), Ok(&no_events));

        Transaction {
            extrinsic: 2,
            block_time: Some(1000),
            outcome,
            details: Ok(Arc::new(details)),
            bytes: vec![],
        }
    }

    #[test]
    fn two_contract_events_are_emitted_after_the_transaction_and_undone_in_reverse() {
        let point = point();
        let raw_record = || {
            Record::from(midnight::Record::RawTransaction(raw(
                TransactionKind::Regular,
            )))
        };
        let split = |event: ChainEvent| {
            super::super::split_each(event, |_, _| {
                Ok::<_, WorkerError>(transaction_records(synthetic_transaction()))
            })
            .unwrap()
        };

        let applied = split(ChainEvent::Apply(point.clone(), raw_record()));
        assert_eq!(applied.len(), 3, "{applied:?}");
        assert!(matches!(
            &applied[0],
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::Transaction(_)))
        ));
        assert!(matches!(
            &applied[1],
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ContractEvent(event)))
                if event.index() == 0
        ));
        assert!(matches!(
            &applied[2],
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ContractEvent(event)))
                if event.index() == 1
        ));

        let undone = split(ChainEvent::Undo(point.clone(), raw_record()));
        assert_eq!(undone.len(), 3, "{undone:?}");
        for event in &undone {
            assert!(matches!(event, ChainEvent::Undo(..)), "{event:?}");
            assert_eq!(event.point(), &point);
        }
        assert!(matches!(
            &undone[0],
            ChainEvent::Undo(_, Record::Midnight(midnight::Record::ContractEvent(event)))
                if event.index() == 1
        ));
        assert!(matches!(
            &undone[1],
            ChainEvent::Undo(_, Record::Midnight(midnight::Record::ContractEvent(event)))
                if event.index() == 0
        ));
        assert!(matches!(
            &undone[2],
            ChainEvent::Undo(_, Record::Midnight(midnight::Record::Transaction(_)))
        ));
    }
}
