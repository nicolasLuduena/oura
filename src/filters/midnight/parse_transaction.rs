//! Reads raw Midnight transactions with the Midnight ledger, into
//! transaction records: what each transaction does, as its bytes say. Each
//! transaction record is followed by a contract event record for each event
//! its contract calls log, in order, at the same point.
//!
//! A transaction's bytes say which ledger version they are in, so the filter
//! needs nothing but the transaction. A transaction whose bytes cannot be
//! read, of a ledger version Oura does not read among them, does not stop the
//! pipeline: it goes on as a transaction record with its bytes and why, with
//! no contract events, and a warning names it. So does one whose events
//! would cost too much to read, read without them. One this machine could
//! not read just now goes through the retry policy instead. An `undo` of a raw
//! transaction is an `undo` of each of its contract events, last first, then
//! of its transaction, so that undoing reverses applying. Records of other
//! kinds and resets pass through untouched.

use std::sync::Arc;

use gasket::framework::*;
use serde::Deserialize;
use tracing::warn;

use crate::framework::midnight::{ledger, RawTransaction, Transaction};
use crate::framework::*;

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
    let details = match read {
        Ok(details) => {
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
            Ok(Arc::new(details))
        }
        Err(error @ ledger::ReadError::Unavailable(_)) => {
            return Err(error).or_retry();
        }
        Err(error) => {
            warn!(
                height = point.index(),
                hash = hex::encode(point.id()),
                extrinsic = raw.extrinsic,
                %error,
                "cannot read a Midnight transaction, sending it with the error"
            );
            Err(error.to_string())
        }
    };

    Ok(Transaction {
        extrinsic: raw.extrinsic,
        block_time: raw.block_time,
        details,
        bytes: raw.bytes,
    })
}

/// Reads a transaction from its bytes.
type Read = fn(&[u8]) -> Result<ledger::Transaction, ledger::ReadError>;

/// What the filter sends for `event`, reading each raw transaction with
/// `read`: the transaction, then its contract events, in place of the raw
/// transaction, or the event itself.
fn parse(event: ChainEvent, read: Read) -> Result<Vec<ChainEvent>, WorkerError> {
    super::split_each(event, |point, record| match record {
        Record::Midnight(midnight::Record::RawTransaction(raw)) => {
            let read = read(&raw.bytes);
            let transaction = transaction_record(point, raw, read)?;
            let events = transaction.contract_events();

            Ok(std::iter::once(midnight::Record::Transaction(transaction))
                .chain(events.into_iter().map(midnight::Record::ContractEvent))
                .map(Record::from)
                .collect())
        }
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
    let output = parse(unit.clone(), ledger::read)?;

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

    fn raw() -> RawTransaction {
        RawTransaction {
            extrinsic: 2,
            block_time: Some(1000),
            bytes: vec![1, 2, 3],
        }
    }

    fn point() -> Point {
        Point::Specific(7, vec![0; 32])
    }

    #[test]
    fn a_transaction_this_machine_could_not_read_just_now_fails_the_unit_for_a_retry() {
        let read = Err(ReadError::Unavailable("cannot start a thread".into()));

        let sent = transaction_record(&point(), raw(), read);

        assert!(matches!(sent, Err(WorkerError::Retry)), "{sent:?}");
    }

    #[test]
    fn a_transaction_whose_bytes_cannot_be_read_goes_on_with_why() {
        let read = Err(ReadError::Malformed("it is cut short".into()));

        let sent = transaction_record(&point(), raw(), read).unwrap();

        assert_eq!(
            sent.details,
            Err("the transaction is malformed: it is cut short".into())
        );
        assert_eq!((sent.extrinsic, sent.bytes), (2, vec![1, 2, 3]));
    }

    /// A transaction whose one call logs three Misc events, named `first`,
    /// `second` and `third`, or the events `events` makes, whatever the
    /// bytes.
    fn logging(events: ledger::ContractEvents) -> ledger::Transaction {
        ledger::Transaction {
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
            dust_actions: Default::default(),
            contract_events: events,
        }
    }

    fn three_events(_: &[u8]) -> Result<ledger::Transaction, ReadError> {
        let event = |name: &str| ledger::ContractEvent {
            action: 0,
            part: ledger::Part::Guaranteed,
            version: 1,
            event_type: ledger::EventType::Misc,
            data: name.as_bytes().to_vec(),
        };

        Ok(logging(ledger::ContractEvents::Read(vec![
            event("first"),
            event("second"),
            event("third"),
        ])))
    }

    /// What `sent` carries, in order: `tx` for a transaction, and an event's
    /// name and index for a contract event, with `apply` or `undo`.
    fn carried(sent: &[ChainEvent]) -> Vec<String> {
        sent.iter()
            .map(|event| {
                let (action, record) = match event {
                    ChainEvent::Apply(point, record) => ("apply", (point, record)),
                    ChainEvent::Undo(point, record) => ("undo", (point, record)),
                    other => panic!("expected an apply or an undo, got {other:?}"),
                };
                assert_eq!(record.0, &point());

                let what = match record.1 {
                    Record::Midnight(midnight::Record::Transaction(tx)) => {
                        assert_eq!(tx.extrinsic, 2);
                        "tx".to_string()
                    }
                    Record::Midnight(midnight::Record::ContractEvent(record)) => {
                        assert_eq!(record.extrinsic, 2);
                        assert_eq!(record.transaction().hash, [9; 32]);
                        let entry_point = record.action().unwrap().entry_point.as_deref();
                        assert_eq!(entry_point, Some("go"));
                        format!("{} {}", record.event().name().unwrap(), record.index())
                    }
                    other => panic!("expected a Midnight record, got {other:?}"),
                };

                format!("{action} {what}")
            })
            .collect()
    }

    fn raw_event(apply: bool) -> ChainEvent {
        let record = midnight::Record::RawTransaction(raw()).into();
        match apply {
            true => ChainEvent::Apply(point(), record),
            false => ChainEvent::Undo(point(), record),
        }
    }

    #[test]
    fn a_transaction_goes_first_then_its_contract_events_in_order() {
        let sent = parse(raw_event(true), three_events).unwrap();

        assert_eq!(
            carried(&sent),
            [
                "apply tx",
                "apply first 0",
                "apply second 1",
                "apply third 2"
            ]
        );
    }

    #[test]
    fn an_undo_undoes_the_contract_events_last_first_then_the_transaction() {
        let sent = parse(raw_event(false), three_events).unwrap();

        assert_eq!(
            carried(&sent),
            ["undo third 2", "undo second 1", "undo first 0", "undo tx"]
        );
    }

    #[test]
    fn a_transaction_that_cannot_be_read_has_no_contract_events() {
        let unread: Read = |_| Err(ReadError::Malformed("it is cut short".into()));

        let sent = parse(raw_event(true), unread).unwrap();

        assert_eq!(carried(&sent), ["apply tx"]);
    }

    #[test]
    fn a_transaction_whose_contract_events_were_not_read_goes_on_without_them() {
        let refused: Read = |_| {
            Ok(logging(ledger::ContractEvents::Refused(
                "they log too much".into(),
            )))
        };

        for apply in [true, false] {
            let sent = parse(raw_event(apply), refused).unwrap();

            let action = if apply { "apply" } else { "undo" };
            assert_eq!(carried(&sent), [format!("{action} tx")]);
        }
    }
}
