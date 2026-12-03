//! Reads raw Midnight transactions with the Midnight ledger, into
//! transaction records: what each transaction does, as its bytes say. Each
//! transaction record is followed by a contract event record for each event
//! its contract calls log, in order, at the same point.
//!
//! How the chain applied the transaction comes from the runtime events, as
//! the node reports them, that `SplitBlock` attaches to it, settled by
//! [`outcome::settle`]: the record's status, and whether each thing it does
//! took effect. A raw transaction that came without them, or whose events do
//! not settle it, is `unknown`, with why; the latter also logs a warning.
//!
//! A transaction's bytes say which ledger version they are in, so the filter
//! needs nothing but the transaction. A transaction whose bytes cannot be
//! read, of a ledger version Oura does not read among them, does not stop the
//! pipeline: it goes on as a transaction record with its bytes and why, with
//! no contract events, and a warning names it. Its hash cannot be computed
//! then, but the one its extrinsic's status event reports still comes with
//! it, as with every transaction. So does one whose events
//! would cost too much to read, read without them. One this machine could
//! not read just now goes through the retry policy instead. An `undo` of a raw
//! transaction is an `undo` of each of its contract events, last first, then
//! of its transaction, so that undoing reverses applying. Records of other
//! kinds and resets pass through untouched.

use std::sync::Arc;

use gasket::framework::*;
use serde::Deserialize;
use tracing::warn;

use crate::framework::midnight::{
    ledger, outcome, ExtrinsicEvents, Outcome, RawTransaction, Status, SystemTransaction,
    Transaction, TransactionKind,
};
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

    let outcome = settled(point, &raw, details.as_deref().ok());

    Ok(Transaction {
        extrinsic: raw.extrinsic,
        block_time: raw.block_time,
        outcome,
        details,
        bytes: raw.bytes,
    })
}

/// How the transaction `raw` fared, as the runtime events it carries say,
/// with `details`, what its bytes say, when they could be read. Events that
/// came with it and do not settle its status are logged, as they mean the
/// chain did something Oura does not expect.
fn settled(point: &Point, raw: &RawTransaction, details: Option<&ledger::Transaction>) -> Outcome {
    let events: Vec<_> = match &raw.events {
        ExtrinsicEvents::Read(events) => events.iter().map(|(_, event)| event).collect(),
        ExtrinsicEvents::Unreadable(why) => {
            let why = format!("the runtime events of its block could not be read: {why}");
            return outcome::settle(details, Err(&why));
        }
        ExtrinsicEvents::Missing => {
            return outcome::settle(
                details,
                Err(
                    "no runtime events came with the transaction: it did not come from a \
                     parsed block through SplitBlock",
                ),
            );
        }
    };

    let outcome = outcome::settle(details, Ok(&events));

    if let Status::Unknown(why) = &outcome.status {
        warn!(
            height = point.index(),
            hash = hex::encode(point.id()),
            extrinsic = raw.extrinsic,
            why,
            "the runtime events of a Midnight transaction do not say how it fared, sending it \
             with an unknown status"
        );
    }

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
    let details = match read {
        Ok(details) => Ok(Arc::new(details)),
        Err(error @ ledger::ReadError::Unavailable(_)) => {
            return Err(error).or_retry();
        }
        Err(error) => {
            warn!(
                height = point.index(),
                hash = hex::encode(point.id()),
                extrinsic = raw.extrinsic,
                %error,
                "cannot read a Midnight system transaction, sending it with the error"
            );
            Err(error.to_string())
        }
    };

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
    let events: Vec<_> = match &raw.events {
        ExtrinsicEvents::Read(events) => events.iter().map(|(_, event)| event).collect(),
        ExtrinsicEvents::Unreadable(why) => {
            let why = format!("the runtime events of its block could not be read: {why}");
            return outcome::settle_system(&raw.bytes, Err(&why));
        }
        ExtrinsicEvents::Missing => {
            return outcome::settle_system(
                &raw.bytes,
                Err(
                    "no runtime events came with the transaction: it did not come from a \
                     parsed block through SplitBlock",
                ),
            );
        }
    };

    let outcome = outcome::settle_system(&raw.bytes, Ok(&events));

    if let Status::Unknown(why) = &outcome.status {
        warn!(
            height = point.index(),
            hash = hex::encode(point.id()),
            extrinsic = raw.extrinsic,
            why,
            "the runtime events of a Midnight system transaction do not say how it fared, \
             sending it with an unknown status"
        );
    }

    outcome
}

/// What the filter sends for `event`: a raw transaction's record, in place of
/// the raw transaction, or the event itself. A regular transaction also
/// brings its contract events; a system transaction has none.
fn parse(event: ChainEvent) -> Result<Vec<ChainEvent>, WorkerError> {
    super::split_each(event, |point, record| match record {
        Record::Midnight(midnight::Record::RawTransaction(raw)) => match raw.kind {
            TransactionKind::Regular => {
                let read = ledger::read(&raw.bytes);
                let transaction = transaction_record(point, raw, read)?;
                let events = transaction.contract_events();

                Ok(std::iter::once(midnight::Record::Transaction(transaction))
                    .chain(events.into_iter().map(midnight::Record::ContractEvent))
                    .map(Record::from)
                    .collect())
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
    use serde_json::{Value, Value as JsonValue};

    fn raw() -> RawTransaction {
        RawTransaction {
            extrinsic: 2,
            kind: TransactionKind::Regular,
            block_time: Some(1000),
            bytes: vec![1, 2, 3],
            events: ExtrinsicEvents::Missing,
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

    fn fixture(height: u64) -> Value {
        let blocks: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/midnight/preprod_blocks.json"))
                .unwrap();

        blocks
            .into_iter()
            .find(|block| block["height"] == height)
            .unwrap()
    }

    fn unhex(text: &str) -> Vec<u8> {
        hex::decode(text.trim().trim_start_matches("0x")).unwrap()
    }

    /// The raw transaction of preprod block 3379902, extrinsic 3, with the
    /// runtime events of its extrinsic.
    fn preprod_transaction() -> (RawTransaction, Point) {
        let block = fixture(3379902);
        let extrinsic = unhex(
            block["chain_getBlock"]["block"]["extrinsics"][3]
                .as_str()
                .unwrap(),
        );
        let tag = b"midnight:transaction[";
        let start = extrinsic
            .windows(tag.len())
            .position(|window| window == tag)
            .unwrap();

        let metadata_hex = include_str!("../../../tests/midnight/preprod_metadata.hex");
        let metadata = crate::midnight::Metadata::decode(
            &hex::decode(metadata_hex.trim().trim_start_matches("0x")).unwrap(),
        )
        .unwrap();

        let events = metadata
            .events(&unhex(block["events"].as_str().unwrap()))
            .unwrap();
        let events = events
            .into_iter()
            .enumerate()
            .filter(|(_, event)| event.phase == crate::midnight::Phase::ApplyExtrinsic(3))
            .collect();

        let point = Point::Specific(
            3379902,
            crate::midnight::parse_hash(block["hash"].as_str().unwrap())
                .unwrap()
                .to_vec(),
        );

        (
            RawTransaction {
                extrinsic: 3,
                kind: TransactionKind::Regular,
                block_time: Some(1794420840000),
                bytes: extrinsic[start..].to_vec(),
                events: ExtrinsicEvents::Read(events),
            },
            point,
        )
    }

    #[test]
    fn a_real_transaction_emits_its_contract_event_after_it() {
        let (raw, point) = preprod_transaction();
        let event = ChainEvent::Apply(point.clone(), midnight::Record::RawTransaction(raw).into());

        let out = parse(event).unwrap();

        assert_eq!(out.len(), 2, "{out:?}");
        assert!(matches!(
            out[0],
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::Transaction(_)))
        ));
        assert!(matches!(
            out[1],
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ContractEvent(_)))
        ));
    }

    #[test]
    fn an_undo_undoes_the_contract_event_then_the_transaction() {
        let (raw, point) = preprod_transaction();
        let event = ChainEvent::Undo(point.clone(), midnight::Record::RawTransaction(raw).into());

        let out = parse(event).unwrap();

        assert_eq!(out.len(), 2, "{out:?}");
        assert!(matches!(
            out[0],
            ChainEvent::Undo(_, Record::Midnight(midnight::Record::ContractEvent(_)))
        ));
        assert!(matches!(
            out[1],
            ChainEvent::Undo(_, Record::Midnight(midnight::Record::Transaction(_)))
        ));
    }
}
