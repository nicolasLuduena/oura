//! Reads raw Midnight transactions with the Midnight ledger, into
//! transaction records: what each transaction does, as its bytes say.
//!
//! A transaction's bytes say which ledger version they are in, so the filter
//! needs nothing but the transaction. A transaction whose bytes cannot be
//! read, of a ledger version Oura does not read among them, does not stop the
//! pipeline: it goes on as a transaction record with its bytes and why, and a
//! warning names it. One this machine could not read just now goes through
//! the retry policy instead. An `undo` of a raw transaction is an `undo` of its transaction.
//! Records of other kinds and resets pass through untouched.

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
/// retry policy, so that it is read again, and the pipeline stops if it
/// keeps failing, rather than going on without it.
fn record(
    point: &Point,
    raw: RawTransaction,
    read: Result<ledger::Transaction, ledger::ReadError>,
) -> Result<Transaction, WorkerError> {
    let details = match read {
        Ok(details) => Ok(details),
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

/// What the filter sends for `event`.
fn parse(event: ChainEvent) -> Result<ChainEvent, WorkerError> {
    let transaction = |point: &Point, raw: RawTransaction| -> Result<Record, WorkerError> {
        let read = ledger::read(&raw.bytes);
        Ok(midnight::Record::Transaction(record(point, raw, read)?).into())
    };

    let event = match event {
        ChainEvent::Apply(point, Record::Midnight(midnight::Record::RawTransaction(raw))) => {
            let record = transaction(&point, raw)?;
            ChainEvent::Apply(point, record)
        }
        ChainEvent::Undo(point, Record::Midnight(midnight::Record::RawTransaction(raw))) => {
            let record = transaction(&point, raw)?;
            ChainEvent::Undo(point, record)
        }
        other => other,
    };

    Ok(event)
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

gasket::impl_mapper!(|_worker: Worker, stage: Stage, unit: ChainEvent| => {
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

        let sent = record(&point(), raw(), read);

        assert!(matches!(sent, Err(WorkerError::Retry)), "{sent:?}");
    }

    #[test]
    fn a_transaction_whose_bytes_cannot_be_read_goes_on_with_why() {
        let read = Err(ReadError::Malformed("it is cut short".into()));

        let sent = record(&point(), raw(), read).unwrap();

        assert_eq!(
            sent.details,
            Err("the transaction is malformed: it is cut short".into())
        );
        assert_eq!((sent.extrinsic, sent.bytes), (2, vec![1, 2, 3]));
    }
}
