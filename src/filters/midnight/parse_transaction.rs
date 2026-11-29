//! Reads raw Midnight transactions with the Midnight ledger, into
//! transaction records: what each transaction does, as its bytes say.
//!
//! A transaction's bytes say which ledger version they are in, so the filter
//! needs nothing but the transaction. A transaction that cannot be read, of a
//! ledger version Oura does not read among them, does not stop the pipeline:
//! it goes on as a transaction record with its bytes and why, and a warning
//! names it. An `undo` of a raw transaction is an `undo` of its transaction.
//! Records of other kinds and resets pass through untouched.

use gasket::framework::*;
use serde::Deserialize;
use tracing::warn;

use crate::framework::midnight::{ledger, RawTransaction, Transaction};
use crate::framework::*;

/// Reads the raw transaction `raw`, at `point`.
fn read(point: &Point, raw: RawTransaction) -> Transaction {
    let details = ledger::read(&raw.bytes).map_err(|error| {
        warn!(
            height = point.index(),
            hash = hex::encode(point.id()),
            extrinsic = raw.extrinsic,
            %error,
            "cannot read a Midnight transaction, sending it with the error"
        );
        error.to_string()
    });

    Transaction {
        extrinsic: raw.extrinsic,
        block_time: raw.block_time,
        details,
        bytes: raw.bytes,
    }
}

/// What the filter sends for `event`.
fn parse(event: ChainEvent) -> ChainEvent {
    let transaction =
        |point: &Point, raw| -> Record { midnight::Record::Transaction(read(point, raw)).into() };

    match event {
        ChainEvent::Apply(point, Record::Midnight(midnight::Record::RawTransaction(raw))) => {
            let record = transaction(&point, raw);
            ChainEvent::Apply(point, record)
        }
        ChainEvent::Undo(point, Record::Midnight(midnight::Record::RawTransaction(raw))) => {
            let record = transaction(&point, raw);
            ChainEvent::Undo(point, record)
        }
        other => other,
    }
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
    let output = parse(unit.clone());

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
