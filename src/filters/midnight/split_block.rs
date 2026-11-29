//! Splits parsed Midnight blocks into their Midnight transactions, as raw
//! transaction records.
//!
//! A Midnight transaction is opaque bytes: the `midnight_tx` argument of a
//! `Midnight.send_mn_transaction` extrinsic. The filter sends each one as it
//! is, without reading it, at its block's point, in block order, in place of
//! the block. An `undo` of a block undoes its transactions last first, so
//! that undoing reverses applying. Records of other kinds, raw blocks among
//! them, and resets pass through untouched.
//!
//! An extrinsic `ParseBlock` could not read may be a Midnight transaction or
//! anything else: nothing in it can be trusted to tell. The filter sends
//! nothing for it and logs a warning, as it does for a
//! `Midnight.send_mn_transaction` whose `midnight_tx` is not bytes.

use gasket::framework::*;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use tracing::warn;

use crate::framework::midnight::{Block, RawTransaction};
use crate::framework::*;

/// The pallet, call and argument of the extrinsic that carries a Midnight
/// transaction, as the runtime metadata names them.
const TRANSACTION_PALLET: &str = "Midnight";
const TRANSACTION_CALL: &str = "send_mn_transaction";
const TRANSACTION_ARGUMENT: &str = "midnight_tx";

/// The pallet, call and argument of the extrinsic that sets a block's time.
const TIMESTAMP_PALLET: &str = "Timestamp";
const TIMESTAMP_CALL: &str = "set";
const TIMESTAMP_ARGUMENT: &str = "now";

/// When `block` was made, in milliseconds since the Unix epoch, from its
/// `Timestamp.set` extrinsic, or `None` when the block has no such extrinsic
/// that can be read.
///
/// The argument is a `u64`, and `ParseBlock` writes every integer of 64 bits
/// as decimal text, so only text is read. Anything else, a JSON number
/// included, is not the value this filter knows, and gives `None`.
fn block_time(block: &Block) -> Option<u64> {
    block
        .extrinsics
        .iter()
        .filter_map(|extrinsic| extrinsic.call.as_ref().ok())
        .find(|call| call.is(TIMESTAMP_PALLET, TIMESTAMP_CALL))
        .and_then(|call| call.args.get(TIMESTAMP_ARGUMENT)?.as_str()?.parse().ok())
}

/// The Midnight transactions of `block`, at `point`, in block order.
fn transactions(point: &Point, block: &Block) -> Vec<RawTransaction> {
    let block_time = block_time(block);

    block
        .extrinsics
        .iter()
        .filter_map(|extrinsic| {
            let warn = |what: &str| {
                warn!(
                    height = point.index(),
                    hash = hex::encode(point.id()),
                    index = extrinsic.index,
                    "{what}, so no Midnight transaction is sent for it"
                )
            };

            let call = match &extrinsic.call {
                Ok(call) => call,
                Err(_) => {
                    warn("an extrinsic of a Midnight block could not be read");
                    return None;
                }
            };

            if !call.is(TRANSACTION_PALLET, TRANSACTION_CALL) {
                return None;
            }

            let bytes = call
                .args
                .get(TRANSACTION_ARGUMENT)
                .and_then(JsonValue::as_str)
                .and_then(|text| hex::decode(text).ok());

            let Some(bytes) = bytes else {
                warn(&format!(
                    "the {TRANSACTION_ARGUMENT} argument of a {TRANSACTION_PALLET}.\
                     {TRANSACTION_CALL} extrinsic is not bytes"
                ));
                return None;
            };

            Some(RawTransaction {
                extrinsic: extrinsic.index,
                block_time,
                bytes,
            })
        })
        .collect()
}

/// What the filter sends for `event`: a parsed block's transactions in
/// place of the block, or the event itself.
fn split(event: ChainEvent) -> Vec<ChainEvent> {
    let record = |tx| -> Record { midnight::Record::RawTransaction(tx).into() };

    match event {
        ChainEvent::Apply(point, Record::Midnight(midnight::Record::ParsedBlock(block))) => {
            transactions(&point, &block)
                .into_iter()
                .map(|tx| ChainEvent::Apply(point.clone(), record(tx)))
                .collect()
        }
        ChainEvent::Undo(point, Record::Midnight(midnight::Record::ParsedBlock(block))) => {
            transactions(&point, &block)
                .into_iter()
                .rev()
                .map(|tx| ChainEvent::Undo(point.clone(), record(tx)))
                .collect()
        }
        other => vec![other],
    }
}

#[derive(Default, Stage)]
#[stage(
    name = "filter-midnight-split-block",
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
    let output = split(unit.clone());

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
    use serde_json::json;

    use super::*;
    use crate::framework::midnight::{Call, Extrinsic, Header};

    fn call(pallet: &str, name: &str, args: JsonValue) -> Result<Call, String> {
        Ok(Call {
            pallet: pallet.into(),
            name: name.into(),
            args: args.as_object().unwrap().clone(),
            signed: false,
        })
    }

    fn block(calls: Vec<Result<Call, String>>) -> Block {
        Block {
            header: Header {
                height: 7,
                hash: [1; 32],
                parent_hash: [0; 32],
                state_root: [0; 32],
                extrinsics_root: [0; 32],
                runtime_version: 1,
            },
            extrinsics: calls
                .into_iter()
                .enumerate()
                .map(|(index, call)| Extrinsic {
                    index: index as u32,
                    call,
                    bytes: vec![],
                })
                .collect(),
            events: Ok(vec![]),
        }
    }

    fn send(args: JsonValue) -> Result<Call, String> {
        call("Midnight", "send_mn_transaction", args)
    }

    fn point() -> Point {
        Point::Specific(7, vec![1; 32])
    }

    #[test]
    fn a_transaction_argument_that_is_not_bytes_gives_no_transaction() {
        let block = block(vec![
            send(json!({ "midnight_tx": "not hex" })),
            send(json!({ "midnight_tx": 5 })),
            send(json!({ "transaction": "abcd" })),
            send(json!({ "midnight_tx": "abcd" })),
        ]);

        let found = transactions(&point(), &block);

        assert_eq!(
            found,
            [RawTransaction {
                extrinsic: 3,
                block_time: None,
                bytes: vec![0xab, 0xcd],
            }]
        );
    }

    #[test]
    fn the_same_call_of_another_pallet_is_not_a_transaction() {
        let block = block(vec![call(
            "Other",
            "send_mn_transaction",
            json!({ "midnight_tx": "abcd" }),
        )]);

        assert_eq!(transactions(&point(), &block), []);
    }

    #[test]
    fn the_block_time_is_the_timestamp_extrinsic_s_now() {
        let block = block(vec![
            call("Timestamp", "set", json!({ "now": "1794420840000" })),
            send(json!({ "midnight_tx": "abcd" })),
        ]);

        let found = transactions(&point(), &block);

        assert_eq!(found[0].block_time, Some(1794420840000));
    }

    #[test]
    fn a_block_whose_timestamp_cannot_be_read_has_no_block_time() {
        for timestamp in [
            Err("cannot read it".to_string()),
            call("Timestamp", "set", json!({ "now": "soon" })),
            call("Timestamp", "set", json!({})),
            call("Timestamp", "set", json!({ "now": 1794420840000u64 })),
        ] {
            let block = block(vec![timestamp, send(json!({ "midnight_tx": "abcd" }))]);

            assert_eq!(transactions(&point(), &block)[0].block_time, None);
        }
    }

    #[test]
    fn a_block_without_a_timestamp_extrinsic_has_no_block_time() {
        let block = block(vec![
            call("Other", "set", json!({ "now": "1794420840000" })),
            send(json!({ "midnight_tx": "abcd" })),
        ]);

        assert_eq!(transactions(&point(), &block)[0].block_time, None);
    }
}
