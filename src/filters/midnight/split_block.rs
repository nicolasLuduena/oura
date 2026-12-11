//! Splits parsed Midnight blocks into their Midnight transactions, as raw
//! transaction records.
//!
//! A Midnight transaction is opaque bytes: the `midnight_tx` argument of a
//! `Midnight.send_mn_transaction` extrinsic, or the `midnight_system_tx`
//! argument of a `MidnightSystem.send_mn_system_transaction` extrinsic. The
//! filter sends each one as it is, without reading it, at its block's point,
//! in block order, in place of the block, and says which kind it is. An
//! `undo` of a block undoes its transactions in the same order, as Cardano's
//! split does. Records of other kinds, raw blocks among them, and resets pass
//! through untouched.
//!
//! Each transaction carries the runtime events of its extrinsic, in block
//! order, as the parsed block has them, so that `ParseTransaction` can say
//! how the chain applied it. A block whose events could not be read gives
//! each transaction the reason instead, never an empty list. Each event names
//! one extrinsic, so the transactions of a block carry no more events than
//! the block.
//!
//! An extrinsic `ParseBlock` could not read may be a Midnight transaction or
//! anything else: nothing in it can be trusted to tell. The filter sends
//! nothing for it and logs a warning, as it does for a transaction call whose
//! argument is not bytes.

use gasket::framework::*;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use tracing::warn;

use crate::framework::midnight::{Block, ExtrinsicEvents, Phase, RawTransaction, TransactionKind};
use crate::framework::*;
use crate::midnight::MIDNIGHT_PALLET;

/// The pallet, call and argument of the Midnight pallet's extrinsic that
/// carries a user transaction, as the runtime metadata names them.
const TRANSACTION_CALL: &str = "send_mn_transaction";
const TRANSACTION_ARGUMENT: &str = "midnight_tx";

/// The pallet, call and argument of the system pallet's extrinsic that
/// carries a system transaction.
const MIDNIGHT_SYSTEM_PALLET: &str = "MidnightSystem";
const SYSTEM_CALL: &str = "send_mn_system_transaction";
const SYSTEM_ARGUMENT: &str = "midnight_system_tx";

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

/// The runtime events of the extrinsic at `index` of `block`: those whose
/// phase names that index, in the order the chain recorded them, each with
/// its index among the block's events. Or why there are none: the block's
/// events could not be read.
fn extrinsic_events(block: &Block, index: u32) -> ExtrinsicEvents {
    match &block.events {
        Ok(events) => ExtrinsicEvents::Read(
            events
                .iter()
                .enumerate()
                .filter(|(_, event)| event.phase == Phase::ApplyExtrinsic(index))
                .map(|(at, event)| (at, event.clone()))
                .collect(),
        ),
        Err(why) => ExtrinsicEvents::Unreadable(why.clone()),
    }
}

/// The Midnight transactions of `block`, at `point`, in block order, each
/// with the runtime events of its extrinsic.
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

            let (kind, pallet, call_name, argument) = if call.is(MIDNIGHT_PALLET, TRANSACTION_CALL)
            {
                (
                    TransactionKind::Regular,
                    MIDNIGHT_PALLET,
                    TRANSACTION_CALL,
                    TRANSACTION_ARGUMENT,
                )
            } else if call.is(MIDNIGHT_SYSTEM_PALLET, SYSTEM_CALL) {
                (
                    TransactionKind::System,
                    MIDNIGHT_SYSTEM_PALLET,
                    SYSTEM_CALL,
                    SYSTEM_ARGUMENT,
                )
            } else {
                return None;
            };

            let bytes = call
                .args
                .get(argument)
                .and_then(JsonValue::as_str)
                .and_then(|text| hex::decode(text).ok());

            let Some(bytes) = bytes else {
                warn(&format!(
                    "the {argument} argument of a {pallet}.{call_name} extrinsic is not bytes"
                ));
                return None;
            };

            Some(RawTransaction {
                extrinsic: extrinsic.index,
                kind,
                block_time,
                bytes,
                events: extrinsic_events(block, extrinsic.index),
            })
        })
        .collect()
}

/// What the filter sends for `event`: a parsed block's transactions in
/// place of the block, or the event itself.
fn split(event: ChainEvent) -> Vec<ChainEvent> {
    let Ok(events) = super::split_each_in_order(event, |point, record| {
        Ok::<_, std::convert::Infallible>(match record {
            Record::Midnight(midnight::Record::ParsedBlock(block)) => transactions(point, &block)
                .into_iter()
                .map(|tx| midnight::Record::RawTransaction(tx).into())
                .collect(),
            other => vec![other],
        })
    });

    events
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
    use crate::framework::midnight::{Call, Event, Extrinsic, Header};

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

    fn send_system(args: JsonValue) -> Result<Call, String> {
        call("MidnightSystem", "send_mn_system_transaction", args)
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
                kind: TransactionKind::Regular,
                block_time: None,
                bytes: vec![0xab, 0xcd],
                events: ExtrinsicEvents::Read(vec![]),
            }]
        );
    }

    #[test]
    fn a_system_transaction_is_sent_with_its_kind() {
        let block = block(vec![send_system(json!({ "midnight_system_tx": "abcd" }))]);

        let found = transactions(&point(), &block);

        assert_eq!(
            found,
            [RawTransaction {
                extrinsic: 0,
                kind: TransactionKind::System,
                block_time: None,
                bytes: vec![0xab, 0xcd],
                events: ExtrinsicEvents::Read(vec![]),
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

    fn runtime_event(phase: Phase, name: &str) -> Event {
        Event {
            phase,
            pallet: "Test".into(),
            name: name.into(),
            fields: Default::default(),
            topics: vec![],
        }
    }

    /// The names of the events attached to each transaction, with their
    /// index in the block.
    fn attached(found: &[RawTransaction]) -> Vec<Vec<(usize, String)>> {
        found
            .iter()
            .map(|tx| match &tx.events {
                ExtrinsicEvents::Read(events) => events
                    .iter()
                    .map(|(index, event)| (*index, event.name.clone()))
                    .collect(),
                other => panic!("expected the transaction's events, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn each_transaction_carries_the_events_of_its_extrinsic_in_order() {
        let mut block = block(vec![
            call("Timestamp", "set", json!({ "now": "1" })),
            send(json!({ "midnight_tx": "01" })),
            send(json!({ "midnight_tx": "02" })),
            send(json!({ "midnight_tx": "03" })),
        ]);
        block.events = Ok(vec![
            runtime_event(Phase::Initialization, "start"),
            runtime_event(Phase::ApplyExtrinsic(0), "time"),
            runtime_event(Phase::ApplyExtrinsic(1), "one a"),
            runtime_event(Phase::ApplyExtrinsic(2), "two a"),
            runtime_event(Phase::ApplyExtrinsic(1), "one b"),
            runtime_event(Phase::ApplyExtrinsic(2), "two b"),
            runtime_event(Phase::Finalization, "end"),
        ]);

        let found = transactions(&point(), &block);

        assert_eq!(
            attached(&found),
            [
                vec![(2, "one a".to_string()), (4, "one b".to_string())],
                vec![(3, "two a".to_string()), (5, "two b".to_string())],
                vec![],
            ]
        );
    }

    #[test]
    fn a_block_whose_events_could_not_be_read_says_so_on_each_transaction() {
        let mut block = block(vec![
            send(json!({ "midnight_tx": "01" })),
            send(json!({ "midnight_tx": "02" })),
        ]);
        block.events = Err("they are cut short".into());

        let found = transactions(&point(), &block);

        for tx in found {
            assert_eq!(
                tx.events,
                ExtrinsicEvents::Unreadable("they are cut short".into())
            );
        }
    }
}
