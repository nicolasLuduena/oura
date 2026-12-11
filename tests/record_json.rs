//! Pins the JSON that sinks write for each kind of record. A real block goes
//! through the filter stages, and each event that comes out is written to a
//! golden file in `tests/record_json/`, one JSON line per event.
//!
//! Run with `UPDATE_GOLDENFILES=1` to rewrite the golden files after an
//! intended change to the output.

mod common;

use std::io::Write;

use common::run_stage;
use goldenfile::Mint;
use oura::filters;
use oura::framework::*;
use pallas::ledger::traverse::MultiEraBlock;

const BLOCK: &str = include_str!("protocol/conway-v9.block");

fn block() -> Vec<u8> {
    hex::decode(BLOCK.trim()).unwrap()
}

fn block_point() -> Point {
    let bytes = block();
    let block = MultiEraBlock::decode(&bytes).unwrap();
    Point::Specific(block.slot(), block.hash().to_vec())
}

fn block_event() -> ChainEvent {
    ChainEvent::Apply(
        block_point(),
        Record::Cardano(cardano::Record::CborBlock(block())),
    )
}

fn split_block() -> filters::Config {
    filters::Config::SplitBlock(filters::split_block::Config::default())
}

fn parse_cbor() -> filters::Config {
    filters::Config::ParseCbor(filters::parse_cbor::Config::default())
}

fn legacy_v1() -> filters::Config {
    filters::Config::LegacyV1(filters::legacy_v1::Config::default())
}

fn assert_golden(name: &str, events: Vec<ChainEvent>) {
    assert_golden_on(Chain::default(), name, events);
}

/// Writes each event as JSON, as a pipeline on `chain` writes it, to the
/// golden file `name`.
fn assert_golden_on(_chain: Chain, name: &str, events: Vec<ChainEvent>) {
    assert!(!events.is_empty(), "{name}: no events");

    let mut mint = Mint::new("tests/record_json");
    let mut golden = mint.new_goldenfile(name).unwrap();

    for event in events {
        let line = serde_json::Value::from(event).to_string();
        writeln!(golden, "{line}").unwrap();
    }
}

#[test]
fn cbor_block_json() {
    let undo = match block_event() {
        ChainEvent::Apply(point, record) => ChainEvent::Undo(point, record),
        _ => unreachable!(),
    };

    assert_golden(
        "cbor_block.jsonl",
        vec![block_event(), undo, ChainEvent::Reset(block_point())],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cbor_tx_json() {
    let txs = run_stage(split_block(), vec![block_event()], Some(1)).await;

    assert_golden("cbor_tx.jsonl", txs);
}

#[tokio::test(flavor = "multi_thread")]
async fn parsed_block_json() {
    let blocks = run_stage(parse_cbor(), vec![block_event()], Some(1)).await;

    assert_golden("parsed_block.jsonl", blocks);
}

#[tokio::test(flavor = "multi_thread")]
async fn parsed_tx_json() {
    let txs = run_stage(split_block(), vec![block_event()], Some(1)).await;
    let parsed = run_stage(parse_cbor(), txs, Some(1)).await;

    assert_golden("parsed_tx.jsonl", parsed);
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_v1_json() {
    let events = run_stage(legacy_v1(), vec![block_event()], Some(8)).await;

    assert_golden("legacy_v1.jsonl", events);
}

#[test]
fn generic_json_json() {
    let record = Record::GenericJson(serde_json::json!({ "tag": "Greetings", "seq": 7 }));

    assert_golden(
        "generic_json.jsonl",
        vec![ChainEvent::Apply(block_point(), record)],
    );
}

/// The parsed Midnight blocks, through the stage, as the source sends them.
/// Every line of `midnight_parsed_block.jsonl` is checked, and
/// `UPDATE_GOLDENFILES=1` rewrites them.
#[cfg(feature = "midnight")]
mod midnight_records {
    use super::*;
    use common::midnight::{
        parse_block, point, preprod_metadata, raw_block, split_block, PREPROD, PREPROD_VERSION,
    };
    use common::run_stage_on;
    use oura::framework::midnight::RuntimeMetadata;

    /// The metadata, at the point of the block before 3379901, as the source
    /// sends it ahead of that block.
    fn metadata(bytes: Vec<u8>) -> ChainEvent {
        let record = midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: PREPROD_VERSION,
            bytes,
        });

        ChainEvent::Apply(point(3379900), record.into())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_parsed_block_json() {
        let events = vec![
            metadata(preprod_metadata()),
            ChainEvent::Apply(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(2)).await;

        assert_eq!(parsed.len(), 2);
        assert_golden_on(Chain::default(), "midnight_parsed_block.jsonl", parsed);
    }
    /// Block 3379902's one Midnight transaction, as a raw transaction record.
    async fn raw_transaction() -> ChainEvent {
        let events = vec![
            metadata(preprod_metadata()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(1)).await;

        let raw = run_stage_on(PREPROD, split_block(), parsed, Some(1)).await;

        raw[0].clone()
    }

    fn parse_transaction() -> filters::Config {
        filters::Config::MidnightParseTransaction(Default::default())
    }

    /// The real transaction, and a copy of it with its last byte cut off, so
    /// the golden holds one that reads and one that does not.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_transaction_json() {
        let raw = raw_transaction().await;

        let cut = match raw.clone() {
            ChainEvent::Apply(
                point,
                Record::Midnight(midnight::Record::RawTransaction(mut tx)),
            ) => {
                tx.bytes.pop();
                ChainEvent::Apply(point, midnight::Record::RawTransaction(tx).into())
            }
            other => panic!("expected a raw Midnight transaction, got {other:?}"),
        };

        let txs = run_stage_on(PREPROD, parse_transaction(), vec![raw, cut], Some(2)).await;
        assert_eq!(txs.len(), 2);

        assert_golden_on(Chain::default(), "midnight_transaction.jsonl", txs);
    }
    /// Block 3379902's one Midnight transaction, split from its block,
    /// applied, then undone.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_raw_transaction_json() {
        let events = vec![
            metadata(preprod_metadata()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(1)).await;

        let undo = match parsed[0].clone() {
            ChainEvent::Apply(point, record) => ChainEvent::Undo(point, record),
            other => panic!("expected an applied block, got {other:?}"),
        };

        let txs = run_stage_on(
            PREPROD,
            split_block(),
            vec![parsed[0].clone(), undo],
            Some(2),
        )
        .await;

        assert_eq!(txs.len(), 2);
        assert_golden_on(Chain::default(), "midnight_raw_transaction.jsonl", txs);
    }
}
