//! Pins the JSON that sinks write for each kind of record. A real block goes
//! through the filter stages, and each event that comes out is written to a
//! golden file in `tests/record_json/`, one JSON line per event.
//!
//! Run with `UPDATE_GOLDENFILES=1` to rewrite the golden files after an
//! intended change to the output.

use std::io::Write;
use std::time::Duration;

use gasket::messaging::tokio::connect_ports;
use goldenfile::Mint;
use oura::filters;
use oura::framework::*;
use pallas::ledger::traverse::MultiEraBlock;
use serde_json::Value as JsonValue;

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
    ChainEvent::Apply(block_point(), cardano::Record::CborBlock(block()).into())
}

fn context() -> Context {
    Context {
        chain: ChainConfig::default(),
        intersect: IntersectConfig::Origin,
        current_dir: std::env::temp_dir(),
        breadcrumbs: Breadcrumbs::from_points(vec![], 1),
    }
}

fn policy() -> gasket::runtime::Policy {
    let retry = gasket::retries::Policy {
        max_retries: 0,
        backoff_unit: Duration::from_millis(1),
        backoff_factor: 1,
        max_backoff: Duration::from_millis(1),
        dismissible: false,
    };

    gasket::runtime::Policy {
        tick_timeout: None,
        bootstrap_retry: retry.clone(),
        work_retry: retry.clone(),
        teardown_retry: retry,
    }
}

/// Sends events through a running stage and collects everything that comes
/// out until the stage goes quiet.
async fn run_stage(config: filters::Config, events: Vec<ChainEvent>) -> Vec<ChainEvent> {
    let mut stage = config.bootstrapper(&context()).unwrap();

    let mut input = FilterOutputPort::default();
    let mut output = FilterInputPort::default();
    connect_ports(&mut input, stage.borrow_input(), 1000);
    connect_ports(stage.borrow_output(), &mut output, 1000);

    let tether = stage.spawn(policy());

    for event in events {
        input.send(event.into()).await.unwrap();
    }

    let mut out = Vec::new();

    while let Ok(Ok(message)) =
        tokio::time::timeout(Duration::from_millis(500), output.recv()).await
    {
        out.push(message.payload);
    }

    tether.dismiss_stage().ok();

    out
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
    assert!(!events.is_empty(), "{name}: no events");

    let mut mint = Mint::new("tests/record_json");
    let mut golden = mint.new_goldenfile(name).unwrap();

    for event in events {
        let line = JsonValue::from(event).to_string();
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
    let txs = run_stage(split_block(), vec![block_event()]).await;

    assert_golden("cbor_tx.jsonl", txs);
}

#[tokio::test(flavor = "multi_thread")]
async fn parsed_block_json() {
    let blocks = run_stage(parse_cbor(), vec![block_event()]).await;

    assert_golden("parsed_block.jsonl", blocks);
}

#[tokio::test(flavor = "multi_thread")]
async fn parsed_tx_json() {
    let txs = run_stage(split_block(), vec![block_event()]).await;
    let parsed = run_stage(parse_cbor(), txs).await;

    assert_golden("parsed_tx.jsonl", parsed);
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_v1_json() {
    let events = run_stage(legacy_v1(), vec![block_event()]).await;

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
