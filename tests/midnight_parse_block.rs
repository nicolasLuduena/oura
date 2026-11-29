//! The `ParseBlock` filter: it reads raw Midnight blocks with the runtime
//! metadata the source sends ahead of them.

#![cfg(feature = "midnight")]

mod common;

use std::time::Duration;

use common::midnight::{metadata, point, preprod_block, raw_block, unhex, PREPROD_VERSION};
use common::{run_stage_live, run_stage_on};
use oura::filters;
use oura::framework::midnight::{RawBlock, RuntimeMetadata};
use oura::framework::*;
use serde_json::{json, Value};

/// The metadata, sent at the point of the block before `height`, then the
/// block at `height`, as the source sends them.
fn metadata_then_block(height: u64) -> Vec<ChainEvent> {
    vec![
        ChainEvent::Apply(point(height - 1), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(point(height), raw_block(height, PREPROD_VERSION).into()),
    ]
}

fn parse_block() -> filters::Config {
    filters::Config::Midnight(filters::midnight::Config::ParseBlock(Default::default()))
}

async fn parse(events: Vec<ChainEvent>) -> Vec<ChainEvent> {
    run_stage_on(ChainConfig::Midnight, parse_block(), events, None).await
}

fn parsed(event: &ChainEvent) -> &midnight::Block {
    match event.record() {
        Some(Record::Midnight(midnight::Record::ParsedBlock(block))) => block,
        other => panic!("expected a parsed Midnight block, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_block_comes_out_as_a_parsed_block_at_its_point() {
    let out = parse(metadata_then_block(3379902)).await;

    // The filter keeps the metadata and does not pass it on.
    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Apply(..)));
    assert_eq!(out[0].point(), &point(3379902));

    let block = parsed(&out[0]);
    let header = &block.header;

    assert_eq!(header.height, 3379902);
    assert_eq!(header.hash.to_vec(), point(3379902).id());
    assert_eq!(header.parent_hash.to_vec(), point(3379901).id());
    assert_eq!(header.runtime_version, PREPROD_VERSION);

    let calls: Vec<_> = block
        .extrinsics
        .iter()
        .map(|extrinsic| {
            let call = extrinsic.call.as_ref().unwrap();
            (extrinsic.index, call.pallet.as_str(), call.name.as_str())
        })
        .collect();

    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0], (0, "Timestamp", "set"));
    assert_eq!(calls[3], (3, "Midnight", "send_mn_transaction"));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_extrinsic_keeps_its_bytes_as_the_block_holds_them() {
    let out = parse(metadata_then_block(3379902)).await;
    let block = parsed(&out[0]);

    let given = preprod_block(3379902)["chain_getBlock"]["block"]["extrinsics"].clone();
    let given: Vec<_> = given
        .as_array()
        .unwrap()
        .iter()
        .map(|hex| unhex(hex.as_str().unwrap()))
        .collect();

    let kept: Vec<_> = block.extrinsics.iter().map(|x| x.bytes.clone()).collect();

    assert_eq!(kept, given);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_metadata_reads_every_block_of_its_version() {
    let mut events = metadata_then_block(3379900);

    for height in 3379901..=3379903 {
        events.push(ChainEvent::Apply(
            point(height),
            raw_block(height, PREPROD_VERSION).into(),
        ));
    }

    let out = parse(events).await;

    let heights: Vec<_> = out
        .iter()
        .map(|event| parsed(event).header.height)
        .collect();
    assert_eq!(heights, [3379900, 3379901, 3379902, 3379903]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undone_raw_block_comes_out_as_an_undone_parsed_block() {
    let mut events = metadata_then_block(3379902);
    events.push(ChainEvent::Undo(
        point(3379902),
        raw_block(3379902, PREPROD_VERSION).into(),
    ));

    let out = parse(events).await;

    assert_eq!(out.len(), 2, "{out:?}");
    assert!(matches!(&out[1], ChainEvent::Undo(..)));
    assert_eq!(parsed(&out[1]).header.height, 3379902);
}

#[tokio::test(flavor = "multi_thread")]
async fn records_the_filter_does_not_read_pass_through_untouched() {
    let json = Record::GenericJson(json!({ "tag": "Greetings" }));
    let cardano = Record::from(cardano::Record::CborBlock(vec![0x82, 0x01, 0x02]));

    let events = vec![
        ChainEvent::Reset(point(3379900)),
        ChainEvent::Apply(point(3379900), json.clone()),
        ChainEvent::Undo(point(3379900), cardano.clone()),
    ];

    let out = parse(events.clone()).await;

    let as_json = |events: &[ChainEvent]| -> Vec<Value> {
        events
            .iter()
            .map(|event| event.clone().into_json(Chain::Midnight))
            .collect()
    };

    assert_eq!(as_json(&out), as_json(&events));
}

/// Waits a moment for the stage behind `tether` to end, and tells how it
/// ended.
async fn end_of(tether: &gasket::runtime::Tether) -> Option<gasket::runtime::EndCause> {
    let started = std::time::Instant::now();

    while tether.end_cause().is_none() && started.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tether.end_cause()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_whose_metadata_did_not_come_stops_the_filter() {
    // Metadata came, but for another runtime version than the block's.
    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION - 1).into()),
        ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379903),
            raw_block(3379903, PREPROD_VERSION - 1).into(),
        ),
    ];

    let running = run_stage_live(ChainConfig::Midnight, parse_block(), events, None).await;
    let end = end_of(&running.tether).await;

    assert!(running.out.is_empty(), "{:?}", running.out);
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_that_cannot_be_read_stops_the_filter() {
    let events = vec![ChainEvent::Apply(
        point(3379901),
        midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: PREPROD_VERSION,
            bytes: b"not metadata".to_vec(),
        })
        .into(),
    )];

    let running = run_stage_live(ChainConfig::Midnight, parse_block(), events, None).await;

    assert_eq!(
        end_of(&running.tether).await,
        Some(gasket::runtime::EndCause::Errored)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_cannot_be_read_stops_the_filter() {
    let mut bytes = unhex(preprod_block(3379902)["raw"].as_str().unwrap());
    bytes.truncate(bytes.len() - 10);

    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            midnight::Record::RawBlock(RawBlock {
                runtime_version: PREPROD_VERSION,
                bytes,
            })
            .into(),
        ),
    ];

    let running = run_stage_live(ChainConfig::Midnight, parse_block(), events, None).await;

    assert!(running.out.is_empty(), "{:?}", running.out);
    assert_eq!(
        end_of(&running.tether).await,
        Some(gasket::runtime::EndCause::Errored)
    );
}

/// The fixture block at `height`, with its extrinsic at `index` swapped for
/// `extrinsic`. The header is the same, so the block keeps its hash.
fn with_extrinsic(height: u64, index: usize, extrinsic: Vec<u8>) -> midnight::Record {
    let raw = unhex(preprod_block(height)["raw"].as_str().unwrap());
    let mut block = oura::midnight::Block::decode(&raw).unwrap();
    block.extrinsics[index] = extrinsic;

    midnight::Record::RawBlock(RawBlock {
        runtime_version: PREPROD_VERSION,
        bytes: block.encode(),
    })
}

/// A `Midnight.send_mn_transaction` extrinsic, 12 bytes after its length,
/// whose `midnight_tx` says it holds 2^60 - 1 bytes and holds none.
const LYING_TRANSACTION: &str = "3005050013ffffffffffffff0f";

#[tokio::test(flavor = "multi_thread")]
async fn an_extrinsic_that_cannot_be_read_comes_out_in_its_place_with_why() {
    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            with_extrinsic(3379902, 3, unhex(LYING_TRANSACTION)).into(),
        ),
        // The filter goes on with the next block.
        ChainEvent::Apply(point(3379903), raw_block(3379903, PREPROD_VERSION).into()),
    ];

    let out = parse(events).await;
    assert_eq!(out.len(), 2, "{out:?}");

    let block = parsed(&out[0]);
    assert_eq!(block.extrinsics.len(), 4);
    assert!(block.extrinsics[..3].iter().all(|x| x.call.is_ok()));

    let json = out[0].clone().into_json(Chain::Midnight);
    let unreadable = &json["record"]["extrinsics"][3];
    let error = unreadable["error"].as_str().unwrap_or_default();

    assert_eq!(
        error,
        "cannot read an extrinsic's call: a list says it holds 1152921504606846975 items, \
         but only 0 bytes are left"
    );
    assert_eq!(
        *unreadable,
        json!({
            "index": 3,
            "pallet": null,
            "call": null,
            "args": null,
            "signed": null,
            "hex": LYING_TRANSACTION,
            "error": error,
        })
    );

    assert_eq!(parsed(&out[1]).header.height, 3379903);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_readable_extrinsic_has_no_error_key() {
    let out = parse(metadata_then_block(3379902)).await;
    let json = out[0].clone().into_json(Chain::Midnight);

    for extrinsic in json["record"]["extrinsics"].as_array().unwrap() {
        assert!(extrinsic.get("error").is_none(), "{extrinsic}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_at_another_block_s_point_stops_the_filter() {
    let events = vec![
        ChainEvent::Apply(point(3379902), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(point(3379903), raw_block(3379902, PREPROD_VERSION).into()),
    ];

    let running = run_stage_live(ChainConfig::Midnight, parse_block(), events, None).await;

    assert!(running.out.is_empty(), "{:?}", running.out);
    assert_eq!(
        end_of(&running.tether).await,
        Some(gasket::runtime::EndCause::Errored)
    );
}
