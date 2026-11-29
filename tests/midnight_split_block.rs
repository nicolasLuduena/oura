//! Midnight's `SplitBlock` filter: it turns a parsed Midnight block into one
//! raw transaction record per Midnight transaction.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    metadata, parse_block, point, preprod_block, raw_block, unhex, PREPROD, PREPROD_VERSION,
};
use common::run_stage_on;
use oura::filters;
use oura::framework::midnight::RawTransaction;
use oura::framework::*;
use serde_json::{json, Value};

fn split_block() -> filters::Config {
    filters::Config::Midnight(filters::midnight::Config::SplitBlock(Default::default()))
}

async fn split(events: Vec<ChainEvent>) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, split_block(), events, None).await
}

/// The fixture block at `height`, read by `ParseBlock`.
async fn parsed_block(height: u64) -> midnight::Block {
    let events = vec![
        ChainEvent::Apply(point(height - 1), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(point(height), raw_block(height, PREPROD_VERSION).into()),
    ];

    let out = run_stage_on(PREPROD, parse_block(), events, Some(1)).await;

    match out
        .into_iter()
        .next()
        .and_then(|event| event.record().cloned())
    {
        Some(Record::Midnight(midnight::Record::ParsedBlock(block))) => block,
        other => panic!("expected a parsed Midnight block, got {other:?}"),
    }
}

fn applied(height: u64, block: midnight::Block) -> ChainEvent {
    ChainEvent::Apply(point(height), midnight::Record::ParsedBlock(block).into())
}

fn transaction(event: &ChainEvent) -> &RawTransaction {
    match event.record() {
        Some(Record::Midnight(midnight::Record::RawTransaction(tx))) => tx,
        other => panic!("expected a raw Midnight transaction, got {other:?}"),
    }
}

/// The bytes of extrinsic `index` of the fixture block at `height`, as the
/// node gave them for `chain_getBlock`.
fn given_extrinsic(height: u64, index: usize) -> Vec<u8> {
    let block = preprod_block(height);
    unhex(
        block["chain_getBlock"]["block"]["extrinsics"][index]
            .as_str()
            .unwrap(),
    )
}

/// SCALE's compact encoding of `n`, for a length below 2^30.
fn compact(n: usize) -> Vec<u8> {
    match n {
        0..=0x3f => vec![(n as u8) << 2],
        0x40..=0x3fff => ((n as u16) << 2 | 0b01).to_le_bytes().to_vec(),
        _ => ((n as u32) << 2 | 0b10).to_le_bytes().to_vec(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_block_gives_its_midnight_transaction_with_the_bytes_the_block_holds() {
    let out = split(vec![applied(3379902, parsed_block(3379902).await)]).await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Apply(..)));
    assert_eq!(out[0].point(), &point(3379902));

    let tx = transaction(&out[0]);
    assert_eq!(tx.extrinsic, 3);
    assert!(tx.bytes.starts_with(b"midnight:transaction["));

    // The extrinsic as the node gave it ends with the transaction, after the
    // transaction's length: the bytes are the block's own, whole.
    let extrinsic = given_extrinsic(3379902, 3);
    let mut tail = compact(tx.bytes.len());
    tail.extend_from_slice(&tx.bytes);
    assert!(extrinsic.ends_with(&tail));
    assert!(
        extrinsic.len() - tail.len() <= 8,
        "{} bytes before",
        extrinsic.len() - tail.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_says_when_its_block_was_made() {
    let out = split(vec![applied(3379902, parsed_block(3379902).await)]).await;

    // The block's `Timestamp.set` extrinsic sets 1794420840000 ms.
    assert_eq!(transaction(&out[0]).block_time, Some(1794420840000));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_block_without_midnight_transactions_gives_none() {
    let block = parsed_block(3379901).await;
    let mut events = vec![applied(3379901, block)];
    // A reset after it shows the stage ran and sent nothing for the block.
    events.push(ChainEvent::Reset(point(3379901)));

    let out = split(events).await;

    assert!(
        matches!(out.as_slice(), [ChainEvent::Reset(p)] if p == &point(3379901)),
        "{out:?}"
    );
}

/// Block 3379902 with two more Midnight transactions, as extrinsics 4 and 6,
/// and an extrinsic of another call between them, at 5. The transactions are
/// the real one with its last byte changed to 1 and to 2.
async fn block_with_three_transactions() -> midnight::Block {
    let mut block = parsed_block(3379902).await;
    let real = block.extrinsics[3].clone();
    let other = block.extrinsics[1].clone();

    let changed = |last: u8, index: u32| {
        let mut extrinsic = real.clone();
        extrinsic.index = index;
        let call = extrinsic.call.as_mut().unwrap();
        let mut bytes = unhex(call.args["midnight_tx"].as_str().unwrap());
        *bytes.last_mut().unwrap() = last;
        call.args["midnight_tx"] = hex::encode(bytes).into();
        extrinsic
    };

    block.extrinsics.push(changed(1, 4));
    block
        .extrinsics
        .push(midnight::Extrinsic { index: 5, ..other });
    block.extrinsics.push(changed(2, 6));
    block
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_come_out_in_block_order() {
    let out = split(vec![applied(
        3379902,
        block_with_three_transactions().await,
    )])
    .await;

    let found: Vec<_> = out
        .iter()
        .map(|event| {
            assert!(matches!(event, ChainEvent::Apply(..)));
            assert_eq!(event.point(), &point(3379902));
            let tx = transaction(event);
            (tx.extrinsic, *tx.bytes.last().unwrap())
        })
        .collect();

    // The real transaction ends its extrinsic.
    let real_last = *given_extrinsic(3379902, 3).last().unwrap();

    assert_eq!(found, [(3, real_last), (4, 1), (6, 2)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undone_block_undoes_its_transactions_last_first() {
    let block = block_with_three_transactions().await;
    let undo = ChainEvent::Undo(point(3379902), midnight::Record::ParsedBlock(block).into());

    let out = split(vec![undo]).await;

    let found: Vec<_> = out
        .iter()
        .map(|event| {
            assert!(matches!(event, ChainEvent::Undo(..)), "{event:?}");
            assert_eq!(event.point(), &point(3379902));
            transaction(event).extrinsic
        })
        .collect();

    assert_eq!(found, [6, 4, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn resets_and_other_records_pass_through_untouched() {
    let cardano = Record::Cardano(cardano::Record::CborBlock(vec![0x82, 0x00]));
    let json = Record::GenericJson(json!({ "tag": "hello" }));

    let events = vec![
        ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
        ChainEvent::Undo(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
        ChainEvent::Reset(point(3379900)),
        ChainEvent::Apply(point(3379901), cardano),
        ChainEvent::Apply(point(3379901), json),
    ];

    let out = split(events.clone()).await;

    let as_json = |events: Vec<ChainEvent>| -> Vec<Value> {
        events
            .into_iter()
            .map(|event| event.into_json(Chain::Midnight))
            .collect()
    };

    assert_eq!(as_json(out), as_json(events));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_extrinsic_that_could_not_be_read_gives_no_transaction() {
    let mut block = parsed_block(3379902).await;
    block.extrinsics[3].call = Err("cannot read it".into());

    let mut events = vec![applied(3379902, block)];
    events.push(ChainEvent::Reset(point(3379902)));

    let out = split(events).await;

    assert!(matches!(out.as_slice(), [ChainEvent::Reset(_)]), "{out:?}");
}
