//! Midnight's `SplitBlock` filter: it turns a parsed Midnight block into one
//! raw transaction record per Midnight transaction.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    metadata, parse_block, point, preprod_block, raw_block, split_block, unhex, PREPROD,
    PREPROD_VERSION,
};
use common::run_stage_on;
use oura::framework::midnight::{
    ExtrinsicEvents, RawTransaction, TransactionKind, UnreadableTransaction,
};
use oura::framework::*;
use serde_json::{json, Value};

/// What the filter sends for `events`, once it has sent `expected` events.
async fn split(events: Vec<ChainEvent>, expected: usize) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, split_block(), events, Some(expected)).await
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

fn unreadable_transaction(event: &ChainEvent) -> &UnreadableTransaction {
    match event.record() {
        Some(Record::Midnight(midnight::Record::UnreadableTransaction(tx))) => tx,
        other => panic!("expected an unreadable Midnight transaction, got {other:?}"),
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
    let out = split(vec![applied(3379902, parsed_block(3379902).await)], 1).await;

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
async fn a_real_transaction_carries_the_runtime_events_of_its_extrinsic() {
    let out = split(vec![applied(3379902, parsed_block(3379902).await)], 1).await;

    let ExtrinsicEvents::Read(events) = &transaction(&out[0]).events else {
        panic!("expected the transaction's events");
    };

    // The block's events 3 to 6 are those of extrinsic 3, which carries it.
    let names: Vec<_> = events
        .iter()
        .map(|(index, event)| (*index, format!("{}.{}", event.pallet, event.name)))
        .collect();
    assert_eq!(
        names,
        [
            (3, "Midnight.ContractCall".to_string()),
            (4, "Midnight.ContractCall".to_string()),
            (5, "Midnight.TxApplied".to_string()),
            (6, "System.ExtrinsicSuccess".to_string()),
        ]
    );

    let json = Value::from(out[0].clone());
    assert_eq!(json["record"]["events"][2]["event"], "TxApplied");
    assert_eq!(json["record"]["events"][2]["index"], 5);
    assert!(json["record"].get("events_error").is_none(), "{json}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_of_a_block_whose_events_could_not_be_read_says_why() {
    let mut block = parsed_block(3379902).await;
    block.events = Err("they are cut short".into());

    let out = split(vec![applied(3379902, block)], 1).await;

    let json = Value::from(out[0].clone());
    assert_eq!(json["record"]["events"], Value::Null);
    assert_eq!(json["record"]["events_error"], "they are cut short");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_says_when_its_block_was_made() {
    let out = split(vec![applied(3379902, parsed_block(3379902).await)], 1).await;

    // The block's `Timestamp.set` extrinsic sets 1794420840000 ms.
    assert_eq!(transaction(&out[0]).block_time, Some(1794420840000));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_block_without_midnight_transactions_gives_none() {
    let block = parsed_block(3379901).await;
    let mut events = vec![applied(3379901, block)];
    // A reset after it shows the stage ran and sent nothing for the block.
    events.push(ChainEvent::Reset(point(3379901)));

    let out = split(events, 1).await;

    // Cardano's `split_block` also emits nothing for a block with no
    // transaction: the block is not passed through as a placeholder.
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
    let out = split(
        vec![applied(3379902, block_with_three_transactions().await)],
        3,
    )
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
async fn an_undone_block_undoes_its_transactions_in_block_order() {
    let block = block_with_three_transactions().await;
    let undo = ChainEvent::Undo(point(3379902), midnight::Record::ParsedBlock(block).into());

    let out = split(vec![undo], 3).await;

    let found: Vec<_> = out
        .iter()
        .map(|event| {
            assert!(matches!(event, ChainEvent::Undo(..)), "{event:?}");
            assert_eq!(event.point(), &point(3379902));
            transaction(event).extrinsic
        })
        .collect();

    // In block order, the same on undo as on apply, as Cardano's
    // `split_block` and `ChainEvent::try_map_record_to_many` do: the records
    // `split` returns are mapped in order, never reversed.
    assert_eq!(found, [3, 4, 6]);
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

    let out = split(events.clone(), 6).await;

    let as_json =
        |events: Vec<ChainEvent>| -> Vec<Value> { events.into_iter().map(Value::from).collect() };

    assert_eq!(as_json(out), as_json(events));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_readable_timestamp_wins_when_a_block_has_two() {
    let mut block = parsed_block(3379902).await;
    let mut second = block.extrinsics[0].clone();
    second.index = 4;
    second.call.as_mut().unwrap().args["now"] = "1794420900000".into();
    block.extrinsics.push(second);

    let out = split(vec![applied(3379902, block)], 1).await;

    // The block's own Timestamp.set extrinsic is 1794420840000 ms; the later
    // one is ignored.
    assert_eq!(transaction(&out[0]).block_time, Some(1794420840000));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_extrinsic_that_could_not_be_read_gives_an_unreadable_transaction_record() {
    let mut block = parsed_block(3379902).await;
    block.extrinsics[3].call = Err("cannot read it".into());

    let out = split(vec![applied(3379902, block)], 1).await;

    assert_eq!(out.len(), 1, "{out:?}");
    let failure = unreadable_transaction(&out[0]);
    assert_eq!(failure.extrinsic, 3);
    assert_eq!(failure.kind, None);
    assert_eq!(failure.block_time, Some(1794420840000));
    assert!(
        failure.error.contains("cannot read it"),
        "{}",
        failure.error
    );
    assert!(matches!(&failure.events, ExtrinsicEvents::Read(events) if !events.is_empty()));

    let json = Value::from(out[0].clone());
    assert_eq!(json["record"]["extrinsic"], 3);
    assert_eq!(json["record"]["kind"], Value::Null);
    assert!(json["record"].get("error").is_some(), "{json}");
    assert!(json["record"].get("hex").is_none(), "{json}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_whose_argument_is_not_bytes_gives_an_unreadable_transaction_record() {
    let mut block = parsed_block(3379902).await;
    block.extrinsics[3].call.as_mut().unwrap().args["midnight_tx"] = json!("not hex");

    let out = split(vec![applied(3379902, block)], 1).await;

    assert_eq!(out.len(), 1, "{out:?}");
    let failure = unreadable_transaction(&out[0]);
    assert_eq!(failure.extrinsic, 3);
    assert_eq!(failure.kind, Some(TransactionKind::Regular));
    assert_eq!(failure.block_time, Some(1794420840000));
    assert!(failure.error.contains("midnight_tx"), "{}", failure.error);
    assert!(matches!(&failure.events, ExtrinsicEvents::Read(events) if !events.is_empty()));

    let json = Value::from(out[0].clone());
    assert_eq!(json["record"]["kind"], "regular");
    assert!(json["record"]["error"]
        .as_str()
        .unwrap()
        .contains("midnight_tx"));
    assert_eq!(json["record"]["events"][2]["event"], "TxApplied");
}
