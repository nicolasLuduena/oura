//! Midnight's `ParseTransaction` filter: it reads each raw Midnight
//! transaction with the Midnight ledger into a transaction record.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    metadata, parse_block, point, preprod_ledger_8_transaction, preprod_transaction, raw_block,
    split_block, PREPROD, PREPROD_VERSION,
};
use common::run_stage_on;
use oura::filters;
use oura::framework::midnight::{Phase, RawTransaction, Transaction};
use oura::framework::*;
use serde_json::{json, Value};

const HASH: &str = "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45";

fn parse_transaction() -> filters::Config {
    filters::Config::Midnight(filters::midnight::Config::ParseTransaction(
        Default::default(),
    ))
}

async fn parse(events: Vec<ChainEvent>) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, parse_transaction(), events, None).await
}

/// The fixture transaction as a raw transaction record, with `bytes`.
fn raw(bytes: Vec<u8>) -> Record {
    midnight::Record::RawTransaction(RawTransaction {
        extrinsic: 3,
        block_time: Some(1794420840000),
        bytes,
    })
    .into()
}

fn transaction(event: &ChainEvent) -> &Transaction {
    match event.record() {
        Some(Record::Midnight(midnight::Record::Transaction(tx))) => tx,
        other => panic!("expected a Midnight transaction, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_transaction_becomes_the_transaction_it_holds() {
    let out = parse(vec![ChainEvent::Apply(
        point(3379902),
        raw(preprod_transaction()),
    )])
    .await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Apply(..)));
    assert_eq!(out[0].point(), &point(3379902));

    let tx = transaction(&out[0]);
    assert_eq!(tx.extrinsic, 3);
    assert_eq!(tx.block_time, Some(1794420840000));
    assert_eq!(tx.bytes, preprod_transaction());

    let details = tx.details.as_ref().unwrap();
    assert_eq!(hex::encode(details.hash), HASH);
    assert_eq!(details.ledger_version, 9);
}

/// A stand-in point for the Ledger 8 fixture transaction: the tests have no
/// block from before preprod's Ledger 9 fork, so this one starts from the raw
/// transaction record, not from a block.
fn ledger_8_point() -> Point {
    Point::Specific(3348427, vec![0; 32])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_ledger_8_transaction_becomes_the_transaction_it_holds() {
    let raw = midnight::Record::RawTransaction(RawTransaction {
        extrinsic: 1,
        block_time: None,
        bytes: preprod_ledger_8_transaction(),
    });

    let out = parse(vec![
        ChainEvent::Apply(ledger_8_point(), raw.clone().into()),
        ChainEvent::Undo(ledger_8_point(), raw.into()),
    ])
    .await;

    assert_eq!(out.len(), 2, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Apply(..)), "{:?}", out[0]);
    assert!(matches!(&out[1], ChainEvent::Undo(..)), "{:?}", out[1]);

    for event in &out {
        assert_eq!(event.point(), &ledger_8_point());

        let tx = transaction(event);
        assert_eq!(tx.extrinsic, 1);
        assert_eq!(tx.block_time, None);
        assert_eq!(tx.bytes, preprod_ledger_8_transaction());

        let details = tx.details.as_ref().unwrap();
        assert_eq!(
            hex::encode(details.hash),
            "ab764653a595a0c67ada025c9cb89d1759bd111f0a5d717cb0aa69c56beafaf9"
        );
        assert_eq!(details.ledger_version, 8);
        assert_eq!(
            details.contract_actions[0].entry_point.as_deref(),
            Some("attest")
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_cannot_be_read_goes_on_with_why_and_the_next_one_is_read() {
    let mut other =
        b"midnight:transaction[v99](signature[v9],proof,pedersen-schnorr[v9]):".to_vec();
    other.extend([1, 2, 3]);
    let mut cut = preprod_transaction();
    cut.truncate(cut.len() / 2);

    let out = parse(vec![
        ChainEvent::Apply(point(3379902), raw(other.clone())),
        ChainEvent::Apply(point(3379902), raw(cut.clone())),
        ChainEvent::Apply(point(3379902), raw(preprod_transaction())),
    ])
    .await;

    assert_eq!(out.len(), 3, "{out:?}");

    let unsupported = transaction(&out[0]);
    assert_eq!(unsupported.bytes, other);
    assert_eq!(unsupported.extrinsic, 3);
    let error = unsupported.details.as_ref().unwrap_err();
    assert!(
        error.contains("does not read this ledger version") && error.contains("transaction[v99]"),
        "{error}"
    );

    let malformed = transaction(&out[1]);
    assert_eq!(malformed.bytes, cut);
    let error = malformed.details.as_ref().unwrap_err();
    assert!(error.contains("malformed"), "{error}");

    assert!(transaction(&out[2]).details.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undone_raw_transaction_is_an_undone_transaction() {
    let out = parse(vec![ChainEvent::Undo(
        point(3379902),
        raw(preprod_transaction()),
    )])
    .await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Undo(..)), "{:?}", out[0]);
    assert_eq!(out[0].point(), &point(3379902));
    assert_eq!(
        hex::encode(transaction(&out[0]).details.as_ref().unwrap().hash),
        HASH
    );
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

    let out = parse(events.clone()).await;

    let as_json = |events: Vec<ChainEvent>| -> Vec<Value> {
        events
            .into_iter()
            .map(|event| event.into_json(Chain::Midnight))
            .collect()
    };

    assert_eq!(as_json(out), as_json(events));
}

/// Runs `events` through `filter` and gives what comes out.
async fn through(filter: filters::Config, events: Vec<ChainEvent>) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, filter, events, None).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_block_gives_its_transaction_with_the_hash_the_chain_reports() {
    let parsed = through(
        parse_block(),
        vec![
            ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ],
    )
    .await;

    let raw = through(split_block(), parsed.clone()).await;
    let out = parse(raw).await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].point(), &point(3379902));

    let tx = transaction(&out[0]);
    assert_eq!(tx.extrinsic, 3);

    // The hash the chain gives the transaction, in the `Midnight.TxApplied`
    // runtime event of the extrinsic that carries it.
    let reported = match parsed[0].record() {
        Some(Record::Midnight(midnight::Record::ParsedBlock(block))) => block
            .events
            .as_ref()
            .unwrap()
            .iter()
            .find(|event| {
                event.phase == Phase::ApplyExtrinsic(tx.extrinsic)
                    && event.pallet == "Midnight"
                    && event.name == "TxApplied"
            })
            .map(|event| event.fields["0"]["tx_hash"].as_str().unwrap().to_string())
            .unwrap(),
        other => panic!("expected a parsed Midnight block, got {other:?}"),
    };

    assert_eq!(tx.block_time, Some(1794420840000));
    assert_eq!(hex::encode(tx.details.as_ref().unwrap().hash), reported);
    assert_eq!(reported, HASH);
}
