//! Midnight's `ParseTransaction` filter: it reads each raw Midnight
//! transaction with the Midnight ledger into a transaction record.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    metadata, parse_block, point, preprod_transaction, raw_block, raw_block_with_events,
    runtime_events, split_block, system_transaction_bytes, PREPROD, PREPROD_VERSION,
};
use common::run_stage_on;
use oura::filters;
use oura::framework::midnight::{
    ExtrinsicEvents, Phase, RawTransaction, Status, Transaction, TransactionKind,
    UnreadableTransaction,
};
use oura::framework::*;
use serde_json::{json, Value};

const HASH: &str = "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45";

fn parse_transaction() -> filters::Config {
    filters::Config::MidnightParseTransaction(Default::default())
}

/// What the filter sends for `events`, once it has sent `expected` events.
async fn parse(events: Vec<ChainEvent>, expected: usize) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, parse_transaction(), events, Some(expected)).await
}

/// The fixture transaction as a raw transaction record, with `bytes`, and
/// an empty list of runtime events: it was not made by `SplitBlock`.
fn raw(bytes: Vec<u8>) -> Record {
    midnight::Record::RawTransaction(RawTransaction {
        extrinsic: 3,
        kind: TransactionKind::Regular,
        block_time: Some(1794420840000),
        bytes,
        events: ExtrinsicEvents::Read(vec![]),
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
    let out = parse(
        vec![ChainEvent::Apply(
            point(3379902),
            raw(preprod_transaction()),
        )],
        1,
    )
    .await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(out[0], ChainEvent::Apply(..)), "{:?}", out[0]);
    assert_eq!(out[0].point(), &point(3379902));

    let tx = transaction(&out[0]);
    assert_eq!(tx.extrinsic, 3);
    assert_eq!(tx.block_time, Some(1794420840000));
    assert_eq!(tx.bytes, preprod_transaction());

    let details = tx.details.as_ref().unwrap();
    assert_eq!(hex::encode(details.hash), HASH);
    assert_eq!(details.ledger_version, 9);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_cannot_be_read_goes_on_with_why_and_the_next_one_is_read() {
    let mut other =
        b"midnight:transaction[v99](signature[v9],proof,pedersen-schnorr[v9]):".to_vec();
    other.extend([1, 2, 3]);
    let mut cut = preprod_transaction();
    cut.truncate(cut.len() / 2);

    let out = parse(
        vec![
            ChainEvent::Apply(point(3379902), raw(other.clone())),
            ChainEvent::Apply(point(3379902), raw(cut.clone())),
            ChainEvent::Apply(point(3379902), raw(preprod_transaction())),
        ],
        3,
    )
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
async fn an_undone_raw_transaction_undoes_its_transaction() {
    let out = parse(
        vec![ChainEvent::Undo(point(3379902), raw(preprod_transaction()))],
        1,
    )
    .await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(out[0], ChainEvent::Undo(..)), "{:?}", out[0]);
    assert_eq!(out[0].point(), &point(3379902));
    assert_eq!(
        hex::encode(transaction(&out[0]).details.as_ref().unwrap().hash),
        HASH
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_system_transaction_comes_out_as_a_system_record() {
    // The fixtures hold no system transaction, so these bytes name a ledger
    // version Oura does not read and the record carries the reason. What this
    // checks is the routing: a `system` kind never becomes a `Transaction`,
    // which would be read as a user's transaction and report the wrong hash.
    let raw = midnight::Record::RawTransaction(RawTransaction {
        extrinsic: 1,
        kind: TransactionKind::System,
        block_time: None,
        bytes: b"midnight:system-transaction[v0]:".to_vec(),
        events: ExtrinsicEvents::Read(vec![]),
    });

    let out = parse(vec![ChainEvent::Apply(point(3379902), raw.into())], 1).await;

    assert_eq!(out.len(), 1, "{out:?}");

    match out[0].record() {
        Some(Record::Midnight(midnight::Record::SystemTransaction(tx))) => {
            assert_eq!(tx.extrinsic, 1);
            assert_eq!(tx.block_time, None);
            assert!(tx.details.is_err(), "the bytes name no version Oura reads");
            assert!(matches!(tx.outcome.status, Status::Unknown(_)));
        }
        other => panic!("expected a system transaction, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_readable_system_transaction_reports_its_variant_status_hash_and_json() {
    let bytes = system_transaction_bytes();
    let reported = [7; 32];
    let raw = midnight::Record::RawTransaction(RawTransaction {
        extrinsic: 3,
        kind: TransactionKind::System,
        block_time: Some(1794420840000),
        bytes: bytes.clone(),
        events: ExtrinsicEvents::Read(vec![
            (0, runtime_events::system_applied_event(&bytes, reported)),
            (1, runtime_events::extrinsic_success()),
        ]),
    });

    let out = parse(vec![ChainEvent::Apply(point(3379902), raw.into())], 1).await;

    assert_eq!(out.len(), 1, "{out:?}");
    let record = out[0].record().unwrap().clone();
    let Some(Record::Midnight(midnight::Record::SystemTransaction(tx))) = &out[0].record() else {
        panic!("expected a system transaction, got {out:?}");
    };

    assert_eq!(tx.extrinsic, 3);
    assert_eq!(tx.block_time, Some(1794420840000));
    assert_eq!(tx.outcome.status, Status::Applied);
    assert_eq!(tx.outcome.reported_hash, Some(reported));
    let details = tx.details.as_ref().unwrap();
    assert_eq!(details.ledger_version, 9);
    assert_eq!(details.variant, "unlock_to_treasury");

    let json = Value::from(record);
    assert_eq!(json["extrinsic"], 3);
    assert_eq!(json["kind"], "system");
    assert_eq!(json["block_time"], 1794420840000u64);
    assert_eq!(json["status"], "applied");
    assert_eq!(json["reported_hash"], hex::encode(reported));
    assert_eq!(json["ledger_version"], 9);
    assert_eq!(json["variant"], "unlock_to_treasury");
    assert_eq!(json["hex"], hex::encode(&bytes));
    assert!(json.get("status_error").is_none());
    assert!(json.get("error").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn resets_and_other_records_pass_through_untouched() {
    let cardano = Record::Cardano(cardano::Record::CborBlock(vec![0x82, 0x00]));
    let json = Record::GenericJson(json!({ "tag": "hello" }));
    let unreadable = midnight::Record::UnreadableTransaction(UnreadableTransaction {
        extrinsic: 5,
        kind: Some(TransactionKind::Regular),
        block_time: Some(1794420840000),
        error: "the midnight_tx argument is not hex-encoded bytes".into(),
        events: ExtrinsicEvents::Unreadable("the events are cut short".into()),
    });

    let events = vec![
        ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
        ChainEvent::Undo(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
        ChainEvent::Reset(point(3379900)),
        ChainEvent::Apply(point(3379901), cardano),
        ChainEvent::Apply(point(3379901), json),
        ChainEvent::Apply(point(3379901), unreadable.into()),
    ];

    let out = parse(events.clone(), 7).await;

    let as_json =
        |events: Vec<ChainEvent>| -> Vec<Value> { events.into_iter().map(Value::from).collect() };

    assert_eq!(as_json(out), as_json(events));
}

/// Runs `events` through `filter` and gives what comes out, once it has
/// sent `expected` events.
async fn through(
    filter: filters::Config,
    events: Vec<ChainEvent>,
    expected: usize,
) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, filter, events, Some(expected)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_block_gives_its_transaction_with_the_hash_the_chain_reports() {
    let parsed = through(
        parse_block(),
        vec![
            ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ],
        1,
    )
    .await;

    let raw = through(split_block(), parsed.clone(), 1).await;
    let out = parse(raw, 1).await;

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

    // The extrinsic's real events: two `Midnight.ContractCall`, then
    // `Midnight.TxApplied` and `System.ExtrinsicSuccess`.
    assert_eq!(tx.outcome.status, Status::Applied);
    assert_eq!(tx.outcome.contract_actions, [Some(true), Some(true)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_transaction_without_runtime_events_has_an_unknown_status() {
    let out = parse(
        vec![ChainEvent::Apply(
            point(3379902),
            raw(preprod_transaction()),
        )],
        1,
    )
    .await;

    let tx = transaction(&out[0]);
    assert!(
        matches!(&tx.outcome.status, Status::Unknown(why) if why.contains("ExtrinsicSuccess")),
        "{:?}",
        tx.outcome.status
    );
    assert_eq!(tx.outcome.contract_actions, [None, None]);
}

/// Runtime events of block 3379902 encoded by hand, as the chain's state
/// holds them, against the preprod runtime's metadata, so that they go
/// through the real decoder. The fixture blocks hold only applied
/// transactions; these hold the other outcomes. Each is SCALE: a list of
/// records, each a phase, an event and its topics.
mod encoded {
    use parity_scale_codec::{Compact, Encode};

    /// The pallets' places in the preprod runtime's event enum.
    const SYSTEM: u8 = 0;
    const MIDNIGHT: u8 = 5;

    /// The events of extrinsics 0 to 2, which went through, then `events`
    /// for extrinsic 3, which carries the block's Midnight transaction.
    pub fn block_events(events: Vec<Vec<u8>>) -> Vec<u8> {
        let records: Vec<Vec<u8>> = (0..3)
            .map(|extrinsic| record(extrinsic, extrinsic_success()))
            .chain(events.into_iter().map(|event| record(3, event)))
            .collect();

        let mut bytes = Compact(records.len() as u32).encode();
        bytes.extend(records.concat());
        bytes
    }

    /// An event of the `ApplyExtrinsic` phase of `extrinsic`, without
    /// topics.
    fn record(extrinsic: u32, event: Vec<u8>) -> Vec<u8> {
        let mut bytes = vec![0];
        bytes.extend(extrinsic.encode());
        bytes.extend(event);
        bytes.push(0);
        bytes
    }

    /// What `frame_system` says of a dispatch: its weight, then its class
    /// (`Normal`) and whether it pays a fee (`Yes`).
    fn dispatch_info() -> Vec<u8> {
        let mut bytes = Compact(1u64).encode();
        bytes.extend(Compact(0u64).encode());
        bytes.extend([0, 0]);
        bytes
    }

    pub fn extrinsic_success() -> Vec<u8> {
        [vec![SYSTEM, 0], dispatch_info()].concat()
    }

    /// `System.ExtrinsicFailed` with the Midnight pallet's `Transaction`
    /// error.
    pub fn extrinsic_failed() -> Vec<u8> {
        [vec![SYSTEM, 1, 3, MIDNIGHT, 3, 0, 0, 0], dispatch_info()].concat()
    }

    pub fn tx_applied(hash: [u8; 32]) -> Vec<u8> {
        [vec![MIDNIGHT, 2], hash.to_vec()].concat()
    }

    pub fn tx_partial_success(hash: [u8; 32]) -> Vec<u8> {
        [vec![MIDNIGHT, 7], hash.to_vec()].concat()
    }

    pub fn contract_call(hash: [u8; 32], contract: &str) -> Vec<u8> {
        let mut address = b"midnight:contract-address[v2]:".to_vec();
        address.extend(hex::decode(contract).unwrap());
        [vec![MIDNIGHT, 0], hash.to_vec(), address.encode()].concat()
    }
}

/// The fixture transaction's two contracts: the first call's, then the
/// second's.
const CONTRACTS: [&str; 2] = [
    "68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7",
    "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e",
];

fn hash() -> [u8; 32] {
    hex::decode(HASH).unwrap().try_into().unwrap()
}

/// Block 3379902, with `events` as its runtime events, through `ParseBlock`,
/// `SplitBlock` and `ParseTransaction`: its transaction record. Contract-event
/// records, and event-first undo ordering, are not emitted in this layer.
async fn the_whole_path(events: Vec<u8>) -> Vec<ChainEvent> {
    let parsed = through(
        parse_block(),
        vec![
            ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(
                point(3379902),
                raw_block_with_events(3379902, PREPROD_VERSION, events).into(),
            ),
        ],
        1,
    )
    .await;

    let raw = through(split_block(), parsed, 1).await;
    parse(raw, 1).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partly_applied_transaction_of_hand_encoded_events_marks_its_guaranteed_part() {
    // Both calls are guaranteed only, so they took effect. The node reports
    // them both, as one of its versions reports every call of a partly
    // applied transaction; the reports settle nothing either way.
    let out = the_whole_path(encoded::block_events(vec![
        encoded::contract_call(hash(), CONTRACTS[0]),
        encoded::contract_call(hash(), CONTRACTS[1]),
        encoded::tx_partial_success(hash()),
        encoded::extrinsic_success(),
    ]))
    .await;

    let tx = transaction(&out[0]);
    assert_eq!(tx.outcome.status, Status::PartlyApplied);
    assert_eq!(tx.outcome.contract_actions, [Some(true), Some(true)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_transaction_of_hand_encoded_events_took_no_effect() {
    let out = the_whole_path(encoded::block_events(vec![encoded::extrinsic_failed()])).await;

    let tx = transaction(&out[0]);
    assert_eq!(tx.outcome.status, Status::Failed);
    assert_eq!(tx.outcome.contract_actions, [Some(false), Some(false)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn hand_encoded_events_that_name_another_transaction_leave_the_status_unknown() {
    let out = the_whole_path(encoded::block_events(vec![
        encoded::tx_applied([7; 32]),
        encoded::extrinsic_success(),
    ]))
    .await;

    let tx = transaction(&out[0]);
    let Status::Unknown(why) = &tx.outcome.status else {
        panic!("expected an unknown status, got {:?}", tx.outcome.status);
    };
    assert!(
        why.contains(&hex::encode([7; 32])) && why.contains(HASH),
        "{why}"
    );
    assert_eq!(tx.outcome.contract_actions, [None, None]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_whose_events_cannot_be_read_gives_its_transaction_an_unknown_status() {
    // 2^60 - 1 events, in compact form, and nothing after.
    let out = the_whole_path(hex::decode("13ffffffffffffff0f").unwrap()).await;

    let tx = transaction(&out[0]);
    let Status::Unknown(why) = &tx.outcome.status else {
        panic!("expected an unknown status, got {:?}", tx.outcome.status);
    };
    assert!(why.contains("could not be read"), "{why}");
}
