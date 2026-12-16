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

/// Writes each event's JSON envelope, as [`serde_json::Value::from`] encodes
/// `ChainEvent`, to the golden file `name`, one line per event.
fn assert_golden(name: &str, events: Vec<ChainEvent>) {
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

/// The Midnight record kinds, from real preprod blocks: 3379901, which holds
/// no Midnight transaction, and 3379902, which holds one.
#[cfg(feature = "midnight")]
mod midnight_records {
    use super::*;
    use common::midnight::{
        metadata, parse_block, point, preprod_metadata, raw_block, runtime_events, split_block,
        system_transaction_bytes, PREPROD, PREPROD_VERSION,
    };
    use common::run_stage_on;
    use std::sync::Arc;

    use oura::framework::midnight::{
        ledger, ExtrinsicEvents, RawTransaction, Transaction, TransactionKind,
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_parsed_block_json() {
        let events = vec![
            ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379901), raw_block(3379901, PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(2)).await;

        assert_eq!(parsed.len(), 2);
        assert_golden("midnight_parsed_block.jsonl", parsed);
    }

    /// Block 3379902's one Midnight transaction, applied, then undone.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_raw_transaction_json() {
        let events = vec![
            ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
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
        assert_golden("midnight_raw_transaction.jsonl", txs);
    }

    /// Block 3379902's one Midnight transaction, as a raw transaction record.
    async fn raw_transaction() -> ChainEvent {
        let events = vec![
            ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(1)).await;

        let raw = run_stage_on(PREPROD, split_block(), parsed, Some(1)).await;

        raw[0].clone()
    }

    fn parse_transaction() -> filters::Config {
        filters::Config::MidnightParseTransaction(Default::default())
    }

    fn is_transaction(event: &ChainEvent) -> bool {
        matches!(
            event.record(),
            Some(Record::Midnight(midnight::Record::Transaction(_)))
        )
    }

    /// Block 3379902's one Midnight transaction, read, then the same
    /// transaction with its last byte cut off, which cannot be read and
    /// still has the hash its extrinsic's events report. The contract event
    /// that follows the first is left out: it has its own golden file.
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

        let sent = run_stage_on(PREPROD, parse_transaction(), vec![raw, cut], Some(3)).await;
        assert_eq!(sent.len(), 3);

        let txs: Vec<_> = sent.into_iter().filter(is_transaction).collect();

        assert_eq!(txs.len(), 2);
        assert_golden("midnight_transaction.jsonl", txs);
    }

    /// The contract event of block 3379902's one Midnight transaction, as it
    /// follows the transaction, then as it goes before it when the
    /// transaction is undone.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_contract_event_json() {
        let raw = raw_transaction().await;

        let undo = match raw.clone() {
            ChainEvent::Apply(point, record) => ChainEvent::Undo(point, record),
            other => panic!("expected an applied raw transaction, got {other:?}"),
        };

        let sent = run_stage_on(PREPROD, parse_transaction(), vec![raw, undo], Some(4)).await;
        assert_eq!(sent.len(), 4);

        let events: Vec<_> = sent
            .into_iter()
            .filter(|event| !is_transaction(event))
            .collect();

        assert_eq!(events.len(), 2);
        assert_golden("midnight_contract_event.jsonl", events);
    }

    /// A Ledger 8 transaction from preprod, read from a raw transaction
    /// record: there is no block fixture from before preprod's Ledger 9 fork,
    /// so its point, extrinsic and block time are stand-ins.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_transaction_ledger_8_json() {
        let raw = midnight::Record::RawTransaction(RawTransaction {
            extrinsic: 1,
            kind: TransactionKind::Regular,
            block_time: None,
            bytes: common::midnight::preprod_ledger_8_transaction(),
            events: ExtrinsicEvents::Read(vec![]),
        });

        let txs = run_stage_on(
            PREPROD,
            parse_transaction(),
            vec![ChainEvent::Apply(
                Point::Specific(3348427, vec![0; 32]),
                raw.into(),
            )],
            Some(1),
        )
        .await;

        assert_eq!(txs.len(), 1);
        assert_golden("midnight_transaction_ledger_8.jsonl", txs);
    }

    /// A Ledger 9 transaction whose one call logs one event and has two
    /// `log` operations that gave none, with `contract_events` in place of
    /// its events.
    fn transaction(contract_events: ledger::ContractEvents) -> Record {
        let unreadable_logs = match contract_events {
            ledger::ContractEvents::Read(_) => Some(2),
            _ => None,
        };

        let details = ledger::Transaction {
            hash: [9; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: Some(1000),
            contract_actions: vec![ledger::ContractAction {
                segment: 1,
                parts: vec![ledger::Part::Guaranteed],
                kind: ledger::ActionKind::Call,
                contract: [5; 32],
                entry_point: Some("go".into()),
                unreadable_logs,
            }],
            unshielded_inputs: vec![],
            unshielded_outputs: vec![],
            shielded_offers: vec![],
            dust_actions: Default::default(),
            contract_events,
        };

        midnight::Record::Transaction(Transaction {
            extrinsic: 4,
            block_time: None,
            outcome: midnight::outcome::settle(None, Err("no events")),
            details: Ok(Arc::new(details)),
            bytes: vec![],
        })
        .into()
    }

    /// A transaction built here, not read from the chain, that took effect in
    /// part, with runtime events built as `ParseBlock` gives them, then its
    /// two contract events. The node lists as spent its guaranteed coin and
    /// the fallible coin of its intent at segment 1, so segment 1 took
    /// effect; nothing settles its intent at segment 2, which deploys
    /// contract `[20; 32]`, or its fallible shielded offer at segment 3, of
    /// no intent.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_transaction_partly_applied_json() {
        use common::midnight::runtime_events::{
            extrinsic_success, tx_partial_success, unshielded_tokens,
        };
        use ledger::{ActionKind, Part};

        let action = |segment, parts: &[Part], kind, contract: u8| ledger::ContractAction {
            segment,
            parts: parts.to_vec(),
            kind,
            contract: [contract; 32],
            entry_point: (kind == ActionKind::Call).then(|| "go".into()),
            unreadable_logs: Some(0),
        };
        let input = |segment, part, output_no| ledger::UnshieldedInput {
            segment,
            part,
            owner: [1; 32],
            token_type: [0; 32],
            value: 10,
            intent_hash: [7; 32],
            output_no,
        };
        let offer = |segment, part| ledger::ShieldedOffer {
            segment,
            part,
            inputs: 1,
            outputs: 0,
            transients: 0,
        };
        let event = |action, part, name: &str| {
            let mut data = name.as_bytes().to_vec();
            data.resize(32, 0);
            ledger::ContractEvent {
                action,
                part,
                version: 1,
                event_type: ledger::EventType::Misc,
                data,
            }
        };

        let details = ledger::Transaction {
            hash: [9; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: Some(1000),
            contract_actions: vec![
                action(1, &[Part::Guaranteed, Part::Fallible], ActionKind::Call, 10),
                action(2, &[Part::Fallible], ActionKind::Deploy, 20),
            ],
            unshielded_inputs: vec![
                input(1, Part::Guaranteed, 0),
                input(1, Part::Fallible, 1),
                input(2, Part::Fallible, 2),
            ],
            unshielded_outputs: vec![],
            shielded_offers: vec![offer(0, Part::Guaranteed), offer(3, Part::Fallible)],
            dust_actions: Default::default(),
            contract_events: ledger::ContractEvents::Read(vec![
                event(0, Part::Guaranteed, "Kept"),
                event(0, Part::Fallible, "AlsoKept"),
            ]),
        };

        let events = [
            unshielded_tokens(&[([7; 32], 0), ([7; 32], 1)]),
            tx_partial_success([9; 32]),
            extrinsic_success(),
        ];
        let events: Vec<_> = events.iter().collect();
        let outcome = midnight::outcome::settle(Some(&details), Ok(&events));

        let tx = Transaction {
            extrinsic: 3,
            block_time: Some(1794420840000),
            outcome,
            details: Ok(Arc::new(details)),
            bytes: vec![],
        };

        let point = Point::Specific(3379902, vec![0; 32]);
        let records = std::iter::once(midnight::Record::Transaction(tx.clone()))
            .chain(
                tx.contract_events()
                    .into_iter()
                    .map(midnight::Record::ContractEvent),
            )
            .map(|record| ChainEvent::Apply(point.clone(), record.into()))
            .collect();

        assert_golden("midnight_transaction_partly_applied.jsonl", records);
    }

    /// The keys of `record`'s JSON that say what its contract calls log.
    fn event_keys(record: Record) -> serde_json::Value {
        let json = serde_json::Value::from(record);
        let keys = [
            "contract_event_count",
            "unreadable_log_count",
            "contract_events_error",
        ];

        keys.iter()
            .filter_map(|key| Some((key.to_string(), json.get(key)?.clone())))
            .chain([(
                "action_unreadable_log_count".to_string(),
                json["contract_actions"][0]["unreadable_log_count"].clone(),
            )])
            .collect::<serde_json::Map<_, _>>()
            .into()
    }

    #[test]
    fn a_transaction_counts_the_logs_that_gave_no_event() {
        let event = ledger::ContractEvent {
            action: 0,
            part: ledger::Part::Guaranteed,
            version: 0,
            event_type: ledger::EventType::Misc,
            data: vec![7],
        };

        let read = transaction(ledger::ContractEvents::Read(vec![event]));

        assert_eq!(
            event_keys(read),
            serde_json::json!({
                "contract_event_count": 1,
                "unreadable_log_count": 2,
                "action_unreadable_log_count": 2,
            })
        );
    }

    #[test]
    fn a_transaction_whose_events_were_not_read_says_why() {
        let refused = transaction(ledger::ContractEvents::Refused("they log too much".into()));

        assert_eq!(
            event_keys(refused),
            serde_json::json!({
                "contract_event_count": null,
                "unreadable_log_count": null,
                "contract_events_error": "they log too much",
                "action_unreadable_log_count": null,
            })
        );
    }

    /// The two real preprod blocks: 3379901, which holds no Midnight
    /// transaction, and 3379902, which holds one.
    #[test]
    fn midnight_raw_block_json() {
        let mut events = vec![];

        for height in [3379901, 3379902] {
            let record = raw_block(height, PREPROD_VERSION);
            events.push(ChainEvent::Apply(point(height), record.clone().into()));
            events.push(ChainEvent::Undo(point(height), record.into()));
        }

        events.push(ChainEvent::Reset(point(3379902)));

        assert_golden("midnight_raw_block.jsonl", events);
    }

    #[test]
    fn midnight_metadata_json() {
        let real = preprod_metadata();

        // The whole metadata is about 118 KB, so the golden pins only its
        // first bytes. Its full length and round-trip are still checked, so
        // truncating the payload fails.
        assert_eq!(real.len(), 118_290);
        let full = midnight::Record::Metadata(midnight::RuntimeMetadata {
            runtime_version: PREPROD_VERSION,
            bytes: real.clone(),
        });
        let full = serde_json::Value::from(full);
        let serialized = full["metadata"].as_str().expect("metadata is hex text");
        assert_eq!(serialized.len(), real.len() * 2);
        assert_eq!(hex::decode(serialized).unwrap(), real);

        let prefix = midnight::Record::Metadata(midnight::RuntimeMetadata {
            runtime_version: PREPROD_VERSION,
            bytes: real[..16].to_vec(),
        });

        assert_golden(
            "midnight_metadata.jsonl",
            vec![ChainEvent::Apply(point(3379900), prefix.into())],
        );
    }

    /// A constructed Ledger 9 system transaction, with the runtime events of
    /// the extrinsic that carries it: the raw transaction record SplitBlock
    /// gives it as, then the system transaction ParseTransaction reads from
    /// it.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_system_transaction_json() {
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

        let point = point(3379902);
        let raw = ChainEvent::Apply(point.clone(), raw.into());
        let sent = run_stage_on(PREPROD, parse_transaction(), vec![raw.clone()], Some(1)).await;

        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(matches!(
            sent[0].record(),
            Some(Record::Midnight(midnight::Record::SystemTransaction(_)))
        ));

        let mut events = vec![raw];
        events.extend(sent);
        assert_golden("midnight_system_transaction.jsonl", events);
    }

    /// Block 3379902's Midnight transaction after SplitBlock cannot read its
    /// `midnight_tx` argument: an unreadable-transaction record with the
    /// error and the extrinsic's runtime events.
    #[tokio::test(flavor = "multi_thread")]
    async fn midnight_unreadable_transaction_json() {
        let events = vec![
            ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ];

        let parsed = run_stage_on(PREPROD, parse_block(), events, Some(1)).await;
        assert_eq!(parsed.len(), 1, "{parsed:?}");

        let mut block = match parsed[0].clone() {
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ParsedBlock(block))) => block,
            other => panic!("expected an applied parsed block, got {other:?}"),
        };
        block.extrinsics[3].call.as_mut().unwrap().args["midnight_tx"] = "not hex".into();

        let out = run_stage_on(
            PREPROD,
            split_block(),
            vec![ChainEvent::Apply(
                point(3379902),
                midnight::Record::ParsedBlock(block).into(),
            )],
            Some(1),
        )
        .await;

        assert_eq!(out.len(), 1, "{out:?}");
        assert!(matches!(
            out[0].record(),
            Some(Record::Midnight(midnight::Record::UnreadableTransaction(_)))
        ));
        assert_golden("midnight_unreadable_transaction.jsonl", out);
    }
}
