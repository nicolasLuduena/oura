//! The `ParseBlock` filter: it reads raw Midnight blocks with the runtime
//! metadata the source sends ahead of them.

#![cfg(feature = "midnight")]

mod common;

use std::time::Duration;

use common::midnight::{
    metadata, parse_block, point, preprod_block, preprod_events, raw_block, raw_block_with_events,
    unhex, PREPROD, PREPROD_VERSION,
};
use common::{run_stage_live, run_stage_on};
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

/// What the filter sends for `events`, once it has sent `expected` events.
async fn parse(events: Vec<ChainEvent>, expected: usize) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, parse_block(), events, Some(expected)).await
}

fn parsed(event: &ChainEvent) -> &midnight::Block {
    match event.record() {
        Some(Record::Midnight(midnight::Record::ParsedBlock(block))) => block,
        other => panic!("expected a parsed Midnight block, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_block_comes_out_as_a_parsed_block_at_its_point() {
    let out = parse(metadata_then_block(3379902), 1).await;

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
    let out = parse(metadata_then_block(3379902), 1).await;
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

    let out = parse(events, 4).await;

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

    let out = parse(events, 2).await;

    assert_eq!(out.len(), 2, "{out:?}");
    assert!(matches!(&out[1], ChainEvent::Undo(..)));
    assert_eq!(parsed(&out[1]).header.height, 3379902);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_metadata_of_the_same_version_is_ignored() {
    let mut events = metadata_then_block(3379902);

    // A source sends the metadata again after a restart. The bytes are not
    // read again: this one is not metadata at all, and the block still parses
    // with the metadata already kept.
    let duplicate = midnight::RuntimeMetadata {
        runtime_version: PREPROD_VERSION,
        bytes: vec![0; 8],
    };
    events.insert(
        1,
        ChainEvent::Apply(point(3379901), midnight::Record::Metadata(duplicate).into()),
    );

    let out = parse(events, 1).await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(parsed(&out[0]).header.height, 3379902);
}

#[tokio::test(flavor = "multi_thread")]
async fn records_the_filter_does_not_read_pass_through_untouched() {
    let json = Record::GenericJson(json!({ "tag": "Greetings" }));
    let cardano = Record::Cardano(cardano::Record::CborBlock(vec![0x82, 0x01, 0x02]));

    let events = vec![
        ChainEvent::Reset(point(3379900)),
        ChainEvent::Apply(point(3379900), json.clone()),
        ChainEvent::Undo(point(3379900), cardano.clone()),
    ];

    let out = parse(events.clone(), 3).await;

    let as_json = |events: &[ChainEvent]| -> Vec<Value> {
        events
            .iter()
            .map(|event| Value::from(event.clone()))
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

/// Runs the filter over `events` and checks that it stops on an error
/// without sending anything on.
async fn assert_stage_stops(events: Vec<ChainEvent>) {
    let running = run_stage_live(PREPROD, parse_block(), events, None).await;

    assert!(running.out.is_empty(), "{:?}", running.out);
    assert_eq!(
        end_of(&running.tether).await,
        Some(gasket::runtime::EndCause::Errored)
    );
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

    assert_stage_stops(events).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_whose_header_and_record_runtime_versions_disagree_stops_the_filter() {
    // Metadata for both versions is present, so only the header/record check
    // can refuse the block rather than selecting the record's version.
    let events = vec![
        ChainEvent::Apply(point(3379900), metadata(PREPROD_VERSION - 1).into()),
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            raw_block(3379902, PREPROD_VERSION - 1).into(),
        ),
    ];

    assert_stage_stops(events).await;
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

    assert_stage_stops(events).await;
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
                events: preprod_events(3379902),
            })
            .into(),
        ),
    ];

    assert_stage_stops(events).await;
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
        events: preprod_events(height),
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

    let out = parse(events, 2).await;
    assert_eq!(out.len(), 2, "{out:?}");

    let block = parsed(&out[0]);
    assert_eq!(block.extrinsics.len(), 4);
    assert!(block.extrinsics[..3].iter().all(|x| x.call.is_ok()));

    let json = Value::from(out[0].clone());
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
    let out = parse(metadata_then_block(3379902), 1).await;
    let json = Value::from(out[0].clone());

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

    assert_stage_stops(events).await;
}

/// A genesis block (height 0) with no extrinsics, built by the preprod
/// runtime, with its empty runtime event list.
fn genesis_block() -> midnight::Record {
    let mut digest = vec![0x04];
    digest.extend_from_slice(b"MNSV");
    digest.push(4 << 2);
    digest.extend_from_slice(&PREPROD_VERSION.to_le_bytes());

    let block = oura::midnight::Block {
        header: oura::midnight::Header {
            parent_hash: [0; 32],
            number: 0,
            state_root: [0x11; 32],
            extrinsics_root: [0x22; 32],
            digest: vec![digest],
        },
        extrinsics: vec![],
    };

    midnight::Record::RawBlock(RawBlock {
        runtime_version: PREPROD_VERSION,
        bytes: block.encode(),
        events: vec![0x00],
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn an_origin_event_parses_the_genesis_block() {
    let events = vec![
        ChainEvent::Apply(Point::Origin, metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(Point::Origin, genesis_block().into()),
    ];

    let out = parse(events, 1).await;

    assert_eq!(out.len(), 1, "{out:?}");
    assert!(matches!(&out[0], ChainEvent::Apply(Point::Origin, ..)));

    let block = parsed(&out[0]);
    assert_eq!(block.header.height, 0);
    assert_eq!(block.header.runtime_version, PREPROD_VERSION);
    assert!(block.events.as_ref().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_origin_event_for_a_non_genesis_block_stops_the_filter() {
    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(Point::Origin, raw_block(3379902, PREPROD_VERSION).into()),
    ];

    assert_stage_stops(events).await;
}

/// The JSON of each runtime event of a parsed block, as the sink gets it.
fn events_json(event: &ChainEvent) -> Vec<Value> {
    let json = Value::from(event.clone());

    json["record"]["events"]
        .as_array()
        .unwrap_or_else(|| panic!("no events: {json}"))
        .clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parsed_block_lists_its_runtime_events_in_the_order_the_chain_recorded_them() {
    let out = parse(metadata_then_block(3379902), 1).await;
    let events = events_json(&out[0]);

    let summary: Vec<_> = events
        .iter()
        .map(|event| {
            (
                event["index"].clone(),
                event["phase"].clone(),
                event["extrinsic"].clone(),
                format!("{}.{}", event["pallet"], event["event"]).replace('"', ""),
            )
        })
        .collect();

    let apply = json!("ApplyExtrinsic");

    assert_eq!(
        summary,
        [
            (
                json!(0),
                apply.clone(),
                json!(0),
                "System.ExtrinsicSuccess".into()
            ),
            (
                json!(1),
                apply.clone(),
                json!(1),
                "System.ExtrinsicSuccess".into()
            ),
            (
                json!(2),
                apply.clone(),
                json!(2),
                "System.ExtrinsicSuccess".into()
            ),
            (
                json!(3),
                apply.clone(),
                json!(3),
                "Midnight.ContractCall".into()
            ),
            (
                json!(4),
                apply.clone(),
                json!(3),
                "Midnight.ContractCall".into()
            ),
            (
                json!(5),
                apply.clone(),
                json!(3),
                "Midnight.TxApplied".into()
            ),
            (
                json!(6),
                apply.clone(),
                json!(3),
                "System.ExtrinsicSuccess".into()
            ),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_runtime_event_carries_its_decoded_fields() {
    let out = parse(metadata_then_block(3379902), 1).await;
    let events = events_json(&out[0]);

    assert_eq!(
        events[5],
        json!({
            "index": 5,
            "phase": "ApplyExtrinsic",
            "extrinsic": 3,
            "pallet": "Midnight",
            "event": "TxApplied",
            "fields": {
                "0": { "tx_hash": "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45" }
            },
            "topics": []
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_events_of_an_extrinsic_are_those_that_name_its_index() {
    let out = parse(metadata_then_block(3379902), 1).await;
    let json = Value::from(out[0].clone());

    let transaction = &json["record"]["extrinsics"][3];
    assert_eq!(transaction["call"], "send_mn_transaction");

    let its_events: Vec<_> = json["record"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["extrinsic"] == transaction["index"])
        .map(|event| event["event"].as_str().unwrap())
        .collect();

    assert_eq!(
        its_events,
        [
            "ContractCall",
            "ContractCall",
            "TxApplied",
            "ExtrinsicSuccess"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_events_that_cannot_be_read_drop_the_list_with_why() {
    // The events are read as one list: when any cannot be read, the block
    // comes without its runtime events, with why.
    // 2^60 - 1 events, in compact form, and nothing after.
    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            raw_block_with_events(3379902, PREPROD_VERSION, unhex("13ffffffffffffff0f")).into(),
        ),
        // The filter goes on with the next block.
        ChainEvent::Apply(point(3379903), raw_block(3379903, PREPROD_VERSION).into()),
    ];

    let out = parse(events, 2).await;
    assert_eq!(out.len(), 2, "{out:?}");

    let block = parsed(&out[0]);
    assert!(block.extrinsics.iter().all(|x| x.call.is_ok()));

    let json = Value::from(out[0].clone());

    assert_eq!(json["record"]["events"], Value::Null);
    assert_eq!(
        json["record"]["events_error"],
        "cannot read the runtime events: a list says it holds 1152921504606846975 items, but \
         only 0 bytes are left"
    );

    assert_eq!(events_json(&out[1]).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_runtime_events_for_a_block_with_extrinsics_are_not_taken_for_none() {
    // Every extrinsic records at least one event, so an empty list for a
    // block with extrinsics is the node's answer for a state without them.
    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            raw_block_with_events(3379902, PREPROD_VERSION, vec![0x00]).into(),
        ),
    ];

    let out = parse(events, 1).await;
    let json = Value::from(out[0].clone());

    assert_eq!(json["record"]["events"], Value::Null);
    assert_eq!(
        json["record"]["events_error"],
        "the node gave no runtime events for a block with 4 extrinsics"
    );
    assert_eq!(json["record"]["extrinsics"].as_array().unwrap().len(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_runtime_events_for_a_block_without_extrinsics_are_an_empty_list() {
    // As the genesis block: no extrinsics, and so no events.
    let raw = unhex(preprod_block(3379902)["raw"].as_str().unwrap());
    let mut block = oura::midnight::Block::decode(&raw).unwrap();
    block.extrinsics.clear();

    let events = vec![
        ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
        ChainEvent::Apply(
            point(3379902),
            midnight::Record::RawBlock(RawBlock {
                runtime_version: PREPROD_VERSION,
                bytes: block.encode(),
                events: vec![0x00],
            })
            .into(),
        ),
    ];

    let out = parse(events, 1).await;
    let json = Value::from(out[0].clone());

    assert_eq!(json["record"]["events"], json!([]));
    assert!(json["record"].get("events_error").is_none(), "{json}");
}

#[tokio::test(flavor = "multi_thread")]
async fn readable_runtime_events_have_no_error_key() {
    let out = parse(metadata_then_block(3379902), 1).await;
    let json = Value::from(out[0].clone());

    assert!(json["record"].get("events_error").is_none(), "{json}");
}

/// A pallet no Midnight runtime has, with its events, and the types of
/// Substrate's `System.Events` around them, to make metadata from.
mod made_up {
    use parity_scale_codec::Encode;
    use scale_info::TypeInfo;

    /// Substrate's `frame_system::Phase`.
    #[derive(TypeInfo, Encode)]
    #[allow(dead_code)]
    pub enum Phase {
        ApplyExtrinsic(u32),
        Finalization,
        Initialization,
    }

    #[derive(TypeInfo, Encode)]
    pub enum GizmoEvent {
        Sprocketed { who: [u8; 32], teeth: u128 },
        Jammed,
    }

    /// The runtime's event enum, with only the made-up pallet, at index 42.
    #[derive(TypeInfo, Encode)]
    pub enum RuntimeEvent {
        #[codec(index = 42)]
        Gizmo(GizmoEvent),
    }

    /// Substrate's `frame_system::EventRecord`.
    #[derive(TypeInfo, Encode)]
    pub struct EventRecord {
        pub phase: Phase,
        pub event: RuntimeEvent,
        pub topics: Vec<[u8; 32]>,
    }
}

/// Metadata, version 15, of a runtime with `System.Events` and the made-up
/// `Gizmo` pallet, as a node gives it for `state_getMetadata`.
fn made_up_metadata() -> Vec<u8> {
    use frame_metadata::v15::*;
    use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, META_RESERVED};
    use parity_scale_codec::Encode;
    use scale_info::meta_type;

    let system = PalletMetadata {
        name: "System",
        storage: Some(PalletStorageMetadata {
            prefix: "System",
            entries: vec![StorageEntryMetadata {
                name: "Events",
                modifier: StorageEntryModifier::Default,
                ty: StorageEntryType::Plain(meta_type::<Vec<made_up::EventRecord>>()),
                default: vec![0],
                docs: vec![],
            }],
        }),
        calls: None,
        event: None,
        constants: vec![],
        error: None,
        index: 0,
        docs: vec![],
    };

    let gizmo = PalletMetadata {
        name: "Gizmo",
        storage: None,
        calls: None,
        event: Some(PalletEventMetadata {
            ty: meta_type::<made_up::GizmoEvent>(),
        }),
        constants: vec![],
        error: None,
        index: 42,
        docs: vec![],
    };

    let extrinsic = ExtrinsicMetadata {
        version: 4,
        address_ty: meta_type::<()>(),
        call_ty: meta_type::<()>(),
        signature_ty: meta_type::<()>(),
        extra_ty: meta_type::<()>(),
        signed_extensions: vec![],
    };

    let outer_enums = OuterEnums {
        call_enum_ty: meta_type::<()>(),
        event_enum_ty: meta_type::<made_up::RuntimeEvent>(),
        error_enum_ty: meta_type::<()>(),
    };

    let metadata = RuntimeMetadataV15::new(
        vec![system, gizmo],
        extrinsic,
        meta_type::<()>(),
        vec![],
        outer_enums,
        CustomMetadata {
            map: Default::default(),
        },
    );

    RuntimeMetadataPrefixed(META_RESERVED, RuntimeMetadata::V15(metadata)).encode()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_of_a_pallet_oura_has_never_seen_reads_with_the_metadata() {
    use made_up::*;
    use parity_scale_codec::Encode;

    let events = vec![
        EventRecord {
            phase: Phase::Initialization,
            event: RuntimeEvent::Gizmo(GizmoEvent::Jammed),
            topics: vec![[0x77; 32]],
        },
        EventRecord {
            phase: Phase::ApplyExtrinsic(0),
            event: RuntimeEvent::Gizmo(GizmoEvent::Sprocketed {
                who: [0xaa; 32],
                teeth: 1 << 100,
            }),
            topics: vec![],
        },
        EventRecord {
            phase: Phase::Finalization,
            event: RuntimeEvent::Gizmo(GizmoEvent::Jammed),
            topics: vec![],
        },
    ];

    // The block's extrinsics are left out: the made-up runtime has no calls.
    // Its header still names the preprod runtime version, so the raw block
    // record and the made-up metadata are labelled with that version too.
    let raw = unhex(preprod_block(3379902)["raw"].as_str().unwrap());
    let mut block = oura::midnight::Block::decode(&raw).unwrap();
    block.extrinsics.clear();

    let input = vec![
        ChainEvent::Apply(
            point(3379901),
            midnight::Record::Metadata(RuntimeMetadata {
                runtime_version: PREPROD_VERSION,
                bytes: made_up_metadata(),
            })
            .into(),
        ),
        ChainEvent::Apply(
            point(3379902),
            midnight::Record::RawBlock(RawBlock {
                runtime_version: PREPROD_VERSION,
                bytes: block.encode(),
                events: events.encode(),
            })
            .into(),
        ),
    ];

    let out = parse(input, 1).await;

    assert_eq!(
        events_json(&out[0]),
        [
            json!({
                "index": 0,
                "phase": "Initialization",
                "extrinsic": null,
                "pallet": "Gizmo",
                "event": "Jammed",
                "fields": {},
                "topics": ["77".repeat(32)]
            }),
            json!({
                "index": 1,
                "phase": "ApplyExtrinsic",
                "extrinsic": 0,
                "pallet": "Gizmo",
                "event": "Sprocketed",
                "fields": { "who": "aa".repeat(32), "teeth": "1267650600228229401496703205376" },
                "topics": []
            }),
            json!({
                "index": 2,
                "phase": "Finalization",
                "extrinsic": null,
                "pallet": "Gizmo",
                "event": "Jammed",
                "fields": {},
                "topics": []
            }),
        ]
    );
}
