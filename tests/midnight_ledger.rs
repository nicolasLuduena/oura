//! Reading Midnight transactions with the Midnight ledger, outside any
//! pipeline: `oura::midnight::ledger::read`.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    preprod_ledger_8_transaction, preprod_transaction, system_transaction_bytes, LEDGER_8_TAG,
    LEDGER_9_TAG,
};
use oura::midnight::ledger::{
    self, ActionKind, ContractAction, ContractEvent, ContractEvents, DustActions, EventType, Kind,
    Part, ReadError,
};

#[test]
fn a_real_ledger_9_transaction_reads_to_its_hash() {
    let tx = ledger::read(&preprod_transaction()).unwrap();

    // The hash the chain's own `Midnight.TxApplied` event gives for it.
    assert_eq!(
        hex::encode(tx.hash),
        "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
    );
    assert_eq!(tx.ledger_version, 9);
    assert_eq!(tx.kind, Kind::Standard);
}

#[test]
fn a_real_transaction_names_the_contracts_it_calls_and_their_entry_points() {
    let tx = ledger::read(&preprod_transaction()).unwrap();

    let actions: Vec<_> = tx
        .contract_actions
        .iter()
        .map(|action| {
            (
                action.kind,
                hex::encode(action.contract),
                action.entry_point.as_deref(),
            )
        })
        .collect();

    // The contracts the chain's own `Midnight.ContractCall` events name for
    // it, in the same order.
    assert_eq!(
        actions,
        [
            (
                ActionKind::Call,
                "68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7".to_string(),
                Some("submitNative"),
            ),
            (
                ActionKind::Call,
                "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e".to_string(),
                Some("signBidirectional"),
            ),
        ]
    );
}

#[test]
fn a_real_transaction_says_what_its_dust_spends_offer_and_when_it_expires() {
    let tx = ledger::read(&preprod_transaction()).unwrap();

    assert_eq!(
        tx.dust_actions,
        DustActions {
            spends: 1,
            fee_offered_by_spends: 994745061203658,
            registrations: 0,
            fee_allowed_from_registrations: 0,
        }
    );
    assert_eq!(tx.ttl, Some(1794422618));
}

#[test]
fn a_real_transaction_without_coins_has_none() {
    let tx = ledger::read(&preprod_transaction()).unwrap();

    assert_eq!(tx.unshielded_inputs, []);
    assert_eq!(tx.unshielded_outputs, []);
    assert_eq!(tx.shielded_offers, []);
}

#[test]
fn the_event_a_real_contract_call_emitted_is_read_off_its_transcript() {
    let tx = ledger::read(&preprod_transaction()).unwrap();

    // From the second call, to `signBidirectional`, a Misc event named
    // `SignBidirectionalEvent`: the event the ledger's own VM logs when it
    // runs that call's transcript (see `midnight_ledger_constructed`). The
    // ledger keeps its data without its trailing zero bytes.
    let data = hex::decode(
        "5369676e4269646972656374696f6e616c4576656e7400000000000000000000\
         014d0e72c05dc8f269d6824639c349aa29a5f5db1fba30ff1b8308d0532c5546\
         00\
         68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7\
         01",
    )
    .unwrap();

    let event = ContractEvent {
        action: 1,
        part: Part::Guaranteed,
        version: 1,
        event_type: EventType::Misc,
        data,
    };
    assert_eq!(
        tx.contract_events,
        ContractEvents::Read(vec![event.clone()])
    );
    assert_eq!(event.name(), Some("SignBidirectionalEvent"));

    // The call that logged it.
    let call = &tx.contract_actions[1];
    assert_eq!(
        hex::encode(call.contract),
        "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"
    );
    assert_eq!(call.entry_point.as_deref(), Some("signBidirectional"));
    assert_eq!(call.segment, 59864);

    // Every `log` of its transcripts gave an event.
    assert_eq!(tx.unreadable_logs(), Some(0));
    assert!(tx
        .contract_actions
        .iter()
        .all(|a| a.unreadable_logs == Some(0)));
}

#[test]
fn a_real_ledger_8_transaction_s_logs_are_not_read() {
    let tx = ledger::read(&preprod_ledger_8_transaction()).unwrap();

    // No events, and no count of logs that gave none: Ledger 8 logs are not
    // read.
    assert_eq!(tx.contract_events, ContractEvents::Untyped);
    assert_eq!(tx.contract_events.events(), []);
    assert_eq!(tx.unreadable_logs(), None);
}

#[test]
fn a_real_ledger_8_transaction_reads_to_its_hash() {
    let tx = ledger::read(&preprod_ledger_8_transaction()).unwrap();

    // The SHA-256 of the transaction's bytes, which is how the ledger hashes
    // a transaction, and the hash the chain knows it by.
    assert_eq!(
        hex::encode(tx.hash),
        "ab764653a595a0c67ada025c9cb89d1759bd111f0a5d717cb0aa69c56beafaf9"
    );
    assert_eq!(tx.ledger_version, 8);
    assert_eq!(tx.kind, Kind::Standard);
}

// The values the Ledger 8 tests expect are each found as such in the
// transaction's bytes, little-endian: the contract's address, the entry
// point's name, the fee, the time to live and the segment.

#[test]
fn a_real_ledger_8_transaction_names_the_contract_it_calls_and_its_entry_point() {
    let tx = ledger::read(&preprod_ledger_8_transaction()).unwrap();

    assert_eq!(
        tx.contract_actions,
        [ContractAction {
            segment: 38404,
            parts: vec![Part::Guaranteed],
            kind: ActionKind::Call,
            contract: hex::decode(
                "b7a3e8c3ec8b93abbaaa1520e6ca8f86aaa4f42cd6e9cc37114a3fe302c220ba"
            )
            .unwrap()
            .try_into()
            .unwrap(),
            entry_point: Some("attest".into()),
            unreadable_logs: None,
        }]
    );
}

#[test]
fn a_real_ledger_8_transaction_says_what_its_dust_spend_offers_and_when_it_expires() {
    let tx = ledger::read(&preprod_ledger_8_transaction()).unwrap();

    assert_eq!(
        tx.dust_actions,
        DustActions {
            spends: 1,
            fee_offered_by_spends: 300000000000001,
            registrations: 0,
            fee_allowed_from_registrations: 0,
        }
    );
    assert_eq!(tx.ttl, Some(1794226682));
    assert_eq!(tx.unshielded_inputs, []);
    assert_eq!(tx.unshielded_outputs, []);
    assert_eq!(tx.shielded_offers, []);
}

#[test]
fn each_ledger_version_is_read_by_the_crates_its_tag_names() {
    assert_eq!(
        ledger::read(&preprod_transaction()).unwrap().ledger_version,
        9
    );
    assert_eq!(
        ledger::read(&preprod_ledger_8_transaction())
            .unwrap()
            .ledger_version,
        8
    );

    // The tag alone picks the crates. The Ledger 8 transaction's body,
    // which happens to be valid Ledger 9 too, reads as Ledger 9 under Ledger
    // 9's tag. The Ledger 9 transaction's body is not valid Ledger 8.
    let mut ledger_8_as_9 = LEDGER_9_TAG.as_bytes().to_vec();
    ledger_8_as_9.extend(&preprod_ledger_8_transaction()[LEDGER_8_TAG.len()..]);
    assert_eq!(ledger::read(&ledger_8_as_9).unwrap().ledger_version, 9);

    let mut ledger_9_as_8 = LEDGER_8_TAG.as_bytes().to_vec();
    ledger_9_as_8.extend(&preprod_transaction()[LEDGER_9_TAG.len()..]);
    let read = ledger::read(&ledger_9_as_8);
    assert!(matches!(read, Err(ReadError::Malformed(_))), "{read:?}");
}

#[test]
fn another_ledger_version_is_not_supported_and_named() {
    let mut other =
        b"midnight:transaction[v99](signature[v9],proof,pedersen-schnorr[v9]):".to_vec();
    other.extend([1, 2, 3]);

    let error = ledger::read(&other).unwrap_err();

    assert_eq!(
        error,
        ReadError::UnsupportedVersion(
            "transaction[v99](signature[v9],proof,pedersen-schnorr[v9])".into()
        )
    );
    assert!(error.to_string().contains("transaction[v99]"), "{error}");
}

#[test]
fn a_tag_that_differs_from_ledger_8_s_after_the_version_is_not_supported() {
    // Ledger 8's `transaction[v9]`, with Ledger 9's signature type.
    let mut other = b"midnight:transaction[v9](signature[v2],proof,pedersen-schnorr[v1]):".to_vec();
    other.extend(&preprod_ledger_8_transaction()[LEDGER_8_TAG.len()..]);

    let error = ledger::read(&other).unwrap_err();

    assert_eq!(
        error,
        ReadError::UnsupportedVersion(
            "transaction[v9](signature[v2],proof,pedersen-schnorr[v1])".into()
        )
    );
    assert!(error.to_string().contains("ledger version"), "{error}");
}

#[test]
fn a_tag_that_differs_from_ledger_9_s_after_the_version_is_not_supported() {
    // Ledger 9's `transaction[v12]`, with other signature and proof types.
    let mut other =
        b"midnight:transaction[v12](signature[v1],proof,pedersen-schnorr[v1]):".to_vec();
    other.extend(&preprod_transaction()[LEDGER_9_TAG.len()..]);

    assert_eq!(
        ledger::read(&other),
        Err(ReadError::UnsupportedVersion(
            "transaction[v12](signature[v1],proof,pedersen-schnorr[v1])".into()
        ))
    );
}

#[test]
fn bytes_without_a_serialization_tag_are_not_a_transaction() {
    for bytes in [&b"garbage"[..], b"", b"midnight:no second colon"] {
        assert_eq!(ledger::read(bytes), Err(ReadError::NotTagged), "{bytes:?}");
    }
}

/// The real transaction of each ledger version, with its tag.
fn real_transactions() -> [(Vec<u8>, &'static str); 2] {
    [
        (preprod_transaction(), LEDGER_9_TAG),
        (preprod_ledger_8_transaction(), LEDGER_8_TAG),
    ]
}

#[test]
fn a_cut_short_transaction_is_malformed() {
    for (tx, tag) in real_transactions() {
        for len in (tag.len()..tx.len()).step_by(61).chain([tx.len() - 1]) {
            let read = ledger::read(&tx[..len]);
            assert!(
                matches!(read, Err(ReadError::Malformed(_))),
                "{tag} {len} bytes: {read:?}"
            );
        }
    }
}

#[test]
fn garbage_after_a_valid_tag_is_malformed() {
    // A fixed pseudo-random run of bytes, so the test always reads the same.
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut garbage = |len: usize| -> Vec<u8> {
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    };

    for tag in [LEDGER_9_TAG, LEDGER_8_TAG] {
        for len in [1, 8, 64, 4096] {
            let mut bytes = tag.as_bytes().to_vec();
            bytes.extend(garbage(len));

            let read = ledger::read(&bytes);
            assert!(
                matches!(read, Err(ReadError::Malformed(_))),
                "{tag} {len} bytes: {read:?}"
            );
        }
    }
}

#[test]
fn a_huge_length_prefix_is_malformed() {
    for tag in [LEDGER_9_TAG, LEDGER_8_TAG] {
        let tag = tag.as_bytes();

        // The transaction is a list of storage nodes. A list said to hold
        // about a billion nodes, then nothing.
        let mut nodes = tag.to_vec();
        nodes.extend([0xfe, 0xff, 0xff, 0xff]);

        // A list of one node, without children, whose data is said to take
        // about a billion bytes, then 16.
        let mut data = tag.to_vec();
        data.extend([0x04, 0x00, 0xfe, 0xff, 0xff, 0xff]);
        data.extend([0xab; 16]);

        for bytes in [nodes, data] {
            let read = ledger::read(&bytes);
            assert!(matches!(read, Err(ReadError::Malformed(_))), "{read:?}");
        }
    }
}

#[test]
fn a_transaction_larger_than_the_cap_is_not_read() {
    for (mut bytes, tag) in real_transactions() {
        bytes.resize(ledger::MAX_TRANSACTION_SIZE + 1, 0);

        assert_eq!(
            ledger::read(&bytes),
            Err(ReadError::TooLarge {
                size: ledger::MAX_TRANSACTION_SIZE + 1,
                limit: ledger::MAX_TRANSACTION_SIZE,
            }),
            "{tag}"
        );
    }
}

#[test]
fn a_transaction_larger_than_the_limit_is_refused_before_it_is_read() {
    // The real transaction, padded a byte over the limit: the size is checked
    // before any of it is read.
    let mut huge = preprod_transaction();
    huge.resize(ledger::MAX_TRANSACTION_SIZE + 1, 0);

    let error = ledger::read(&huge).expect_err("it was read");

    assert!(matches!(error, ReadError::TooLarge { .. }), "{error:?}");
}

#[test]
fn a_constructed_system_transaction_reads_its_operation() {
    let bytes = system_transaction_bytes();

    let tx = ledger::read_system(&bytes).unwrap();

    assert_eq!(tx.ledger_version, 9);
    assert_eq!(tx.variant, "unlock_to_treasury");
}

#[test]
fn a_system_transaction_larger_than_the_limit_is_refused_before_it_is_read() {
    let mut huge = system_transaction_bytes();
    huge.resize(ledger::MAX_TRANSACTION_SIZE + 1, 0);

    let error = ledger::read_system(&huge).expect_err("it was read");

    assert!(matches!(error, ReadError::TooLarge { .. }), "{error:?}");
}

#[test]
fn a_ledger_8_transaction_is_refused_as_an_unsupported_version() {
    let mut bytes = b"midnight:transaction[v9](signature[v1],proof,pedersen-schnorr[v1]):".to_vec();
    bytes.extend([1, 2, 3]);

    let error = ledger::read(&bytes).expect_err("it was read");

    assert!(
        matches!(&error, ReadError::UnsupportedVersion(tag) if tag == "transaction[v9](signature[v1],proof,pedersen-schnorr[v1])"),
        "{error:?}"
    );
}

#[test]
fn an_unknown_system_transaction_version_is_refused_as_unsupported() {
    let error = ledger::read_system(b"midnight:system-transaction[v0]:").expect_err("it was read");

    assert!(
        matches!(&error, ReadError::UnsupportedVersion(tag) if tag == "system-transaction[v0]"),
        "{error:?}"
    );
}
