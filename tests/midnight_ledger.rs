//! Reading Midnight transactions with the Midnight ledger, outside any
//! pipeline: `oura::midnight::ledger::read`.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::preprod_transaction;
use oura::midnight::ledger::{self, ActionKind, DustActions, Kind, ReadError};

/// The serialization tag of the fixture transaction, a Ledger 9 one.
const LEDGER_9_TAG: &str = "midnight:transaction[v12](signature[v2],proof,pedersen-schnorr[v1]):";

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
fn a_ledger_8_transaction_is_not_supported_and_its_whole_tag_named() {
    // Ledger 8 wrote its transactions under this tag, before the network
    // moved to Ledger 9.
    let mut ledger_8 =
        b"midnight:transaction[v9](signature[v1],proof,pedersen-schnorr[v1]):".to_vec();
    ledger_8.extend([1, 2, 3]);

    let error = ledger::read(&ledger_8).unwrap_err();

    assert_eq!(
        error,
        ReadError::UnsupportedVersion(
            "transaction[v9](signature[v1],proof,pedersen-schnorr[v1])".into()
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

#[test]
fn a_cut_short_transaction_is_malformed() {
    let tx = preprod_transaction();
    let tag = LEDGER_9_TAG.len();

    for len in (tag..tx.len()).step_by(61).chain([tx.len() - 1]) {
        let read = ledger::read(&tx[..len]);
        assert!(
            matches!(read, Err(ReadError::Malformed(_))),
            "{len} bytes: {read:?}"
        );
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

    for len in [1, 8, 64, 4096] {
        let mut bytes = LEDGER_9_TAG.as_bytes().to_vec();
        bytes.extend(garbage(len));

        let read = ledger::read(&bytes);
        assert!(
            matches!(read, Err(ReadError::Malformed(_))),
            "{len} bytes: {read:?}"
        );
    }
}

#[test]
fn a_huge_length_prefix_is_malformed() {
    let tag = LEDGER_9_TAG.as_bytes();

    // The transaction is a list of storage nodes. A list said to hold about
    // a billion nodes, then nothing.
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

#[test]
fn a_transaction_larger_than_the_cap_is_not_read() {
    let mut bytes = preprod_transaction();
    bytes.resize(ledger::MAX_TRANSACTION_SIZE + 1, 0);

    assert_eq!(
        ledger::read(&bytes),
        Err(ReadError::TooLarge {
            size: ledger::MAX_TRANSACTION_SIZE + 1,
            limit: ledger::MAX_TRANSACTION_SIZE,
        })
    );
}
