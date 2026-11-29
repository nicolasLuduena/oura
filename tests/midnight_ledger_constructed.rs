//! Reading Midnight transactions built in these tests, not taken from the
//! chain: `oura::midnight::ledger::read` on what the real preprod
//! transaction's bytes do not have, such as coins, deployments and claims.
//!
//! The only real transaction the tests have makes two contract calls and
//! moves no coins. Each test here takes it, changes it with the ledger
//! crates' own types, writes it with the ledger's own serializer, and reads
//! the bytes back. The keys, proofs and signatures in them are stand-ins:
//! the reader reads a transaction, and does not validate it.

#![cfg(feature = "midnight")]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::midnight::preprod_transaction;
use midnight_base_crypto::hash::HashOutput;
use midnight_base_crypto::signatures::SigningKey;
use midnight_base_crypto::time::Timestamp;
use midnight_coin_structure::coin::{
    Commitment, Nonce, Nullifier, UnshieldedTokenType, UserAddress,
};
use midnight_coin_structure::contract::ContractAddress;
use midnight_ledger_v9::dust::{DustActions, DustRegistration};
use midnight_ledger_v9::structure::{
    ClaimKind as LedgerClaimKind, ClaimRewardsTransaction, ContractAction as LedgerAction,
    ContractCall, ContractDeploy, Intent, IntentHash, MaintenanceUpdate, ProofMarker, Signature,
    SignatureVerifyingKey, StandardTransaction, Transaction as LedgerTransaction, UnshieldedOffer,
    UtxoOutput, UtxoSpend,
};
use midnight_onchain_runtime::state::ContractState;
use midnight_serialize::{tagged_deserialize, tagged_serialize};
use midnight_storage::arena::Sp;
use midnight_storage::storage::Array;
use midnight_storage::{DefaultDB, Storable};
use midnight_transient_crypto::commitment::{Pedersen, PureGeneratorPedersen};
use midnight_transient_crypto::curve::Fr;
use midnight_transient_crypto::merkle_tree::MerkleTreeDigest;
use midnight_transient_crypto::proofs::Proof;
use midnight_zswap::{Input, Offer as ShieldedCoins, Output, Transient};
use oura::midnight::ledger::{
    self, ActionKind, Claim, ClaimKind, ContractAction, DustActions as ReadDustActions, Kind, Part,
    ReadError, ShieldedOffer, UnshieldedInput, UnshieldedOutput,
};

type Full = LedgerTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Standard = StandardTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type LedgerIntent = Intent<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Action = LedgerAction<ProofMarker, DefaultDB>;
type LedgerDustActions = DustActions<Signature, ProofMarker, DefaultDB>;

/// The segment of the real transaction's intent that makes its two calls.
const SEGMENT: u16 = 59864;

/// The segment of the real transaction's intent that makes its Dust spend.
const DUST_SEGMENT: u16 = 1;

/// How many items the real transaction holds: its two intents, its two
/// calls and its Dust spend.
const REAL_ITEMS: usize = 5;

/// What the real transaction's one Dust spend offers for the fees.
const REAL_FEE: u128 = 994745061203658;

/// The real preprod transaction, as the ledger's own types.
fn real() -> Standard {
    let bytes = preprod_transaction();
    match tagged_deserialize::<Full>(&mut &bytes[..]).unwrap() {
        LedgerTransaction::Standard(standard) => standard,
        other => panic!("expected a standard transaction, got {other:?}"),
    }
}

/// The real transaction's intent at `segment`.
fn intent_at(segment: u16) -> LedgerIntent {
    (*real().intents.get(&segment).unwrap()).clone()
}

/// The real transaction's intent that makes its two calls.
fn real_intent() -> LedgerIntent {
    intent_at(SEGMENT)
}

/// The real transaction's first contract call.
fn real_call() -> ContractCall<ProofMarker, DefaultDB> {
    match real_intent().actions.iter_deref().next().unwrap() {
        LedgerAction::Call(call) => (**call).clone(),
        other => panic!("expected a call, got {other:?}"),
    }
}

/// The bytes of `transaction`, as the ledger writes it.
fn bytes(transaction: Full) -> Vec<u8> {
    let mut bytes = vec![];
    tagged_serialize(&transaction, &mut bytes).unwrap();
    bytes
}

/// Writes `standard` and reads it back.
fn read(standard: Standard) -> Result<ledger::Transaction, ReadError> {
    ledger::read(&bytes(LedgerTransaction::Standard(standard)))
}

/// `count` copies of `item`, in a ledger array. The copies are one value, so
/// the ledger writes them as one, and shares the parts of the array's tree
/// that are the same.
fn repeated<T: Storable<DefaultDB>>(item: T, count: usize) -> Array<T, DefaultDB> {
    (0..count).fold(Array::new(), |array, _| array.push(item.clone()))
}

/// The real transaction, with its intent that makes its calls changed by
/// `change`.
fn with_intent(change: impl Fn(&mut LedgerIntent)) -> Standard {
    with_intents(SEGMENT, [SEGMENT], change)
}

/// The real transaction, with its intent at `from` changed by `change`, and
/// moved under each of `segments`.
fn with_intents(
    from: u16,
    segments: impl IntoIterator<Item = u16>,
    change: impl Fn(&mut LedgerIntent),
) -> Standard {
    let mut standard = real();
    let mut intent = intent_at(from);
    change(&mut intent);

    standard.intents = standard.intents.remove(&from);
    for segment in segments {
        standard.intents = standard.intents.insert(segment, intent.clone());
    }

    standard
}

/// The real transaction, with the Dust actions of its intent that makes its
/// Dust spend changed by `change`, and that intent moved under each of
/// `segments`.
fn with_dust_intents(
    segments: impl IntoIterator<Item = u16>,
    change: impl Fn(&mut LedgerDustActions),
) -> Standard {
    with_intents(DUST_SEGMENT, segments, |intent| {
        let mut dust = (**intent.dust_actions.as_ref().unwrap()).clone();
        change(&mut dust);
        intent.dust_actions = Some(Sp::new(dust));
    })
}

/// The real transaction, with the Dust actions of its intent that makes its
/// Dust spend changed by `change`.
fn with_dust(change: impl Fn(&mut LedgerDustActions)) -> Standard {
    with_dust_intents([DUST_SEGMENT], change)
}

fn hash(byte: u8) -> HashOutput {
    HashOutput([byte; 32])
}

/// A key that signs for unshielded coins and Dust registrations.
fn key() -> SignatureVerifyingKey {
    SignatureVerifyingKey::Schnorr(SigningKey::from_bytes(&[1; 32]).unwrap().verifying_key())
}

/// The address of [`key`], as the ledger makes it.
fn key_address() -> [u8; 32] {
    UserAddress::from(key()).0 .0
}

fn spend(value: u128, output_no: u32) -> UtxoSpend {
    UtxoSpend {
        value,
        owner: key(),
        type_: UnshieldedTokenType(hash(2)),
        intent_hash: IntentHash(hash(3)),
        output_no,
    }
}

fn output(value: u128, owner: u8) -> UtxoOutput {
    UtxoOutput {
        value,
        owner: UserAddress(hash(owner)),
        type_: UnshieldedTokenType(hash(2)),
    }
}

fn unshielded(
    inputs: Vec<UtxoSpend>,
    outputs: Vec<UtxoOutput>,
) -> Option<Sp<UnshieldedOffer<Signature, DefaultDB>, DefaultDB>> {
    Some(Sp::new(UnshieldedOffer {
        inputs: inputs.into(),
        outputs: outputs.into(),
        signatures: Array::new(),
    }))
}

/// A Pedersen commitment the ledger reads: the real intent's binding one.
fn commitment() -> Pedersen {
    real_intent().binding_commitment.commitment
}

fn proof() -> Arc<Proof> {
    Arc::new(Proof(vec![0xab; 8]))
}

fn shielded_input(byte: u8) -> Input<Proof, DefaultDB> {
    Input {
        nullifier: Nullifier(hash(byte)),
        value_commitment: commitment(),
        contract_address: None,
        merkle_tree_root: MerkleTreeDigest(Fr::from(7u64)),
        proof: proof(),
    }
}

fn shielded_output(byte: u8) -> Output<Proof, DefaultDB> {
    Output {
        coin_com: Commitment(hash(byte)),
        value_commitment: commitment(),
        contract_address: None,
        ciphertext: None,
        proof: proof(),
    }
}

fn shielded_transient(byte: u8) -> Transient<Proof, DefaultDB> {
    Transient {
        nullifier: Nullifier(hash(byte)),
        coin_com: Commitment(hash(byte)),
        value_commitment_input: commitment(),
        value_commitment_output: commitment(),
        contract_address: None,
        ciphertext: None,
        proof_input: proof(),
        proof_output: proof(),
    }
}

fn shielded(
    inputs: Vec<Input<Proof, DefaultDB>>,
    outputs: Vec<Output<Proof, DefaultDB>>,
    transient: Vec<Transient<Proof, DefaultDB>>,
) -> ShieldedCoins<Proof, DefaultDB> {
    ShieldedCoins {
        inputs: inputs.into(),
        outputs: outputs.into(),
        transient: transient.into(),
        deltas: Array::new(),
    }
}

fn registration(allow_fee_payment: u128) -> DustRegistration<Signature, DefaultDB> {
    DustRegistration {
        night_key: key(),
        dust_address: None,
        allow_fee_payment,
        signature: None,
    }
}

#[test]
fn constructed_unshielded_coins_are_read_with_their_part() {
    let tx = read(with_intent(|intent| {
        intent.guaranteed_unshielded_offer =
            unshielded(vec![spend(1500, 7)], vec![output(1000, 4)]);
        intent.fallible_unshielded_offer = unshielded(vec![spend(30, 2)], vec![output(25, 5)]);
    }))
    .unwrap();

    let input = |part, value, output_no| UnshieldedInput {
        segment: SEGMENT,
        part,
        owner: key_address(),
        token_type: [2; 32],
        value,
        intent_hash: [3; 32],
        output_no,
    };
    assert_eq!(
        tx.unshielded_inputs,
        [
            input(Part::Guaranteed, 1500, 7),
            input(Part::Fallible, 30, 2)
        ]
    );

    let output = |part, value, owner| UnshieldedOutput {
        segment: SEGMENT,
        part,
        owner: [owner; 32],
        token_type: [2; 32],
        value,
    };
    assert_eq!(
        tx.unshielded_outputs,
        [
            output(Part::Guaranteed, 1000, 4),
            output(Part::Fallible, 25, 5)
        ]
    );
}

#[test]
fn constructed_intents_are_read_in_segment_order_and_the_earliest_ttl_is_given() {
    let mut standard = real();
    let intent = real_intent();
    standard.intents = standard.intents.remove(&SEGMENT);

    for (segment, ttl, value) in [(9, 2000, 90), (4, 1000, 40), (6, 3000, 60)] {
        let mut intent = intent.clone();
        intent.ttl = Timestamp::from_secs(ttl);
        intent.guaranteed_unshielded_offer = unshielded(vec![], vec![output(value, 1)]);
        standard.intents = standard.intents.insert(segment, intent);
    }

    let tx = read(standard).unwrap();

    let outputs: Vec<_> = tx
        .unshielded_outputs
        .iter()
        .map(|output| (output.segment, output.value))
        .collect();
    assert_eq!(outputs, [(4, 40), (6, 60), (9, 90)]);
    assert_eq!(tx.ttl, Some(1000));

    let segments: Vec<_> = tx.contract_actions.iter().map(|a| a.segment).collect();
    assert_eq!(segments, [4, 4, 6, 6, 9, 9]);
}

#[test]
fn a_constructed_deployment_and_maintenance_update_name_their_contract() {
    let deploy = ContractDeploy {
        initial_state: ContractState::<DefaultDB>::default(),
        nonce: hash(5),
    };
    // The address of a new contract is the hash of its deployment.
    let deployed = deploy.address().0 .0;

    let maintain = MaintenanceUpdate {
        address: ContractAddress(hash(6)),
        updates: Array::new(),
        counter: 3,
        signatures: Array::new(),
    };

    let tx = read(with_intent(|intent| {
        intent.actions = Array::from(vec![
            Action::Deploy(Sp::new(deploy.clone())),
            Action::Maintain(maintain.clone()),
        ]);
    }))
    .unwrap();

    assert_eq!(
        tx.contract_actions,
        [
            ContractAction {
                segment: SEGMENT,
                parts: vec![Part::Fallible],
                kind: ActionKind::Deploy,
                contract: deployed,
                entry_point: None,
            },
            ContractAction {
                segment: SEGMENT,
                parts: vec![Part::Fallible],
                kind: ActionKind::Maintain,
                contract: [6; 32],
                entry_point: None,
            },
        ]
    );
}

#[test]
fn a_constructed_call_runs_in_the_parts_it_has_a_transcript_for() {
    let real = real_call();
    let transcript = real.guaranteed_transcript.clone();
    assert!(transcript.is_some());

    let call = |guaranteed: bool, fallible: bool| {
        let mut call = real.clone();
        call.guaranteed_transcript = transcript.clone().filter(|_| guaranteed);
        call.fallible_transcript = transcript.clone().filter(|_| fallible);
        Action::Call(Sp::new(call))
    };

    let tx = read(with_intent(|intent| {
        intent.actions = Array::from(vec![
            call(false, true),
            call(true, true),
            call(false, false),
        ]);
    }))
    .unwrap();

    let parts: Vec<_> = tx
        .contract_actions
        .iter()
        .map(|a| a.parts.clone())
        .collect();
    assert_eq!(
        parts,
        [
            vec![Part::Fallible],
            vec![Part::Guaranteed, Part::Fallible],
            vec![],
        ]
    );
    assert!(tx
        .contract_actions
        .iter()
        .all(|a| a.entry_point.as_deref() == Some("submitNative")));
}

#[test]
fn constructed_dust_registrations_say_what_fees_they_allow() {
    let tx = read(with_dust(|dust| {
        dust.registrations = vec![registration(500), registration(250)].into();
    }))
    .unwrap();

    assert_eq!(
        tx.dust_actions,
        ReadDustActions {
            spends: 1,
            fee_offered_by_spends: REAL_FEE,
            registrations: 2,
            fee_allowed_from_registrations: 750,
        }
    );
}

#[test]
fn constructed_dust_amounts_that_add_up_past_what_fits_are_malformed() {
    let read = read(with_dust(|dust| {
        dust.registrations = vec![registration(u128::MAX), registration(1)].into();
    }));

    assert!(
        matches!(&read, Err(ReadError::Malformed(why)) if why.contains("add up")),
        "{read:?}"
    );
}

#[test]
fn constructed_shielded_offers_are_counted_guaranteed_first_then_by_segment() {
    let mut standard = real();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        vec![shielded_input(1)],
        vec![shielded_output(2), shielded_output(3)],
        vec![],
    )));
    standard.fallible_coins = standard
        .fallible_coins
        .insert(7, shielded(vec![], vec![], vec![shielded_transient(4)]))
        .insert(3, shielded(vec![shielded_input(5)], vec![], vec![]));

    let tx = read(standard).unwrap();

    let offer = |segment, part, inputs, outputs, transients| ShieldedOffer {
        segment,
        part,
        inputs,
        outputs,
        transients,
    };
    assert_eq!(
        tx.shielded_offers,
        [
            offer(0, Part::Guaranteed, 1, 2, 0),
            offer(3, Part::Fallible, 1, 0, 0),
            offer(7, Part::Fallible, 0, 0, 1),
        ]
    );
}

#[test]
fn a_constructed_claim_names_who_claims_what() {
    for (kind, expected) in [
        (LedgerClaimKind::Reward, ClaimKind::Reward),
        (LedgerClaimKind::CardanoBridge, ClaimKind::CardanoBridge),
    ] {
        let claim = ClaimRewardsTransaction {
            network_id: "preprod".into(),
            value: 5000,
            owner: key(),
            nonce: Nonce(hash(8)),
            signature: Signature::default(),
            kind,
        };

        let tx = ledger::read(&bytes(LedgerTransaction::ClaimRewards(claim))).unwrap();

        assert_eq!(
            tx.kind,
            Kind::ClaimRewards(Claim {
                kind: expected,
                owner: key_address(),
                value: 5000,
            })
        );
        assert_eq!(tx.ledger_version, 9);
        assert_eq!(tx.ttl, None);
        assert!(tx.contract_actions.is_empty() && tx.shielded_offers.is_empty());
        assert_eq!(tx.dust_actions, ReadDustActions::default());
    }
}

/// Reads `bytes`, and how long it took.
fn timed_read(bytes: &[u8]) -> (Result<ledger::Transaction, ReadError>, Duration) {
    let start = Instant::now();
    let read = ledger::read(bytes);
    (read, start.elapsed())
}

/// Whether `read` is refused for holding too many items.
fn refused_as_too_many(read: &Result<ledger::Transaction, ReadError>) -> bool {
    matches!(read, Err(ReadError::Malformed(why)) if why.contains("more than 10000"))
}

#[test]
fn a_small_transaction_that_repeats_one_action_a_million_times_is_refused_quickly() {
    let action = real_intent().actions.iter_deref().next().unwrap().clone();

    // 4,096 copies of the real first action in each of 256 intents: 1,048,576
    // actions, in a few kilobytes, as the ledger shares what repeats.
    let actions = repeated(action, 4096);
    let bytes = bytes(LedgerTransaction::Standard(with_intents(
        SEGMENT,
        100..356,
        |intent| intent.actions = actions.clone(),
    )));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(
        refused_as_too_many(&read),
        "{:?}",
        read.map(|tx| tx.contract_actions.len())
    );
    assert!(took < Duration::from_secs(2), "took {took:?}");
}

#[test]
fn coins_and_dust_actions_repeated_past_the_limit_are_refused_quickly() {
    // Each list on its own holds 4,096 copies of one item, in each of 16
    // intents: 65,536 items.
    const COPIES: usize = 4096;
    let segments = 100..116;

    let unshielded_inputs = with_intents(SEGMENT, segments.clone(), |intent| {
        intent.guaranteed_unshielded_offer = Some(Sp::new(UnshieldedOffer {
            inputs: repeated(spend(1, 0), COPIES),
            outputs: Array::new(),
            signatures: Array::new(),
        }));
    });
    let unshielded_outputs = with_intents(SEGMENT, segments.clone(), |intent| {
        intent.fallible_unshielded_offer = Some(Sp::new(UnshieldedOffer {
            inputs: Array::new(),
            outputs: repeated(output(1, 1), COPIES),
            signatures: Array::new(),
        }));
    });
    let dust_spends = with_dust_intents(segments.clone(), |dust| {
        let spend = dust.spends.iter_deref().next().unwrap().clone();
        dust.spends = repeated(spend, COPIES);
    });
    let dust_registrations = with_dust_intents(segments.clone(), |dust| {
        dust.registrations = repeated(registration(1), COPIES);
    });

    let shielded_inputs = {
        let mut standard = real();
        let offer = shielded(vec![], vec![], vec![]);
        let offer = ShieldedCoins {
            inputs: repeated(shielded_input(1), COPIES),
            ..offer
        };
        for segment in segments {
            standard.fallible_coins = standard.fallible_coins.insert(segment, offer.clone());
        }
        standard
    };

    for (what, standard) in [
        ("unshielded inputs", unshielded_inputs),
        ("unshielded outputs", unshielded_outputs),
        ("Dust spends", dust_spends),
        ("Dust registrations", dust_registrations),
        ("shielded inputs", shielded_inputs),
    ] {
        let (read, took) = timed_read(&bytes(LedgerTransaction::Standard(standard)));

        assert!(refused_as_too_many(&read), "{what}: {:?}", read.map(|_| ()));
        assert!(took < Duration::from_secs(2), "{what}: took {took:?}");
    }
}

#[test]
fn a_transaction_with_exactly_the_most_items_is_read_and_one_more_is_not() {
    // Outputs make up what the real transaction does not hold.
    let with_outputs = |count| {
        with_intent(|intent| {
            intent.guaranteed_unshielded_offer = Some(Sp::new(UnshieldedOffer {
                inputs: Array::new(),
                outputs: repeated(output(1, 1), count),
                signatures: Array::new(),
            }));
        })
    };

    let most = read(with_outputs(ledger::MAX_ITEMS - REAL_ITEMS)).unwrap();
    assert_eq!(
        most.unshielded_outputs.len(),
        ledger::MAX_ITEMS - REAL_ITEMS
    );

    let one_more = read(with_outputs(ledger::MAX_ITEMS - REAL_ITEMS + 1));
    assert!(refused_as_too_many(&one_more), "{:?}", one_more.map(|_| ()));
}

#[test]
fn entry_point_names_repeated_past_the_size_cap_are_refused() {
    // A call with a 1 MiB entry point name, made five times.
    let mut call = real_call();
    call.entry_point = vec![b'a'; 1 << 20].into();
    let calls = repeated(Action::Call(Sp::new(call)), 5);

    let bytes = bytes(LedgerTransaction::Standard(with_intent(|intent| {
        intent.actions = calls.clone();
    })));
    assert!(bytes.len() < ledger::MAX_TRANSACTION_SIZE);

    let read = ledger::read(&bytes);

    assert!(
        matches!(&read, Err(ReadError::Malformed(why)) if why.contains("entry point names")),
        "{:?}",
        read.map(|_| ())
    );
}
