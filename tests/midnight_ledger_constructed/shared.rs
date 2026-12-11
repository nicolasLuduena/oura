//! The constructed transaction tests that hold for every ledger version.
//!
//! This file is the body of each ledger version's test module, `v8` and
//! `v9`, compiled once in each: the module includes it with `#[path]`, and
//! names its version's crates (`ledger`, `coin_structure`,
//! `onchain_runtime`, `storage`, `transient_crypto`, `zswap`), its signature
//! type, a signing key, its real transaction and what the tests need to know
//! about that transaction, which this file takes from `super`. The helpers
//! are public, for the tests of one version alone in the module around it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use midnight_base_crypto::fab::AlignedValue;
use midnight_base_crypto::hash::HashOutput;
use midnight_base_crypto::time::Timestamp;
use midnight_serialize::{tagged_deserialize, tagged_serialize};
use oura::midnight::ledger::{
    self as reader, ActionKind, Claim, ClaimKind, ContractAction, DustActions as ReadDustActions,
    Kind, Part, ReadError, ShieldedCoinKind, ShieldedDecryption, ShieldedOffer, UnshieldedInput,
    UnshieldedOutput,
};
use oura::midnight::outcome::{settle, Outcome, Status};
use oura::midnight::viewing_key::ViewingKey;
use oura::midnight::Event;
use rand::rngs::OsRng;

use super::coin_structure::coin::{
    Commitment, Info as CoinInfo, Nonce, Nullifier, ShieldedTokenType, UnshieldedTokenType,
    UserAddress,
};
use super::coin_structure::contract::ContractAddress;
use super::coin_structure::transfer::Recipient;
use super::ledger::dust::{DustActions, DustRegistration};
use super::ledger::structure::{
    ClaimKind as LedgerClaimKind, ClaimRewardsTransaction, ContractAction as LedgerAction,
    ContractCall, ContractDeploy, Intent, IntentHash, MaintenanceUpdate, ProofMarker,
    StandardTransaction, Transaction as LedgerTransaction, UnshieldedOffer, UtxoOutput, UtxoSpend,
};
use super::onchain_runtime::ops::Op;
use super::onchain_runtime::result_mode::ResultModeVerify;
use super::onchain_runtime::state::{AlignedValueChecked, ChargedState, ContractState, StateValue};
use super::onchain_runtime::transcript::Transcript;
use super::storage::arena::Sp;
use super::storage::storage::{Array, HashMap};
use super::storage::{DefaultDB, Storable};
use super::transient_crypto::commitment::{Pedersen, PureGeneratorPedersen};
use super::transient_crypto::curve::Fr;
use super::transient_crypto::merkle_tree::MerkleTreeDigest;
use super::transient_crypto::proofs::Proof;
use super::zswap::keys::{SecretKeys, Seed};
use super::zswap::{Input, Offer as ShieldedCoins, Output, Transient};
use crate::common::midnight::runtime_events::{
    extrinsic_success, tx_partial_success, unshielded_tokens,
};

use super::{
    key, real_bytes, Signature, CALLS, DUST_SEGMENT, ENTRY_POINT, LEDGER_VERSION, LOGS_OF_NONE,
    REAL_FEE, REAL_ITEMS, SEGMENT,
};

pub type Full = LedgerTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
pub type Standard = StandardTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
pub type LedgerIntent = Intent<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
pub type Action = LedgerAction<ProofMarker, DefaultDB>;
pub type LedgerDustActions = DustActions<Signature, ProofMarker, DefaultDB>;
pub type Read = Result<reader::Transaction, ReadError>;

/// The real transaction, as the ledger's own types.
pub fn real() -> Standard {
    match tagged_deserialize::<Full>(&mut &real_bytes()[..]).unwrap() {
        LedgerTransaction::Standard(standard) => standard,
        other => panic!("expected a standard transaction, got {other:?}"),
    }
}

/// The real transaction's intent at `segment`.
pub fn intent_at(segment: u16) -> LedgerIntent {
    (*real().intents.get(&segment).unwrap()).clone()
}

/// The real transaction's intent that makes its calls.
pub fn real_intent() -> LedgerIntent {
    intent_at(SEGMENT)
}

/// The real transaction's first contract action, a call.
pub fn real_action() -> Action {
    real_intent().actions.iter_deref().next().unwrap().clone()
}

/// The real transaction's first contract call.
pub fn real_call() -> ContractCall<ProofMarker, DefaultDB> {
    match real_action() {
        LedgerAction::Call(call) => (*call).clone(),
        other => panic!("expected a call, got {other:?}"),
    }
}

/// The bytes of `transaction`, as the ledger writes it.
pub fn bytes(transaction: Full) -> Vec<u8> {
    let mut bytes = vec![];
    tagged_serialize(&transaction, &mut bytes).unwrap();
    bytes
}

/// The bytes of `standard`, as the ledger writes it.
pub fn standard_bytes(standard: Standard) -> Vec<u8> {
    bytes(LedgerTransaction::Standard(standard))
}

/// Reads the transaction `bytes`.
pub fn read_bytes(bytes: &[u8]) -> Read {
    reader::read(bytes)
}

/// Writes `standard` and reads it back.
pub fn read(standard: Standard) -> Read {
    read_bytes(&standard_bytes(standard))
}

/// Writes `standard` and reads it back with `key`.
pub fn read_with_key(standard: Standard, key: &ViewingKey) -> Read {
    reader::read_with_viewing_key(&standard_bytes(standard), Some(key))
}

/// Zswap secret keys from the one-byte seed `seed`.
pub fn shielded_keys(seed: u8) -> SecretKeys {
    SecretKeys::from(Seed::from([seed; 32]))
}

/// The viewing key for `keys`, as the reader takes it.
pub fn viewing_key(keys: &SecretKeys) -> ViewingKey {
    ViewingKey::new(
        keys.encryption_secret_key.repr(),
        keys.coin_public_key().0 .0,
    )
}

/// A coin of `value` and token byte `token`.
pub fn shielded_coin(value: u128, token: u8) -> CoinInfo {
    CoinInfo::new(
        &mut OsRng,
        value,
        ShieldedTokenType(HashOutput([token; 32])),
    )
}

/// A user-owned output holding `coin`, encrypted to `keys`.
pub fn shielded_output_for(coin: &CoinInfo, keys: &SecretKeys) -> Output<Proof, DefaultDB> {
    Output {
        coin_com: coin.commitment(&Recipient::User(keys.coin_public_key())),
        value_commitment: commitment(),
        contract_address: None,
        ciphertext: Some(Sp::new(super::zswap::CoinCiphertext::new(
            &mut OsRng,
            coin,
            keys.enc_public_key(),
        ))),
        proof: proof(),
    }
}

/// A transient holding `coin`, encrypted to `keys`.
pub fn shielded_transient_for(coin: &CoinInfo, keys: &SecretKeys) -> Transient<Proof, DefaultDB> {
    Transient {
        nullifier: Nullifier(hash(9)),
        coin_com: coin.commitment(&Recipient::User(keys.coin_public_key())),
        value_commitment_input: commitment(),
        value_commitment_output: commitment(),
        contract_address: None,
        ciphertext: Some(Sp::new(super::zswap::CoinCiphertext::new(
            &mut OsRng,
            coin,
            keys.enc_public_key(),
        ))),
        proof_input: proof(),
        proof_output: proof(),
    }
}

/// Reads `bytes`, and how long it took.
pub fn timed_read(bytes: &[u8]) -> (Read, Duration) {
    let start = Instant::now();
    let read = read_bytes(bytes);
    (read, start.elapsed())
}

/// Whether `read` is refused as malformed, for a reason that contains
/// `why`.
pub fn refused(read: &Read, why: &str) -> bool {
    matches!(read, Err(ReadError::Malformed(reason)) if reason.contains(why))
}

/// What the reader says of a transaction that holds more items than it
/// reads.
pub const TOO_MANY_ITEMS: &str = "more than 10000 intents";

/// `count` copies of `item`, in a ledger array. The copies are one value, so
/// the ledger writes them as one, and shares the parts of the array's tree
/// that are the same.
pub fn repeated<T: Storable<DefaultDB>>(item: T, count: usize) -> Array<T, DefaultDB> {
    (0..count).fold(Array::new(), |array, _| array.push(item.clone()))
}

/// The real transaction, with its intent at `from` changed by `change`, and
/// moved under each of `segments`.
pub fn with_intents(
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

/// The real transaction, with its intent that makes its calls changed by
/// `change`.
pub fn with_intent(change: impl Fn(&mut LedgerIntent)) -> Standard {
    with_intents(SEGMENT, [SEGMENT], change)
}

/// The real transaction, with the Dust actions of its intent that makes its
/// Dust spend changed by `change`, and that intent moved under each of
/// `segments`.
pub fn with_dust_intents(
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
pub fn with_dust(change: impl Fn(&mut LedgerDustActions)) -> Standard {
    with_dust_intents([DUST_SEGMENT], change)
}

pub fn hash(byte: u8) -> HashOutput {
    HashOutput([byte; 32])
}

/// The address of [`key`], as the ledger makes it.
pub fn key_address() -> [u8; 32] {
    UserAddress::from(key()).0 .0
}

pub fn spend(value: u128, output_no: u32) -> UtxoSpend {
    UtxoSpend {
        value,
        owner: key(),
        type_: UnshieldedTokenType(hash(2)),
        intent_hash: IntentHash(hash(3)),
        output_no,
    }
}

pub fn output(value: u128, owner: u8) -> UtxoOutput {
    UtxoOutput {
        value,
        owner: UserAddress(hash(owner)),
        type_: UnshieldedTokenType(hash(2)),
    }
}

pub fn unshielded(
    inputs: Array<UtxoSpend, DefaultDB>,
    outputs: Array<UtxoOutput, DefaultDB>,
) -> Option<Sp<UnshieldedOffer<Signature, DefaultDB>, DefaultDB>> {
    Some(Sp::new(UnshieldedOffer {
        inputs,
        outputs,
        signatures: Array::new(),
    }))
}

/// A Pedersen commitment the ledger reads: the real intent's binding one.
pub fn commitment() -> Pedersen {
    real_intent().binding_commitment.commitment
}

pub fn proof() -> Arc<Proof> {
    Arc::new(Proof(vec![0xab; 8]))
}

pub fn shielded_input(byte: u8) -> Input<Proof, DefaultDB> {
    Input {
        nullifier: Nullifier(hash(byte)),
        value_commitment: commitment(),
        contract_address: None,
        merkle_tree_root: MerkleTreeDigest(Fr::from(7u64)),
        proof: proof(),
    }
}

pub fn shielded_output(byte: u8) -> Output<Proof, DefaultDB> {
    Output {
        coin_com: Commitment(hash(byte)),
        value_commitment: commitment(),
        contract_address: None,
        ciphertext: None,
        proof: proof(),
    }
}

pub fn shielded_transient(byte: u8) -> Transient<Proof, DefaultDB> {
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

pub fn shielded(
    inputs: Array<Input<Proof, DefaultDB>, DefaultDB>,
    outputs: Array<Output<Proof, DefaultDB>, DefaultDB>,
    transient: Array<Transient<Proof, DefaultDB>, DefaultDB>,
) -> ShieldedCoins<Proof, DefaultDB> {
    ShieldedCoins {
        inputs,
        outputs,
        transient,
        deltas: Array::new(),
    }
}

/// An operation of a transcript.
pub type Operation = Op<ResultModeVerify, DefaultDB>;

/// A value a transcript pushes.
pub type Pushed = StateValue<DefaultDB, AlignedValueChecked>;

/// A cell holding `value`, as a transcript pushes it.
pub fn cell(value: impl Into<AlignedValue>) -> Pushed {
    StateValue::Cell(Sp::new(
        AlignedValueChecked::try_from(value.into()).unwrap(),
    ))
}

pub fn push(value: Pushed) -> Operation {
    Op::Push {
        storage: false,
        value,
    }
}

/// The operations that log `value`, as the Compact compiler writes an
/// `emit`: a `push` of the value, then a `log`.
pub fn emit(value: Pushed) -> Vec<Operation> {
    vec![push(value), Op::Log]
}

/// The real first call, running `guaranteed` in its guaranteed part and
/// `fallible` in its fallible part, or no transcript there for `None`.
pub fn call_running(
    guaranteed: Option<Vec<Operation>>,
    fallible: Option<Vec<Operation>>,
) -> Action {
    let real = real_call();
    let template = (*real.guaranteed_transcript.clone().unwrap()).clone();
    let transcript = |program: Option<Vec<Operation>>| {
        program.map(|program| {
            Sp::new(Transcript {
                program: program.into(),
                ..template.clone()
            })
        })
    };

    let mut call = real;
    call.guaranteed_transcript = transcript(guaranteed);
    call.fallible_transcript = transcript(fallible);
    Action::Call(Sp::new(call))
}

/// The real transaction, with its intent that makes its calls making
/// `calls` instead.
pub fn with_calls(calls: Vec<Action>) -> Standard {
    with_intent(|intent| intent.actions = calls.clone().into())
}

/// The real transaction, with its intent that makes its calls replaced by
/// two intents with fallible parts:
///
/// - at segment 2, a call of the real contract made by `call`, and a
///   fallible unshielded offer spending output 2 of the intent `[3; 32]`;
/// - at segment 3, a deployment, a fallible unshielded offer spending
///   output 4 of that intent, and a fallible shielded offer.
pub fn two_fallible_intents(call: Action) -> Standard {
    let mut standard = real();

    let mut calls = real_intent();
    calls.actions = vec![call].into();
    calls.fallible_unshielded_offer =
        unshielded(vec![spend(30, 2)].into(), vec![output(25, 5)].into());

    let mut deploys = real_intent();
    deploys.actions = vec![Action::Deploy(Sp::new(ContractDeploy {
        initial_state: ContractState::<DefaultDB>::default(),
        nonce: hash(5),
    }))]
    .into();
    deploys.fallible_unshielded_offer =
        unshielded(vec![spend(40, 4)].into(), vec![output(35, 6)].into());

    standard.intents = standard
        .intents
        .remove(&SEGMENT)
        .insert(2, calls)
        .insert(3, deploys);
    standard.fallible_coins = standard.fallible_coins.insert(
        3,
        shielded(vec![shielded_input(5)].into(), Array::new(), Array::new()),
    );

    standard
}

/// How `tx` fared, by `events`, its extrinsic's runtime events.
pub fn settled(tx: &reader::Transaction, events: &[Event]) -> Outcome {
    let events: Vec<&Event> = events.iter().collect();
    settle(Some(tx), Ok(&events))
}

pub fn registration(allow_fee_payment: u128) -> DustRegistration<Signature, DefaultDB> {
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
            unshielded(vec![spend(1500, 7)].into(), vec![output(1000, 4)].into());
        intent.fallible_unshielded_offer =
            unshielded(vec![spend(30, 2)].into(), vec![output(25, 5)].into());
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
    assert_eq!(tx.ledger_version, LEDGER_VERSION);
}

#[test]
fn constructed_intents_are_read_in_segment_order_and_the_earliest_ttl_is_given() {
    let mut standard = real();
    let intent = real_intent();
    standard.intents = standard.intents.remove(&SEGMENT);

    for (segment, ttl, value) in [(9, 2000, 90), (4, 1000, 40), (6, 3000, 60)] {
        let mut intent = intent.clone();
        intent.ttl = Timestamp::from_secs(ttl);
        intent.guaranteed_unshielded_offer =
            unshielded(Array::new(), vec![output(value, 1)].into());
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

    // Each intent makes the real intent's calls.
    let segments: Vec<_> = tx.contract_actions.iter().map(|a| a.segment).collect();
    let expected: Vec<u16> = [4, 6, 9]
        .into_iter()
        .flat_map(|segment| std::iter::repeat_n(segment, CALLS))
        .collect();
    assert_eq!(segments, expected);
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
                unreadable_logs: LOGS_OF_NONE,
            },
            ContractAction {
                segment: SEGMENT,
                parts: vec![Part::Fallible],
                kind: ActionKind::Maintain,
                contract: [6; 32],
                entry_point: None,
                unreadable_logs: LOGS_OF_NONE,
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
        .all(|a| a.entry_point.as_deref() == Some(ENTRY_POINT)));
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

    assert!(refused(&read, "add up"), "{read:?}");
}

#[test]
fn constructed_shielded_offers_are_counted_guaranteed_first_then_by_segment() {
    let mut standard = real();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        vec![shielded_input(1)].into(),
        vec![shielded_output(2), shielded_output(3)].into(),
        Array::new(),
    )));
    standard.fallible_coins = standard
        .fallible_coins
        .insert(
            7,
            shielded(
                Array::new(),
                Array::new(),
                vec![shielded_transient(4)].into(),
            ),
        )
        .insert(
            3,
            shielded(vec![shielded_input(5)].into(), Array::new(), Array::new()),
        );

    let tx = read(standard).unwrap();

    let offer = |segment, part, inputs, outputs, transients| ShieldedOffer {
        segment,
        part,
        inputs,
        outputs,
        transients,
        output_details: None,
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
fn a_viewing_key_decrypts_its_outputs_and_transients() {
    let keys = shielded_keys(0x42);
    let coin = shielded_coin(123, 0x11);
    let output = shielded_output_for(&coin, &keys);
    let transient = shielded_transient_for(&coin, &keys);

    let mut standard = real();
    standard.fallible_coins = Default::default();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        Array::new(),
        vec![output].into(),
        vec![transient].into(),
    )));

    let key = viewing_key(&keys);
    let tx = read_with_key(standard, &key).unwrap();
    let details = tx.shielded_offers[0]
        .output_details
        .as_ref()
        .expect("the key asks for output details");

    assert_eq!(details.len(), 2);
    assert_eq!(details[0].kind, ShieldedCoinKind::Output);
    assert_eq!(
        details[0].decryption,
        ShieldedDecryption::Decrypted {
            value: 123,
            token_type: [0x11; 32],
        }
    );
    assert_eq!(details[1].kind, ShieldedCoinKind::Transient);
    assert_eq!(
        details[1].decryption,
        ShieldedDecryption::Decrypted {
            value: 123,
            token_type: [0x11; 32],
        }
    );
}

#[test]
fn another_viewing_key_does_not_decrypt_the_output() {
    let keys = shielded_keys(0x42);
    let coin = shielded_coin(123, 0x11);
    let output = shielded_output_for(&coin, &keys);

    let mut standard = real();
    standard.fallible_coins = Default::default();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        Array::new(),
        vec![output].into(),
        Array::new(),
    )));

    let other = viewing_key(&shielded_keys(0x43));
    let tx = read_with_key(standard, &other).unwrap();
    let details = tx.shielded_offers[0].output_details.as_ref().unwrap();

    assert_eq!(details[0].decryption, ShieldedDecryption::NoMatchingKey);
}

#[test]
fn a_coin_key_that_does_not_own_the_output_is_a_mismatch() {
    let keys = shielded_keys(0x42);
    let coin = shielded_coin(123, 0x11);
    let output = shielded_output_for(&coin, &keys);

    let mut standard = real();
    standard.fallible_coins = Default::default();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        Array::new(),
        vec![output].into(),
        Array::new(),
    )));

    let other = shielded_keys(0x43);
    let key = ViewingKey::new(
        keys.encryption_secret_key.repr(),
        other.coin_public_key().0 .0,
    );
    let tx = read_with_key(standard, &key).unwrap();
    let details = tx.shielded_offers[0].output_details.as_ref().unwrap();

    assert_eq!(details[0].decryption, ShieldedDecryption::Mismatch);
}

#[test]
fn contract_owned_and_ciphertext_less_outputs_say_so() {
    let contract = Output {
        coin_com: Commitment(hash(1)),
        value_commitment: commitment(),
        contract_address: Some(Sp::new(ContractAddress(HashOutput([0x22; 32])))),
        ciphertext: None,
        proof: proof(),
    };
    let plain = shielded_output(2);

    let mut standard = real();
    standard.fallible_coins = Default::default();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        Array::new(),
        vec![contract, plain].into(),
        Array::new(),
    )));

    let tx = read_with_key(standard, &viewing_key(&shielded_keys(0x42))).unwrap();
    let details = tx.shielded_offers[0].output_details.as_ref().unwrap();

    assert_eq!(details[0].contract, Some([0x22; 32]));
    assert_eq!(details[0].decryption, ShieldedDecryption::ContractOwned);
    assert_eq!(details[1].contract, None);
    assert_eq!(details[1].decryption, ShieldedDecryption::NoCiphertext);
}

#[test]
fn no_viewing_key_leaves_the_outputs_undetailed() {
    let keys = shielded_keys(0x42);
    let coin = shielded_coin(123, 0x11);
    let output = shielded_output_for(&coin, &keys);

    let mut standard = real();
    standard.fallible_coins = Default::default();
    standard.guaranteed_coins = Some(Sp::new(shielded(
        Array::new(),
        vec![output].into(),
        Array::new(),
    )));

    let tx = read(standard).unwrap();

    assert!(tx
        .shielded_offers
        .iter()
        .all(|offer| offer.output_details.is_none()));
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

        let tx = read_bytes(&bytes(LedgerTransaction::ClaimRewards(claim))).unwrap();

        assert_eq!(
            tx.kind,
            Kind::ClaimRewards(Claim {
                kind: expected,
                owner: key_address(),
                value: 5000,
            })
        );
        assert_eq!(tx.ledger_version, LEDGER_VERSION);
        assert_eq!(tx.ttl, None);
        assert!(tx.contract_actions.is_empty() && tx.shielded_offers.is_empty());
        assert_eq!(tx.dust_actions, ReadDustActions::default());
    }
}

// The tests of how a transaction fared run on runtime events built as
// `ParseBlock` gives them, not taken from the chain: the fixture blocks hold
// only applied transactions.

#[test]
fn a_constructed_partly_applied_transaction_marks_what_its_spent_coins_show() {
    let tx = read(two_fallible_intents(call_running(
        Some(vec![]),
        Some(vec![]),
    )))
    .unwrap();

    // Segment 3's input was spent, so segment 3 took effect; nothing says
    // whether segment 2 did.
    let outcome = settled(
        &tx,
        &[
            unshielded_tokens(&[([3; 32], 4)]),
            tx_partial_success(tx.hash),
            extrinsic_success(),
        ],
    );

    assert_eq!(outcome.status, Status::PartlyApplied);
    assert_eq!(outcome.contract_actions, [None, Some(true)]);
    assert_eq!(outcome.unshielded_inputs, [None, Some(true)]);
    assert_eq!(outcome.unshielded_outputs, [None, Some(true)]);
    assert_eq!(outcome.shielded_offers, [Some(true)]);
}

/// How many copies of one item each list holds in the tests of lists past
/// the item budget, and in how many intents. Together they come to more
/// than the budget, and the copies, written out in full, to fewer storage
/// nodes than the Ledger 8 reader counts before it reads, so it is the item
/// budget that refuses them.
const COPIES: usize = 4096;
const SEGMENTS: std::ops::Range<u16> = 100..103;

#[test]
fn a_transaction_that_repeats_one_action_past_the_item_budget_is_refused() {
    // 4,096 copies of the real first action in each of 3 intents: 12,288
    // actions, in a few kilobytes, as the ledger shares what repeats.
    let actions = repeated(real_action(), COPIES);
    let bytes = standard_bytes(with_intents(SEGMENT, SEGMENTS, |intent| {
        intent.actions = actions.clone()
    }));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let read = read_bytes(&bytes);

    assert!(
        refused(&read, TOO_MANY_ITEMS),
        "{:?}",
        read.map(|tx| tx.contract_actions.len())
    );
}

#[test]
fn coins_and_dust_actions_repeated_past_the_item_budget_are_refused() {
    let unshielded_inputs = with_intents(SEGMENT, SEGMENTS, |intent| {
        intent.guaranteed_unshielded_offer =
            unshielded(repeated(spend(1, 0), COPIES), Array::new());
    });
    let unshielded_outputs = with_intents(SEGMENT, SEGMENTS, |intent| {
        intent.fallible_unshielded_offer = unshielded(Array::new(), repeated(output(1, 1), COPIES));
    });
    let dust_spends = with_dust_intents(SEGMENTS, |dust| {
        let spend = dust.spends.iter_deref().next().unwrap().clone();
        dust.spends = repeated(spend, COPIES);
    });
    let dust_registrations = with_dust_intents(SEGMENTS, |dust| {
        dust.registrations = repeated(registration(1), COPIES);
    });
    let shielded_inputs = {
        let mut standard = real();
        let offer = shielded(
            repeated(shielded_input(1), COPIES),
            Array::new(),
            Array::new(),
        );
        for segment in SEGMENTS {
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
        let read = read(standard);

        assert!(
            refused(&read, TOO_MANY_ITEMS),
            "{what}: {:?}",
            read.map(|_| ())
        );
    }
}

#[test]
fn a_transaction_with_exactly_the_most_items_is_read_and_one_more_is_not() {
    // Outputs make up what the real transaction does not hold.
    let with_outputs = |count| {
        with_intent(|intent| {
            intent.guaranteed_unshielded_offer =
                unshielded(Array::new(), repeated(output(1, 1), count));
        })
    };

    let most = read(with_outputs(reader::MAX_ITEMS - REAL_ITEMS)).unwrap();
    assert_eq!(
        most.unshielded_outputs.len(),
        reader::MAX_ITEMS - REAL_ITEMS
    );

    let one_more = read(with_outputs(reader::MAX_ITEMS - REAL_ITEMS + 1));
    assert!(
        refused(&one_more, TOO_MANY_ITEMS),
        "{:?}",
        one_more.map(|_| ())
    );
}

#[test]
fn entry_point_names_repeated_past_the_size_cap_are_refused() {
    // A call with a 1 MiB entry point name, made five times.
    let mut call = real_call();
    call.entry_point = vec![b'a'; 1 << 20].into();
    let calls = repeated(Action::Call(Sp::new(call)), 5);

    let bytes = standard_bytes(with_intent(|intent| {
        intent.actions = calls.clone();
    }));
    assert!(bytes.len() < reader::MAX_TRANSACTION_SIZE);

    let read = read_bytes(&bytes);

    assert!(
        refused(&read, "entry point names"),
        "{:?}",
        read.map(|_| ())
    );
}

/// A contract state of about `cells` times 30 KB: a map of that many cells,
/// each of 30,000 bytes of its own, as a cell holds at most 32 KiB.
pub fn large_state(cells: u8) -> ContractState<DefaultDB> {
    let map = (1..=cells).fold(HashMap::new(), |map, cell| {
        let value = StateValue::Cell(Sp::new(AlignedValue::from(vec![cell; 30_000])));
        map.insert(AlignedValue::from(vec![cell]), value)
    });

    ContractState {
        data: ChargedState::new(StateValue::Map(map)),
        ..ContractState::default()
    }
}

/// A deployment of `state`, made unique by `nonce`.
pub fn deployment(state: &ContractState<DefaultDB>, nonce: u8) -> ContractDeploy<DefaultDB> {
    ContractDeploy {
        initial_state: state.clone(),
        nonce: hash(nonce),
    }
}

#[test]
fn a_deployment_with_a_large_state_is_given_its_address() {
    let deploy = deployment(&large_state(8), 5);

    let tx = read(with_intent(|intent| {
        intent.actions = Array::from(vec![Action::Deploy(Sp::new(deploy.clone()))]);
    }))
    .unwrap();

    // The ledger's own address for it: the hash of the deployment.
    let contracts: Vec<_> = tx.contract_actions.iter().map(|a| a.contract).collect();
    assert_eq!(contracts, [deploy.address().0 .0]);
}

#[test]
fn many_deployments_that_share_one_large_state_are_refused_quickly() {
    // 64 deployments, each with a nonce of its own, of one 240 KB state.
    // The transaction holds the state once, but each deployment's address
    // is the hash of its whole state: 15 MB to hash in all.
    let state = large_state(8);
    let deployments: Vec<_> = (0..64)
        .map(|nonce| Action::Deploy(Sp::new(deployment(&state, nonce))))
        .collect();

    let bytes = standard_bytes(with_intent(|intent| {
        intent.actions = Array::from(deployments.clone());
    }));
    assert!(bytes.len() < 1 << 20, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(refused(&read, "to hash"), "{:?}", read.map(|_| ()));
    assert!(took < Duration::from_secs(10), "took {took:?}");
}
