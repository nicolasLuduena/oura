//! Reads a transaction with one ledger version's crates.
//!
//! This file is the body of each ledger version's module, `v8` and `v9`,
//! compiled once in each: the module includes it with `#[path]`, and names
//! its version's crates (`ledger`, `coin_structure`, `storage`,
//! `transient_crypto`, `zswap`), its signature type and its version number,
//! which this file takes from `super`. The versions' types have the same
//! names and shape, but are different Rust types, so the same code reads
//! both. A ledger version whose types differ in shape gets a module of its
//! own instead.

use std::borrow::Cow;
use std::io;

use midnight_base_crypto::hash::PersistentHashWriter;
use midnight_serialize::{tagged_deserialize, tagged_serialize, Tagged};

use super::coin_structure::coin::UserAddress;
use super::ledger::structure::{
    ClaimKind as LedgerClaimKind, ClaimRewardsTransaction, ContractAction as LedgerAction,
    ContractDeploy, ProofMarker, StandardTransaction, Transaction as LedgerTransaction,
    UnshieldedOffer,
};
use super::storage::DefaultDB;
use super::transient_crypto::commitment::PureGeneratorPedersen;
use super::transient_crypto::proofs::Proof;
use super::zswap::Offer as LedgerShieldedOffer;
use super::{Signature, LEDGER_VERSION};
use crate::midnight::ledger::{
    entry_point_name, ActionKind, Claim, ClaimKind, ContractAction, DustActions, Kind, Part,
    ShieldedOffer, Transaction, UnshieldedInput, UnshieldedOutput, MAX_HASHED_BYTES, MAX_ITEMS,
    MAX_TRANSACTION_SIZE,
};

/// A transaction as the chain carries it: signed, proven and bound.
type Full = LedgerTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Standard = StandardTransaction<Signature, ProofMarker, PureGeneratorPedersen, DefaultDB>;
type Offer = UnshieldedOffer<Signature, DefaultDB>;
type CoinOffer = LedgerShieldedOffer<Proof, DefaultDB>;

/// The tag of a transaction of this ledger version, without `midnight:` in
/// front and the `:` after.
pub(in crate::midnight::ledger) fn tag() -> Cow<'static, str> {
    <Full as Tagged>::tag()
}

/// Reads a transaction of this ledger version, tag included, or says why it
/// cannot.
pub(in crate::midnight::ledger) fn read(mut bytes: &[u8]) -> Result<Transaction, String> {
    let transaction: Full = tagged_deserialize(&mut bytes).map_err(|error| error.to_string())?;

    if let LedgerTransaction::Standard(standard) = &transaction {
        within_budget(standard)?;
    }

    let hash = transaction.transaction_hash().0 .0;

    match &transaction {
        LedgerTransaction::Standard(standard) => standard_transaction(hash, standard),
        LedgerTransaction::ClaimRewards(claim) => Ok(claim_transaction(hash, claim)),
    }
}

/// What is left of the [`MAX_ITEMS`] a transaction may hold.
struct Budget(usize);

impl Budget {
    /// Takes `count` items, or says the transaction holds too many.
    fn take(&mut self, count: usize) -> Result<(), String> {
        self.0 = self.0.checked_sub(count).ok_or_else(|| {
            format!(
                "it holds more than {MAX_ITEMS} intents, contract actions, coins, shielded offers \
                 and Dust actions, more than any block can hold"
            )
        })?;

        Ok(())
    }
}

/// Whether `standard` holds at most [`MAX_ITEMS`] items, counted from the
/// lengths the ledger keeps with each list, before anything walks one. The
/// ledger checks each length against the list as it reads the bytes, and
/// reads it in constant time.
fn within_budget(standard: &Standard) -> Result<(), String> {
    let mut budget = Budget(MAX_ITEMS);

    budget.take(standard.intents.size())?;
    budget.take(standard.fallible_coins.size())?;

    // There are at most `MAX_ITEMS` of each now, so these walks are short.
    for (_, intent) in standard.intents() {
        budget.take(intent.actions.len())?;

        let offers = [
            &intent.guaranteed_unshielded_offer,
            &intent.fallible_unshielded_offer,
        ];
        for offer in offers.into_iter().flatten() {
            budget.take(offer.inputs.len())?;
            budget.take(offer.outputs.len())?;
        }

        if let Some(dust) = &intent.dust_actions {
            budget.take(dust.spends.len())?;
            budget.take(dust.registrations.len())?;
        }
    }

    let coin_offers = standard
        .guaranteed_coins
        .iter()
        .cloned()
        .chain(standard.fallible_coins.iter().map(|entry| entry.1.clone()));

    for offer in coin_offers {
        budget.take(offer.inputs.len())?;
        budget.take(offer.outputs.len())?;
        budget.take(offer.transient.len())?;
    }

    Ok(())
}

/// A count of items as the record gives it. A transaction within the budget
/// has far fewer than fit.
fn count(items: usize) -> Result<u32, String> {
    u32::try_from(items).map_err(|_| format!("it holds {items} items of one kind"))
}

fn claim_transaction(
    hash: [u8; 32],
    claim: &ClaimRewardsTransaction<Signature, DefaultDB>,
) -> Transaction {
    let kind = match claim.kind {
        LedgerClaimKind::Reward => ClaimKind::Reward,
        LedgerClaimKind::CardanoBridge => ClaimKind::CardanoBridge,
    };

    Transaction {
        hash,
        ledger_version: LEDGER_VERSION,
        kind: Kind::ClaimRewards(Claim {
            kind,
            owner: UserAddress::from(claim.owner.clone()).0 .0,
            value: claim.value,
        }),
        ttl: None,
        contract_actions: vec![],
        unshielded_inputs: vec![],
        unshielded_outputs: vec![],
        shielded_offers: vec![],
        dust_actions: DustActions::default(),
    }
}

fn standard_transaction(hash: [u8; 32], standard: &Standard) -> Result<Transaction, String> {
    let mut ttl: Option<u64> = None;
    let mut actions = Actions::default();
    let mut unshielded_inputs = vec![];
    let mut unshielded_outputs = vec![];
    let mut dust_actions = DustActions::default();

    let mut intents: Vec<_> = standard.intents().collect();
    intents.sort_by_key(|(segment, _)| *segment);

    for (segment, intent) in &intents {
        let segment = *segment;

        let intent_ttl = intent.ttl.to_secs();
        ttl = Some(ttl.map_or(intent_ttl, |earliest| earliest.min(intent_ttl)));

        let offers = [
            (Part::Guaranteed, &intent.guaranteed_unshielded_offer),
            (Part::Fallible, &intent.fallible_unshielded_offer),
        ];

        for (part, offer) in offers {
            if let Some(offer) = offer {
                unshielded(
                    segment,
                    part,
                    offer,
                    &mut unshielded_inputs,
                    &mut unshielded_outputs,
                );
            }
        }

        for action in intent.actions.iter_deref() {
            actions.push(segment, action)?;
        }

        if let Some(dust) = &intent.dust_actions {
            dust_actions.spends = dust_actions
                .spends
                .checked_add(count(dust.spends.len())?)
                .ok_or("its Dust spends are too many to count")?;
            dust_actions.registrations = dust_actions
                .registrations
                .checked_add(count(dust.registrations.len())?)
                .ok_or("its Dust registrations are too many to count")?;

            for spend in dust.spends.iter_deref() {
                dust_actions.fee_offered_by_spends = dust_actions
                    .fee_offered_by_spends
                    .checked_add(spend.v_fee)
                    .ok_or("the fees its Dust spends offer add up past 2^128")?;
            }

            for registration in dust.registrations.iter_deref() {
                dust_actions.fee_allowed_from_registrations = dust_actions
                    .fee_allowed_from_registrations
                    .checked_add(registration.allow_fee_payment)
                    .ok_or("the fees its Dust registrations allow add up past 2^128")?;
            }
        }
    }

    let mut shielded_offers = vec![];

    if let Some(offer) = &standard.guaranteed_coins {
        shielded_offers.push(shielded_offer(0, Part::Guaranteed, offer)?);
    }

    let mut fallible = standard
        .fallible_coins
        .iter()
        .map(|entry| {
            let (segment, offer) = &*entry;
            shielded_offer(**segment, Part::Fallible, offer)
        })
        .collect::<Result<Vec<_>, _>>()?;
    fallible.sort_by_key(|offer| offer.segment);
    shielded_offers.extend(fallible);

    Ok(Transaction {
        hash,
        ledger_version: LEDGER_VERSION,
        kind: Kind::Standard,
        ttl,
        contract_actions: actions.read,
        unshielded_inputs,
        unshielded_outputs,
        shielded_offers,
        dust_actions,
    })
}

/// How many shielded coins `offer`, at `segment` and in `part`, touches.
fn shielded_offer(segment: u16, part: Part, offer: &CoinOffer) -> Result<ShieldedOffer, String> {
    Ok(ShieldedOffer {
        segment,
        part,
        inputs: count(offer.inputs.len())?,
        outputs: count(offer.outputs.len())?,
        transients: count(offer.transient.len())?,
    })
}

fn unshielded(
    segment: u16,
    part: Part,
    offer: &Offer,
    inputs: &mut Vec<UnshieldedInput>,
    outputs: &mut Vec<UnshieldedOutput>,
) {
    for spend in offer.inputs.iter_deref() {
        inputs.push(UnshieldedInput {
            segment,
            part,
            owner: UserAddress::from(spend.owner.clone()).0 .0,
            token_type: spend.type_.0 .0,
            value: spend.value,
            intent_hash: spend.intent_hash.0 .0,
            output_no: spend.output_no,
        });
    }

    for output in offer.outputs.iter_deref() {
        outputs.push(UnshieldedOutput {
            segment,
            part,
            owner: output.owner.0 .0,
            token_type: output.type_.0 .0,
            value: output.value,
        });
    }
}

/// The contract actions of a transaction, as they are read.
struct Actions {
    read: Vec<ContractAction>,
    /// How many more bytes of entry point names the record may copy. Within
    /// [`MAX_ITEMS`] calls, one long name repeated could still make a large
    /// record, and the names of a transaction's distinct calls fit in it.
    name_bytes_left: usize,
    /// How many more bytes may be hashed to make the addresses of the
    /// deployments: see [`MAX_HASHED_BYTES`].
    hash_bytes_left: usize,
}

impl Default for Actions {
    fn default() -> Self {
        Self {
            read: vec![],
            name_bytes_left: MAX_TRANSACTION_SIZE,
            hash_bytes_left: MAX_HASHED_BYTES,
        }
    }
}

impl Actions {
    /// Reads `action`, of the intent at `segment`.
    fn push(
        &mut self,
        segment: u16,
        action: &LedgerAction<ProofMarker, DefaultDB>,
    ) -> Result<(), String> {
        let action = match action {
            LedgerAction::Call(call) => {
                let name: &[u8] = call.entry_point.as_ref();
                self.name_bytes_left =
                    self.name_bytes_left
                        .checked_sub(name.len())
                        .ok_or_else(|| {
                            format!(
                                "its entry point names take more than {MAX_TRANSACTION_SIZE} bytes"
                            )
                        })?;

                let parts = [
                    (Part::Guaranteed, call.guaranteed_transcript.is_some()),
                    (Part::Fallible, call.fallible_transcript.is_some()),
                ];

                ContractAction {
                    segment,
                    parts: parts
                        .into_iter()
                        .filter_map(|(part, runs)| runs.then_some(part))
                        .collect(),
                    kind: ActionKind::Call,
                    contract: call.address.0 .0,
                    entry_point: entry_point_name(name),
                }
            }
            LedgerAction::Deploy(deploy) => ContractAction {
                segment,
                parts: vec![Part::Fallible],
                kind: ActionKind::Deploy,
                contract: self.address(deploy)?,
                entry_point: None,
            },
            LedgerAction::Maintain(update) => ContractAction {
                segment,
                parts: vec![Part::Fallible],
                kind: ActionKind::Maintain,
                contract: update.address.0 .0,
                entry_point: None,
            },
        };

        self.read.push(action);

        Ok(())
    }

    /// The address of the contract `deploy` deploys, as the ledger makes
    /// it: the SHA-256 of the deployment, tag included. The deployment is
    /// written out in full to be hashed, its whole initial state with it, so
    /// the bytes are taken from what is left to hash.
    fn address(&mut self, deploy: &ContractDeploy<DefaultDB>) -> Result<[u8; 32], String> {
        let mut hasher = BoundedHasher {
            hasher: PersistentHashWriter::new(),
            left: &mut self.hash_bytes_left,
        };

        tagged_serialize(deploy, &mut hasher).map_err(|_| {
            format!("its deployments take more than {MAX_HASHED_BYTES} bytes to hash")
        })?;

        Ok(hasher.hasher.finalize().0)
    }
}

/// Hashes what is written to it, up to the bytes `left`, and fails past
/// them.
struct BoundedHasher<'a> {
    hasher: PersistentHashWriter,
    left: &'a mut usize,
}

impl io::Write for BoundedHasher<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        *self.left = self
            .left
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("too many bytes to hash"))?;

        io::Write::write(&mut self.hasher, bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
