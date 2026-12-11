//! Reads Midnight transactions with the Midnight ledger.
//!
//! A Midnight transaction is the serialization of the ledger's own types,
//! after a text tag that names them, such as
//! `midnight:transaction[v12](signature[v2],proof,pedersen-schnorr[v1]):`.
//! Each ledger version writes its transactions with its own types, under its
//! own tag, so the tag says which version's crates read the bytes: Ledger 9's
//! (`v9`) or Ledger 8's (`v8`), which a network used until its Ledger 9 fork.
//! [`read`] turns the bytes into a [`Transaction`]: a plain description of
//! what the transaction does, the same for every ledger version, with the
//! events its contract calls log, read off their transcripts without running
//! the contracts: see [`ContractEvent`].
//!
//! What a transaction says is not what the chain did with it: a transaction
//! can fail, or apply only in part. The block's runtime events say that:
//! see [`super::outcome`].
//!
//! The bytes come from a node, so they are not trusted. The ledger's
//! deserializer bounds what it preallocates for a length it reads, and how
//! deep values may nest. On top of that, [`read`] refuses transactions over
//! [`MAX_TRANSACTION_SIZE`], and reads each one on a thread of its own, with
//! a stack sized for the deepest nesting the deserializer allows, so that a
//! panic in the ledger's crates comes back as an error, and does not take the
//! caller down.
//!
//! The ledger keeps lists as trees in which identical subtrees are written
//! once, so a few kilobytes can hold a list of millions of copies of one
//! item. No valid transaction repeats an item, but the deserializer does not
//! check that. So before it walks any list, [`read`] adds up the lengths of
//! every list it would walk, which the ledger keeps with each list and checks
//! as it reads, and refuses a transaction that holds more than [`MAX_ITEMS`].
//! The Ledger 8 crates check such a list as they read it by walking every
//! copy, so for Ledger 8, [`read`] first counts the copies from the bytes
//! alone; `v8` says how. Deployments can share their initial state in the
//! same way, and each one's address is a hash of its whole state, so [`read`]
//! also bounds the bytes it hashes for them. Contract calls' transcripts are
//! lists too: [`read`] counts their operations from their lengths before it
//! walks them for events, and bounds the bytes of the events it reads. Those
//! two bounds concern the events only: a transaction past either is read
//! without its events, and says why.

use std::thread;

use crate::midnight::viewing_key::ViewingKey;

mod events;
mod v8;
mod v9;

pub use events::{ContractEvent, EventType};

/// The largest transaction [`read`] reads, in bytes: 4 MiB, four times the
/// 1 MiB the Midnight ledger allows a transaction at launch.
pub const MAX_TRANSACTION_SIZE: usize = 4 << 20;

/// The most items [`read`] reads from one transaction: its intents, contract
/// actions, unshielded inputs and outputs, shielded offers and the shielded
/// coins in them, and Dust spends and registrations, all together. A
/// transaction with more is malformed.
///
/// No block can hold a transaction with that many. Under the initial limits
/// of Ledger 8 and Ledger 9 alike, a block's transactions take at most
/// 200,000 bytes, and write at most 50,000 bytes to the chain's state. The
/// ledger rejects a transaction that repeats an input, a nullifier or a
/// registration, each of which holds a key, hash or nullifier of 32 bytes or
/// more of its own; each output adds a coin to the state; and each contract
/// call carries a proof of its own. That leaves room for a few thousand items
/// at most.
pub const MAX_ITEMS: usize = 10_000;

/// The most bytes [`read`] hashes to make the addresses of one transaction's
/// deployments, all together: as many as [`MAX_TRANSACTION_SIZE`]. A
/// transaction with more is malformed.
///
/// A deployment's address is the hash of the deployment written out in
/// full, its whole initial state with it. Deployments that share a state
/// hold it once in the transaction, but each is hashed in full, so a
/// transaction under the size cap could otherwise take minutes to read: a
/// thousand deployments that share a state of a few megabytes, each with a
/// nonce of its own. A transaction whose deployments share nothing hashes
/// about as many bytes as it takes.
const MAX_HASHED_BYTES: usize = MAX_TRANSACTION_SIZE;

/// The most operations [`read`] walks in the transcripts of one
/// transaction's contract calls, all together, to read the events they log:
/// 1 Mi. A transaction with more is read without its events.
///
/// A transcript is a list, which the ledger keeps as a tree in which
/// identical subtrees are written once, so it is counted from the length
/// the ledger keeps with it, before any is walked. In a transaction where no
/// node of a transcript's tree with children appears twice, each operation
/// takes a byte at least, its place in its parent, so any such transaction
/// of up to 1 MiB, the most the ledger allows a transaction at launch, is
/// within it.
pub const MAX_TRANSCRIPT_OPS: usize = 1 << 20;

/// The most bytes the values one transaction's contract calls log may take,
/// all together, as the ledger's VM charges them: for each `log`, the size
/// of the logged value's storage nodes, 32 bytes for each node and the
/// node's own bytes, and for a value the VM refuses to log, just over its
/// 512 KiB limit. As many as [`MAX_TRANSACTION_SIZE`]. A transaction with
/// more is read without its events.
///
/// A transcript can log one value many times over at the cost of one, and
/// each value logged takes time to read and memory to keep, so the cap
/// bounds what reading the events costs. The VM charges each `log` that
/// size as bytes written and as many deleted, which the ledger's cost model
/// counts as bytes churned (`From<RunningCost> for SyntheticCost`, in
/// `midnight-base-crypto` 1.1.1, `src/cost_model.rs`), and Ledger 9's
/// initial block limits allow a block 1,000,000 bytes churned
/// (`INITIAL_LIMITS`, in `midnight-ledger-v9` 1.0.1, `src/structure.rs`):
/// about a quarter of the cap.
const MAX_LOGGED_BYTES: usize = MAX_TRANSACTION_SIZE;

/// The stack of the thread that reads a transaction. The ledger's
/// deserializer recurses once for each level of nesting, up to 250 levels in
/// a release build.
const READER_STACK: usize = 64 << 20;

/// What a Midnight transaction does, as its bytes say.
///
/// A standard transaction is made of intents, each under a segment number of
/// its own, which its maker picks, and which is never 0. Each intent has a
/// guaranteed part and a fallible part. The chain applies the guaranteed
/// parts of every intent first, as one, and the transaction fails if any of
/// them fails. Then it applies each intent's fallible part, in segment order,
/// and one that fails takes back only its own effects. So each action, input
/// and output says which segment and which part it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    /// The transaction's hash: the hash the chain and explorers know it by.
    pub hash: [u8; 32],
    /// The ledger version the transaction is written in: 8 or 9.
    pub ledger_version: u32,
    pub kind: Kind,
    /// When the transaction expires, in seconds since the Unix epoch: the
    /// earliest time to live of its intents. The chain does not take it in a
    /// block after then. `None` for a transaction without intents.
    pub ttl: Option<u64>,
    /// The contract actions of its intents, in segment order, and in each
    /// intent in the order they run.
    pub contract_actions: Vec<ContractAction>,
    /// The unshielded coins it spends, in segment order, each intent's
    /// guaranteed ones first.
    pub unshielded_inputs: Vec<UnshieldedInput>,
    /// The unshielded coins it creates, in the same order as the inputs.
    pub unshielded_outputs: Vec<UnshieldedOutput>,
    /// Its shielded offers: the guaranteed one first, then the fallible ones
    /// in segment order. Shielded coins are private, so their counts are
    /// always given, and their contents only when a viewing key decrypts
    /// them: see [`read_with_viewing_key`].
    pub shielded_offers: Vec<ShieldedOffer>,
    pub dust_actions: DustActions,
    /// The events its contract calls log, or why they were not read: see
    /// [`ContractEvents`].
    pub contract_events: ContractEvents,
}

impl Transaction {
    /// How many `log` operations of its contract calls gave no contract
    /// event: the sum of each call's
    /// [`unreadable_logs`](ContractAction::unreadable_logs). `None` when its
    /// events were not read: see [`ContractEvents`].
    pub fn unreadable_logs(&self) -> Option<u32> {
        match self.contract_events {
            ContractEvents::Read(_) => {
                Some(self.contract_actions.iter().fold(0u32, |sum, action| {
                    sum.saturating_add(action.unreadable_logs.unwrap_or(0))
                }))
            }
            ContractEvents::Untyped | ContractEvents::Refused(_) => None,
        }
    }
}

/// What the reader made of what a transaction's contract calls log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContractEvents {
    /// A Ledger 9 transaction's events, in the order the chain runs them:
    /// the guaranteed parts' first, in segment order and each intent's in
    /// the order its calls run, then the fallible parts', in the same order.
    /// See [`ContractEvent`].
    Read(Vec<ContractEvent>),
    /// A Ledger 8 transaction. The Ledger 8 ledger keeps what a call logs as
    /// a value of no event type. Contract events as typed records begin with
    /// Ledger 9, and the reader does not read Ledger 8 logs, so it gives no
    /// events and no count of logs.
    Untyped,
    /// Not read, and why: the transaction's transcripts hold more than
    /// [`MAX_TRANSCRIPT_OPS`] operations, or log more bytes than the reader
    /// reads. The rest of the transaction is read.
    Refused(String),
}

impl ContractEvents {
    /// The events, or none when they were not read.
    pub fn events(&self) -> &[ContractEvent] {
        match self {
            ContractEvents::Read(events) => events,
            ContractEvents::Untyped | ContractEvents::Refused(_) => &[],
        }
    }
}

/// The kind of a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// A transaction made of intents and shielded offers.
    Standard,
    /// A claim of unshielded rewards. It has no intents and no Dust spends.
    ClaimRewards(Claim),
}

/// What a claim transaction claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    pub kind: ClaimKind,
    /// The address of who claims: the hash of the key that signs the claim.
    pub owner: [u8; 32],
    /// The amount claimed, in the smallest unit of Night.
    pub value: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimKind {
    /// Block rewards.
    Reward,
    /// Night sent from Cardano.
    CardanoBridge,
}

/// The part of an intent something belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Guaranteed,
    Fallible,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    /// A call of one of a contract's entry points.
    Call,
    /// The deployment of a new contract.
    Deploy,
    /// A change to a contract's verifier keys or maintenance authority.
    Maintain,
}

/// A contract action of an intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractAction {
    /// The segment of the intent that holds the action.
    pub segment: u16,
    /// The parts the action runs in. A call runs a transcript in each part
    /// it has one for, so it can run in both, or in none. A deployment and a
    /// maintenance update run in the fallible part.
    pub parts: Vec<Part>,
    pub kind: ActionKind,
    /// The address of the contract: the one called or maintained, or the
    /// one deployed.
    pub contract: [u8; 32],
    /// The name of the entry point a call calls. `None` for a deployment or
    /// maintenance update, and for a call whose entry point is not text.
    pub entry_point: Option<String>,
    /// How many `log` operations of a call's transcripts gave no contract
    /// event: see [`ContractEvent`]. 0 for a deployment or maintenance
    /// update, which log nothing. `None` when the transaction's events were
    /// not read: see [`ContractEvents`].
    pub unreadable_logs: Option<u32>,
}

/// An unshielded coin a transaction spends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnshieldedInput {
    /// The segment of the intent that spends it.
    pub segment: u16,
    pub part: Part,
    /// The address of the coin's owner: the hash of the key that signs the
    /// spend.
    pub owner: [u8; 32],
    pub token_type: [u8; 32],
    /// The coin's value, in the smallest unit of its token.
    pub value: u128,
    /// The hash of the intent that created the coin.
    pub intent_hash: [u8; 32],
    /// The coin's place among the outputs of that intent.
    pub output_no: u32,
}

/// An unshielded coin a transaction creates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnshieldedOutput {
    /// The segment of the intent that creates it.
    pub segment: u16,
    pub part: Part,
    /// The address the coin goes to.
    pub owner: [u8; 32],
    pub token_type: [u8; 32],
    /// The coin's value, in the smallest unit of its token.
    pub value: u128,
}

/// How many shielded coins one shielded offer touches, and, when a viewing
/// key was supplied, what its outputs say after decryption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShieldedOffer {
    /// 0 for the guaranteed offer, which belongs to no intent, and the
    /// segment of the intent for a fallible one.
    pub segment: u16,
    pub part: Part,
    /// The coins it spends.
    pub inputs: u32,
    /// The coins it creates.
    pub outputs: u32,
    /// The coins it creates and spends at once.
    pub transients: u32,
    /// The offer's outputs and transients, when a viewing key was supplied.
    /// `None` when no key was supplied, so the record keeps only the counts.
    pub output_details: Option<Vec<ShieldedOutput>>,
}

/// Whether a shielded coin is a regular output or created and spent in the
/// same transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShieldedCoinKind {
    Output,
    Transient,
}

/// What a supplied viewing key could read of one shielded output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShieldedDecryption {
    /// The output's ciphertext decrypted with the supplied key, and the coin
    /// it describes matches the output's commitment.
    Decrypted {
        /// The coin's value, in the smallest unit of its token.
        value: u128,
        /// The shielded token type, 32 bytes.
        token_type: [u8; 32],
    },
    /// The output belongs to a contract, so it has no ciphertext for a
    /// wallet's viewing key.
    ContractOwned,
    /// The output has no ciphertext to decrypt.
    NoCiphertext,
    /// The output has a ciphertext, but it does not decrypt with the
    /// supplied key.
    NoMatchingKey,
    /// The ciphertext decrypted, but the coin it describes does not match
    /// the output's commitment. A sender can make this happen; it is not
    /// evidence that the coin belongs to the supplied key.
    Mismatch,
}

/// One shielded output or transient, as a viewing key reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShieldedOutput {
    pub kind: ShieldedCoinKind,
    /// The output's coin commitment, 32 bytes.
    pub commitment: [u8; 32],
    /// The contract that owns the coin, when it is contract-owned.
    pub contract: Option<[u8; 32]>,
    pub decryption: ShieldedDecryption,
}

/// What a transaction's Dust actions say about paying its fees. Fees are
/// paid in Dust, and amounts are in SPECK, the smallest unit of Dust.
///
/// The fee the chain charges is not here: it comes from the chain's fee
/// prices at the block, which are in the chain's state, not in the
/// transaction. The chain takes it from what the Dust spends offer first,
/// then from each Dust registration in turn, up to what the registration
/// allows and the Dust its Night has generated.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DustActions {
    /// How many Dust spends it makes.
    pub spends: u32,
    /// The Dust its Dust spends offer for the fees: the sum of their
    /// `v_fee`.
    pub fee_offered_by_spends: u128,
    /// How many Dust registrations it makes.
    pub registrations: u32,
    /// The most Dust its Dust registrations allow the chain to take for the
    /// fees, from the Dust their Night has generated: the sum of their
    /// `allow_fee_payment`.
    pub fee_allowed_from_registrations: u128,
}

/// Why a transaction cannot be read.
///
/// Every kind but [`ReadError::Unavailable`] is about the bytes, and reading
/// them again gives the same error. [`ReadError::Unavailable`] is about the
/// machine reading them, so reading them again later may succeed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    #[error("the bytes do not start with a Midnight serialization tag")]
    NotTagged,

    #[error("Oura does not read this ledger version: the transaction is tagged `{0}`")]
    UnsupportedVersion(String),

    #[error("the transaction takes {size} bytes, more than the {limit} Oura reads")]
    TooLarge { size: usize, limit: usize },

    #[error("the transaction is malformed: {0}")]
    Malformed(String),

    #[error("the ledger failed reading the transaction: {0}")]
    Failed(String),

    /// The transaction was not read, whatever its bytes: this machine could
    /// not read it just now, such as when the system cannot start one more
    /// thread.
    #[error("the transaction could not be read just now: {0}")]
    Unavailable(String),
}

/// The serialization tag at the front of `bytes`, without the `midnight:`
/// in front of it and the `:` after it, such as
/// `transaction[v12](signature[v2],proof,pedersen-schnorr[v1])`, and the
/// bytes after the tag.
fn split_tag(bytes: &[u8]) -> Option<(&str, &[u8])> {
    /// How far into the bytes a tag may end.
    const LONGEST: usize = 512;

    let rest = bytes.strip_prefix(b"midnight:")?;
    let end = rest.iter().take(LONGEST).position(|byte| *byte == b':')?;
    let tag = std::str::from_utf8(&rest[..end]).ok()?;

    Some((tag, &rest[end + 1..]))
}

/// Reads a Midnight transaction from its bytes, of any ledger version Oura
/// reads: Ledger 8 or Ledger 9.
pub fn read(bytes: &[u8]) -> Result<Transaction, ReadError> {
    read_with_viewing_key(bytes, None)
}

/// Reads a Midnight transaction and, when `viewing_key` is given, decrypts
/// the shielded outputs it can.
pub fn read_with_viewing_key(
    bytes: &[u8],
    viewing_key: Option<&ViewingKey>,
) -> Result<Transaction, ReadError> {
    let (tag, _) = split_tag(bytes).ok_or(ReadError::NotTagged)?;

    if bytes.len() > MAX_TRANSACTION_SIZE {
        return Err(ReadError::TooLarge {
            size: bytes.len(),
            limit: MAX_TRANSACTION_SIZE,
        });
    }

    match tag {
        tag if tag == v9::tag() => contained(READER_STACK, || v9::read(bytes, viewing_key)),
        tag if tag == v8::tag() => contained(READER_STACK, || v8::read(bytes, viewing_key)),
        other => Err(ReadError::UnsupportedVersion(other.to_string())),
    }
}

/// Runs `read` on a thread of its own, with a stack of `stack` bytes, and
/// turns a panic into an error. A thread the system cannot start, for want
/// of threads or memory, leaves the transaction unread for now.
fn contained(
    stack: usize,
    read: impl FnOnce() -> Result<Transaction, String> + Send,
) -> Result<Transaction, ReadError> {
    thread::scope(|scope| {
        let reader = thread::Builder::new()
            .name("midnight-ledger".into())
            .stack_size(stack)
            .spawn_scoped(scope, read)
            .map_err(|error| {
                ReadError::Unavailable(format!("cannot start a thread to read it: {error}"))
            })?;

        match reader.join() {
            Ok(read) => read.map_err(ReadError::Malformed),
            Err(panic) => Err(ReadError::Failed(panic_message(panic.as_ref()))),
        }
    })
}

/// The message a panic was raised with.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    match panic
        .downcast_ref::<&str>()
        .map(|text| text.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
    {
        Some(message) => format!("it panicked: {message}"),
        None => "it panicked".into(),
    }
}

/// An entry point's name, when it is text.
fn entry_point_name(bytes: &[u8]) -> Option<String> {
    std::str::from_utf8(bytes)
        .ok()
        .filter(|name| !name.chars().any(char::is_control))
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tag_is_read_up_to_the_colon_after_it() {
        assert_eq!(
            split_tag(b"midnight:transaction[v12](a,b):\x00\x01"),
            Some(("transaction[v12](a,b)", &[0, 1][..]))
        );
        assert_eq!(
            split_tag(b"midnight:transaction:"),
            Some(("transaction", &[][..]))
        );
        assert_eq!(split_tag(b"midnight:transaction"), None);
        assert_eq!(split_tag(b"other:transaction:"), None);
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn a_reader_thread_that_cannot_start_leaves_the_transaction_unread_for_now() {
        // No machine can map a stack of 1 PiB, so the thread cannot start.
        let read = contained(1 << 50, || unreachable!("the thread does not start"));

        assert!(
            matches!(&read, Err(ReadError::Unavailable(why)) if why.contains("thread")),
            "{read:?}"
        );
    }

    #[test]
    fn a_panic_while_reading_is_an_error() {
        let read = contained(READER_STACK, || panic!("no such node"));

        assert_eq!(
            read,
            Err(ReadError::Failed("it panicked: no such node".into()))
        );
    }

    #[test]
    fn an_entry_point_that_is_not_text_has_no_name() {
        assert_eq!(entry_point_name(b"transfer"), Some("transfer".into()));
        assert_eq!(entry_point_name(&[0xff, 0xfe]), None);
        assert_eq!(entry_point_name(b"a\nb"), None);
    }
}
