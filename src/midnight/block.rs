//! Midnight blocks, as the node's JSON-RPC API gives them and as the chain
//! stores them.
//!
//! The API gives a block's header as JSON fields and its extrinsics as hex. A
//! block as the chain stores it is the SCALE encoding of both: the header,
//! then the number of extrinsics, then each extrinsic. The hash of a block is
//! the BLAKE2b-256 hash of its encoded header, so a header that hashes to the
//! hash the node gave was encoded the way the chain encodes it.

use pallas::crypto::hash::Hasher;
use parity_scale_codec::{Compact, Decode};
use serde_json::Value;

use super::{DecodeError, Error};

/// The kinds of digest log a header can hold, by the byte that starts one.
mod log {
    pub const OTHER: u8 = 0;
    pub const CONSENSUS: u8 = 4;
    pub const SEAL: u8 = 5;
    pub const PRE_RUNTIME: u8 = 6;
    pub const RUNTIME_ENVIRONMENT_UPDATED: u8 = 8;
}

/// The engine id under which a Midnight node writes, in a consensus log of
/// each header, the spec version of the runtime that built the block.
const RUNTIME_VERSION_ENGINE: &[u8; 4] = b"MNSV";

/// A block hash.
pub type Hash = [u8; 32];

/// A block named by its height and hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRef {
    pub height: u64,
    pub hash: Hash,
}

impl std::fmt::Display for BlockRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "block {} at height {}",
            hex::encode(self.hash),
            self.height
        )
    }
}

/// A block header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub parent_hash: Hash,
    /// The block's height: how many blocks come before it.
    pub number: u64,
    pub state_root: Hash,
    pub extrinsics_root: Hash,
    /// The digest logs, each one SCALE-encoded.
    pub digest: Vec<Vec<u8>>,
}

impl Header {
    /// A header as the node renders it in JSON.
    pub fn from_json(value: &Value) -> Result<Self, Error> {
        let logs = value
            .pointer("/digest/logs")
            .and_then(Value::as_array)
            .ok_or_else(|| shape("a header has no digest logs"))?;

        Ok(Self {
            parent_hash: hash(field(value, "parentHash", "a header")?)?,
            number: number(field(value, "number", "a header")?)?,
            state_root: hash(field(value, "stateRoot", "a header")?)?,
            extrinsics_root: hash(field(value, "extrinsicsRoot", "a header")?)?,
            digest: logs.iter().map(bytes).collect::<Result<_, _>>()?,
        })
    }

    /// The header as the chain stores it.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();

        out.extend_from_slice(&self.parent_hash);
        compact(self.number, &mut out);
        out.extend_from_slice(&self.state_root);
        out.extend_from_slice(&self.extrinsics_root);
        compact(self.digest.len() as u64, &mut out);

        for log in &self.digest {
            out.extend_from_slice(log);
        }

        out
    }

    /// The spec version of the runtime that built the block, as the header
    /// says it: a consensus log of the `MNSV` engine holding the version as
    /// a little-endian `u32`. `None` when the header has no such log.
    pub fn runtime_version(&self) -> Option<u32> {
        self.digest.iter().find_map(|log| {
            let [log::CONSENSUS, engine @ .., length, a, b, c, d] = log.as_slice() else {
                return None;
            };

            // The length is 4 bytes, in compact form.
            (engine == RUNTIME_VERSION_ENGINE && *length == 4 << 2)
                .then(|| u32::from_le_bytes([*a, *b, *c, *d]))
        })
    }

    /// The hash of the block whose state this header's block was built on:
    /// its parent, or the block itself for the genesis block, which has no
    /// parent. That state holds the runtime that built the block.
    pub fn built_on(&self) -> Hash {
        match self.number {
            0 => self.hash(),
            _ => self.parent_hash,
        }
    }

    /// The hash of the block this header belongs to.
    pub fn hash(&self) -> Hash {
        *Hasher::<256>::hash(&self.encode())
    }

    /// The block this header belongs to, by height and hash.
    pub fn block_ref(&self) -> BlockRef {
        BlockRef {
            height: self.number,
            hash: self.hash(),
        }
    }

    /// Whether this header's block is the child of `parent`: it names
    /// `parent`'s hash as its parent, and it is one block higher.
    pub fn follows(&self, parent: &BlockRef) -> bool {
        self.parent_hash == parent.hash && parent.height.checked_add(1) == Some(self.number)
    }

    /// Checks that this header's block is the child of `parent`, as
    /// [`Header::follows`] tells, and says why not when it is not.
    pub fn check_follows(&self, parent: &BlockRef) -> Result<(), String> {
        if self.follows(parent) {
            return Ok(());
        }

        Err(format!(
            "{} does not follow {parent}: it names block {} as its parent, one height lower",
            self.block_ref(),
            hex::encode(self.parent_hash),
        ))
    }
}

/// A block: its header and its extrinsics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    pub header: Header,
    /// Each extrinsic SCALE-encoded, with its length in front, as the node
    /// gives it.
    pub extrinsics: Vec<Vec<u8>>,
}

impl Block {
    /// A block from the node's answer to `chain_getBlock`.
    pub fn from_json(value: &Value) -> Result<Self, Error> {
        let block = value
            .get("block")
            .ok_or_else(|| shape("the answer has no block"))?;

        let extrinsics = block
            .get("extrinsics")
            .and_then(Value::as_array)
            .ok_or_else(|| shape("a block has no extrinsics"))?;

        Ok(Self {
            header: Header::from_json(field(block, "header", "a block")?)?,
            extrinsics: extrinsics.iter().map(bytes).collect::<Result<_, _>>()?,
        })
    }

    pub fn hash(&self) -> Hash {
        self.header.hash()
    }

    /// A block from its bytes as the chain stores them, the way
    /// [`Block::encode`] writes them.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut input = Input(bytes);

        let header = Header {
            parent_hash: input.hash("the parent hash")?,
            number: input.compact("the block number")?,
            state_root: input.hash("the state root")?,
            extrinsics_root: input.hash("the extrinsics root")?,
            digest: input.list("the digest logs", Input::digest_log)?,
        };

        let extrinsics = input.list("the extrinsics", Input::extrinsic)?;

        if !input.0.is_empty() {
            return Err(DecodeError(format!(
                "{} bytes are left over after the last extrinsic of a block",
                input.0.len()
            )));
        }

        Ok(Self { header, extrinsics })
    }

    /// The block as the chain stores it.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.header.encode();

        compact(self.extrinsics.len() as u64, &mut out);

        for extrinsic in &self.extrinsics {
            out.extend_from_slice(extrinsic);
        }

        out
    }
}

/// The bytes of a block not read yet.
///
/// Every length and count comes from the bytes, which come from a node. Here,
/// where a block is split into its header and extrinsics, none is trusted to
/// size an allocation: an item is taken only once its bytes are there, and a
/// count only bounds a loop that takes at least one byte each time.
///
/// The inside of each extrinsic is another matter: `scale-value` reads a
/// call's arguments, and it does size a list from the length in front of it.
/// The metadata module runs `bounds::check` over those bytes first.
struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn cut_short(what: &str) -> DecodeError {
        DecodeError(format!("a block ends in the middle of {what}"))
    }

    fn take(&mut self, count: usize, what: &str) -> Result<&'a [u8], DecodeError> {
        if count > self.0.len() {
            return Err(Self::cut_short(what));
        }

        let (taken, rest) = self.0.split_at(count);
        self.0 = rest;

        Ok(taken)
    }

    fn hash(&mut self, what: &str) -> Result<Hash, DecodeError> {
        let bytes = self.take(32, what)?;

        Ok(bytes.try_into().expect("32 bytes were taken"))
    }

    fn compact(&mut self, what: &str) -> Result<u64, DecodeError> {
        Compact::<u64>::decode(&mut self.0)
            .map(|n| n.0)
            .map_err(|_| Self::cut_short(what))
    }

    /// A length or count, in compact form.
    fn length(&mut self, what: &str) -> Result<usize, DecodeError> {
        let n = self.compact(what)?;

        usize::try_from(n).map_err(|_| DecodeError(format!("{what} is too long: {n}")))
    }

    /// A list: how many items, then each item, which `item` reads and gives
    /// with its bytes. Each item takes at least one byte, so a count larger
    /// than the bytes left ends with an error, not a long loop.
    fn list(
        &mut self,
        what: &str,
        item: fn(&mut Self) -> Result<(), DecodeError>,
    ) -> Result<Vec<Vec<u8>>, DecodeError> {
        let count = self.length(what)?;
        let mut items = vec![];

        for _ in 0..count {
            let start = self.0;
            item(self)?;

            let taken = start.len() - self.0.len();
            items.push(start[..taken].to_vec());
        }

        Ok(items)
    }

    /// A run of bytes with its length in front.
    fn bytes(&mut self, what: &str) -> Result<(), DecodeError> {
        let length = self.length(what)?;
        self.take(length, what)?;

        Ok(())
    }

    fn digest_log(&mut self) -> Result<(), DecodeError> {
        const WHAT: &str = "a digest log";

        match self.take(1, WHAT)?[0] {
            log::OTHER => self.bytes(WHAT),
            log::CONSENSUS | log::SEAL | log::PRE_RUNTIME => {
                // The engine id, then its data.
                self.take(4, WHAT)?;
                self.bytes(WHAT)
            }
            log::RUNTIME_ENVIRONMENT_UPDATED => Ok(()),
            other => Err(DecodeError(format!(
                "a block header holds a digest log of unknown kind {other}"
            ))),
        }
    }

    fn extrinsic(&mut self) -> Result<(), DecodeError> {
        self.bytes("an extrinsic")
    }
}

/// A block hash written in hex, with or without `0x` in front, or `None`
/// when the text is not 32 bytes in hex.
pub fn parse_hash(text: &str) -> Option<Hash> {
    let hex = text.strip_prefix("0x").unwrap_or(text);

    hex::decode(hex).ok()?.try_into().ok()
}

/// A block hash as the node's JSON writes it: hex after `0x`.
pub(super) fn hex_hash(hash: &Hash) -> String {
    format!("0x{}", hex::encode(hash))
}

fn shape(message: impl Into<String>) -> Error {
    Error::Shape(message.into())
}

fn field<'a>(value: &'a Value, name: &str, owner: &str) -> Result<&'a Value, Error> {
    value
        .get(name)
        .ok_or_else(|| shape(format!("{owner} has no `{name}`")))
}

fn bytes(value: &Value) -> Result<Vec<u8>, Error> {
    let text = value
        .as_str()
        .ok_or_else(|| shape(format!("expected hex, got {value}")))?;

    hex::decode(text.trim_start_matches("0x"))
        .map_err(|error| shape(format!("invalid hex: {error}")))
}

/// A hash in the node's JSON.
pub(super) fn hash(value: &Value) -> Result<Hash, Error> {
    value
        .as_str()
        .and_then(parse_hash)
        .ok_or_else(|| shape(format!("expected a hash, 32 bytes in hex, got {value}")))
}

/// A block number, which the node renders as hex text.
fn number(value: &Value) -> Result<u64, Error> {
    match value {
        Value::String(text) => u64::from_str_radix(text.trim_start_matches("0x"), 16)
            .map_err(|error| shape(format!("invalid block number {text}: {error}"))),
        other => other
            .as_u64()
            .ok_or_else(|| shape(format!("invalid block number {other}"))),
    }
}

/// SCALE's compact encoding of an unsigned number.
fn compact(n: u64, out: &mut Vec<u8>) {
    match n {
        0..=0x3f => out.push((n as u8) << 2),
        0x40..=0x3fff => out.extend_from_slice(&(((n as u16) << 2) | 0b01).to_le_bytes()),
        0x4000..=0x3fff_ffff => out.extend_from_slice(&(((n as u32) << 2) | 0b10).to_le_bytes()),
        _ => {
            let bytes = n.to_le_bytes();
            let len = 8 - n.leading_zeros() as usize / 8;
            out.push((((len - 4) as u8) << 2) | 0b11);
            out.extend_from_slice(&bytes[..len]);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::midnight::tests::{fixture, fixture_hash};

    use super::*;

    fn compacted(n: u64) -> Vec<u8> {
        let mut out = vec![];
        compact(n, &mut out);
        out
    }

    #[test]
    fn compact_numbers_match_the_scale_examples() {
        // The examples in the SCALE codec's documentation.
        assert_eq!(compacted(0), [0x00]);
        assert_eq!(compacted(1), [0x04]);
        assert_eq!(compacted(42), [0xa8]);
        assert_eq!(compacted(69), [0x15, 0x01]);
        assert_eq!(compacted(65535), [0xfe, 0xff, 0x03, 0x00]);
        assert_eq!(
            compacted(100000000000000),
            [0x0b, 0x00, 0x40, 0x7a, 0x10, 0xf3, 0x5a]
        );
    }

    #[test]
    fn hashes_are_read_from_hex_with_or_without_0x() {
        let hex = "643c732bf76f363ea2268357de53f36e547d08c8ee775f6ae30c9551e47c42d6";
        let hash: Hash = hex::decode(hex).unwrap().try_into().unwrap();

        assert_eq!(parse_hash(hex), Some(hash));
        assert_eq!(parse_hash(&format!("0x{hex}")), Some(hash));

        assert_eq!(parse_hash("abcd"), None, "too short");
        assert_eq!(parse_hash(&"zz".repeat(32)), None, "not hex");
        assert_eq!(parse_hash(&format!("0x0x{hex}")), None, "0x twice");
    }

    /// A block with one digest log and one extrinsic, as the chain stores it.
    fn small_block() -> Block {
        Block {
            header: Header {
                parent_hash: [0x11; 32],
                number: 7,
                state_root: [0x22; 32],
                extrinsics_root: [0x33; 32],
                // A consensus log of the `MNSV` engine: runtime version 2001100.
                digest: vec![hex::decode("044d4e535610cc881e00").unwrap()],
            },
            // Length 3, then 3 bytes.
            extrinsics: vec![vec![0x0c, 0x04, 0x01, 0x02]],
        }
    }

    #[test]
    fn a_node_s_answer_reads_as_the_block_the_chain_stores() {
        let entry = fixture(3379902);

        let block = Block::from_json(&entry["chain_getBlock"]).unwrap();

        let raw = hex::decode(entry["raw"].as_str().unwrap()).unwrap();

        assert_eq!(block.encode(), raw);
        assert_eq!(block.hash(), fixture_hash(3379902));
    }

    #[test]
    fn an_answer_without_a_block_is_refused() {
        let error = Block::from_json(&serde_json::json!({})).unwrap_err();

        assert!(error.to_string().contains("no block"), "{error}");
    }

    #[test]
    fn an_answer_without_a_block_header_is_refused() {
        let error = Block::from_json(&serde_json::json!({
            "block": { "extrinsics": [] }
        }))
        .unwrap_err();

        assert!(
            error.to_string().contains("a block has no `header`"),
            "{error}"
        );
    }

    #[test]
    fn a_header_without_a_field_is_refused() {
        let error =
            Header::from_json(&serde_json::json!({ "digest": { "logs": [] } })).unwrap_err();

        assert!(
            error.to_string().contains("a header has no `parentHash`"),
            "{error}"
        );
    }

    #[test]
    fn a_block_follows_the_fixture_block_before_it() {
        let before = Block::from_json(&fixture(3379901)["chain_getBlock"]).unwrap();
        let block = Block::from_json(&fixture(3379902)["chain_getBlock"]).unwrap();

        assert!(block.header.follows(&before.header.block_ref()));
        assert!(block
            .header
            .check_follows(&before.header.block_ref())
            .is_ok());

        assert!(!block.header.follows(&block.header.block_ref()));
        let error = block
            .header
            .check_follows(&block.header.block_ref())
            .unwrap_err();
        assert!(error.contains("does not follow"), "{error}");
    }

    #[test]
    fn a_block_reads_back_from_its_bytes() {
        let block = small_block();

        assert_eq!(Block::decode(&block.encode()).unwrap(), block);
    }

    #[test]
    fn the_runtime_version_is_read_from_the_mnsv_digest() {
        assert_eq!(small_block().header.runtime_version(), Some(2001100));

        let mut header = small_block().header;
        header.digest = vec![hex::decode("066175726120bc72d31100000000").unwrap()];
        assert_eq!(header.runtime_version(), None, "an Aura digest");

        header.digest = vec![];
        assert_eq!(header.runtime_version(), None, "no digest");
    }

    #[test]
    fn a_block_cut_short_is_an_error() {
        let bytes = small_block().encode();

        for end in 0..bytes.len() {
            assert!(Block::decode(&bytes[..end]).is_err(), "cut at {end}");
        }
    }

    #[test]
    fn bytes_after_the_last_extrinsic_are_an_error() {
        let mut bytes = small_block().encode();
        bytes.push(0);

        let error = Block::decode(&bytes).unwrap_err();

        assert!(error.to_string().contains("left over"), "{error}");
    }

    #[test]
    fn a_huge_extrinsic_count_is_an_error_not_an_allocation() {
        let mut bytes = small_block().header.encode();
        // u32::MAX extrinsics, in compact form, and no extrinsic.
        bytes.extend([0x03, 0xff, 0xff, 0xff, 0xff]);

        assert!(Block::decode(&bytes).is_err());
    }

    #[test]
    fn a_huge_extrinsic_length_is_an_error_not_an_allocation() {
        let mut bytes = small_block().header.encode();
        // One extrinsic, u32::MAX bytes long, of which there are 2.
        bytes.extend([0x04, 0x03, 0xff, 0xff, 0xff, 0xff, 0x01, 0x02]);

        assert!(Block::decode(&bytes).is_err());
    }

    #[test]
    fn an_unknown_kind_of_digest_log_is_an_error() {
        let mut block = small_block();
        block.header.digest = vec![vec![0x07, 0x00]];

        let error = Block::decode(&block.encode()).unwrap_err();

        assert!(error.to_string().contains("digest"), "{error}");
    }

    #[test]
    fn numbers_are_read_from_hex_text() {
        assert_eq!(number(&Value::from("0x3392bb")).unwrap(), 3379899);
        assert_eq!(number(&Value::from(7)).unwrap(), 7);
        assert!(number(&Value::from("0xzz")).is_err());
    }
}
