//! Midnight blocks, as the node's JSON-RPC API gives them and as the chain
//! stores them.
//!
//! The API gives a block's header as JSON fields and its extrinsics as hex. A
//! block as the chain stores it is the SCALE encoding of both: the header,
//! then the number of extrinsics, then each extrinsic. The hash of a block is
//! the BLAKE2b-256 hash of its encoded header, so a header that hashes to the
//! hash the node gave was encoded the way the chain encodes it.

use pallas::crypto::hash::Hasher;
use serde_json::Value;

use super::Error;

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
            parent_hash: hash(field(value, "parentHash")?)?,
            number: number(field(value, "number")?)?,
            state_root: hash(field(value, "stateRoot")?)?,
            extrinsics_root: hash(field(value, "extrinsicsRoot")?)?,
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
            header: Header::from_json(field(block, "header")?)?,
            extrinsics: extrinsics.iter().map(bytes).collect::<Result<_, _>>()?,
        })
    }

    pub fn hash(&self) -> Hash {
        self.header.hash()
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

fn field<'a>(value: &'a Value, name: &str) -> Result<&'a Value, Error> {
    value
        .get(name)
        .ok_or_else(|| shape(format!("a header has no `{name}`")))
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

    #[test]
    fn numbers_are_read_from_hex_text() {
        assert_eq!(number(&Value::from("0x3392bb")).unwrap(), 3379899);
        assert_eq!(number(&Value::from(7)).unwrap(), 7);
        assert!(number(&Value::from("0xzz")).is_err());
    }
}
