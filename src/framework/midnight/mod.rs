//! Midnight's pipeline records.
//!
//! This batch covers the two records the source sends: a block as the chain
//! stores it, and the runtime metadata that reads it. The records the filters
//! make — parsed blocks, raw transactions, ledger transactions and contract
//! events — arrive with those filters.

use serde_json::{json, Value as JsonValue};

/// A block as the chain stores it, with the runtime version that built it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBlock {
    /// The spec version of the runtime that built the block.
    pub runtime_version: u32,
    /// The SCALE-encoded header, the number of extrinsics, then each
    /// extrinsic with its length in front.
    pub bytes: Vec<u8>,
    /// The SCALE-encoded value of `System.Events` after the block.
    pub events: Vec<u8>,
}

/// The metadata of one runtime version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeMetadata {
    pub runtime_version: u32,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    RawBlock(RawBlock),
    Metadata(RuntimeMetadata),
}

impl From<Record> for JsonValue {
    fn from(value: Record) -> Self {
        match value {
            Record::RawBlock(x) => json!({
                "runtime_version": x.runtime_version,
                "hex": hex::encode(x.bytes),
                "events": hex::encode(x.events),
            }),
            Record::Metadata(x) => json!({
                "runtime_version": x.runtime_version,
                "metadata": hex::encode(x.bytes),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn raw_block_json_has_runtime_version_bytes_and_events() {
        let record = Record::RawBlock(RawBlock {
            runtime_version: 9,
            bytes: vec![0x01, 0x02],
            events: vec![0x03],
        });

        assert_eq!(
            JsonValue::from(record),
            json!({ "runtime_version": 9, "hex": "0102", "events": "03" })
        );
    }

    #[test]
    fn metadata_json_has_runtime_version_and_metadata() {
        let record = Record::Metadata(RuntimeMetadata {
            runtime_version: 8,
            bytes: vec![0xab, 0xcd],
        });

        assert_eq!(
            JsonValue::from(record),
            json!({ "runtime_version": 8, "metadata": "abcd" })
        );
    }
}
