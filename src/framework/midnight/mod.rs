//! Midnight records: the data a Midnight pipeline carries

use serde_json::{json, Value as JsonValue};

#[derive(Debug, Clone)]
pub enum Record {
    /// A block as the chain stores it: its SCALE-encoded header followed by
    /// its extrinsics.
    RawBlock(Vec<u8>),
}

impl From<Record> for JsonValue {
    fn from(value: Record) -> Self {
        match value {
            Record::RawBlock(x) => json!({ "hex": hex::encode(x) }),
        }
    }
}
