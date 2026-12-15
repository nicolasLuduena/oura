//! Formats chain events as terminal lines.
//!
//! Midnight records get a short line each: blocks, metadata, transactions
//! (including unreadable and system transactions) and contract events. A
//! contract event's line says which part of its call logged it and whether
//! it took effect, and prints its contract, entry point, data and
//! transaction hash, so an event from a reverted transaction cannot read
//! like one that happened. Midnight lines fill the block and transaction
//! columns from the record and its point: these extra columns and fields
//! are deliberate.
//!
//! Text from chain data is sanitized: control characters and characters
//! that reorder or hide terminal text are escaped as `\u{...}`. This list is
//! deliberately conservative and still misses U+180E, U+206A..=U+206F,
//! U+00AD, variation selectors and the Unicode tag characters U+E0001 and
//! U+E0020..=U+E007F; widening it is a known limitation.
//!
//! Midnight content is built incrementally up to the available terminal
//! width, so a huge contract event's data is not hex-encoded in full when
//! it will be truncated. Without a terminal width, content is capped at
//! [`MAX_MIDNIGHT_CONTENT_BYTES`] and contract event data at
//! [`MAX_CONTRACT_EVENT_DATA_BYTES`] (the ledger's 1 KiB log limit), and a
//! truncated line ends in `...`.

use std::fmt::{Display, Write};

use crossterm::style::{Attribute, Color, Stylize};
use pallas::ledger::traverse as trv;
use tracing::error;
use unicode_truncate::UnicodeTruncateStr;

use crate::{framework::cardano::legacy_v1::*, framework::*};

/// The most bytes of unwrapped Midnight line content to keep.
#[cfg(feature = "midnight")]
const MAX_MIDNIGHT_CONTENT_BYTES: usize = 8 * 1024;

/// The most bytes of a contract event's data to print: the ledger's VM logs
/// no event whose data takes more than 1 KiB.
#[cfg(feature = "midnight")]
const MAX_CONTRACT_EVENT_DATA_BYTES: usize = 1024;

pub struct LogLine {
    prefix: &'static str,
    color: Color,
    content: String,
    tx_idx: Option<usize>,
    block_num: Option<u64>,
    max_width: Option<usize>,
    truncated: bool,
}

#[allow(dead_code)]
impl LogLine {
    pub fn new(prefix: &'static str, color: Color) -> Self {
        Self {
            prefix,
            color,
            content: String::default(),
            tx_idx: None,
            block_num: None,
            max_width: None,
            truncated: false,
        }
    }

    pub fn handle(
        point: &Point,
        record: &Record,
        max_width: Option<usize>,
        adahandle_policy: &Option<String>,
    ) -> LogLine {
        #[cfg(not(feature = "midnight"))]
        let _ = point;

        match record {
            Record::Cardano(record) => match record {
                cardano::Record::OuraV1Event(evt) => LogLine::handle_legacy_v1(
                    evt,
                    max_width,
                    adahandle_policy.as_deref().unwrap_or_default(),
                ),
                cardano::Record::CborBlock(cbor) => {
                    let mut log = LogLine::new("BLOCK", Color::Magenta);
                    log.max_width = max_width;

                    match trv::MultiEraBlock::decode(cbor) {
                        Ok(block) => {
                            let slot = block.slot();
                            let hash = block.hash().to_string();

                            log.content = format!("slot: {slot}, hash: {hash}");
                            log.block_num = Some(block.number());
                        }
                        Err(error) => error!(?error),
                    }

                    log
                }
                cardano::Record::CborTx(cbor) => {
                    let mut log = LogLine::new("TX", Color::DarkBlue);
                    log.max_width = max_width;

                    match trv::MultiEraTx::decode(cbor) {
                        Ok(tx) => {
                            let hash = tx.hash().to_string();
                            log.content = format!("hash: {hash}");
                        }
                        Err(error) => error!(?error),
                    }

                    log
                }
                cardano::Record::ParsedBlock(block) => {
                    let mut log = LogLine::new("BLOCK", Color::Magenta);
                    log.max_width = max_width;

                    if let Some(header) = block.header.as_ref() {
                        let slot = header.slot;
                        let hash = hex::encode(header.hash.clone());
                        log.content = format!("slot: {slot}, hash: {hash}");
                        log.block_num = Some(header.height);
                    }

                    log
                }
                cardano::Record::ParsedTx(tx) => {
                    let mut log = LogLine::new("TX", Color::DarkBlue);

                    log.max_width = max_width;
                    let hash = hex::encode(tx.hash.clone());
                    log.content = format!("hash: {hash}");

                    log
                }
            },
            #[cfg(feature = "eth")]
            Record::Ethereum(record) => match record {
                ethereum::Record::ParsedBlock(block) => {
                    let mut log = LogLine::new("BLOCK", Color::Magenta);
                    log.max_width = max_width;

                    let height = block.header.number;
                    let hash = hex::encode(block.header.hash);
                    let tx_count = block.transactions.len();
                    let timestamp = block.header.timestamp;
                    let size = block.header.size();

                    log.content = format!(
                        "{{ height: {}, hash: {}, size: {}, tx_count: {}, timestamp: {} }}",
                        height, hash, size, tx_count, timestamp,
                    );
                    log.block_num = Some(height);

                    log
                }
                _ => {
                    let mut log = LogLine::new("RECORD", Color::Magenta);
                    log.max_width = max_width;
                    log.content = "Other Ethereum record type".to_string();
                    log
                }
            },
            #[cfg(feature = "btc")]
            Record::Bitcoin(record) => match record {
                bitcoin::Record::ParsedBlock(block) => {
                    let mut log = LogLine::new("BLOCK", Color::Magenta);
                    log.max_width = max_width;

                    let height = block.bip34_block_height().unwrap_or(0);
                    let hash = block.block_hash().to_string();
                    let tx_count = block.txdata.len();
                    let timestamp = block.header.time;
                    let size = block.total_size();

                    log.content = format!(
                        "{{ height: {}, hash: {}, size: {}, tx_count: {}, timestamp: {} }}",
                        height, hash, size, tx_count, timestamp,
                    );
                    log.block_num = Some(height);

                    log
                }
                _ => {
                    let mut log = LogLine::new("RECORD", Color::Magenta);
                    log.max_width = max_width;
                    log.content = "Other Bitcoin record type".to_string();
                    log
                }
            },
            #[cfg(feature = "substrate")]
            Record::Substrate(record) => match record {
                substrate::Record::ParsedBlock(block) => {
                    let mut log = LogLine::new("BLOCK", Color::Magenta);
                    log.max_width = max_width;

                    let height = block.header.number;
                    let hash = block.header.hash.clone();
                    let tx_count = block.extrinsics_count;

                    log.content = format!(
                        "{{ height: {}, hash: {}, tx_count: {} }}",
                        height, hash, tx_count,
                    );
                    log.block_num = Some(height);

                    log
                }
                _ => {
                    let mut log = LogLine::new("RECORD", Color::Magenta);
                    log.max_width = max_width;
                    log.content = "Other Bitcoin record type".to_string();
                    log
                }
            },
            #[cfg(feature = "midnight")]
            Record::Midnight(record) => LogLine::handle_midnight(point, record, max_width),
            Record::GenericJson(_json) => {
                todo!("GenericJson not implemented yet")
            }
        }
    }

    pub fn reset(point: Point) -> LogLine {
        let mut log = LogLine::new("RESET", Color::DarkRed);

        match &point {
            Point::Origin => {
                log.content = "origin".to_string();
            }
            Point::Specific(..) => {
                let slot = point.index();
                let hash = hex::encode(point.id());
                log.content = format!("slot: {slot}, hash: {hash}");
            }
        }

        log
    }

    fn from_legacy_v1(
        source: &cardano::legacy_v1::Event,
        prefix: &'static str,
        color: Color,
        max_width: Option<usize>,
        content: String,
    ) -> Self {
        LogLine {
            prefix,
            color,
            content,
            max_width,
            tx_idx: source.context.tx_idx,
            block_num: source.context.block_number,
            truncated: false,
        }
    }

    #[cfg(feature = "midnight")]
    fn handle_midnight(
        point: &Point,
        source: &midnight::Record,
        max_width: Option<usize>,
    ) -> LogLine {
        let mut content = Content::new(available_width(max_width));

        let mut log = match source {
            midnight::Record::RawBlock(block) => {
                let mut log = LogLine::new("BLOCK", Color::Magenta);
                log.max_width = max_width;
                content.push_str(&format!(
                    "raw Midnight block, {} bytes, runtime version {}",
                    block.bytes.len(),
                    block.runtime_version
                ));

                log
            }
            midnight::Record::Metadata(metadata) => {
                let mut log = LogLine::new("METADATA", Color::DarkMagenta);
                log.max_width = max_width;
                content.push_str(&format!(
                    "Midnight runtime version {}, {} bytes",
                    metadata.runtime_version,
                    metadata.bytes.len()
                ));

                log
            }
            midnight::Record::ParsedBlock(block) => {
                let mut log = LogLine::new("BLOCK", Color::Magenta);
                log.max_width = max_width;
                content.push_str("hash: ");
                content.push_hex(&block.header.hash, None);
                content.push_str(&format!(", {} extrinsics", block.extrinsics.len()));

                log
            }
            midnight::Record::RawTransaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                content.push_str(&format!(
                    "raw Midnight transaction, extrinsic {}, {} bytes",
                    tx.extrinsic,
                    tx.bytes.len()
                ));

                log
            }
            midnight::Record::Transaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                match &tx.details {
                    Ok(details) => {
                        content.push_str("hash: ");
                        content.push_hex(&details.hash, None);
                        content.push_str(&format!(
                            ", extrinsic {}, {} contract actions",
                            tx.extrinsic,
                            details.contract_actions.len()
                        ));
                    }
                    Err(error) => {
                        content.push_str(&format!(
                            "unread Midnight transaction, extrinsic {}: {error}",
                            tx.extrinsic
                        ));
                    }
                }

                log
            }
            midnight::Record::UnreadableTransaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                content.push_str(&format!(
                    "unread Midnight transaction, extrinsic {}: {}",
                    tx.extrinsic, tx.error
                ));

                log
            }
            midnight::Record::SystemTransaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                match &tx.details {
                    Ok(details) => {
                        content.push_str(&format!(
                            "system transaction {}, ledger {}, extrinsic {}",
                            details.variant, details.ledger_version, tx.extrinsic
                        ));
                    }
                    Err(error) => {
                        content.push_str(&format!(
                            "unread Midnight system transaction, extrinsic {}: {error}",
                            tx.extrinsic
                        ));
                    }
                }

                log
            }
            midnight::Record::ContractEvent(record) => {
                let event = record.event();
                let action = record.action();

                // Whether the event took effect, and in which part of its
                // call: an event a reverted transaction logged reads like one
                // that happened unless the line says so.
                let part = match event.part {
                    crate::midnight::ledger::Part::Guaranteed => "guaranteed",
                    crate::midnight::ledger::Part::Fallible => "fallible",
                };
                let applied = match record.applied() {
                    Some(true) => "applied",
                    Some(false) => "reverted",
                    None => "unknown",
                };

                let mut log = LogLine::new("EVENT", Color::DarkCyan);
                log.max_width = max_width;
                content.push_str(event.event_type.name());
                if let Some(name) = event.name() {
                    content.push_str(", name ");
                    content.push_str(name);
                }
                content.push_str(&format!(", {part}, {applied}, contract: "));
                if let Some(action) = action {
                    content.push_hex(&action.contract, None);
                    if let Some(entry_point) = action.entry_point.as_deref() {
                        content.push_str(", entry point ");
                        content.push_str(entry_point);
                    }
                }
                content.push_str(", data: ");
                content.push_hex(&event.data, Some(MAX_CONTRACT_EVENT_DATA_BYTES));
                content.push_str(", transaction: ");
                content.push_hex(&record.transaction().hash, None);

                log
            }
        };

        log.content = content.text;
        log.truncated = content.truncated;

        // The transaction column, which LegacyV1 records fill from their
        // context: a Midnight record names the extrinsic that carries it.
        log.tx_idx = match source {
            midnight::Record::RawTransaction(tx) => Some(tx.extrinsic as usize),
            midnight::Record::UnreadableTransaction(tx) => Some(tx.extrinsic as usize),
            midnight::Record::SystemTransaction(tx) => Some(tx.extrinsic as usize),
            midnight::Record::Transaction(tx) => Some(tx.extrinsic as usize),
            midnight::Record::ContractEvent(event) => Some(event.extrinsic as usize),
            midnight::Record::RawBlock(_)
            | midnight::Record::Metadata(_)
            | midnight::Record::ParsedBlock(_) => log.tx_idx,
        };

        log.block_num = match (source, point) {
            (midnight::Record::ParsedBlock(block), _) => Some(block.header.height),
            (_, Point::Specific(height, _)) => Some(*height),
            (_, Point::Origin) => None,
        };

        log
    }

    fn handle_legacy_v1(
        source: &cardano::legacy_v1::Event,
        max_width: Option<usize>,
        adahandle_policy: &str,
    ) -> LogLine {
        match &source.data {
            EventData::Block(BlockRecord {
                era,
                body_size,
                issuer_vkey,
                tx_count,
                slot,
                hash,
                number,
                ..
            }) => LogLine::from_legacy_v1(
                    source,
                    "BLOCK",
                    Color::Magenta,
                    max_width,
                    format!(
                        "{{ era: {:?}, slot: {}, hash: {}, number: {}, body size: {}, tx_count: {}, issuer vkey: {}, timestamp: {} }}",
                        era,
                        slot,
                        hash,
                        number,
                        body_size,
                        tx_count,
                        issuer_vkey,
                        source.context.timestamp.unwrap_or_default(),
                    ),
                ),
            EventData::BlockEnd(BlockRecord {
                slot,
                hash,
                number,
                ..
            }) => LogLine::from_legacy_v1(
                source,
                "ENDBLK",
                Color::DarkMagenta,
                max_width,
                format!("{{ slot: {slot}, hash: {hash}, number: {number} }}")),

            EventData::Transaction(TransactionRecord {
                total_output,
                fee,
                ttl,
                hash,
                ..
            }) => LogLine::from_legacy_v1(
                source,
                "TX",
                Color::DarkBlue,
                max_width,
                format!("{{ total_output: {total_output}, fee: {fee}, hash: {hash}, ttl: {ttl:?} }}"),
            ),
            EventData::TransactionEnd(TransactionRecord { hash, .. }) => LogLine::from_legacy_v1(
                source,
                "ENDTX",
                Color::DarkBlue,
                max_width,
                format!("{{ hash: {hash} }}"),
            ),
            EventData::TxInput(TxInputRecord { tx_id, index }) => LogLine::from_legacy_v1(
                source,
                "STXI",
                Color::Blue,
                max_width,
                format!("{{ tx_id: {tx_id}, index: {index} }}"),
            ),
            EventData::TxOutput(TxOutputRecord {
                address, amount, ..
            }) => LogLine::from_legacy_v1(
                source,
                "UTXO",
                Color::Blue,
                max_width,
                format!("{{ to: {address}, amount: {amount} }}"),
            ),
            EventData::OutputAsset(OutputAssetRecord {
                policy,
                asset,
                asset_ascii,
                ..
            }) if policy == adahandle_policy => LogLine::from_legacy_v1(
                source,
                "$HNDL",
                Color::DarkGreen,
                max_width,
                format!(
                    "{{ {} => {} }}",
                    asset_ascii.as_deref().unwrap_or(asset),
                    source.context.output_address.as_deref().unwrap_or_default(),
                ),
            ),
            EventData::OutputAsset(OutputAssetRecord {
                policy,
                asset,
                asset_ascii,
                amount,
                ..
            }) => LogLine::from_legacy_v1(
                source,
                "ASSET",
                Color::Green,
                max_width,
                format!(
                    "{{ policy: {}, asset: {}, amount: {} }}",
                    policy, asset_ascii.as_deref().unwrap_or(asset), amount
                ),
            ),
            EventData::Metadata(MetadataRecord { label, content }) => LogLine::from_legacy_v1(
                source,
                "META",
                Color::Yellow,
                max_width,
                format!("{{ label: {label}, content: {content} }}"),
            ),
            EventData::Mint(MintRecord {
                policy,
                asset,
                quantity,
            }) => LogLine::from_legacy_v1(
                source,
                "MINT",
                Color::DarkGreen,
                max_width,
                format!(
                    "{{ policy: {policy}, asset: {asset}, quantity: {quantity} }}"),
            ),
            EventData::NativeScript { policy_id, script } => LogLine::from_legacy_v1(
                source,
                "NATIVE",
                Color::White,
                max_width,
                format!("{{ policy: {policy_id}, script: {script} }}"),
            ),
            EventData::PlutusScript { hash, .. } => LogLine::from_legacy_v1(
                source,
                "PLUTUS",
                Color::White,
                max_width,
                format!("{{ hash: {hash} }}"),
            ),
            EventData::PlutusDatum(PlutusDatumRecord { datum_hash, .. }) => LogLine::from_legacy_v1(
                source,
                "DATUM",
                Color::White,
                max_width,
                format!("{{ hash: {datum_hash} }}"),
            ),
            EventData::PlutusRedeemer(PlutusRedeemerRecord { purpose, input_idx, .. }) => LogLine::from_legacy_v1(
                source,
                "REDEEM",
                Color::White,
                max_width,
                format!("{{ purpose: {purpose}, input: {input_idx} }}"),
            ),
            EventData::PlutusWitness(PlutusWitnessRecord { script_hash, .. }) => LogLine::from_legacy_v1(
                source,
                "WITNESS",
                Color::White,
                max_width,
                format!("{{ plutus script: {script_hash} }}"),
            ),
            EventData::NativeWitness(NativeWitnessRecord { policy_id, .. }) => LogLine::from_legacy_v1(
                source,
                "WITNESS",
                Color::White,
                max_width,
                format!("{{ native policy: {policy_id} }}"),
            ),
            EventData::VKeyWitness(VKeyWitnessRecord { vkey_hex, .. }) => LogLine::from_legacy_v1(
                source,
                "WITNESS",
                Color::White,
                max_width,
                format!("{{ vkey: {vkey_hex} }}"),
            ),
            EventData::StakeRegistration { credential } => LogLine::from_legacy_v1(
                source,
                "STAKE+",
                Color::Magenta,
                max_width,
                format!("{{ credential: {credential:?} }}"),
            ),
            EventData::StakeDeregistration { credential } => LogLine::from_legacy_v1(
                source,
                "STAKE-",
                Color::DarkMagenta,
                max_width,
                format!("{{ credential: {credential:?} }}"),
            ),
            EventData::StakeDelegation {
                credential,
                pool_hash,
            } => LogLine::from_legacy_v1(
                source,
                "DELE",
                Color::Magenta,
                max_width,
                format!("{{ credential: {credential:?}, pool: {pool_hash} }}"),
            ),
            EventData::PoolRegistration {
                operator,
                vrf_keyhash: _,
                pledge,
                cost,
                margin,
                reward_account: _,
                pool_owners: _,
                relays: _,
                pool_metadata,
                pool_metadata_hash: _,
            } => LogLine::from_legacy_v1(
                source,
                "POOL+",
                Color::Magenta,
                max_width,
                format!(
                    "{{ operator: {operator}, pledge: {pledge}, cost: {cost}, margin: {margin}, metadata: {pool_metadata:?} }}"),
            ),
            EventData::PoolRetirement { pool, epoch } => LogLine::from_legacy_v1(
                source,
                "POOL-",
                Color::DarkMagenta,
                max_width,
                format!("{{ pool: {pool}, epoch: {epoch} }}"),
            ),
            EventData::GenesisKeyDelegation { } => LogLine::from_legacy_v1(
                source,
                "GENESIS",
                Color::Magenta,
                max_width,
                "{{ ... }}".to_string(),
            ),
            EventData::MoveInstantaneousRewardsCert {
                from_reserves,
                from_treasury,
                to_stake_credentials,
                to_other_pot,
            } => LogLine::from_legacy_v1(
                source,
                "MOVE",
                Color::Magenta,
                max_width,
                format!(
                    "{{ reserves: {from_reserves}, treasury: {from_treasury}, to_credentials: {to_stake_credentials:?}, to_other_pot: {to_other_pot:?} }}"),
            ),
            EventData::RollBack {
                block_slot,
                block_hash,
            } => LogLine::from_legacy_v1(
                source,
                "RLLBCK",
                Color::Red,
                max_width,
                format!("{{ slot: {block_slot}, hash: {block_hash} }}"),
            ),
            EventData::Collateral { tx_id, index } => LogLine::from_legacy_v1(
                source,
                "COLLAT",
                Color::Blue,
                max_width,
                format!("{{ tx_id: {tx_id}, index: {index} }}"),
            ),
            EventData::CIP25Asset(CIP25AssetRecord {
                policy,
                asset,
                name,
                image,
                ..
            }) => LogLine::from_legacy_v1(
                source,
                "CIP25",
                Color::DarkYellow,
                max_width,
                format!(
                    "{{ policy: {}, asset: {}, name: {}, image: {} }}",
                    policy,
                    asset,
                    name.as_deref().unwrap_or("?"),
                    image.as_deref().unwrap_or("?")
                ),
            ),
            EventData::CIP15Asset(CIP15AssetRecord {
                voting_key,
                stake_pub,
                ..
            }) => LogLine::from_legacy_v1(
                source,
                "CIP15",
                Color::DarkYellow,
                max_width,
                format!("{{ voting key: {voting_key}, stake pub: {stake_pub} }}"),
            ),
        }
    }
}

/// The width available to a line's content once the fixed prefix columns
/// are taken out.
fn available_width(max_width: Option<usize>) -> Option<usize> {
    max_width.map(|width| width.saturating_sub(35))
}

/// Sanitized line content that stops early once there is enough of it for
/// the terminal, or once it reaches the unwrapped cap. Writing into one
/// string avoids building the full escaped line just to truncate it in
/// [`Display`].
#[cfg(feature = "midnight")]
struct Content {
    text: String,
    truncated: bool,
    max_width: Option<usize>,
}

#[cfg(feature = "midnight")]
impl Content {
    const HEX: &'static [u8; 16] = b"0123456789abcdef";

    fn new(max_width: Option<usize>) -> Self {
        Self {
            text: String::with_capacity(128),
            truncated: false,
            max_width,
        }
    }

    fn push_str(&mut self, value: &str) {
        for c in value.chars() {
            if self.truncated {
                return;
            }
            self.push_char(c);
        }
    }

    fn push_char(&mut self, c: char) {
        if self.truncated {
            return;
        }

        if c.is_control() || reorders_a_terminal(c) {
            let _ = write!(self.text, "\\u{{{:x}}}", c as u32);
        } else {
            self.text.push(c);
        }

        self.after_push();
    }

    fn push_hex(&mut self, bytes: &[u8], max_bytes: Option<usize>) {
        let limit = max_bytes.map_or(bytes.len(), |max| bytes.len().min(max));

        for &byte in &bytes[..limit] {
            for nibble in [byte >> 4, byte & 0x0f] {
                if self.truncated {
                    return;
                }

                self.text.push(Self::HEX[nibble as usize] as char);
                self.after_push();
            }
        }

        if limit < bytes.len() {
            self.truncated = true;
        }
    }

    fn after_push(&mut self) {
        if self.text.len() >= MAX_MIDNIGHT_CONTENT_BYTES {
            self.truncated = true;
            return;
        }

        if let Some(width) = self.max_width {
            if self.text.len() > width {
                let (prefix, _) = self.text.unicode_truncate(width);
                if prefix.len() < self.text.len() {
                    self.truncated = true;
                }
            }
        }
    }
}

/// The characters that reorder or hide what follows on a terminal, so that a
/// contract's log cannot make a line read as something else: the bidi
/// controls, the zero-width and joiner characters, and the line and
/// paragraph separators. Letters from right-to-left scripts are left alone:
/// they are text, not control. This is deliberately conservative; it still
/// misses U+180E, U+206A..=U+206F, U+00AD, variation selectors and the
/// Unicode tag characters U+E0001 and U+E0020..=U+E007F.
#[cfg(feature = "midnight")]
fn reorders_a_terminal(c: char) -> bool {
    matches!(
        c,
        '\u{061C}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2069}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{FEFF}'
    )
}

impl Display for LogLine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        format!(
            "BLOCK:{:0>7} █ TX:{:0>2}",
            self.block_num
                .map(|x| x.to_string())
                .unwrap_or_else(|| "-------".to_string()),
            self.tx_idx
                .map(|x| x.to_string())
                .unwrap_or_else(|| "--".to_string()),
        )
        .stylize()
        .with(Color::Grey)
        .attribute(Attribute::Dim)
        .fmt(f)?;

        f.write_char(' ')?;

        format!("█ {:6}", self.prefix)
            .stylize()
            .with(self.color)
            .fmt(f)?;

        f.write_char(' ')?;

        {
            let available_width = available_width(self.max_width);

            match available_width {
                Some(width) if self.truncated || width < self.content.len() => {
                    let (partial, _) = self.content.unicode_truncate(width);
                    format!("{partial}...").with(Color::Grey).fmt(f)?;
                }
                _ => {
                    let full = &self.content[..];
                    full.with(Color::Grey).fmt(f)?;

                    if self.truncated {
                        "...".with(Color::Grey).fmt(f)?;
                    }
                }
            };
        }

        f.write_str("\n")?;
        Ok(())
    }
}

#[cfg(all(test, feature = "midnight"))]
#[path = "../../../tests/common/fixtures.rs"]
mod test_fixtures;

#[cfg(all(test, feature = "midnight"))]
mod tests {
    use std::sync::Arc;

    use super::test_fixtures;
    use super::*;
    use crate::framework::midnight::{
        outcome, ExtrinsicEvents, Header, RawBlock, RawTransaction, RuntimeMetadata,
        SystemTransaction, TransactionKind, UnreadableTransaction,
    };

    fn point(height: u64) -> Point {
        Point::Specific(height, vec![0; 32])
    }

    fn transaction(applied: Option<bool>) -> midnight::Transaction {
        let bytes = test_fixtures::preprod_transaction();
        let details = Arc::new(crate::midnight::ledger::read(&bytes).unwrap());
        let hash = details.hash;

        midnight::Transaction {
            extrinsic: 3,
            block_time: Some(1_794_420_840_000),
            details: Ok(details),
            bytes,
            outcome: outcome::Outcome {
                status: outcome::Status::Applied,
                reported_hash: Some(hash),
                contract_actions: vec![Some(true), Some(true)],
                unshielded_inputs: vec![],
                unshielded_outputs: vec![],
                shielded_offers: vec![],
                contract_events: vec![applied],
            },
        }
    }

    fn contract_event(applied: Option<bool>) -> midnight::Record {
        let transaction = transaction(applied);
        let mut events = transaction.contract_events();
        assert_eq!(events.len(), 1, "the fixture transaction logs one event");

        midnight::Record::ContractEvent(events.remove(0))
    }

    fn synthetic_contract_event(data: Vec<u8>, entry_point: Option<&str>) -> midnight::Record {
        use crate::midnight::ledger;

        let details = ledger::Transaction {
            hash: [0x42; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: None,
            contract_actions: vec![ledger::ContractAction {
                segment: 1,
                parts: vec![ledger::Part::Guaranteed],
                kind: ledger::ActionKind::Call,
                contract: [0x33; 32],
                entry_point: entry_point.map(str::to_string),
                unreadable_logs: Some(0),
            }],
            unshielded_inputs: vec![],
            unshielded_outputs: vec![],
            shielded_offers: vec![],
            dust_actions: Default::default(),
            contract_events: ledger::ContractEvents::Read(vec![ledger::ContractEvent {
                action: 0,
                part: ledger::Part::Guaranteed,
                version: 1,
                event_type: ledger::EventType::Misc,
                data,
            }]),
        };

        let transaction = midnight::Transaction {
            extrinsic: 3,
            block_time: None,
            details: Ok(Arc::new(details)),
            bytes: vec![],
            outcome: outcome::Outcome {
                status: outcome::Status::Applied,
                reported_hash: None,
                contract_actions: vec![Some(true)],
                unshielded_inputs: vec![],
                unshielded_outputs: vec![],
                shielded_offers: vec![],
                contract_events: vec![Some(true)],
            },
        };

        let mut events = transaction.contract_events();
        assert_eq!(events.len(), 1);

        midnight::Record::ContractEvent(events.remove(0))
    }

    #[test]
    fn a_contract_event_says_whether_it_took_effect() {
        let point = point(3379902);

        let applied = LogLine::handle_midnight(&point, &contract_event(Some(true)), None);
        assert!(
            applied.content.contains("guaranteed"),
            "{}",
            applied.content
        );
        assert!(applied.content.contains("applied"), "{}", applied.content);
        assert!(!applied.content.contains("reverted"), "{}", applied.content);

        let reverted = LogLine::handle_midnight(&point, &contract_event(Some(false)), None);
        assert!(
            reverted.content.contains("reverted"),
            "a reverted transaction's event reads like one that happened: {}",
            reverted.content
        );
    }

    #[test]
    fn a_contract_event_carries_its_name_data_and_transaction() {
        let log = LogLine::handle_midnight(&point(3379902), &contract_event(Some(true)), None);

        assert_eq!(
            log.content,
            "misc, name SignBidirectionalEvent, guaranteed, applied, contract: \
             798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e, \
             entry point signBidirectional, data: \
             5369676e4269646972656374696f6e616c4576656e7400000000000000000000\
             014d0e72c05dc8f269d6824639c349aa29a5f5db1fba30ff1b8308d0532c5546\
             00\
             68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7\
             01, transaction: 48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
        );
    }

    #[test]
    fn a_contract_event_fills_the_transaction_column() {
        let log = LogLine::handle_midnight(&point(3379902), &contract_event(Some(true)), None);

        assert_eq!(log.tx_idx, Some(3));
        assert_eq!(log.block_num, Some(3379902));
    }

    #[test]
    fn blocks_metadata_and_raw_transactions_render_their_fields() {
        let at = point(3379902);

        let raw_block = LogLine::handle_midnight(
            &at,
            &midnight::Record::RawBlock(RawBlock {
                runtime_version: 2001100,
                bytes: vec![0xaa; 3],
                events: vec![0xbb],
            }),
            None,
        );
        assert_eq!(raw_block.prefix, "BLOCK");
        assert_eq!(
            raw_block.content,
            "raw Midnight block, 3 bytes, runtime version 2001100"
        );
        assert_eq!(raw_block.tx_idx, None);
        assert_eq!(raw_block.block_num, Some(3379902));

        let metadata = LogLine::handle_midnight(
            &at,
            &midnight::Record::Metadata(RuntimeMetadata {
                runtime_version: 2001100,
                bytes: vec![0xaa, 0xbb],
            }),
            None,
        );
        assert_eq!(metadata.prefix, "METADATA");
        assert_eq!(
            metadata.content,
            "Midnight runtime version 2001100, 2 bytes"
        );
        assert_eq!(metadata.block_num, Some(3379902));

        let parsed_block = LogLine::handle_midnight(
            &at,
            &midnight::Record::ParsedBlock(midnight::Block {
                header: Header {
                    height: 42,
                    hash: [0xab; 32],
                    parent_hash: [0; 32],
                    state_root: [0; 32],
                    extrinsics_root: [0; 32],
                    runtime_version: 9,
                },
                extrinsics: vec![],
                events: Ok(vec![]),
            }),
            None,
        );
        assert_eq!(parsed_block.prefix, "BLOCK");
        assert_eq!(
            parsed_block.content,
            format!("hash: {}, 0 extrinsics", "ab".repeat(32))
        );
        assert_eq!(parsed_block.block_num, Some(42));

        let raw_transaction = LogLine::handle_midnight(
            &at,
            &midnight::Record::RawTransaction(RawTransaction {
                extrinsic: 3,
                kind: TransactionKind::Regular,
                block_time: None,
                bytes: vec![0xaa; 4],
                events: ExtrinsicEvents::Read(vec![]),
            }),
            None,
        );
        assert_eq!(raw_transaction.prefix, "TX");
        assert_eq!(
            raw_transaction.content,
            "raw Midnight transaction, extrinsic 3, 4 bytes"
        );
        assert_eq!(raw_transaction.tx_idx, Some(3));
        assert_eq!(raw_transaction.block_num, Some(3379902));
    }

    #[test]
    fn transactions_and_unreadable_transactions_render_their_fields() {
        let at = point(3379902);

        let tx = transaction(None);
        let readable = LogLine::handle_midnight(&at, &midnight::Record::Transaction(tx), None);
        assert_eq!(readable.prefix, "TX");
        assert_eq!(
            readable.content,
            "hash: 48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45, \
             extrinsic 3, 2 contract actions"
        );
        assert_eq!(readable.tx_idx, Some(3));

        let mut unreadable = transaction(None);
        unreadable.details = Err("the transaction is malformed".into());
        let unreadable =
            LogLine::handle_midnight(&at, &midnight::Record::Transaction(unreadable), None);
        assert_eq!(
            unreadable.content,
            "unread Midnight transaction, extrinsic 3: the transaction is malformed"
        );

        let split_unreadable = LogLine::handle_midnight(
            &at,
            &midnight::Record::UnreadableTransaction(UnreadableTransaction {
                extrinsic: 5,
                kind: Some(TransactionKind::Regular),
                block_time: None,
                error: "the midnight_tx argument is not hex-encoded bytes".into(),
                events: ExtrinsicEvents::Read(vec![]),
            }),
            None,
        );
        assert_eq!(split_unreadable.prefix, "TX");
        assert_eq!(
            split_unreadable.content,
            "unread Midnight transaction, extrinsic 5: the midnight_tx argument is not \
             hex-encoded bytes"
        );
        assert_eq!(split_unreadable.tx_idx, Some(5));
        assert_eq!(split_unreadable.block_num, Some(3379902));
    }

    #[test]
    fn a_system_transaction_shows_its_operation_and_ledger_version() {
        let at = point(3379902);
        let bytes = vec![];
        let readable = LogLine::handle_midnight(
            &at,
            &midnight::Record::SystemTransaction(SystemTransaction {
                extrinsic: 4,
                block_time: None,
                details: Ok(Arc::new(crate::midnight::ledger::SystemTransaction {
                    ledger_version: 8,
                    variant: "distribute_reserve".into(),
                })),
                bytes,
                outcome: outcome::settle_system(&[], Err("not settled")),
            }),
            None,
        );
        assert_eq!(readable.prefix, "TX");
        assert_eq!(
            readable.content,
            "system transaction distribute_reserve, ledger 8, extrinsic 4"
        );
        assert_eq!(readable.tx_idx, Some(4));
        assert_eq!(readable.block_num, Some(3379902));

        let unreadable = LogLine::handle_midnight(
            &at,
            &midnight::Record::SystemTransaction(SystemTransaction {
                extrinsic: 5,
                block_time: None,
                details: Err("the transaction is malformed".into()),
                bytes: vec![],
                outcome: outcome::settle_system(&[], Err("not settled")),
            }),
            None,
        );
        assert_eq!(
            unreadable.content,
            "unread Midnight system transaction, extrinsic 5: the transaction is malformed"
        );
        assert_eq!(unreadable.tx_idx, Some(5));
    }

    #[test]
    fn text_that_would_reorder_the_terminal_is_escaped() {
        // A contract's log can hold a bidi override, a zero-width joiner or
        // a control character; printed as they are, they make the line read
        // as something else.
        let mut content = Content::new(None);
        content.push_str("ab\u{202E}cd\u{200B}ef\n\x1b[31m");

        assert!(content.text.contains("\\u{202e}"), "{}", content.text);
        assert!(content.text.contains("\\u{200b}"), "{}", content.text);
        assert!(content.text.contains("\\u{a}"), "{}", content.text);
        assert!(content.text.contains("\\u{1b}"), "{}", content.text);
        assert!(!content.text.contains('\u{202E}'), "{}", content.text);
        assert!(!content.text.contains('\n'), "{}", content.text);
    }

    #[test]
    fn text_that_would_reorder_a_contract_event_is_escaped_in_the_line() {
        let event = synthetic_contract_event(b"Transfer".to_vec(), Some("bad\u{202E}entry\npoint"));
        let log = LogLine::handle_midnight(&point(3379902), &event, None);

        assert!(log
            .content
            .contains("entry point bad\\u{202e}entry\\u{a}point"));
        assert!(!log.content.contains('\u{202E}'));
        assert!(!log.content.contains('\n'));
    }

    #[test]
    fn huge_contract_event_data_is_capped_and_truncated_incrementally() {
        let data = vec![0xab; 1 << 20];
        let event = synthetic_contract_event(data, Some("transfer"));
        let at = point(3379902);

        let unwrapped = LogLine::handle_midnight(&at, &event, None);
        assert!(unwrapped.truncated);
        assert!(
            unwrapped.content.len() < 3000,
            "{}",
            unwrapped.content.len()
        );
        assert!(unwrapped.content.contains("data: abababab"));
        assert!(
            !unwrapped.content.contains(", transaction:"),
            "the line kept going past the capped data"
        );
        let rendered = format!("{unwrapped}");
        assert!(rendered.contains("..."), "{rendered}");
        assert!(
            rendered.len() < MAX_MIDNIGHT_CONTENT_BYTES + 256,
            "rendered {} bytes",
            rendered.len()
        );

        let wrapped = LogLine::handle_midnight(&at, &event, Some(80));
        assert!(wrapped.truncated);
        // Only the available width (80 - 35 = 45) plus at most one escaped
        // unit is built, not the megabyte of data.
        assert!(wrapped.content.len() <= 64, "{}", wrapped.content.len());
        let rendered = format!("{wrapped}");
        assert!(rendered.contains("..."), "{rendered}");
        assert!(rendered.len() < 256, "rendered {} bytes", rendered.len());
    }
}
