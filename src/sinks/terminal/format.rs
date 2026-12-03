use std::fmt::{Display, Write};

use crossterm::style::{Attribute, Color, Stylize};
use pallas::ledger::traverse as trv;
use tracing::error;
use unicode_truncate::UnicodeTruncateStr;

use crate::{framework::cardano::legacy_v1::*, framework::*};

pub struct LogLine {
    prefix: &'static str,
    color: Color,
    content: String,
    tx_idx: Option<usize>,
    block_num: Option<u64>,
    max_width: Option<usize>,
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
        }
    }

    #[cfg(feature = "midnight")]
    fn handle_midnight(
        point: &Point,
        source: &midnight::Record,
        max_width: Option<usize>,
    ) -> LogLine {
        let mut log = match source {
            midnight::Record::RawBlock(block) => {
                let mut log = LogLine::new("BLOCK", Color::Magenta);
                log.max_width = max_width;
                log.content = format!(
                    "raw Midnight block, {} bytes, runtime version {}",
                    block.bytes.len(),
                    block.runtime_version
                );

                log
            }
            midnight::Record::Metadata(metadata) => {
                let mut log = LogLine::new("METADATA", Color::DarkMagenta);
                log.max_width = max_width;
                log.content = format!(
                    "Midnight runtime version {}, {} bytes",
                    metadata.runtime_version,
                    metadata.bytes.len()
                );

                log
            }
            midnight::Record::ParsedBlock(block) => {
                let mut log = LogLine::new("BLOCK", Color::Magenta);
                log.max_width = max_width;
                log.content = format!(
                    "hash: {}, {} extrinsics",
                    hex::encode(block.header.hash),
                    block.extrinsics.len()
                );

                log
            }
            midnight::Record::RawTransaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                log.content = format!(
                    "raw Midnight transaction, extrinsic {}, {} bytes",
                    tx.extrinsic,
                    tx.bytes.len()
                );

                log
            }
            midnight::Record::Transaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                log.content = match &tx.details {
                    Ok(details) => format!(
                        "hash: {}, extrinsic {}, {} contract actions",
                        hex::encode(details.hash),
                        tx.extrinsic,
                        details.contract_actions.len()
                    ),
                    Err(error) => format!(
                        "unread Midnight transaction, extrinsic {}: {error}",
                        tx.extrinsic
                    ),
                };

                log
            }
            midnight::Record::SystemTransaction(tx) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);
                log.max_width = max_width;
                log.content = match &tx.details {
                    Ok(details) => format!(
                        "system transaction {}, ledger {}, extrinsic {}",
                        details.variant, details.ledger_version, tx.extrinsic
                    ),
                    Err(error) => format!(
                        "unread Midnight system transaction, extrinsic {}: {error}",
                        tx.extrinsic
                    ),
                };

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
                let named = |label: &str, name: Option<&str>| {
                    name.map(|name| format!(", {label} {name}"))
                        .unwrap_or_default()
                };
                log.content = format!(
                    "{}{}, {part}, {applied}, contract: {}{}, data: {}, transaction: {}",
                    event.event_type.name(),
                    named("name", event.name()),
                    action
                        .map(|action| hex::encode(action.contract))
                        .unwrap_or_default(),
                    named(
                        "entry point",
                        action.and_then(|action| action.entry_point.as_deref())
                    ),
                    hex::encode(&event.data),
                    hex::encode(record.transaction().hash),
                );

                log
            }
        };

        // The transaction column, which LegacyV1 records fill from their
        // context: a Midnight record names the extrinsic that carries it.
        log.tx_idx = match source {
            midnight::Record::RawTransaction(tx) => Some(tx.extrinsic as usize),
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
        log.content = escape_control(&log.content);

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

#[cfg(feature = "midnight")]
fn escape_control(text: &str) -> String {
    text.chars()
        .map(|c| match c.is_control() || reorders_a_terminal(c) {
            true => c.escape_unicode().to_string(),
            false => c.to_string(),
        })
        .collect()
}

/// The characters that reorder or hide what follows on a terminal, so that a
/// contract's log cannot make a line read as something else: the bidi
/// controls, the zero-width and joiner characters, and the line and
/// paragraph separators. Letters from right-to-left scripts are left alone:
/// they are text, not control.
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
            let available_width = self.max_width.map(|x| x - 35);

            match available_width {
                Some(width) if width < self.content.len() => {
                    let (partial, _) = &self.content.unicode_truncate(width);
                    let partial = format!("{partial}...");
                    partial.with(Color::Grey).fmt(f)?;
                }
                _ => {
                    let full = &self.content[..];
                    full.with(Color::Grey).fmt(f)?;
                }
            };
        }

        f.write_str("\n")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// The real Ledger 9 transaction of preprod block 3379902, as extrinsic 3
    /// of the block holds it.
    fn preprod_transaction() -> Vec<u8> {
        let blocks: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../../tests/midnight/preprod_blocks.json"))
                .unwrap();

        let extrinsic = hex::decode(
            blocks
                .iter()
                .find(|block| block["height"] == 3379902)
                .unwrap()["chain_getBlock"]["block"]["extrinsics"][3]
                .as_str()
                .unwrap()
                .trim_start_matches("0x"),
        )
        .unwrap();

        let tag = b"midnight:transaction[";
        let start = extrinsic
            .windows(tag.len())
            .position(|window| window == tag)
            .unwrap();

        extrinsic[start..].to_vec()
    }

    fn contract_event(applied: Option<bool>) -> midnight::Record {
        let bytes = preprod_transaction();
        let details = Arc::new(crate::midnight::ledger::read(&bytes).unwrap());
        let hash = details.hash;

        let transaction = midnight::Transaction {
            extrinsic: 3,
            block_time: Some(1_794_420_840_000),
            details: Ok(details),
            bytes,
            outcome: crate::midnight::outcome::Outcome {
                status: crate::midnight::outcome::Status::Applied,
                reported_hash: Some(hash),
                contract_actions: vec![Some(true), Some(true)],
                unshielded_inputs: vec![],
                unshielded_outputs: vec![],
                shielded_offers: vec![],
                contract_events: vec![applied],
            },
        };

        let mut events = transaction.contract_events();
        assert_eq!(events.len(), 1, "the fixture transaction logs one event");

        midnight::Record::ContractEvent(events.remove(0))
    }

    #[test]
    fn a_contract_event_says_whether_it_took_effect() {
        let point = Point::Specific(3379902, vec![0; 32]);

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
        let point = Point::Specific(3379902, vec![0; 32]);
        let log = LogLine::handle_midnight(&point, &contract_event(Some(true)), None);

        assert!(
            log.content.contains("SignBidirectionalEvent"),
            "{}",
            log.content
        );
        // The event's data, which starts with its 32-byte name.
        assert!(
            log.content
                .contains("5369676e4269646972656374696f6e616c4576656e74"),
            "{}",
            log.content
        );
        assert!(log.content.contains("48ed7dc2"), "{}", log.content);
    }
    #[test]
    fn a_contract_event_fills_the_transaction_column() {
        let point = Point::Specific(3379902, vec![0; 32]);
        let log = LogLine::handle_midnight(&point, &contract_event(Some(true)), None);

        assert_eq!(log.tx_idx, Some(3));
        assert_eq!(log.block_num, Some(3379902));
    }

    #[test]
    fn text_that_would_reorder_the_terminal_is_escaped() {
        // A contract's log can hold a bidi override or a zero-width joiner;
        // printed as they are, they make the line read as something else.
        let escaped = escape_control("ab\u{202E}cd\u{200B}ef");

        assert!(escaped.contains("\\u{202e}"), "{escaped}");
        assert!(escaped.contains("\\u{200b}"), "{escaped}");
        assert!(!escaped.contains('\u{202E}'), "{escaped}");
    }
}
