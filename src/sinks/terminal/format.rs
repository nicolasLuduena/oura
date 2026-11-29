use std::fmt::{Display, Write};

use crossterm::style::{Attribute, Color, Stylize};
use pallas::ledger::traverse as trv;
use tracing::error;
use unicode_truncate::UnicodeTruncateStr;

use crate::framework::cardano::legacy_v1::{self, *};
use crate::framework::*;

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

    #[cfg_attr(not(feature = "midnight"), allow(unused_variables))]
    pub fn handle(
        point: &Point,
        source: &Record,
        max_width: Option<usize>,
        adahandle_policy: &Option<String>,
    ) -> LogLine {
        match source {
            Record::Cardano(cardano::Record::OuraV1Event(evt)) => LogLine::handle_legacy_v1(
                evt,
                max_width,
                adahandle_policy.as_deref().unwrap_or_default(),
            ),
            Record::Cardano(cardano::Record::CborBlock(cbor)) => {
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
            Record::Cardano(cardano::Record::CborTx(cbor)) => {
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
            Record::Cardano(cardano::Record::ParsedBlock(block)) => {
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
            Record::Cardano(cardano::Record::ParsedTx(tx)) => {
                let mut log = LogLine::new("TX", Color::DarkBlue);

                log.max_width = max_width;
                let hash = hex::encode(tx.hash.clone());
                log.content = format!("hash: {hash}");

                log
            }
            #[cfg(feature = "midnight")]
            Record::Midnight(record) => LogLine::handle_midnight(point, record, max_width),
            Record::GenericJson(_json) => {
                todo!("GenericJson not implemented yet")
            }
        }
    }

    /// The line of a Midnight record at `point`: the height of its block,
    /// and what it holds, with any control character escaped, as text in
    /// it can come from the node.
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
            midnight::Record::ContractEvent(record) => {
                let event = record.event();
                let action = record.action();
                let mut log = LogLine::new("EVENT", Color::DarkCyan);
                log.max_width = max_width;
                let named = |label: &str, name: Option<&str>| {
                    name.map(|name| format!(", {label} {name}"))
                        .unwrap_or_default()
                };
                log.content = format!(
                    "{}{}, contract: {}{}, transaction: {}",
                    event.event_type.name(),
                    named("name", event.name()),
                    action
                        .map(|action| hex::encode(action.contract))
                        .unwrap_or_default(),
                    named(
                        "entry point",
                        action.and_then(|action| action.entry_point.as_deref())
                    ),
                    hex::encode(record.transaction().hash),
                );

                log
            }
        };

        log.block_num = match (source, point) {
            (midnight::Record::ParsedBlock(block), _) => Some(block.header.height),
            (_, Point::Specific(height, _)) => Some(*height),
            (_, Point::Origin) => None,
        };
        log.content = escape_control(&log.content);

        log
    }

    pub fn reset(chain: Chain, point: Point) -> LogLine {
        let mut log = LogLine::new("RESET", Color::DarkRed);

        match &point {
            Point::Origin => {
                log.content = "origin".to_string();
            }
            point => {
                let name = chain.index_name();
                let index = point.index();
                let hash = hex::encode(point.id());
                log.content = format!("{name}: {index}, hash: {hash}");
            }
        }

        log
    }

    fn from_legacy_v1(
        source: &legacy_v1::Event,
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

    fn handle_legacy_v1(
        source: &legacy_v1::Event,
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

/// `text`, with each control character, such as the escape that starts a
/// terminal's escape sequences, written as its escape, as in `\u{1b}`.
#[cfg(feature = "midnight")]
fn escape_control(text: &str) -> String {
    text.chars()
        .map(|c| match c.is_control() {
            true => c.escape_unicode().to_string(),
            false => c.to_string(),
        })
        .collect()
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

#[cfg(all(test, feature = "midnight"))]
mod midnight_tests {
    use std::sync::Arc;

    use super::*;
    use crate::framework::midnight::{
        ledger, Block, ExtrinsicEvents, Header, RawBlock, RawTransaction, RuntimeMetadata,
        Transaction,
    };

    const HEIGHT: u64 = 3379902;

    fn point() -> Point {
        Point::Specific(HEIGHT, vec![7; 32])
    }

    fn line(record: midnight::Record) -> LogLine {
        LogLine::handle(&point(), &record.into(), None, &None)
    }

    /// A transaction whose one call, to `entry_point`, logs one event.
    fn details(entry_point: &str) -> Arc<ledger::Transaction> {
        Arc::new(ledger::Transaction {
            hash: [9; 32],
            ledger_version: 9,
            kind: ledger::Kind::Standard,
            ttl: None,
            contract_actions: vec![ledger::ContractAction {
                segment: 1,
                parts: vec![ledger::Part::Guaranteed],
                kind: ledger::ActionKind::Call,
                contract: [5; 32],
                entry_point: Some(entry_point.into()),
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
                data: b"Transfer".to_vec(),
            }]),
        })
    }

    fn transaction(details: Result<Arc<ledger::Transaction>, String>) -> Transaction {
        Transaction {
            extrinsic: 2,
            block_time: Some(1000),
            outcome: midnight::outcome::settle(None, Err("no events")),
            details,
            bytes: vec![1, 2, 3],
        }
    }

    /// One record of each Midnight kind, at the block of height `HEIGHT`.
    fn records() -> Vec<midnight::Record> {
        let read = transaction(Ok(details("go")));
        let event = read.contract_events().remove(0);

        vec![
            midnight::Record::Metadata(RuntimeMetadata {
                runtime_version: 1,
                bytes: vec![1],
            }),
            midnight::Record::RawBlock(RawBlock {
                runtime_version: 1,
                bytes: vec![1],
                events: vec![],
            }),
            midnight::Record::ParsedBlock(Block {
                header: Header {
                    height: HEIGHT,
                    hash: [1; 32],
                    parent_hash: [2; 32],
                    state_root: [3; 32],
                    extrinsics_root: [4; 32],
                    runtime_version: 1,
                },
                extrinsics: vec![],
                events: Ok(vec![]),
            }),
            midnight::Record::RawTransaction(RawTransaction {
                extrinsic: 2,
                block_time: Some(1000),
                bytes: vec![1, 2, 3],
                events: ExtrinsicEvents::Missing,
            }),
            midnight::Record::Transaction(read),
            midnight::Record::Transaction(transaction(Err("it is cut short".into()))),
            midnight::Record::ContractEvent(event),
        ]
    }

    #[test]
    fn each_midnight_record_shows_the_height_of_its_block() {
        for record in records() {
            let kind = format!("{record:?}");
            let log = line(record);

            assert_eq!(log.block_num, Some(HEIGHT), "{kind}");
            let shown = log.to_string();
            assert!(shown.contains(&format!("BLOCK:{HEIGHT}")), "{shown}");
        }
    }

    #[test]
    fn a_midnight_record_at_the_origin_shows_no_height() {
        let record = midnight::Record::RawTransaction(RawTransaction {
            extrinsic: 2,
            block_time: None,
            bytes: vec![],
            events: ExtrinsicEvents::Missing,
        });

        let log = LogLine::handle(&Point::Origin, &record.into(), None, &None);

        assert_eq!(log.block_num, None);
    }

    #[test]
    fn control_characters_from_the_node_are_shown_escaped() {
        // A transaction of a ledger version Oura does not read says why
        // with the tag its bytes start with, as the node sent them.
        let error = "Oura does not read this ledger version: \
                     midnight:transaction[\x1b[2J\x1b[31mv99\x07\r\n]";
        let unread = line(midnight::Record::Transaction(transaction(
            Err(error.into()),
        )));

        assert!(
            !unread.content.chars().any(char::is_control),
            "{:?}",
            unread.content
        );
        assert!(
            unread
                .content
                .contains(r"transaction[\u{1b}[2J\u{1b}[31mv99\u{7}\u{d}\u{a}]"),
            "{}",
            unread.content
        );

        // A record built by hand can hold any entry point.
        let read = transaction(Ok(details("go\x1b[2J")));
        let event = line(midnight::Record::ContractEvent(
            read.contract_events().remove(0),
        ));

        assert!(
            !event.content.chars().any(char::is_control),
            "{:?}",
            event.content
        );
        assert!(
            event.content.contains(r"entry point go\u{1b}[2J"),
            "{}",
            event.content
        );
    }

    #[test]
    fn a_contract_event_shows_its_type_name_call_and_transaction() {
        let read = transaction(Ok(details("go")));
        let log = line(midnight::Record::ContractEvent(
            read.contract_events().remove(0),
        ));

        assert_eq!(log.prefix, "EVENT");
        assert_eq!(
            log.content,
            format!(
                "misc, name Transfer, contract: {}, entry point go, transaction: {}",
                hex::encode([5; 32]),
                hex::encode([9; 32])
            )
        );
    }
}
