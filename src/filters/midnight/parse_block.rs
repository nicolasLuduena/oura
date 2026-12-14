//! Reads raw Midnight blocks into parsed blocks: their header fields, the
//! call each extrinsic makes, and the runtime events the block recorded.
//!
//! A block's bytes can be read only with the metadata of the runtime that
//! built it. The runtime version in the block header's `MNSV` digest is
//! checked against the runtime version on the raw block record; if both are
//! there and disagree, the block is refused rather than read with the wrong
//! metadata. When the header has no `MNSV` digest, the record's version is
//! used. The source sends that metadata as its own record, ahead of the first
//! block that needs it. The filter keeps the metadata of up to
//! [`METADATA_CACHE_CAPACITY`] runtime versions, evicting the least recently
//! used, reads each raw block with the metadata of the block's version, and
//! does not pass the metadata on. A second metadata record for a version
//! already kept is silently ignored and its bytes are not read again.
//!
//! A block whose version's metadata has not come stops the pipeline, and so
//! does metadata that cannot be read, a block that cannot be read at all, a
//! header that does not match the event's point (including a non-genesis
//! block at [`Point::Origin`]), and a header runtime version that disagrees
//! with the raw block record. An extrinsic that cannot be read does not stop
//! the pipeline: it stays in its block, in its place, with why, so that the
//! same block does not stop the pipeline after every restart.
//!
//! Runtime events are read with the metadata as one list. If any event
//! cannot be read, the filter does not stop: the block comes without its
//! runtime events and with why, and readable events in that list are not
//! kept on their own. The same happens when a block with extrinsics has an
//! empty runtime event list: every extrinsic records at least one event, and
//! a node gives no value for a state that holds no events, so an empty list
//! there is not taken for none.
//!
//! On [`ChainEvent::Reset`] the kept metadata is cleared. An
//! [`ChainEvent::Undo`] of a metadata record is consumed without reading or
//! changing the kept metadata; an undo of a raw block is parsed as an apply
//! and sent on as an undo. Records of other kinds pass through untouched.
//!
//! The parsed header carries only the fields in [`Header`]: the other digest
//! logs of the block header are intentionally not included in the record.

use std::collections::HashMap;

use gasket::framework::*;
use serde::Deserialize;
use tracing::{error, info, warn};

use crate::framework::midnight::{Call, Extrinsic, Header, RawBlock, RuntimeMetadata};
use crate::framework::*;
use crate::midnight::{self as node, DecodeError, Metadata};

/// How many runtime versions' metadata the filter keeps. A stream of blocks
/// naming distinct node-supplied versions cannot make it hold more than this
/// many.
const METADATA_CACHE_CAPACITY: usize = 8;

/// The metadata kept for one runtime version, and when it was last used.
struct KeptMetadata {
    metadata: Metadata,
    last_used: u64,
}

/// The metadata seen so far, by runtime version, and what the filter does
/// with each event.
#[derive(Default)]
struct Parser {
    metadata: HashMap<u32, KeptMetadata>,
    uses: u64,
}

impl Parser {
    /// Takes one event and gives what to send on, if anything, or why the
    /// pipeline must stop.
    fn take(&mut self, event: &ChainEvent) -> Result<Option<ChainEvent>, String> {
        match event {
            ChainEvent::Reset(_) => {
                self.metadata.clear();
                Ok(Some(event.clone()))
            }
            ChainEvent::Apply(point, record) => self.take_record(point, record, false),
            ChainEvent::Undo(point, record) => self.take_record(point, record, true),
        }
    }

    fn take_record(
        &mut self,
        point: &Point,
        record: &Record,
        undo: bool,
    ) -> Result<Option<ChainEvent>, String> {
        let record = match record {
            Record::Midnight(midnight::Record::Metadata(metadata)) => {
                if undo {
                    // A rollback neither reads nor forgets metadata: what is
                    // kept is per runtime version, not chain state.
                    return Ok(None);
                }
                self.keep(metadata)?;
                return Ok(None);
            }
            Record::Midnight(midnight::Record::RawBlock(raw)) => {
                midnight::Record::ParsedBlock(self.parse(point, raw)?).into()
            }
            other => other.clone(),
        };

        Ok(Some(if undo {
            ChainEvent::Undo(point.clone(), record)
        } else {
            ChainEvent::Apply(point.clone(), record)
        }))
    }

    fn keep(&mut self, metadata: &RuntimeMetadata) -> Result<(), String> {
        let version = metadata.runtime_version;

        if self.metadata.contains_key(&version) {
            return Ok(());
        }

        let read = Metadata::decode(&metadata.bytes).map_err(|error| {
            format!("cannot read the metadata of runtime version {version}: {error}")
        })?;

        info!(version, "read the metadata of a Midnight runtime version");

        if self.metadata.len() >= METADATA_CACHE_CAPACITY {
            if let Some((version, _)) = self.metadata.iter().min_by_key(|(_, kept)| kept.last_used)
            {
                let evicted = *version;
                self.metadata.remove(&evicted);
            }
        }

        self.uses += 1;
        self.metadata.insert(
            version,
            KeptMetadata {
                metadata: read,
                last_used: self.uses,
            },
        );

        Ok(())
    }

    fn metadata_for(&mut self, version: u32) -> Option<&Metadata> {
        self.uses += 1;
        let last_used = self.uses;
        let kept = self.metadata.get_mut(&version)?;
        kept.last_used = last_used;

        Some(&kept.metadata)
    }

    fn parse(&mut self, point: &Point, raw: &RawBlock) -> Result<midnight::Block, String> {
        let block = node::Block::decode(&raw.bytes)
            .map_err(|error| format!("cannot read {}: {error}", block_name(point)))?;
        let header = block.header;
        let hash = header.hash();

        check_point(point, &header, &hash)
            .map_err(|error| format!("cannot read {}: {error}", block_name(point)))?;

        let header_version = header.runtime_version();
        if let Some(version) = header_version {
            if version != raw.runtime_version {
                return Err(format!(
                    "cannot read {}: its header says it was built by runtime version {version}, \
                     but its raw block record says {}; cannot choose metadata",
                    block_name(point),
                    raw.runtime_version
                ));
            }
        }
        let version = header_version.unwrap_or(raw.runtime_version);

        let metadata = self.metadata_for(version).ok_or_else(|| {
            format!(
                "{} was built by runtime version {version}, but no metadata for that version \
                 came before it. The Midnight source sends it ahead of the first block that \
                 needs it: a filter before MidnightParseBlock may have dropped it",
                block_name(point),
            )
        })?;

        let (point_height, point_hash) = point_parts(point);
        let extrinsic_count = block.extrinsics.len();

        let extrinsics = block
            .extrinsics
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| {
                let call = metadata
                    .extrinsic(&bytes)
                    .map(|read| Call {
                        pallet: read.call.pallet,
                        name: read.call.name,
                        args: read.call.args,
                        signed: read.signed,
                    })
                    .map_err(|DecodeError(error)| {
                        warn!(
                            height = point_height,
                            hash = %point_hash,
                            index,
                            %error,
                            "cannot read an extrinsic of a Midnight block, sending it with the error"
                        );
                        error
                    });

                Extrinsic {
                    index: index as u32,
                    call,
                    bytes,
                }
            })
            .collect();

        let events = metadata
            .events(&raw.events)
            .and_then(|events| match (events.is_empty(), extrinsic_count) {
                (true, count @ 1..) => Err(DecodeError(format!(
                    "the node gave no runtime events for a block with {count} extrinsics"
                ))),
                _ => Ok(events),
            })
            .map_err(|DecodeError(error)| {
                warn!(
                    height = point_height,
                    hash = %point_hash,
                    %error,
                    "no readable runtime events for a Midnight block, sending it with the error"
                );
                error
            });

        Ok(midnight::Block {
            header: Header {
                height: header.number,
                hash,
                parent_hash: header.parent_hash,
                state_root: header.state_root,
                extrinsics_root: header.extrinsics_root,
                runtime_version: version,
            },
            extrinsics,
            events,
        })
    }
}

/// Checks that the block header is the block `point` names. `Point::Origin`
/// names the genesis block, which is at height 0.
fn check_point(point: &Point, header: &node::Header, hash: &[u8; 32]) -> Result<(), String> {
    let matches = match point {
        Point::Origin => header.number == 0,
        Point::Specific(height, id) => header.number == *height && hash.as_slice() == id.as_slice(),
    };

    if matches {
        Ok(())
    } else {
        Err(format!(
            "its header is of the block at height {} ({}), not of the block its event names",
            header.number,
            hex::encode(hash),
        ))
    }
}

/// The height and hash of `point`, for logs.
fn point_parts(point: &Point) -> (u64, String) {
    match point {
        Point::Origin => (0, "origin".into()),
        Point::Specific(height, hash) => (*height, hex::encode(hash)),
    }
}

/// Names the block at `point`, for an error message.
fn block_name(point: &Point) -> String {
    match point {
        Point::Origin => "the genesis block".into(),
        Point::Specific(height, hash) => {
            format!("the block at height {height} ({})", hex::encode(hash))
        }
    }
}

#[derive(Stage)]
#[stage(name = "filter-parse-block", unit = "ChainEvent", worker = "Worker")]
pub struct Stage {
    pub input: FilterInputPort,
    pub output: FilterOutputPort,

    /// The metadata seen so far. It lives in the stage, not the worker, so
    /// that a worker started again keeps it.
    parser: Parser,

    #[metric]
    ops_count: gasket::metrics::Counter,
}

pub struct Worker;

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(_: &Stage) -> Result<Self, WorkerError> {
        Ok(Self)
    }

    async fn schedule(
        &mut self,
        stage: &mut Stage,
    ) -> Result<WorkSchedule<ChainEvent>, WorkerError> {
        let msg = stage.input.recv().await.or_panic()?;
        Ok(WorkSchedule::Unit(msg.payload))
    }

    async fn execute(&mut self, unit: &ChainEvent, stage: &mut Stage) -> Result<(), WorkerError> {
        let out = stage
            .parser
            .take(unit)
            .inspect_err(|reason| error!("{reason}"))
            .or_panic()?;

        if let Some(event) = out {
            stage.output.send(event.into()).await.or_panic()?;
        }

        stage.ops_count.inc(1);

        Ok(())
    }
}

#[derive(Default, Deserialize)]
pub struct Config {}

impl Config {
    pub fn bootstrapper(self, _ctx: &Context) -> Result<Stage, Error> {
        Ok(Stage {
            input: Default::default(),
            output: Default::default(),
            parser: Parser::default(),
            ops_count: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VERSION: u32 = 2001100;

    fn metadata_bytes() -> Vec<u8> {
        let hex = include_str!("../../../tests/midnight/preprod_metadata.hex");
        hex::decode(hex.trim().trim_start_matches("0x")).unwrap()
    }

    fn metadata_record(version: u32) -> RuntimeMetadata {
        RuntimeMetadata {
            runtime_version: version,
            bytes: metadata_bytes(),
        }
    }

    /// A consensus log of the `MNSV` engine with `version`.
    fn mnsv(version: u32) -> Vec<u8> {
        let mut log = vec![0x04];
        log.extend_from_slice(b"MNSV");
        log.push(4 << 2);
        log.extend_from_slice(&version.to_le_bytes());
        log
    }

    /// A block of `number`, with no extrinsics, whose header names
    /// `header_version` in its `MNSV` digest (when given) and whose raw block
    /// record says `record_version`.
    fn block_record(
        number: u64,
        header_version: Option<u32>,
        record_version: u32,
    ) -> (Point, Record) {
        let block = node::Block {
            header: node::Header {
                parent_hash: [0x11; 32],
                number,
                state_root: [0x22; 32],
                extrinsics_root: [0x33; 32],
                digest: header_version.map(mnsv).into_iter().collect(),
            },
            extrinsics: vec![],
        };
        let hash = block.hash();
        let point = Point::Specific(number, hash.to_vec());
        let record = midnight::Record::RawBlock(RawBlock {
            runtime_version: record_version,
            bytes: block.encode(),
            events: vec![0x00],
        })
        .into();

        (point, record)
    }

    #[test]
    fn a_block_without_its_metadata_names_the_block_and_its_version() {
        let (point, block) = block_record(3379902, Some(VERSION), VERSION);
        let event = ChainEvent::Apply(point.clone(), block);

        let error = Parser::default().take(&event).unwrap_err();

        assert!(error.contains("height 3379902"), "{error}");
        assert!(error.contains(&hex::encode(point.id())), "{error}");
        assert!(error.contains("runtime version 2001100"), "{error}");
        assert!(error.contains("no metadata"), "{error}");
    }

    #[test]
    fn metadata_that_cannot_be_read_names_its_version() {
        let metadata = midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: 7,
            bytes: b"not metadata".to_vec(),
        });
        let event = ChainEvent::Apply(Point::Origin, metadata.into());

        let error = Parser::default().take(&event).unwrap_err();

        assert!(error.contains("runtime version 7"), "{error}");
    }

    #[test]
    fn a_block_whose_header_and_record_agree_on_its_runtime_version_parses() {
        let mut parser = Parser::default();
        parser.keep(&metadata_record(VERSION)).unwrap();
        let (point, block) = block_record(7, Some(VERSION), VERSION);
        let event = ChainEvent::Apply(point, block);

        let out = parser.take(&event).unwrap().unwrap();

        match out {
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ParsedBlock(block))) => {
                assert_eq!(block.header.height, 7);
                assert_eq!(block.header.runtime_version, VERSION);
            }
            other => panic!("expected a parsed Midnight block, got {other:?}"),
        }
    }

    #[test]
    fn a_block_without_an_mnsv_digest_uses_the_record_version() {
        let mut parser = Parser::default();
        parser.keep(&metadata_record(VERSION)).unwrap();
        let (point, block) = block_record(7, None, VERSION);
        let event = ChainEvent::Apply(point, block);

        let out = parser.take(&event).unwrap().unwrap();

        match out {
            ChainEvent::Apply(_, Record::Midnight(midnight::Record::ParsedBlock(block))) => {
                assert_eq!(block.header.runtime_version, VERSION);
            }
            other => panic!("expected a parsed Midnight block, got {other:?}"),
        }
    }

    #[test]
    fn a_block_whose_header_and_record_disagree_on_its_runtime_version_is_refused() {
        let mut parser = Parser::default();
        parser.keep(&metadata_record(VERSION)).unwrap();
        let (point, block) = block_record(7, Some(VERSION), VERSION - 1);
        let event = ChainEvent::Apply(point, block);

        let error = parser.take(&event).unwrap_err();

        assert!(error.contains("header"), "{error}");
        assert!(error.contains("runtime version 2001100"), "{error}");
        assert!(error.contains("record says 2001099"), "{error}");
    }

    #[test]
    fn the_metadata_cache_is_bounded_and_evicts_the_least_recently_used() {
        let mut parser = Parser::default();
        let bytes = metadata_bytes();

        for version in 1..=METADATA_CACHE_CAPACITY as u32 {
            parser
                .keep(&RuntimeMetadata {
                    runtime_version: version,
                    bytes: bytes.clone(),
                })
                .unwrap();
        }
        assert_eq!(parser.metadata.len(), METADATA_CACHE_CAPACITY);

        // Using the oldest version makes the next one the eviction target.
        assert!(parser.metadata_for(1).is_some());
        parser
            .keep(&RuntimeMetadata {
                runtime_version: METADATA_CACHE_CAPACITY as u32 + 1,
                bytes,
            })
            .unwrap();

        assert_eq!(parser.metadata.len(), METADATA_CACHE_CAPACITY);
        assert!(parser.metadata.contains_key(&1));
        assert!(!parser.metadata.contains_key(&2));
        assert!(parser
            .metadata
            .contains_key(&(METADATA_CACHE_CAPACITY as u32 + 1)));
    }

    #[test]
    fn resetting_the_chain_clears_the_kept_metadata() {
        let mut parser = Parser::default();
        parser.keep(&metadata_record(VERSION)).unwrap();
        assert_eq!(parser.metadata.len(), 1);

        let reset = ChainEvent::Reset(Point::Origin);
        let out = parser.take(&reset).unwrap().unwrap();
        assert!(matches!(out, ChainEvent::Reset(_)));
        assert!(parser.metadata.is_empty());

        let (point, block) = block_record(3379902, Some(VERSION), VERSION);
        let event = ChainEvent::Apply(point, block);
        let error = parser.take(&event).unwrap_err();
        assert!(error.contains("no metadata"), "{error}");
    }

    #[test]
    fn undoing_a_metadata_record_neither_reads_nor_keeps_it() {
        let mut parser = Parser::default();
        let metadata = midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: VERSION,
            bytes: b"not metadata".to_vec(),
        });
        let undo = ChainEvent::Undo(Point::Origin, metadata.into());

        assert!(parser.take(&undo).unwrap().is_none());
        assert!(parser.metadata.is_empty());

        let (point, block) = block_record(3379902, Some(VERSION), VERSION);
        let event = ChainEvent::Apply(point, block);
        let error = parser.take(&event).unwrap_err();
        assert!(error.contains("no metadata"), "{error}");
    }
}
