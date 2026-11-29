//! Reads raw Midnight blocks into parsed blocks: their header fields, the
//! call each extrinsic makes, and the runtime events the block recorded.
//!
//! A block's bytes can be read only with the metadata of the runtime that
//! built it. The source sends that metadata as its own record, ahead of the
//! first block that needs it. The filter keeps each runtime version's
//! metadata, reads each raw block with the metadata of the block's version,
//! and does not pass the metadata on. A block whose version's metadata has
//! not come stops the pipeline, and so does a block that cannot be read at
//! all. An extrinsic that cannot be read does not: it stays in its block
//! with why, so that the same block does not stop the pipeline after every
//! restart. Runtime events that cannot be read do not either: the block
//! comes without them, with why. Records of other kinds pass through
//! untouched.

use std::collections::HashMap;

use gasket::framework::*;
use serde::Deserialize;
use tracing::{error, info, warn};

use crate::framework::midnight::{Call, Extrinsic, Header, RawBlock, RuntimeMetadata};
use crate::framework::*;
use crate::midnight::{self as node, DecodeError, Metadata};

/// Reads a raw block at `point` with the metadata of its runtime version.
///
/// A block whose frame cannot be read is an error: bytes that are not a
/// block, a header that is not the block `point` names, or extrinsics that
/// cannot be told apart. An extrinsic the metadata cannot read stays in the
/// block, in its place, with why; a warning names it. So do runtime events
/// the metadata cannot read: the block comes without them, with why.
///
/// Every extrinsic records at least one runtime event, whether it went
/// through or failed. So no events for a block with extrinsics are not taken
/// for none: a node gives no value for a state that holds no events, and the
/// block comes without them, with why, as for events that cannot be read.
fn parse(point: &Point, raw: &RawBlock, metadata: &Metadata) -> Result<midnight::Block, String> {
    let block = node::Block::decode(&raw.bytes).map_err(|error| error.to_string())?;
    let header = block.header;
    let hash = header.hash();

    if let Point::Specific(height, id) = point {
        if header.number != *height || hash.as_slice() != id.as_slice() {
            return Err(format!(
                "its header is of the block at height {} ({}), not of the block its event \
                 names",
                header.number,
                hex::encode(hash),
            ));
        }
    }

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
                        height = point.index(),
                        hash = hex::encode(point.id()),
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
                height = point.index(),
                hash = hex::encode(point.id()),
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
            runtime_version: raw.runtime_version,
        },
        extrinsics,
        events,
    })
}

/// Names the block at `point`, for an error message.
fn block_name(point: &Point) -> String {
    match point {
        Point::Origin => "the genesis block".into(),
        point => format!(
            "the block at height {} ({})",
            point.index(),
            hex::encode(point.id())
        ),
    }
}

/// The metadata seen so far, by runtime version, and what the filter does
/// with each event.
#[derive(Default)]
struct Parser {
    metadata: HashMap<u32, Metadata>,
}

impl Parser {
    /// Takes one event and gives what to send on, if anything, or why the
    /// pipeline must stop.
    fn take(&mut self, event: ChainEvent) -> Result<Option<ChainEvent>, String> {
        let (point, record, undo) = match event {
            ChainEvent::Apply(point, record) => (point, record, false),
            ChainEvent::Undo(point, record) => (point, record, true),
            reset @ ChainEvent::Reset(_) => return Ok(Some(reset)),
        };

        let record = match record {
            Record::Midnight(midnight::Record::Metadata(metadata)) => {
                self.keep(metadata)?;
                return Ok(None);
            }
            Record::Midnight(midnight::Record::RawBlock(raw)) => {
                midnight::Record::ParsedBlock(self.parse(&point, &raw)?).into()
            }
            other => other,
        };

        Ok(Some(match undo {
            false => ChainEvent::Apply(point, record),
            true => ChainEvent::Undo(point, record),
        }))
    }

    fn keep(&mut self, metadata: RuntimeMetadata) -> Result<(), String> {
        let version = metadata.runtime_version;

        if self.metadata.contains_key(&version) {
            return Ok(());
        }

        let read = Metadata::decode(&metadata.bytes).map_err(|error| {
            format!("cannot read the metadata of runtime version {version}: {error}")
        })?;

        info!(version, "read the metadata of a Midnight runtime version");
        self.metadata.insert(version, read);

        Ok(())
    }

    fn parse(&self, point: &Point, raw: &RawBlock) -> Result<midnight::Block, String> {
        let version = raw.runtime_version;

        let metadata = self.metadata.get(&version).ok_or_else(|| {
            format!(
                "{} was built by runtime version {version}, but no metadata for that version \
                 came before it. The JsonRpc source sends it ahead of the first block that \
                 needs it: a filter before ParseBlock may have dropped it",
                block_name(point),
            )
        })?;

        parse(point, raw, metadata)
            .map_err(|error| format!("cannot read {}: {error}", block_name(point)))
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
            .take(unit.clone())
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

    fn raw_block(version: u32) -> Record {
        midnight::Record::RawBlock(RawBlock {
            runtime_version: version,
            bytes: vec![],
            events: vec![0],
        })
        .into()
    }

    #[test]
    fn a_block_without_its_metadata_names_the_block_and_its_version() {
        let point = Point::Specific(3379902, vec![0xab; 32]);

        let error = Parser::default()
            .take(ChainEvent::Apply(point, raw_block(2001100)))
            .unwrap_err();

        assert!(error.contains("height 3379902"), "{error}");
        assert!(error.contains(&"ab".repeat(32)), "{error}");
        assert!(error.contains("runtime version 2001100"), "{error}");
        assert!(error.contains("no metadata"), "{error}");
    }

    #[test]
    fn metadata_that_cannot_be_read_names_its_version() {
        let metadata = midnight::Record::Metadata(RuntimeMetadata {
            runtime_version: 7,
            bytes: b"not metadata".to_vec(),
        });

        let error = Parser::default()
            .take(ChainEvent::Apply(Point::Origin, metadata.into()))
            .unwrap_err();

        assert!(error.contains("runtime version 7"), "{error}");
    }
}
