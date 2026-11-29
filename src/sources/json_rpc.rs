//! Follows a Midnight node through its JSON-RPC API.
//!
//! The source subscribes to the node's new heads and sends each block down
//! the pipeline as a raw block, in block order. It starts where `[intersect]`
//! says: at the node's current head, at the genesis block, or right after a
//! given block.

use gasket::framework::*;
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::framework::*;
use crate::midnight::{Block, BlockRef, Client, Error as NodeError, Hash, Header};

/// Where the next block sent comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// The node's head, when it announces one.
    Tip,
    /// The genesis block, at height 0.
    Origin,
    /// The block right after this one.
    After(BlockRef),
}

/// Where the start position was read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartFrom {
    /// The newest block the cursor saved.
    SavedCursor,
    /// `[intersect]`, since the cursor saved no block.
    Intersect,
}

#[derive(Stage)]
#[stage(name = "source", unit = "Header", worker = "Worker")]
pub struct Stage {
    config: Config,

    /// Where the source starts.
    start: Position,

    /// Where `start` was read from.
    start_from: StartFrom,

    /// Where the next block sent comes from. It moves past each block sent.
    /// It lives in the stage, not the worker, so that a worker started again
    /// after a lost connection carries on from it and sends the blocks it
    /// missed.
    position: Position,

    pub output: SourceOutputPort,

    #[metric]
    ops_count: gasket::metrics::Counter,

    #[metric]
    current_height: gasket::metrics::Gauge,
}

/// The most blocks the source finds through their parents, from a head back
/// to the last block sent. Further behind the head, it reads blocks forward by
/// height, this many at a time, until it is that close.
const MAX_GAP: u64 = 50;

impl Stage {
    /// Sends `block` down the pipeline and moves past it. It must follow the
    /// block sent before it.
    async fn send(&mut self, block: Block) -> Result<(), WorkerError> {
        if let Position::After(last) = &self.position {
            check_same_fork(last, &block).or_panic()?;
        }

        let sent = block.header.block_ref();
        let point = Point::Specific(sent.height, sent.hash.to_vec());
        let record = midnight::Record::RawBlock(block.encode());

        self.output
            .send(ChainEvent::apply(point, record))
            .await
            .or_panic()?;

        self.position = Position::After(sent);
        self.ops_count.inc(1);
        self.current_height.set(sent.height as i64);

        Ok(())
    }
}

pub struct Worker {
    client: Client,

    /// A head the source has not reached yet, because it was too far ahead
    /// to reach in one step. It is taken again before any new head.
    unreached: Option<Header>,
}

impl Worker {
    /// The blocks from height `first` up to `head`, oldest first. The node
    /// may announce a head several blocks past the last one sent, so the
    /// blocks in between are found through each block's parent.
    ///
    /// Each parent must be one block lower than its child, so the walk takes
    /// at most one block per height between `first` and the head.
    async fn blocks_up_to(&mut self, first: u64, head: &Header) -> Result<Vec<Block>, NodeError> {
        let mut blocks = vec![];
        let mut block = self.client.block(&head.hash()).await?;

        while block.header.number > first {
            let parent = self.client.block(&block.header.parent_hash).await?;
            let parent_ref = parent.header.block_ref();

            if !block.header.follows(&parent_ref) {
                return Err(NodeError::Shape(format!(
                    "block {} at height {} has as parent block {} at height {}, \
                     which is not one block lower",
                    hex::encode(block.hash()),
                    block.header.number,
                    hex::encode(parent_ref.hash),
                    parent_ref.height,
                )));
            }

            blocks.push(std::mem::replace(&mut block, parent));
        }

        blocks.push(block);
        blocks.reverse();

        Ok(blocks)
    }

    /// Sends the [`MAX_GAP`] blocks from height `first`, read forward by
    /// height. Each one is sent as soon as it is read, and must follow the
    /// block sent before it.
    async fn catch_up(&mut self, first: u64, stage: &mut Stage) -> Result<(), WorkerError> {
        for height in first..first + MAX_GAP {
            let block = self
                .client
                .block_at(height)
                .await
                .inspect_err(|error| warn!(%error, "cannot read a block from the Midnight node"))
                .map_err(on_node_error)?;

            stage.send(block).await?;
        }

        Ok(())
    }
}

/// What the stage does about an error from the node while it follows it.
///
/// A lost connection is made again, from a fresh start of the worker. An
/// answer the source cannot use, such as a block the node does not have or
/// one that does not hash to the hash asked for, is asked for again on the
/// same connection, as often as the retry policy allows, and then stops the
/// pipeline. Asking again starts from the last block sent, which lives in the
/// stage, so no block is skipped or sent twice.
fn on_node_error(error: NodeError) -> WorkerError {
    match error {
        NodeError::Connection(_) => WorkerError::Restart,
        NodeError::Rejected { .. } | NodeError::Shape(_) => WorkerError::Retry,
    }
}

/// Checks that `next`, the block about to be sent, is the child of `last`,
/// the last block sent.
///
/// It is not when the node switched to another fork. This source does not
/// follow rollbacks yet, so it refuses to send blocks that would splice two
/// forks into a chain that never existed.
fn check_same_fork(last: &BlockRef, next: &Block) -> Result<(), String> {
    if next.header.follows(last) {
        return Ok(());
    }

    Err(format!(
        "the node changed fork: block {} at height {} does not follow block {} at height {}, \
         the last one sent. The JsonRpc source does not follow rollbacks yet, so it stops here",
        hex::encode(next.hash()),
        next.header.number,
        hex::encode(last.hash),
        last.height,
    ))
}

/// Checks that `node`, the hash of the node's block at the start height, is
/// the hash of `start`, the block the source starts after, which was read
/// from `from`.
fn check_start(start: &BlockRef, from: StartFrom, node: &Hash) -> Result<(), String> {
    if *node == start.hash {
        return Ok(());
    }

    let BlockRef { height, hash } = start;

    let (given, advice) = match from {
        StartFrom::SavedCursor => (
            "the newest block the saved cursor holds",
            "The cursor holds a block the node does not have: remove or fix the cursor to start \
             from [intersect]",
        ),
        StartFrom::Intersect => (
            "set in [intersect]",
            "The start block must be a block of the node's chain",
        ),
    };

    Err(format!(
        "the JsonRpc source starts after block {} at height {height}, {given}, but the node's \
         block at height {height} is {}. {advice}",
        hex::encode(hash),
        hex::encode(node),
    ))
}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(stage: &Stage) -> Result<Self, WorkerError> {
        let url = &stage.config.url;

        let mut client = Client::connect(url)
            .await
            .inspect_err(|error| warn!(%error, %url, "cannot connect to the Midnight node"))
            .or_retry()?;

        // Until a block is sent, the node must have the start block. Once
        // one is sent, the position has moved past it.
        let nothing_sent = stage.position == stage.start;

        if let (Position::After(start), true) = (stage.start, nothing_sent) {
            let height = start.height;

            let node = client
                .block_hash(height)
                .await
                .inspect_err(|error| warn!(%error, "cannot ask the Midnight node for a block"))
                .or_retry()?;

            let Some(node) = node else {
                warn!(
                    height,
                    "the Midnight node has no block at the start height yet; is it still syncing?"
                );

                return Err(WorkerError::Retry);
            };

            check_start(&start, stage.start_from, &node).or_panic()?;
        }

        client
            .subscribe_new_heads()
            .await
            .inspect_err(|error| warn!(%error, "cannot follow the Midnight node's new heads"))
            .or_retry()?;

        match stage.position {
            Position::Tip => info!(%url, "following the Midnight node from its current head"),
            Position::Origin => info!(%url, "following the Midnight node from its genesis block"),
            Position::After(BlockRef { height, hash }) => info!(
                %url,
                height,
                hash = hex::encode(hash),
                "following the Midnight node after a block"
            ),
        }

        Ok(Self {
            client,
            unreached: None,
        })
    }

    async fn schedule(&mut self, _: &mut Stage) -> Result<WorkSchedule<Header>, WorkerError> {
        if let Some(head) = self.unreached.take() {
            return Ok(WorkSchedule::Unit(head));
        }

        let head = self
            .client
            .next_head()
            .await
            .inspect_err(|error| warn!(%error, "cannot read a new head from the Midnight node"))
            .map_err(on_node_error)?;

        Ok(WorkSchedule::Unit(head))
    }

    async fn execute(&mut self, head: &Header, stage: &mut Stage) -> Result<(), WorkerError> {
        let first = match stage.position {
            Position::Tip => head.number,
            Position::Origin => 0,
            Position::After(last) if head.number <= last.height => {
                if head.block_ref() == last {
                    debug!(
                        height = last.height,
                        "the node announced the last block sent again"
                    );
                } else {
                    warn!(
                        head = head.number,
                        hash = hex::encode(head.hash()),
                        last = last.height,
                        "the node's head is not past the last block sent, skipping it; \
                         the next head must follow the last block sent"
                    );
                }

                return Ok(());
            }
            Position::After(last) => last.height + 1,
        };

        if head.number.saturating_sub(first) >= MAX_GAP {
            self.catch_up(first, stage).await?;
            self.unreached = Some(head.clone());

            return Ok(());
        }

        let blocks = self
            .blocks_up_to(first, head)
            .await
            .inspect_err(|error| warn!(%error, "cannot read a block from the Midnight node"))
            .map_err(on_node_error)?;

        for block in blocks {
            stage.send(block).await?;
        }

        Ok(())
    }
}

#[derive(Deserialize)]
pub struct Config {
    /// The node's WebSocket URL, such as `ws://localhost:9944`.
    pub url: String,
}

/// A block given in `[intersect]` by its height and its hash in hex.
fn configured(height: u64, hash: &str) -> Result<BlockRef, Error> {
    let hash = crate::midnight::parse_hash(hash).ok_or_else(|| {
        Error::config(format!(
            "`{hash}` is not a Midnight block hash: expected 32 bytes in hex"
        ))
    })?;

    Ok(BlockRef { height, hash })
}

/// A saved point as a Midnight block's height and hash.
fn saved_block(point: &Point) -> Result<Position, Error> {
    match point {
        Point::Origin => Ok(Position::Origin),
        Point::Specific(height, id) => {
            let hash = id.as_slice().try_into().map_err(|_| {
                Error::config(format!(
                    "the saved cursor holds {point:?}, which is not a Midnight block: \
                     its hash is not 32 bytes"
                ))
            })?;

            Ok(Position::After(BlockRef {
                height: *height,
                hash,
            }))
        }
    }
}

/// The newest of several start points: the one with the greatest height.
fn newest(points: Vec<Position>) -> Option<Position> {
    points.into_iter().max_by_key(|position| match position {
        Position::After(block) => Some(block.height),
        _ => None,
    })
}

/// Where the source starts: after the newest point the cursor saved, or
/// where `[intersect]` says when the cursor saved none.
fn start(ctx: &Context) -> Result<(Position, StartFrom), Error> {
    let saved = ctx.breadcrumbs.points();
    let saved = saved.iter().map(saved_block).collect::<Result<_, _>>()?;

    if let Some(position) = newest(saved) {
        return Ok((position, StartFrom::SavedCursor));
    }

    let position = match &ctx.intersect {
        IntersectConfig::Tip => Position::Tip,
        IntersectConfig::Origin => Position::Origin,
        IntersectConfig::Point(height, hash) => Position::After(configured(*height, hash)?),
        IntersectConfig::Breadcrumbs(points) => {
            let points = points
                .iter()
                .map(|(height, hash)| Ok(Position::After(configured(*height, hash)?)))
                .collect::<Result<_, Error>>()?;

            newest(points).ok_or_else(|| {
                Error::config("[intersect] type = \"Breadcrumbs\" needs at least one point")
            })?
        }
    };

    Ok((position, StartFrom::Intersect))
}

impl Config {
    pub fn bootstrapper(self, ctx: &Context) -> Result<Stage, Error> {
        let (start, start_from) = start(ctx)?;

        let stage = Stage {
            config: self,
            start,
            start_from,
            position: start,
            output: Default::default(),
            ops_count: Default::default(),
            current_height: Default::default(),
        };

        Ok(stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIVEN: BlockRef = BlockRef {
        height: 3379900,
        hash: [0xab; 32],
    };

    #[test]
    fn a_start_block_the_node_does_not_have_is_named_with_the_node_s_block() {
        let error = check_start(&GIVEN, StartFrom::Intersect, &[0xcd; 32]).unwrap_err();

        assert!(error.contains("height 3379900"), "{error}");
        assert!(error.contains(&"ab".repeat(32)), "{error}");
        assert!(error.contains(&"cd".repeat(32)), "{error}");
    }

    #[test]
    fn a_start_block_from_intersect_is_said_to_come_from_intersect() {
        let error = check_start(&GIVEN, StartFrom::Intersect, &[0xcd; 32]).unwrap_err();

        assert!(error.contains("set in [intersect]"), "{error}");
        assert!(!error.contains("cursor"), "{error}");
    }

    #[test]
    fn a_start_block_from_the_saved_cursor_says_how_to_start_from_intersect() {
        let error = check_start(&GIVEN, StartFrom::SavedCursor, &[0xcd; 32]).unwrap_err();

        assert!(error.contains("saved cursor"), "{error}");
        assert!(
            error.contains("remove or fix the cursor to start from [intersect]"),
            "{error}"
        );
    }

    #[test]
    fn the_start_block_the_node_has_passes() {
        assert!(check_start(&GIVEN, StartFrom::SavedCursor, &[0xab; 32]).is_ok());
    }
}
