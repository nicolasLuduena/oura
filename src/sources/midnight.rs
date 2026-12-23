//! Follows a Midnight node through its JSON-RPC API.
//!
//! On each connection, before anything else, the source checks that the node
//! is on the network `[source] network` names, by the hash of its genesis
//! block, and stops at once when it is not.
//!
//! The source subscribes to the node's new heads and sends each block down
//! the pipeline as a raw block, in block order. It starts where `[intersect]`
//! says: at the node's current head, at the genesis block, or right after a
//! given block. When the node changes to another fork, the source sends a
//! reset to the last block both forks share, then the new fork's blocks. That
//! block is one it sent: a fork that leaves every block it remembers joins
//! the chain below them, where the source has nothing to reset to, so it
//! stops rather than skip the blocks in between.
//!
//! A raw block can be read only with the metadata of the runtime version that
//! built it, and only the source talks to the node. So each raw block carries
//! its runtime version, and its runtime events, which are in the chain's
//! state rather than in the block, and the source sends the metadata as its
//! own record, at the point of the block before, ahead of the first block
//! that needs it: the first block sent, the first block of each new version,
//! and the first block after a reset. The source fetches each version's
//! metadata once and keeps the most recent versions, within fixed bounds.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use gasket::framework::*;
use serde::Deserialize;
use tracing::{debug, error, info, warn};

use crate::framework::*;
use crate::midnight::{
    self as node, Block, BlockRef, Client, Error as NodeError, Found, Hash, Header, Network, Place,
    RejoinError, StartOnNode, Trail, WrongNetwork,
};

/// Where the source starts.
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
    /// The blocks the cursor saved.
    SavedCursor,
    /// `[intersect]`, since the cursor saved no block.
    Intersect,
}

#[derive(Stage)]
#[stage(name = "source", unit = "Header", worker = "Worker")]
pub struct Stage {
    config: Config,

    /// The network `[source] network` names, which the node must be on.
    network: Network,

    /// Where the source starts: the highest of the start blocks, when there
    /// are several.
    start: Position,

    /// Where `start` was read from.
    start_from: StartFrom,

    /// The newest blocks sent, to find where a fork leaves them. Before
    /// anything is sent, it holds the blocks the source may start after.
    /// It lives in the stage, not the worker, so that a worker started again
    /// after a lost connection carries on from the last block sent and sends
    /// the blocks it missed.
    trail: Trail,

    /// Whether the source has sent anything yet.
    sent_any: bool,

    /// How many heads in a row the source could not place, below the last
    /// block it sent. A head it can place clears it.
    skipped_heads: usize,

    /// How many reconnects in a row the source has made since it last sent a
    /// block. It lives in the stage so that a worker started again, as gasket
    /// does after a lost connection, waits longer than the first time instead
    /// of starting the backoff over.
    reconnects: AtomicUsize,

    /// Whether a worker is connected. A worker started again after a lost
    /// connection sees this and counts the reconnect before waiting.
    connected: AtomicBool,

    /// The metadata of the runtime versions fetched most recently.
    metadata: MetadataCache,

    /// The runtime version whose metadata was sent last, since the start or
    /// the last reset. A block of another version needs its metadata sent
    /// first.
    metadata_sent: Option<u32>,

    pub output: SourceOutputPort,

    #[metric]
    ops_count: gasket::metrics::Counter,

    #[metric]
    rollback_count: gasket::metrics::Counter,

    #[metric]
    current_height: gasket::metrics::Gauge,
}

/// The most blocks the source finds through their parents, from a head back
/// to the last block sent. Further behind the head, it reads blocks forward by
/// height, this many at a time, until it is that close.
const MAX_GAP: u64 = 50;

/// The most blocks read together while catching up below the finalized head.
const CATCH_UP_WINDOW: usize = 20;

/// The most block and event bytes held for one catch-up window.
const MAX_CATCH_UP_BYTES: usize = 8 * 1024 * 1024;

/// How many heads in a row the source skips, because they are below the last
/// block it sent and it remembers none at their height, before it stops. A
/// node that keeps announcing such heads is on a chain shorter than the one
/// the sink follows, as after a devnet is wiped, and waiting longer leaves the
/// sink on blocks the node no longer has.
const MAX_SKIPPED_HEADS: usize = 10;

/// How many of the blocks it sent the source remembers. A fork that leaves
/// all of them stops the source: the block it joins after was never sent, so
/// resetting the sink to it would drop the new chain's blocks between the
/// real fork point and it.
pub const REMEMBERED_BLOCKS: usize = 100;

/// The most runtime versions whose metadata the source keeps.
const MAX_CACHED_METADATA_VERSIONS: usize = 4;

/// The most bytes of runtime metadata the source keeps.
const MAX_CACHED_METADATA_BYTES: usize = 1024 * 1024;

/// The runtime metadata of recent versions, least recently used first.
#[derive(Default)]
struct MetadataCache {
    entries: HashMap<u32, Vec<u8>>,
    order: VecDeque<u32>,
    bytes: usize,
}

impl MetadataCache {
    /// The metadata of `version`, if kept, taking it as just used.
    fn get(&mut self, version: u32) -> Option<&[u8]> {
        self.entries.get(&version)?;

        if let Some(index) = self.order.iter().position(|&held| held == version) {
            self.order.remove(index);
        }
        self.order.push_back(version);

        self.entries.get(&version).map(Vec::as_slice)
    }

    /// Keeps `bytes` as the metadata of `version`, evicting the least
    /// recently used versions to stay within both bounds. Metadata larger
    /// than the byte bound is not kept.
    fn insert(&mut self, version: u32, bytes: Vec<u8>) {
        self.remove(version);

        if bytes.len() > MAX_CACHED_METADATA_BYTES {
            return;
        }

        self.bytes += bytes.len();
        self.entries.insert(version, bytes);
        self.order.push_back(version);

        while self.entries.len() > MAX_CACHED_METADATA_VERSIONS
            || self.bytes > MAX_CACHED_METADATA_BYTES
        {
            let Some(least) = self.order.pop_front() else {
                break;
            };

            if let Some(evicted) = self.entries.remove(&least) {
                self.bytes -= evicted.len();
            }
        }
    }

    fn remove(&mut self, version: u32) {
        if let Some(bytes) = self.entries.remove(&version) {
            self.bytes -= bytes.len();
        }

        if let Some(index) = self.order.iter().position(|&held| held == version) {
            self.order.remove(index);
        }
    }
}

fn point_of(block: &BlockRef) -> Point {
    Point::Specific(block.height, block.hash.to_vec())
}

/// The point of the block before the one with `header`: its parent, or the
/// origin for the genesis block.
fn point_before(header: &Header) -> Point {
    match header.number.checked_sub(1) {
        Some(height) => Point::Specific(height, header.parent_hash.to_vec()),
        None => Point::Origin,
    }
}

impl Stage {
    /// The metadata of runtime `version`, which built the block with
    /// `header`: from the node the first time, and from the bounded cache
    /// while the version is kept.
    async fn metadata_of(
        &mut self,
        client: &mut Client,
        header: &Header,
        version: u32,
    ) -> Result<Vec<u8>, WorkerError> {
        if let Some(bytes) = self.metadata.get(version) {
            return Ok(bytes.to_vec());
        }

        info!(
            version,
            height = header.number,
            "fetching the metadata of a Midnight runtime version"
        );

        let bytes = client
            .block_metadata(header, version)
            .await
            .inspect_err(|error| warn!(%error, version, "cannot read the runtime metadata"))
            .map_err(on_node_error)?;

        self.metadata.insert(version, bytes.clone());

        Ok(bytes)
    }

    /// Sends `block` down the pipeline and moves past it. It must follow the
    /// block sent before it. When the metadata of its runtime version is not
    /// the last one sent, that metadata goes first, at the point of the block
    /// before: a cursor that saves that point starts again from this block.
    async fn send(
        &mut self,
        client: &mut Client,
        block: Block,
        events: Vec<u8>,
    ) -> Result<(), WorkerError> {
        // Blocks of another fork are sent only after a reset to a block they
        // follow, so this holds unless the source has a bug.
        if let Some(last) = self.trail.last() {
            block
                .header
                .check_follows(&last)
                .map_err(|reason| {
                    format!("the next block does not follow the last one sent: {reason}")
                })
                .or_panic()?;
        }

        let sent = block.header.block_ref();

        let runtime_version = client
            .block_runtime_version(&block.header)
            .await
            .map_err(read_failed)?;

        if self.metadata_sent != Some(runtime_version) {
            let bytes = self
                .metadata_of(client, &block.header, runtime_version)
                .await?;

            let record = midnight::Record::Metadata(midnight::RuntimeMetadata {
                runtime_version,
                bytes,
            });

            self.output
                .send(ChainEvent::apply(point_before(&block.header), record))
                .await
                .or_panic()?;

            self.metadata_sent = Some(runtime_version);
        }

        let record = midnight::Record::RawBlock(midnight::RawBlock {
            runtime_version,
            bytes: block.encode(),
            events,
        });

        self.output
            .send(ChainEvent::apply(point_of(&sent), record))
            .await
            .or_panic()?;

        if !self.trail.push(sent) {
            return Err(format!(
                "the remembered blocks did not accept {sent} after the last block sent"
            ))
            .or_panic();
        }

        self.sent_any = true;
        self.reconnects.store(0, Ordering::Relaxed);
        self.ops_count.inc(1);
        self.current_height.set(sent.height as i64);

        Ok(())
    }

    /// Sends a reset to `block`, a block on the trail, and then forgets the
    /// blocks sent after it. The next block sent is preceded by its
    /// metadata again, since a stage downstream may have dropped the metadata
    /// sent after `block` along with the blocks.
    async fn roll_back(&mut self, block: BlockRef) -> Result<(), WorkerError> {
        if !self.trail.contains(&block) {
            return Err(format!(
                "cannot roll back to {block}: it is not one of the blocks remembered"
            ))
            .or_panic();
        }

        info!(
            height = block.height,
            hash = hex::encode(block.hash),
            "the Midnight node changed fork, rolling back"
        );

        self.output
            .send(ChainEvent::reset(point_of(&block)))
            .await
            .or_panic()?;

        if !self.trail.rewind(&block) {
            return Err(format!(
                "cannot rewind the remembered blocks to {block}: it is not on the trail"
            ))
            .or_panic();
        }

        self.sent_any = true;
        self.metadata_sent = None;
        self.rollback_count.inc(1);
        self.current_height.set(block.height as i64);

        Ok(())
    }

    /// Sends the blocks a search found: a reset first, when they do not
    /// follow the last block sent, then each block. The search only joins
    /// after a block on the trail, which the source sent, so the reset never
    /// asks the sink to go back to a block it never had.
    async fn follow(
        &mut self,
        client: &mut Client,
        after: BlockRef,
        blocks: Vec<Block>,
        known_last: Option<(Hash, Vec<u8>)>,
    ) -> Result<(), WorkerError> {
        if self.trail.last() != Some(after) {
            self.roll_back(after).await?;
        }

        let reuse_last = known_last
            .as_ref()
            .is_some_and(|(hash, _)| blocks.last().is_some_and(|block| block.hash() == *hash));
        let fetch_count = if reuse_last {
            blocks.len().saturating_sub(1)
        } else {
            blocks.len()
        };
        let hashes: Vec<Hash> = blocks[..fetch_count].iter().map(Block::hash).collect();
        let mut events = if hashes.is_empty() {
            vec![]
        } else {
            client.events_for(&hashes).await.map_err(read_failed)?
        };
        if reuse_last {
            events.push(known_last.expect("reuse_last checks known_last").1);
        }

        for (block, events) in blocks.into_iter().zip(events) {
            self.send(client, block, events).await?;
        }

        Ok(())
    }
}

pub struct Worker {
    client: Client,

    /// A head the source has not reached yet, because it was too far ahead
    /// to reach in one step. It is taken again unless the node has announced
    /// a newer head since, which leads on from it.
    unreached: Option<Header>,

    /// A start block older than the highest one, found at start because the
    /// node no longer has the higher ones. The source rolls back to it before
    /// anything else.
    fallback: Option<BlockRef>,
}

impl Worker {
    /// Makes one connection, checks the network, reads the start it needs and
    /// subscribes. Returns [`WorkerError::Retry`] when the node could not be
    /// reached or is not ready yet, and [`WorkerError::Panic`] when its answer
    /// says asking again cannot help.
    async fn connect(stage: &Stage) -> Result<Self, WorkerError> {
        let url = &stage.config.url;

        let mut client = match Client::connect(url).await {
            Ok(client) => client,
            Err(error @ NodeError::Connection(_)) => {
                warn!(%error, %url, "cannot connect to the Midnight node");
                return Err(WorkerError::Retry);
            }
            Err(error) => {
                error!(%error, %url, "cannot connect to the Midnight node");
                return Err(WorkerError::Panic);
            }
        };

        // On each connection, since a connection made again may reach
        // another node, as behind a load balancer.
        check_network(&mut client, url, stage.network).await?;

        // Until something is sent, the node must have one of the start
        // blocks. Once something is sent, the source has moved past them.
        let fallback = if stage.sent_any {
            None
        } else {
            find_start(&mut client, &stage.trail, stage.start_from).await?
        };

        client
            .subscribe_new_heads()
            .await
            .inspect_err(|error| warn!(%error, "cannot follow the Midnight node's new heads"))
            .map_err(bootstrap_node_error)?;

        match (fallback.or(stage.trail.last()), stage.start) {
            (Some(BlockRef { height, hash }), _) => info!(
                %url,
                height,
                hash = hex::encode(hash),
                "following the Midnight node after a block"
            ),
            (None, Position::Origin) => {
                info!(%url, "following the Midnight node from its genesis block")
            }
            (None, _) => info!(%url, "following the Midnight node from its current head"),
        }

        Ok(Self {
            client,
            unreached: None,
            fallback,
        })
    }

    /// Finds where `block` joins the blocks sent, through its parents. The
    /// node's chain may have changed fork since the last block sent.
    async fn rejoin(&mut self, trail: &Trail, block: Block) -> Result<Found, WorkerError> {
        node::rejoin(&mut self.client, trail, block)
            .await
            .map_err(|error| match error {
                RejoinError::Node(error) => read_failed(error),
                RejoinError::TooDeep(error) => {
                    error!("{error}, and the source stops here");
                    WorkerError::Panic
                }
            })
    }

    /// Sends the [`MAX_GAP`] blocks after the last one sent, read forward by
    /// height. Each one is sent as soon as it is read. Returns whether the
    /// node's chain left the blocks sent on the way, so that the source
    /// rolled back.
    async fn catch_up(&mut self, stage: &mut Stage) -> Result<bool, WorkerError> {
        let mut rolled_back = false;
        let mut sent = 0u64;
        let finalized = self.client.finalized_head().await.map_err(read_failed)?;

        while sent < MAX_GAP {
            let Some(last) = stage.trail.last() else {
                break;
            };
            let next = last.height.saturating_add(1);

            if next > finalized.number {
                let (block, events) = self
                    .client
                    .block_at_with_events(next)
                    .await
                    .map_err(read_failed)?;

                if block.header.follows(&last) {
                    stage.send(&mut self.client, block, events).await?;
                } else {
                    let hash = block.hash();
                    let Found { after, blocks } = self.rejoin(&stage.trail, block).await?;
                    stage
                        .follow(&mut self.client, after, blocks, Some((hash, events)))
                        .await?;
                    rolled_back = true;
                }
                sent += 1;
                continue;
            }

            let below = finalized.number.saturating_sub(last.height);
            let count = below.min(MAX_GAP - sent).min(CATCH_UP_WINDOW as u64) as usize;
            if count == 0 {
                break;
            }
            let heights: Vec<u64> = (0..count)
                .map(|offset| last.height + offset as u64 + 1)
                .collect();
            let hashes = self.client.hashes_at(&heights).await.map_err(read_failed)?;
            let hashes: Vec<Hash> = hashes
                .into_iter()
                .zip(&heights)
                .map(|(hash, height)| {
                    hash.ok_or_else(|| {
                        read_failed(NodeError::Shape(format!(
                            "the node has no block at height {height}"
                        )))
                    })
                })
                .collect::<Result<_, _>>()?;
            let fetched = self
                .client
                .blocks_and_events(&hashes)
                .await
                .map_err(read_failed)?;

            let mut window = Vec::with_capacity(fetched.len());
            let mut expected = last;
            let mut held = 0usize;
            for (index, fetched) in fetched.into_iter().enumerate() {
                let Some((block, events)) = fetched else {
                    return Err(read_failed(NodeError::Shape(format!(
                        "the node no longer has block {}",
                        hex::encode(hashes[index])
                    ))));
                };
                if block.header.number != heights[index] {
                    return Err(read_failed(NodeError::Shape(format!(
                        "asked for the block at height {}, got one at height {}",
                        heights[index], block.header.number
                    ))));
                }
                if !block.header.follows(&expected) {
                    return Err(read_failed(NodeError::Shape(format!(
                        "the block at height {} does not follow {}",
                        heights[index], expected
                    ))));
                }

                let size = block.encode().len().saturating_add(events.len());
                if !window.is_empty() && held.saturating_add(size) > MAX_CATCH_UP_BYTES {
                    break;
                }

                held = held.saturating_add(size);
                expected = block.header.block_ref();
                window.push((block, events));
            }

            if window.is_empty() {
                return Err(read_failed(NodeError::Shape(
                    "the catch-up window held no blocks".into(),
                )));
            }

            for (block, events) in window {
                stage.send(&mut self.client, block, events).await?;
                sent += 1;
            }
        }

        Ok(rolled_back)
    }

    /// Sends the first block, when nothing was sent and the source starts at
    /// the node's head or at the genesis block.
    async fn send_first(&mut self, head: &Header, stage: &mut Stage) -> Result<(), WorkerError> {
        let (first, events) = match stage.start {
            Position::Origin => self
                .client
                .block_at_with_events(0)
                .await
                .map_err(read_failed)?,
            _ => match self.head_block(head).await? {
                Some(fetched) => fetched,
                None => return Ok(()),
            },
        };

        stage.send(&mut self.client, first, events).await
    }

    /// The block of `head`, a head the node announced, or `None` when the
    /// node no longer has it.
    ///
    /// The node may have left the head's fork since it announced it, and a
    /// node that prunes keeps no block of a fork it left. Such a head leads
    /// nowhere, so it is skipped with a warning, and the node's next head
    /// leads on. A block the source needs to go on, such as one it reads by
    /// height while catching up, is asked for again instead.
    async fn head_block(&mut self, head: &Header) -> Result<Option<(Block, Vec<u8>)>, WorkerError> {
        let block = self
            .client
            .block_and_events_if_kept(&head.hash())
            .await
            .map_err(read_failed)?;

        if block.is_none() {
            warn!(
                height = head.number,
                hash = hex::encode(head.hash()),
                "the Midnight node no longer has the block of a head it announced, as when it \
                 left that head's fork; skipping it"
            );
        }

        Ok(block)
    }
}

/// What the source does about an error from the node, given what a lost
/// connection means in its current phase.
fn node_error(error: NodeError, connection: WorkerError) -> WorkerError {
    match error {
        NodeError::Connection(_) => connection,
        // The node answered, and the answer cannot change: it has no such
        // method, cannot accept the call, or pruned what the call asked for.
        permanent @ (NodeError::Rejected { .. } | NodeError::Gone { .. })
            if permanent.is_permanent() =>
        {
            error!("{permanent}; asking again cannot help, so the source stops here");
            WorkerError::Panic
        }
        NodeError::Rejected { .. } | NodeError::Gone { .. } | NodeError::Shape(_) => {
            WorkerError::Retry
        }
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
    node_error(error, WorkerError::Restart)
}

/// What connection setup does about an error from the node: a lost
/// connection is retried, a permanent answer stops the source at once, and
/// any other answer is retried as well.
fn bootstrap_node_error(error: NodeError) -> WorkerError {
    node_error(error, WorkerError::Retry)
}

/// What the stage does about a block it could not read from the node, as
/// [`on_node_error`] says, after a warning.
fn read_failed(error: NodeError) -> WorkerError {
    warn!(%error, "cannot read a block from the Midnight node");
    on_node_error(error)
}

/// Checks that `node`, the hash of the node's block at the start height, is
/// the hash of `start`, the block the source starts after, which was read
/// from `from`.
fn check_start(start: &BlockRef, from: StartFrom, node: &Hash) -> Result<(), String> {
    if *node == start.hash {
        return Ok(());
    }

    let height = start.height;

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
        "the midnight-rpc source starts after {start}, {given}, but the node's block at height \
         {height} is {}. {advice}",
        hex::encode(node),
    ))
}

/// The error for a node on another network than the one `[source] network`
/// names, with the change to the source settings that would follow it.
fn wrong_network(wrong: &WrongNetwork) -> String {
    let node = hex::encode(wrong.node_genesis);

    let advice = match (wrong.node_network(), wrong.expected) {
        (Some(network), Network::Custom(_)) => format!(
            "Point the midnight-rpc source at a node of that network, or set [source] network \
             = \"{network}\", without genesis_hash, to follow this one"
        ),
        (Some(network), expected) => format!(
            "Point the midnight-rpc source at a Midnight {expected} node, or set [source] \
             network = \"{network}\" to follow this one"
        ),
        (None, Network::Custom(_)) => format!(
            "Point the midnight-rpc source at a node of that network, or set [source] \
             genesis_hash = \"{node}\" to follow this one"
        ),
        (None, expected) => format!(
            "Point the midnight-rpc source at a Midnight {expected} node. A network Oura does \
             not know needs [source] network = \"{}\" with genesis_hash = \"{node}\"",
            Network::CUSTOM
        ),
    };

    format!("the Midnight node is not on the network `[source] network` names: {wrong}. {advice}")
}

/// Checks that the node is on `network`, by the hash of its genesis block.
///
/// A node on another network stops the source at once: asking again cannot
/// change its answer. A node that cannot answer yet is asked again, from a
/// fresh connection, as often as the retry policy allows.
async fn check_network(
    client: &mut Client,
    url: &str,
    network: Network,
) -> Result<(), WorkerError> {
    let genesis = client
        .block_hash(0)
        .await
        .inspect_err(|error| warn!(%error, "cannot ask the Midnight node for its genesis block"))
        .map_err(bootstrap_node_error)?;

    let Some(genesis) = genesis else {
        warn!("the Midnight node has no genesis block yet; is it still starting?");
        return Err(WorkerError::Retry);
    };

    network.check(&genesis).map_err(|wrong| {
        error!(%url, "{}", wrong_network(&wrong));

        WorkerError::Panic
    })
}

/// Finds the highest of the start blocks on `trail` that the node has.
/// Returns `None` when it is the highest one, and stops the source when the
/// node has none of them. A node with no block at a start height yet may
/// still be syncing, so the start is tried again later.
async fn find_start(
    client: &mut Client,
    trail: &Trail,
    from: StartFrom,
) -> Result<Option<BlockRef>, WorkerError> {
    let found = node::find_start(client, trail)
        .await
        .inspect_err(|error| warn!(%error, "cannot ask the Midnight node for a block"))
        .map_err(bootstrap_node_error)?;

    match found {
        StartOnNode::Highest => Ok(None),
        StartOnNode::Older(older) => {
            warn!(
                height = older.height,
                hash = hex::encode(older.hash),
                "the Midnight node no longer has the highest start block, starting after an \
                 older one"
            );

            Ok(Some(older))
        }
        StartOnNode::NotReached(block) => {
            warn!(
                height = block.height,
                "the Midnight node has no block at the start height yet; is it still syncing?"
            );

            Err(WorkerError::Retry)
        }
        StartOnNode::Missing { highest, node } => {
            check_start(&highest, from, &node).or_panic()?;
            Ok(None)
        }
    }
}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(stage: &Stage) -> Result<Self, WorkerError> {
        let url = &stage.config.url;
        let retry = &stage.config.retry;

        // A node that is down, or still starting, must not exhaust a finite
        // retry budget and stop the pipeline. Keep reconnecting with a
        // growing delay; only a fatal answer, such as another network, stops
        // at once. A configured maximum can still stop it.
        //
        // The count lives in the stage. A worker started again after the
        // node dropped its connection counts the reconnect before waiting,
        // and only a block reaching the pipeline resets the count, so a node
        // that accepts a connection and then hangs up cannot make the source
        // reconnect in a tight loop.
        let mut restarted = stage.connected.swap(false, Ordering::Relaxed);

        loop {
            if restarted {
                restarted = false;

                let attempts = stage.reconnects.fetch_add(1, Ordering::Relaxed) + 1;

                if let Some(max) = retry.max_retries {
                    if attempts > max {
                        error!(
                            attempts,
                            %url,
                            "giving up on the Midnight node after the configured reconnects"
                        );
                        return Err(WorkerError::Panic);
                    }
                }
            }

            let attempts = stage.reconnects.load(Ordering::Relaxed);

            if attempts > 0 {
                let delay = retry.delay(attempts);
                info!(
                    ?delay,
                    %url,
                    "waiting before reconnecting to the Midnight node"
                );
                tokio::time::sleep(delay).await;
            }

            match Self::connect(stage).await {
                Ok(worker) => {
                    stage.connected.store(true, Ordering::Relaxed);
                    return Ok(worker);
                }
                Err(WorkerError::Retry) => {
                    let attempts = stage.reconnects.fetch_add(1, Ordering::Relaxed) + 1;

                    if let Some(max) = retry.max_retries {
                        if attempts > max {
                            error!(
                                attempts,
                                %url,
                                "giving up on the Midnight node after the configured retries"
                            );
                            return Err(WorkerError::Panic);
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn schedule(&mut self, _: &mut Stage) -> Result<WorkSchedule<Header>, WorkerError> {
        let on_error = |error: NodeError| {
            warn!(%error, "cannot read a new head from the Midnight node");
            on_node_error(error)
        };

        // Only the newest head the node announced counts: the blocks before
        // it are reached through its parents, or by height when it is far.
        if let Some(head) = self.client.newest_head().map_err(on_error)? {
            self.unreached = None;
            return Ok(WorkSchedule::Unit(head));
        }

        if let Some(head) = self.unreached.take() {
            return Ok(WorkSchedule::Unit(head));
        }

        let head = self.client.next_head().await.map_err(on_error)?;

        Ok(WorkSchedule::Unit(head))
    }

    async fn execute(&mut self, head: &Header, stage: &mut Stage) -> Result<(), WorkerError> {
        if let Some(start) = self.fallback.take() {
            stage.roll_back(start).await?;
        }

        if stage.trail.last().is_none() {
            self.send_first(head, stage).await?;
        }

        let Some(last) = stage.trail.last() else {
            return Ok(());
        };

        match stage.trail.place(head) {
            Place::On => {
                stage.skipped_heads = 0;
                debug!(
                    height = head.number,
                    "the node announced a block already sent"
                );
                return Ok(());
            }
            _ if stage.trail.cannot_place(head) => {
                stage.skipped_heads += 1;

                if stage.skipped_heads >= MAX_SKIPPED_HEADS {
                    return Err(format!(
                        "the Midnight node has announced {} heads in a row below the last block \
                         the source sent ({}), and it remembers no block at their height to \
                         compare them with: the node's chain is shorter than the one the sink \
                         follows, as after a devnet is wiped, or it is on a fork that shares no \
                         block the source remembers. The source stops rather than leave the \
                         sink on blocks the node no longer has. Start it again from a cursor or \
                         [intersect] inside the node's chain",
                        stage.skipped_heads, last.height,
                    ))
                    .or_panic();
                }

                warn!(
                    head = head.number,
                    hash = hex::encode(head.hash()),
                    last = last.height,
                    skipped = stage.skipped_heads,
                    "the node's head is not past the last block sent, and the source remembers \
                     no block at its height to compare it with, skipping it"
                );
                return Ok(());
            }
            _ => stage.skipped_heads = 0,
        }

        if head.number.saturating_sub(last.height) > MAX_GAP {
            // After a fork found on the way, the head may be of the fork the
            // node left. The node's next head leads on instead.
            if !self.catch_up(stage).await? {
                self.unreached = Some(head.clone());
            }

            return Ok(());
        }

        let Some((block, events)) = self.head_block(head).await? else {
            return Ok(());
        };
        let hash = block.hash();

        let Found { after, blocks } = self.rejoin(&stage.trail, block).await?;

        stage
            .follow(&mut self.client, after, blocks, Some((hash, events)))
            .await
    }
}

/// How the source waits before reconnecting to a node it could not reach.
#[derive(Deserialize)]
pub struct RetryConfig {
    /// The most consecutive reconnects before the source gives up. When
    /// absent, it keeps trying for as long as Oura runs.
    pub max_retries: Option<usize>,

    /// The delay before the first reconnect, in seconds.
    #[serde(default = "default_backoff_unit_sec")]
    pub backoff_unit_sec: u64,

    /// How much the delay grows on each further reconnect.
    #[serde(default = "default_backoff_factor")]
    pub backoff_factor: u32,

    /// The longest delay between reconnects, in seconds.
    #[serde(default = "default_max_backoff_sec")]
    pub max_backoff_sec: u64,
}

fn default_backoff_unit_sec() -> u64 {
    1
}

fn default_backoff_factor() -> u32 {
    2
}

fn default_max_backoff_sec() -> u64 {
    60
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: None,
            backoff_unit_sec: default_backoff_unit_sec(),
            backoff_factor: default_backoff_factor(),
            max_backoff_sec: default_max_backoff_sec(),
        }
    }
}

impl RetryConfig {
    /// The delay before reconnect number `attempt`, from 1, growing by the
    /// factor and capped.
    fn delay(&self, attempt: usize) -> Duration {
        let factor = self.backoff_factor.max(1);
        let exponent = attempt.saturating_sub(1).min(16) as u32;
        // A zero interval or cap is read as one second: no setting makes the
        // source reconnect in a tight loop.
        let unit = self.backoff_unit_sec.max(1);
        let cap = self.max_backoff_sec.max(1);
        let seconds = unit.saturating_mul(u64::from(factor.saturating_pow(exponent)));

        Duration::from_secs(seconds.min(cap))
    }
}

#[derive(Deserialize)]
pub struct Config {
    /// The node's WebSocket URL, such as `ws://localhost:9944`.
    pub url: String,

    /// The Midnight network the node must be on: `mainnet`, `preprod`,
    /// `preview` or `custom`.
    pub network: String,

    /// The genesis block hash, in hex. Read only with `network = "custom"`.
    pub genesis_hash: Option<String>,

    /// How to wait before reconnecting to the node.
    #[serde(default)]
    pub retry: RetryConfig,
}

impl Config {
    /// The network the settings name.
    fn network(&self) -> Result<Network, Error> {
        let network = if self.network == Network::CUSTOM {
            let text = self.genesis_hash.as_deref().ok_or_else(|| {
                Error::config(
                    "[source] network = \"custom\" needs [source] genesis_hash, the hash of \
                     the network's genesis block in hex",
                )
            })?;

            let hash = node::parse_hash(text).ok_or_else(|| {
                Error::config(format!(
                    "`{text}` in [source] genesis_hash is not a Midnight block hash: \
                     expected 32 bytes in hex"
                ))
            })?;

            Network::Custom(hash)
        } else if let Some(network) = Network::known(&self.network) {
            network
        } else {
            let known = Network::KNOWN
                .iter()
                .map(|network| format!("\"{}\"", network.name()))
                .collect::<Vec<_>>()
                .join(", ");

            return Err(Error::config(format!(
                "unknown Midnight network `{}` in [source] network, expected {known} or \"{}\"",
                self.network,
                Network::CUSTOM
            )));
        };

        if !matches!(network, Network::Custom(_)) && self.genesis_hash.is_some() {
            return Err(Error::config(format!(
                "[source] genesis_hash is only read with network = \"custom\": Midnight \
                 {network}'s genesis block is built in"
            )));
        }

        Ok(network)
    }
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

/// Where the source starts: where to begin, where that was read from, and
/// the blocks it may start after, of which `position` names the highest.
struct Start {
    position: Position,
    from: StartFrom,
    blocks: Vec<BlockRef>,
}

impl Start {
    /// A start after the highest of `positions`, or at the first of them
    /// when none is a block.
    fn after(positions: Vec<Position>, from: StartFrom) -> Option<Self> {
        let blocks: Vec<_> = positions
            .iter()
            .filter_map(|position| match position {
                Position::After(block) => Some(*block),
                _ => None,
            })
            .collect();

        let position = match blocks.iter().max_by_key(|block| block.height) {
            Some(highest) => Position::After(*highest),
            None => *positions.first()?,
        };

        Some(Self {
            position,
            from,
            blocks,
        })
    }
}

/// Where the source starts: after the newest point the cursor saved, or
/// where `[intersect]` says when the cursor saved none. The other saved
/// points are kept, to fall back to when the node no longer has the newest.
fn start(ctx: &Context) -> Result<Start, Error> {
    let saved = ctx.breadcrumbs.points();
    let saved = saved.iter().map(saved_block).collect::<Result<_, _>>()?;

    if let Some(start) = Start::after(saved, StartFrom::SavedCursor) {
        return Ok(start);
    }

    let positions = match &ctx.intersect {
        IntersectConfig::Tip => vec![Position::Tip],
        IntersectConfig::Origin => vec![Position::Origin],
        IntersectConfig::Point(height, hash) => vec![Position::After(configured(*height, hash)?)],
        IntersectConfig::Breadcrumbs(points) => points
            .iter()
            .map(|(height, hash)| Ok(Position::After(configured(*height, hash)?)))
            .collect::<Result<_, Error>>()?,
    };

    Start::after(positions, StartFrom::Intersect)
        .ok_or_else(|| Error::config("[intersect] type = \"Breadcrumbs\" needs at least one point"))
}

impl Config {
    pub fn bootstrapper(self, ctx: &Context) -> Result<Stage, Error> {
        let network = self.network()?;
        let start = start(ctx)?;

        let stage = Stage {
            config: self,
            network,
            start: start.position,
            start_from: start.from,
            trail: Trail::from_blocks(start.blocks, REMEMBERED_BLOCKS),
            reconnects: AtomicUsize::new(0),
            connected: AtomicBool::new(false),
            sent_any: false,
            skipped_heads: 0,
            metadata: MetadataCache::default(),
            metadata_sent: None,
            output: Default::default(),
            ops_count: Default::default(),
            rollback_count: Default::default(),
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
    fn the_wait_grows_and_a_zero_interval_is_read_as_one_second() {
        let retry = RetryConfig {
            backoff_unit_sec: 0,
            ..Default::default()
        };

        // Read as one second: no setting makes the source reconnect at once.
        assert_eq!(retry.delay(1), Duration::from_secs(1));
        assert_eq!(retry.delay(2), Duration::from_secs(2));
        assert_eq!(retry.delay(3), Duration::from_secs(4));

        // Capped, and the exponent does not run away.
        assert_eq!(retry.delay(100), Duration::from_secs(60));
    }

    #[test]
    fn the_wait_starts_where_the_configuration_says() {
        let retry = RetryConfig {
            backoff_unit_sec: 3,
            backoff_factor: 3,
            max_backoff_sec: 20,
            ..Default::default()
        };

        assert_eq!(retry.delay(1), Duration::from_secs(3));
        assert_eq!(retry.delay(2), Duration::from_secs(9));
        assert_eq!(retry.delay(3), Duration::from_secs(20));
    }

    #[test]
    fn a_zero_max_backoff_still_waits_at_least_one_second() {
        let retry = RetryConfig {
            max_backoff_sec: 0,
            ..Default::default()
        };

        assert_eq!(retry.delay(1), Duration::from_secs(1));
        assert_eq!(retry.delay(2), Duration::from_secs(1));
        assert_eq!(retry.delay(100), Duration::from_secs(1));
    }

    #[test]
    fn the_metadata_cache_evicts_least_recently_used_versions() {
        let mut cache = MetadataCache::default();

        for version in 1..=MAX_CACHED_METADATA_VERSIONS as u32 {
            cache.insert(version, vec![version as u8]);
        }

        assert_eq!(cache.entries.len(), MAX_CACHED_METADATA_VERSIONS);
        assert_eq!(cache.bytes, MAX_CACHED_METADATA_VERSIONS);

        // Taking version 1 as used keeps it while version 2 becomes least
        // recently used.
        assert_eq!(cache.get(1), Some([1u8].as_slice()));

        cache.insert(99, vec![99]);

        assert_eq!(cache.entries.len(), MAX_CACHED_METADATA_VERSIONS);
        assert!(cache.get(1).is_some());
        assert!(cache.get(2).is_none());
        assert!(cache.get(99).is_some());
    }

    #[test]
    fn the_metadata_cache_evicts_to_stay_within_the_byte_bound() {
        let mut cache = MetadataCache::default();
        let chunk = MAX_CACHED_METADATA_BYTES / 3 + 1;

        for version in 1..=4 {
            cache.insert(version, vec![version as u8; chunk]);
            assert!(cache.bytes <= MAX_CACHED_METADATA_BYTES);
            assert!(cache.entries.len() <= MAX_CACHED_METADATA_VERSIONS);
        }

        // Two chunks fit, so the last two versions remain.
        assert_eq!(cache.entries.len(), 2);
        assert!(cache.get(1).is_none());
        assert!(cache.get(2).is_none());
        assert!(cache.get(3).is_some());
        assert!(cache.get(4).is_some());

        // Metadata larger than the whole cache is not retained.
        cache.insert(5, vec![5; MAX_CACHED_METADATA_BYTES + 1]);
        assert!(cache.get(5).is_none());
        assert!(cache.bytes <= MAX_CACHED_METADATA_BYTES);
    }

    #[test]
    fn the_start_block_the_node_has_passes() {
        assert!(check_start(&GIVEN, StartFrom::SavedCursor, &[0xab; 32]).is_ok());
    }

    /// The hashes of the genesis blocks of Midnight mainnet and preprod.
    const MAINNET: &str = "1941ca8e2bb88146c14dea084d3be7eb6e96ca7135429c543848b628124f2854";
    const PREPROD: &str = "df831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b";

    /// The error for a node whose genesis block is `node_genesis`, when the
    /// source expects `expected`.
    fn wrong_network_error(expected: Network, node_genesis: &str) -> String {
        let node_genesis = node::parse_hash(node_genesis).unwrap();
        wrong_network(&expected.check(&node_genesis).unwrap_err())
    }

    #[test]
    fn a_node_on_another_built_in_network_says_to_point_the_source_or_change_type() {
        let error = wrong_network_error(Network::Preprod, MAINNET);

        assert_eq!(
            error,
            "the Midnight node is not on the network `[source] network` names: the node is on \
             Midnight mainnet, not Midnight preprod. Point the midnight-rpc source at a Midnight \
             preprod node, or set [source] network = \"mainnet\" to follow this one"
        );
    }

    #[test]
    fn a_node_on_an_unknown_network_says_that_needs_a_custom_type() {
        let node = "ab".repeat(32);
        let error = wrong_network_error(Network::Mainnet, &node);

        assert_eq!(
            error,
            format!(
                "the Midnight node is not on the network `[source] network` names: the node's \
                 genesis block is {node}, not {MAINNET}, the genesis block of Midnight mainnet. \
                 Point the midnight-rpc source at a Midnight mainnet node. A network Oura does \
                 not know needs [source] network = \"custom\" with genesis_hash = \"{node}\""
            )
        );
    }

    #[test]
    fn a_node_off_a_custom_network_names_the_expected_hash_once() {
        let node = "ab".repeat(32);
        let expected = "cd".repeat(32);
        let error = wrong_network_error(Network::Custom([0xcd; 32]), &node);

        assert_eq!(
            error,
            format!(
                "the Midnight node is not on the network `[source] network` names: the node's \
                 genesis block is {node}, not {expected}, the genesis block of the custom \
                 network. Point the midnight-rpc source at a node of that network, or set \
                 [source] genesis_hash = \"{node}\" to follow this one"
            )
        );
    }

    #[test]
    fn a_node_on_a_built_in_network_against_a_custom_one_says_to_drop_genesis_hash() {
        let expected = "cd".repeat(32);
        let error = wrong_network_error(Network::Custom([0xcd; 32]), PREPROD);

        assert_eq!(
            error,
            format!(
                "the Midnight node is not on the network `[source] network` names: the node is \
                 on Midnight preprod, not the custom network whose genesis block is {expected}. \
                 Point the midnight-rpc source at a node of that network, or set [source] \
                 network = \"preprod\", without genesis_hash, to follow this one"
            )
        );
    }

    fn config(network: &str, genesis_hash: Option<&str>) -> Config {
        Config {
            url: "ws://localhost:9944".into(),
            network: network.into(),
            genesis_hash: genesis_hash.map(str::to_owned),
            retry: RetryConfig::default(),
        }
    }

    #[test]
    fn reconnect_delay_grows_and_caps() {
        let retry = RetryConfig {
            max_retries: None,
            backoff_unit_sec: 1,
            backoff_factor: 2,
            max_backoff_sec: 5,
        };

        assert_eq!(retry.delay(1), Duration::from_secs(1));
        assert_eq!(retry.delay(2), Duration::from_secs(2));
        assert_eq!(retry.delay(3), Duration::from_secs(4));
        assert_eq!(retry.delay(4), Duration::from_secs(5));
        assert_eq!(retry.delay(100), Duration::from_secs(5));
    }

    #[test]
    fn built_in_networks_parse() {
        for expected in Network::KNOWN {
            assert_eq!(config(expected.name(), None).network().unwrap(), expected);
        }
    }

    #[test]
    fn a_custom_network_with_an_invalid_genesis_hash_is_refused() {
        let error = config("custom", Some("not a hash"))
            .network()
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("in [source] genesis_hash is not a Midnight block hash"),
            "{error}"
        );
    }

    #[test]
    fn a_built_in_network_name_is_case_sensitive() {
        let error = config("Mainnet", None).network().unwrap_err().to_string();

        assert!(
            error.contains("unknown Midnight network `Mainnet`"),
            "{error}"
        );
    }

    #[test]
    fn a_custom_network_needs_its_genesis_hash() {
        let error = config("custom", None).network().unwrap_err().to_string();

        assert!(error.contains("needs [source] genesis_hash"), "{error}");
    }

    #[test]
    fn a_custom_network_reads_its_genesis_hash() {
        let expected = Network::Custom(node::parse_hash(PREPROD).unwrap());

        assert_eq!(config("custom", Some(PREPROD)).network().unwrap(), expected);
    }

    #[test]
    fn a_genesis_hash_is_refused_with_a_built_in_network() {
        let error = config("preprod", Some(PREPROD))
            .network()
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("only read with network = \"custom\""),
            "{error}"
        );
    }

    #[test]
    fn an_unknown_network_names_the_choices() {
        let error = config("devnet", None).network().unwrap_err().to_string();

        assert_eq!(
            error,
            "unknown Midnight network `devnet` in [source] network, expected \"mainnet\", \
             \"preprod\", \"preview\" or \"custom\""
        );
    }

    fn context(intersect: IntersectConfig, breadcrumbs: Breadcrumbs) -> Context {
        Context {
            chain: Chain::default(),
            intersect,
            current_dir: std::env::temp_dir(),
            breadcrumbs,
        }
    }

    #[test]
    fn the_start_comes_from_intersect_when_the_cursor_saved_nothing() {
        let ctx = context(
            IntersectConfig::Point(3379900, "ab".repeat(32)),
            Breadcrumbs::from_points(vec![], 100),
        );

        let start = start(&ctx).unwrap();

        assert_eq!(start.from, StartFrom::Intersect);
        assert_eq!(
            start.position,
            Position::After(BlockRef {
                height: 3379900,
                hash: [0xab; 32]
            })
        );
    }

    #[test]
    fn the_saved_cursor_wins_over_intersect() {
        let saved = Point::Specific(3379901, vec![0xcd; 32]);
        let ctx = context(
            IntersectConfig::Origin,
            Breadcrumbs::from_points(vec![saved], 100),
        );

        let start = start(&ctx).unwrap();

        assert_eq!(start.from, StartFrom::SavedCursor);
        assert_eq!(
            start.position,
            Position::After(BlockRef {
                height: 3379901,
                hash: [0xcd; 32]
            })
        );
    }
}
