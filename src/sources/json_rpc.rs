//! Follows a Midnight node through its JSON-RPC API.
//!
//! The source subscribes to the node's new heads and sends each block down
//! the pipeline as a raw block, in block order. It starts at the node's
//! current head.

use gasket::framework::*;
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::framework::*;
use crate::midnight::{Block, Client, Hash, Header};

#[derive(Stage)]
#[stage(name = "source", unit = "Header", worker = "Worker")]
pub struct Stage {
    config: Config,

    /// The height and hash of the last block sent. It lives in the stage, not
    /// the worker, so that a worker started again after a lost connection
    /// carries on from it and sends the blocks it missed.
    last: Option<(u64, Hash)>,

    pub output: SourceOutputPort,

    #[metric]
    ops_count: gasket::metrics::Counter,

    #[metric]
    current_height: gasket::metrics::Gauge,
}

pub struct Worker {
    client: Client,
}

impl Worker {
    /// The blocks from the one after `last` up to `head`, oldest first, or
    /// just `head` when nothing was sent yet. The node may announce a head
    /// several blocks past the last one sent, so the blocks in between are
    /// found through each block's parent.
    async fn blocks_up_to(
        &mut self,
        last: Option<&(u64, Hash)>,
        head: &Header,
    ) -> Result<Vec<Block>, crate::midnight::Error> {
        let first = match last {
            None => head.number,
            Some((height, _)) => height + 1,
        };

        let mut blocks = vec![];
        let mut hash = head.hash();

        loop {
            let block = self.client.block(&hash).await?;
            let height = block.header.number;
            hash = block.header.parent_hash;
            blocks.push(block);

            if height <= first {
                break;
            }
        }

        blocks.reverse();

        Ok(blocks)
    }
}

/// Checks that `next`, the oldest block about to be sent, is the child of
/// `last`, the last block sent.
///
/// It is not when the node switched to another fork. This source does not
/// follow rollbacks yet, so it refuses to send blocks that would splice two
/// forks into a chain that never existed.
fn check_same_fork(last: &(u64, Hash), next: &Block) -> Result<(), String> {
    let (height, hash) = last;

    if next.header.parent_hash == *hash {
        return Ok(());
    }

    Err(format!(
        "the node changed fork: block {} at height {} does not follow block {} at height {height}, \
         the last one sent. The JsonRpc source does not follow rollbacks yet, so it stops here",
        hex::encode(next.hash()),
        next.header.number,
        hex::encode(hash),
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

        client
            .subscribe_new_heads()
            .await
            .inspect_err(|error| warn!(%error, "cannot follow the Midnight node's new heads"))
            .or_retry()?;

        match &stage.last {
            None => info!(%url, "following the Midnight node from its current head"),
            Some((height, _)) => {
                info!(%url, height, "following the Midnight node after the last block sent")
            }
        }

        Ok(Self { client })
    }

    async fn schedule(&mut self, _: &mut Stage) -> Result<WorkSchedule<Header>, WorkerError> {
        let head = self
            .client
            .next_head()
            .await
            .inspect_err(|error| warn!(%error, "lost the Midnight node"))
            .or_restart()?;

        Ok(WorkSchedule::Unit(head))
    }

    async fn execute(&mut self, head: &Header, stage: &mut Stage) -> Result<(), WorkerError> {
        if let Some((height, hash)) = stage.last.filter(|(height, _)| head.number <= *height) {
            if head.number == height && head.hash() == hash {
                debug!(height, "the node announced the last block sent again");
            } else {
                warn!(
                    head = head.number,
                    hash = hex::encode(head.hash()),
                    last = height,
                    "the node's head is not past the last block sent, skipping it; \
                     the next head must follow the last block sent"
                );
            }

            return Ok(());
        }

        let blocks = self
            .blocks_up_to(stage.last.as_ref(), head)
            .await
            .inspect_err(|error| warn!(%error, "cannot read a block from the Midnight node"))
            .or_restart()?;

        if let (Some(last), Some(next)) = (&stage.last, blocks.first()) {
            check_same_fork(last, next).or_panic()?;
        }

        for block in blocks {
            let height = block.header.number;
            let hash = block.hash();
            let point = Point::Specific(height, hash.to_vec());
            let record = midnight::Record::RawBlock(block.encode());

            stage
                .output
                .send(ChainEvent::apply(point, record))
                .await
                .or_panic()?;

            stage.last = Some((height, hash));
            stage.ops_count.inc(1);
            stage.current_height.set(height as i64);
        }

        Ok(())
    }
}

#[derive(Deserialize)]
pub struct Config {
    /// The node's WebSocket URL, such as `ws://localhost:9944`.
    pub url: String,
}

impl Config {
    pub fn bootstrapper(self, ctx: &Context) -> Result<Stage, Error> {
        if !matches!(ctx.intersect, IntersectConfig::Tip) {
            return Err(Error::config(
                "the JsonRpc source starts at the node's current head: set [intersect] type = \"Tip\"",
            ));
        }

        let stage = Stage {
            config: self,
            last: None,
            output: Default::default(),
            ops_count: Default::default(),
            current_height: Default::default(),
        };

        Ok(stage)
    }
}
