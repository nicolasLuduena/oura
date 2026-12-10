//! The recent blocks a follower took from the node, and how to find where a
//! block of another fork joins them.
//!
//! A node can change to a different fork. A follower that took blocks from
//! the old fork must go back to the last block both forks share before it
//! takes the new fork's blocks. It knows the old fork only through the blocks
//! it took, so it keeps the newest of them in a [`Trail`], and walks back from
//! the new fork's block through its parents until one of them is on the trail.
//!
//! [`Rejoin`] is that walk as a step machine that does not talk to the node.
//! [`rejoin`] runs it against a node, and [`find_start`] asks a node which of
//! the blocks on a trail it still has, to start after.

use std::collections::VecDeque;

use super::{Block, BlockRef, Client, Error, Hash, Header};

/// The newest blocks a follower took, lowest first. It holds at most a fixed
/// number of blocks, dropping the lowest when it is full.
///
/// The blocks need not be consecutive: a trail started from saved positions
/// holds only those.
#[derive(Debug, Clone)]
pub struct Trail {
    blocks: VecDeque<BlockRef>,
    capacity: usize,
}

/// Where a block stands against a [`Trail`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// The block is on the trail.
    On,
    /// The block's parent is on the trail.
    After(BlockRef),
    /// The block's parent is not on the trail, but the trail holds lower
    /// blocks, which the parent's own parents may meet.
    Unknown,
    /// The block's parent is not on the trail, and no block on the trail is
    /// lower than it: where the block's chain meets the trail cannot be told.
    Beyond,
}

impl Trail {
    pub fn new(capacity: usize) -> Self {
        Self {
            blocks: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    /// A trail holding `blocks`, in any order, keeping the highest
    /// `capacity` of them.
    pub fn from_blocks(blocks: impl IntoIterator<Item = BlockRef>, capacity: usize) -> Self {
        let mut blocks: Vec<_> = blocks.into_iter().collect();
        blocks.sort_by_key(|block| block.height);
        blocks.dedup();

        let mut trail = Self::new(capacity);

        for block in blocks {
            trail.push(block);
        }

        trail
    }

    /// The highest block on the trail: the last one taken.
    pub fn last(&self) -> Option<BlockRef> {
        self.blocks.back().copied()
    }

    /// The blocks on the trail, highest first.
    pub fn newest_first(&self) -> impl Iterator<Item = BlockRef> + '_ {
        self.blocks.iter().rev().copied()
    }

    /// Adds `block` as the highest one, dropping the lowest when the trail is
    /// full.
    pub fn push(&mut self, block: BlockRef) {
        if self.capacity == 0 {
            return;
        }

        if self.blocks.len() == self.capacity {
            self.blocks.pop_front();
        }

        self.blocks.push_back(block);
    }

    /// Drops every block above `block`. Returns `false`, and leaves the trail
    /// as it was, when `block` is not on it.
    pub fn rewind(&mut self, block: &BlockRef) -> bool {
        match self.blocks.iter().position(|b| b == block) {
            Some(i) => {
                self.blocks.truncate(i + 1);
                true
            }
            None => false,
        }
    }

    /// Whether `block` is on the trail.
    pub fn contains(&self, block: &BlockRef) -> bool {
        self.blocks.contains(block)
    }

    fn has_height(&self, height: u64) -> bool {
        self.blocks.iter().any(|block| block.height == height)
    }

    /// Where the block with `header` stands against the trail.
    pub fn place(&self, header: &Header) -> Place {
        if self.contains(&header.block_ref()) {
            return Place::On;
        }

        // The genesis block has no parent to meet the trail with.
        let Some(height) = header.number.checked_sub(1) else {
            return Place::Beyond;
        };

        let parent = BlockRef {
            height,
            hash: header.parent_hash,
        };

        if self.contains(&parent) {
            return Place::After(parent);
        }

        match self.blocks.front() {
            Some(lowest) if parent.height > lowest.height => Place::Unknown,
            _ => Place::Beyond,
        }
    }

    /// Whether a head the node announced, not on the trail, is too low to
    /// tell anything: it is not past the last block, and the trail has no
    /// block at its height to compare it with.
    pub fn cannot_place(&self, head: &Header) -> bool {
        let not_past = self.last().is_some_and(|last| head.number <= last.height);

        not_past && !self.has_height(head.number)
    }

    /// The error for a fork whose lowest block, `lowest`, has a parent below
    /// every block on the trail, as [`Step::Beyond`] reports.
    pub fn too_deep(&self, lowest: BlockRef) -> TooDeep {
        TooDeep {
            lowest,
            remembered: self.blocks.front().copied(),
            capacity: self.capacity,
        }
    }
}

/// A fork that cannot be followed: it joins the chain below every block the
/// source remembers, at a block the source never sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooDeep {
    /// The lowest block of the new fork found.
    pub lowest: BlockRef,
    /// The lowest block on the trail.
    pub remembered: Option<BlockRef>,
    /// How many blocks the trail holds at most.
    pub capacity: usize,
}

impl std::fmt::Display for TooDeep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            lowest,
            remembered,
            capacity,
        } = self;

        let remembered = remembered.map_or_else(|| "no block".to_owned(), |b| b.to_string());

        write!(
            f,
            "the Midnight node changed to a fork that leaves the blocks followed before the \
             lowest one remembered, {remembered}: {lowest} of the new fork has another parent. \
             Only the last {capacity} blocks followed are remembered, so where the forks meet \
             cannot be told, and switching to it would drop the blocks between. The source stops \
             here; start it again from a cursor or [intersect] inside the blocks it followed"
        )
    }
}

impl std::error::Error for TooDeep {}

/// A search for where a block of the node's chain joins a [`Trail`]: from
/// that block back through its parents, until a parent is on the trail, or
/// the search leaves it. Leaving it means the new fork joins the chain below
/// every block remembered, at a block the source never sent, which it cannot
/// reset the sink to.
///
/// The search does not talk to the node. It says which parent it needs next,
/// and the caller fetches it and adds it. Each parent must be one block lower
/// than its child, so a search takes at most one block per height between
/// the first block and the lowest block on the trail.
#[derive(Debug)]
pub struct Rejoin {
    /// The lowest block found so far.
    lowest: Block,
    /// The blocks found above it, highest first.
    above: Vec<Block>,
}

/// What a [`Rejoin`] needs or found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The parent of the lowest block found so far, with this hash, is
    /// needed: fetch it and [`Rejoin::add`] it.
    Fetch(Hash),
    /// The blocks found follow this block, which is on the trail and on the
    /// new chain. [`Rejoin::found`] gives them.
    Joined(BlockRef),
    /// The lowest block found follows a block below the trail, which the
    /// source never sent: where the new chain meets the trail cannot be told.
    Beyond(BlockRef),
}

impl Rejoin {
    /// A search from `block`.
    pub fn from(block: Block) -> Self {
        Self {
            lowest: block,
            above: vec![],
        }
    }

    /// What the search needs next, or what it found.
    ///
    /// The search only ever joins after a block on the trail, which is a
    /// block the source sent. When it leaves the trail, its lowest block
    /// follows a block the source never sent, and there is no point to reset
    /// the sink to that is on both chains: resetting to it would drop the new
    /// chain's blocks between the real fork point and it.
    pub fn step(&self, trail: &Trail) -> Step {
        let lowest = &self.lowest.header;

        match trail.place(lowest) {
            Place::On => Step::Joined(lowest.block_ref()),
            Place::After(parent) => Step::Joined(parent),
            Place::Unknown => Step::Fetch(lowest.parent_hash),
            Place::Beyond => Step::Beyond(lowest.block_ref()),
        }
    }

    /// Adds the parent the search asked for. It must be the parent of the
    /// lowest block found so far, and one block lower.
    pub fn add(&mut self, parent: Block) -> Result<(), Error> {
        self.lowest
            .header
            .check_follows(&parent.header.block_ref())
            .map_err(|reason| {
                Error::Shape(format!(
                    "the node gave a parent that is not the one asked for: {reason}"
                ))
            })?;

        let child = std::mem::replace(&mut self.lowest, parent);
        self.above.push(child);

        Ok(())
    }

    /// What the search found, given `after`, the block [`Step::Joined`]
    /// named.
    pub fn found(self, after: BlockRef) -> Found {
        let mut blocks = self.above;
        blocks.push(self.lowest);
        blocks.reverse();

        blocks.retain(|block| block.header.number > after.height);

        Found { after, blocks }
    }
}

/// What a [`Rejoin`] found: the blocks that join the trail, lowest first, and
/// the block they follow, which is on the trail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub after: BlockRef,
    pub blocks: Vec<Block>,
}

/// Why [`rejoin`] found no place where a block joins a trail.
#[derive(Debug, thiserror::Error)]
pub enum RejoinError {
    /// The node could not give a parent, or gave a block that is not it.
    #[error(transparent)]
    Node(#[from] Error),
    /// The new fork joins the chain below every block remembered, where the
    /// source never sent one.
    #[error(transparent)]
    TooDeep(#[from] TooDeep),
}

/// Finds where `block` joins `trail`, fetching its parents from `client` as a
/// [`Rejoin`] asks for them. A fork that joins the chain below the trail is
/// refused: the block it joins after was never sent, so resetting to it would
/// drop the fork's blocks between the real fork point and it.
pub async fn rejoin(
    client: &mut Client,
    trail: &Trail,
    block: Block,
) -> Result<Found, RejoinError> {
    let mut search = Rejoin::from(block);

    loop {
        match search.step(trail) {
            Step::Fetch(parent) => {
                // A node that pruned the block cannot answer: say so and
                // stop, rather than ask again for a block it will not have.
                let block = client.block_if_kept(&parent).await?.ok_or_else(|| {
                    Error::Shape(format!(
                        "the node no longer has block {}",
                        hex::encode(parent)
                    ))
                })?;

                search.add(block)?
            }
            Step::Joined(after) => return Ok(search.found(after)),
            Step::Beyond(lowest) => return Err(trail.too_deep(lowest).into()),
        }
    }
}

/// What a node has of the blocks on a trail that a follower may start after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartOnNode {
    /// The node has the highest block, or the trail is empty.
    Highest,
    /// The node has another block at the highest one's height, and has this
    /// older block of the trail.
    Older(BlockRef),
    /// The node has no block yet at the height of this block of the trail.
    NotReached(BlockRef),
    /// The node has none of the blocks. At the height of `highest`, the
    /// highest one, it has the block with the hash `node`.
    Missing { highest: BlockRef, node: Hash },
}

/// Asks `client` for the blocks on `trail`, highest first, until the node has
/// one or has no block at its height.
pub async fn find_start(client: &mut Client, trail: &Trail) -> Result<StartOnNode, Error> {
    let mut starts = trail.newest_first();

    let Some(highest) = starts.next() else {
        return Ok(StartOnNode::Highest);
    };

    let node = match client.block_hash(highest.height).await? {
        Some(hash) if hash == highest.hash => return Ok(StartOnNode::Highest),
        Some(hash) => hash,
        None => return Ok(StartOnNode::NotReached(highest)),
    };

    for older in starts {
        match client.block_hash(older.height).await? {
            Some(hash) if hash == older.hash => return Ok(StartOnNode::Older(older)),
            Some(_) => {}
            None => return Ok(StartOnNode::NotReached(older)),
        }
    }

    Ok(StartOnNode::Missing { highest, node })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A header at `height` with `parent` as its parent hash. `fork` sets its
    /// state root, so two forks' blocks at one height differ.
    fn header(height: u64, parent: Hash, fork: u8) -> Header {
        Header {
            parent_hash: parent,
            number: height,
            state_root: [fork; 32],
            extrinsics_root: [0; 32],
            digest: vec![],
        }
    }

    /// A chain of blocks from height `from` to `to`, the first one a child of
    /// `parent`, all on `fork`.
    fn chain(parent: Hash, from: u64, to: u64, fork: u8) -> Vec<Block> {
        let mut parent = parent;
        let mut blocks = vec![];

        for height in from..=to {
            let block = Block {
                header: header(height, parent, fork),
                extrinsics: vec![],
            };
            parent = block.hash();
            blocks.push(block);
        }

        blocks
    }

    fn refs(blocks: &[Block]) -> Vec<BlockRef> {
        blocks
            .iter()
            .map(|block| block.header.block_ref())
            .collect()
    }

    /// A trail holding `blocks`, with room for `capacity`.
    fn trail_of(blocks: &[Block], capacity: usize) -> Trail {
        let mut trail = Trail::new(capacity);

        for block in blocks {
            trail.push(block.header.block_ref());
        }

        trail
    }

    /// Runs a search from `first` against `trail`, fetching parents from
    /// `node`, and gives what it found.
    fn search(trail: &Trail, node: &[Block], first: Block) -> Result<Found, BlockRef> {
        let mut rejoin = Rejoin::from(first);

        for _ in 0..1000 {
            match rejoin.step(trail) {
                Step::Fetch(hash) => {
                    let parent = node.iter().find(|block| block.hash() == hash).unwrap();
                    rejoin.add(parent.clone()).unwrap();
                }
                Step::Joined(after) => return Ok(rejoin.found(after)),
                Step::Beyond(lowest) => return Err(lowest),
            }
        }

        panic!("the search did not end");
    }

    #[test]
    fn a_trail_keeps_its_newest_blocks_up_to_its_capacity() {
        let blocks = chain([0; 32], 0, 9, 1);
        let trail = trail_of(&blocks, 4);

        assert_eq!(trail.last(), Some(blocks[9].header.block_ref()));
        assert_eq!(
            trail.newest_first().collect::<Vec<_>>(),
            refs(&blocks[6..]).into_iter().rev().collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_trail_from_saved_blocks_sorts_them_and_keeps_the_highest() {
        let blocks = chain([0; 32], 0, 9, 1);
        let saved = [7, 2, 9, 5].map(|height| blocks[height].header.block_ref());

        let trail = Trail::from_blocks(saved, 3);

        assert_eq!(
            trail.newest_first().collect::<Vec<_>>(),
            [9, 7, 5].map(|height| blocks[height].header.block_ref())
        );
    }

    #[test]
    fn rewinding_drops_the_blocks_above() {
        let blocks = chain([0; 32], 0, 5, 1);
        let mut trail = trail_of(&blocks, 10);

        assert!(trail.rewind(&blocks[3].header.block_ref()));
        assert_eq!(trail.last(), Some(blocks[3].header.block_ref()));

        let other = chain([0; 32], 0, 0, 2);
        assert!(!trail.rewind(&other[0].header.block_ref()));
        assert_eq!(trail.last(), Some(blocks[3].header.block_ref()));
    }

    #[test]
    fn places_against_a_trail() {
        let blocks = chain([0; 32], 0, 5, 1);
        let trail = trail_of(&blocks[2..], 10);

        let next = chain(blocks[5].hash(), 6, 6, 1);
        let sibling = chain(blocks[4].hash(), 5, 5, 2);
        let deeper = chain(blocks[3].hash(), 4, 5, 2);
        let off = chain(blocks[1].hash(), 2, 2, 2);

        assert_eq!(trail.place(&blocks[4].header), Place::On);
        assert_eq!(
            trail.place(&next[0].header),
            Place::After(blocks[5].header.block_ref())
        );
        assert_eq!(
            trail.place(&sibling[0].header),
            Place::After(blocks[4].header.block_ref())
        );
        assert_eq!(trail.place(&deeper[1].header), Place::Unknown);
        assert_eq!(trail.place(&off[0].header), Place::Beyond);
    }

    #[test]
    fn the_genesis_block_off_the_trail_is_beyond_it() {
        let trail = trail_of(&chain([0; 32], 0, 3, 1), 10);
        let other_genesis = chain([0; 32], 0, 0, 2);

        assert_eq!(trail.place(&other_genesis[0].header), Place::Beyond);
    }

    #[test]
    fn a_low_head_is_placed_only_against_a_block_at_its_height() {
        let blocks = chain([0; 32], 0, 9, 1);
        let mut trail = Trail::from_blocks(refs(&[blocks[3].clone(), blocks[8].clone()]), 10);
        trail.push(blocks[9].header.block_ref());

        let sibling_of_9 = chain(blocks[8].hash(), 9, 9, 2);
        let next = chain(blocks[9].hash(), 10, 10, 1);

        assert!(!trail.cannot_place(&sibling_of_9[0].header), "same height");
        assert!(!trail.cannot_place(&next[0].header), "past the last block");
        assert!(
            trail.cannot_place(&blocks[6].header),
            "in a gap of the trail"
        );
        assert!(trail.cannot_place(&blocks[1].header), "below the trail");
    }

    #[test]
    fn the_next_block_joins_after_the_last_one() {
        let blocks = chain([0; 32], 0, 5, 1);
        let trail = trail_of(&blocks, 10);
        let next = chain(blocks[5].hash(), 6, 6, 1);

        assert_eq!(
            search(&trail, &next, next[0].clone()),
            Ok(Found {
                after: blocks[5].header.block_ref(),
                blocks: next.clone(),
            })
        );
    }

    #[test]
    fn a_fork_joins_after_the_last_block_both_forks_share() {
        let blocks = chain([0; 32], 0, 8, 1);
        let trail = trail_of(&blocks, 10);
        let fork = chain(blocks[5].hash(), 6, 10, 2);

        assert_eq!(
            search(&trail, &fork, fork[4].clone()),
            Ok(Found {
                after: blocks[5].header.block_ref(),
                blocks: fork.clone(),
            })
        );
    }

    #[test]
    fn a_block_on_the_trail_joins_with_nothing_to_add() {
        let blocks = chain([0; 32], 0, 5, 1);
        let trail = trail_of(&blocks, 10);

        assert_eq!(
            search(&trail, &blocks, blocks[3].clone()),
            Ok(Found {
                after: blocks[3].header.block_ref(),
                blocks: vec![],
            })
        );
    }

    #[test]
    fn a_fork_deeper_than_the_trail_is_refused() {
        let blocks = chain([0; 32], 0, 9, 1);
        let trail = trail_of(&blocks, 4);
        let fork = chain(blocks[4].hash(), 5, 12, 2);

        // The search leaves the trail at block 7, whose parent is fork block
        // 6: the source never sent that block, so it cannot reset the sink to
        // it. Block 6 is where the fork leaves the chain the source sent, and
        // resetting to it would drop it.
        assert_eq!(
            search(&trail, &fork, fork[7].clone()),
            Err(fork[2].header.block_ref())
        );
    }

    #[test]
    fn the_genesis_block_off_the_trail_is_refused() {
        let blocks = chain([0; 32], 0, 9, 1);
        let trail = trail_of(&blocks, 4);
        let other = chain([0; 32], 0, 3, 2);

        assert_eq!(
            search(&trail, &other, other[3].clone()),
            Err(other[3].header.block_ref())
        );
    }

    #[test]
    fn a_parent_that_is_not_the_one_asked_for_is_refused() {
        let blocks = chain([0; 32], 0, 5, 1);
        let trail = trail_of(&blocks[..2], 10);
        let mut rejoin = Rejoin::from(blocks[5].clone());

        assert!(matches!(rejoin.step(&trail), Step::Fetch(_)));
        assert!(
            rejoin.add(blocks[3].clone()).is_err(),
            "not one block lower"
        );

        let other = chain(blocks[3].hash(), 4, 4, 2);
        assert!(rejoin.add(other[0].clone()).is_err(), "another hash");

        assert!(rejoin.add(blocks[4].clone()).is_ok());
    }
}
