//! Holds whole blocks back until they are deep enough in the chain, so that a
//! rollback that lands among them never reaches the sink.
//!
//! The buffer counts blocks, not records: the records that share a point
//! form one block. It holds the newest `min_depth` blocks and sends a block
//! on, all its records together and in order, once `min_depth` newer blocks
//! have arrived after it. It remembers where the sink is, as a `Sink`: the
//! point of the last block it sent on, or the point of the last reset, or,
//! after an undo it sent on, only an upper bound, because the undo took off
//! the block the sink was at and the buffer does not know which block came
//! before it.
//!
//! A rollback is a reset to a point, which stays on the chain while every
//! other block at its number or after it leaves, or an undo of a point, which
//! takes that block and every block after it off the chain. Its rule:
//!
//! - Held blocks the rollback takes off the chain are dropped. Held blocks
//!   older than it stay, even when the target is a block the buffer never
//!   held (one that had no records, for example).
//! - If the rollback does not take off the point where the sink is, the sink
//!   has received nothing it takes off, so it is absorbed: nothing is sent
//!   on. This covers a target the buffer still holds before the rollback
//!   (even after an earlier undo was sent on), a target newer than the last
//!   block sent, a reset to the last block sent itself, a reset that does not
//!   end the chain below a block an undo sent on took off, and the further
//!   undos of a block the buffer already dropped.
//! - If it does, the buffer sends the rollback on and remembers where the
//!   sink is: at the rollback's point for a reset, and below it for an undo.
//!   Held blocks the rollback leaves on the chain are not lost: for a reset
//!   they are sent just before it so the sink stays in order, and after an
//!   undo they stay held and are sent on once they are deep enough. A reset
//!   to `Origin` takes off every block, so it is sent on once anything has
//!   been sent; an undo of `Origin` takes off every held block.
//! - Before anything has been sent or held, a reset is sent on, so that the
//!   reset a source opens with still reaches the sink.
//!
//! With `min_depth = d`, a fork that takes back up to `d` blocks is hidden
//! from the sink: the block both forks share is held, or it is the last
//! block sent. A deeper fork reaches the sink. A `min_depth` of 0 sends every
//! event on unchanged.
//!
//! Memory is bounded by the records in at most `min_depth + 1` blocks (a
//! block with more records takes more memory) and one remembered point.

use std::collections::VecDeque;

use gasket::framework::*;
use serde::Deserialize;
use tracing::{debug, info};

use crate::framework::*;

/// A rollback, by what it takes off the chain.
enum Rollback {
    /// The chain now ends at this point.
    Reset(Point),
    /// This block is off the chain, with every block after it.
    Undo(Point),
}

impl Rollback {
    /// Whether the rollback takes the block at `point` off the chain.
    fn removes(&self, point: &Point) -> bool {
        match self {
            Rollback::Reset(to) => point != to && point.index() >= to.index(),
            Rollback::Undo(Point::Origin) => matches!(point, Point::Specific(..)),
            Rollback::Undo(off) => point == off || point.index() > off.index(),
        }
    }

    fn point(&self) -> &Point {
        match self {
            Rollback::Reset(point) | Rollback::Undo(point) => point,
        }
    }
}

/// Where the sink is, as far as the buffer can tell.
#[derive(Debug)]
enum Sink {
    /// The sink is at this point: the last block sent on, or the point of
    /// the last reset sent on. Nothing after it was sent.
    At(Point),
    /// The sink is at some block below this one, which block is not known.
    /// An undo sent on took off the block the sink was at, and the buffer
    /// does not remember which block came before it. This point itself was
    /// sent on, though, so the undos of its other records still reach the
    /// sink.
    Below(Point),
}

/// The blocks held back and where the sink is, and what to send on for each
/// event that arrives. The module docs give the rule.
struct Buffer {
    min_depth: usize,
    /// Whole blocks, oldest first, each with its records in order.
    held: VecDeque<(Point, Vec<Record>)>,
    /// Where the sink is: the point of the last block or reset sent on, or
    /// the bound an undo sent on left.
    sink: Option<Sink>,
}

impl Buffer {
    fn new(min_depth: usize) -> Self {
        Self {
            min_depth,
            held: VecDeque::new(),
            sink: None,
        }
    }

    /// Takes one event from upstream and gives the events to send
    /// downstream, in order.
    fn take(&mut self, event: ChainEvent) -> Vec<ChainEvent> {
        if self.min_depth == 0 {
            return vec![event];
        }

        match event {
            ChainEvent::Apply(point, record) => self.apply(point, record),
            ChainEvent::Reset(point) => {
                let rollback = Rollback::Reset(point.clone());
                self.roll_back(rollback, ChainEvent::Reset(point))
            }
            ChainEvent::Undo(point, record) => {
                let rollback = Rollback::Undo(point.clone());
                self.roll_back(rollback, ChainEvent::Undo(point, record))
            }
        }
    }

    fn apply(&mut self, point: Point, record: Record) -> Vec<ChainEvent> {
        match self.held.back_mut() {
            Some((newest, records)) if *newest == point => records.push(record),
            _ => self.held.push_back((point, vec![record])),
        }

        let ready = self.held.len().saturating_sub(self.min_depth);
        let mut out = vec![];

        for (point, records) in self.held.drain(..ready) {
            out.extend(
                records
                    .into_iter()
                    .map(|record| ChainEvent::Apply(point.clone(), record)),
            );
            self.sink = Some(Sink::At(point));
        }

        out
    }

    fn roll_back(&mut self, rollback: Rollback, event: ChainEvent) -> Vec<ChainEvent> {
        let opening = self.sink.is_none() && self.held.is_empty();

        // Whether the rollback targets a block the buffer still holds, before
        // the rollback removes anything. The sink never saw a held block, so
        // a rollback to one is absorbed even after an undo was sent on.
        let target_held = self.held.iter().any(|(point, _)| point == rollback.point());

        // The blocks the rollback takes off the chain leave the buffer. The
        // ones it leaves on the chain stay, even when they are older than its
        // point, and are sent on once they are deep enough.
        self.held.retain(|(point, _)| !rollback.removes(point));

        let reaches_sink = match &self.sink {
            Some(Sink::At(sent)) => !target_held && rollback.removes(sent),
            // The sink is somewhere below the undone block, at one the
            // buffer cannot name. An undo may reach it when it takes off a
            // block below that one, or the undone block's other records. A
            // reset may reach it only when it ends the chain strictly below
            // that block. A target the buffer held never does: the sink is
            // below every block held.
            Some(Sink::Below(undone)) => {
                !target_held
                    && match &rollback {
                        Rollback::Reset(to) => to.index() < undone.index(),
                        Rollback::Undo(off) => off == undone || off.index() < undone.index(),
                    }
            }
            None => opening && matches!(rollback, Rollback::Reset(_)),
        };

        if !reaches_sink {
            debug!(point = ?rollback.point(), "rollback within the buffer");
            return vec![];
        }

        info!(point = ?rollback.point(), "rollback beyond the buffer, sending it on");

        let mut out = Vec::new();

        // A forwarded reset leaves any remaining held blocks older than its
        // point on the chain. Send them before the reset so the sink sees
        // them in chain order instead of after it.
        if let Rollback::Reset(_) = &rollback {
            for (point, records) in self.held.drain(..) {
                out.extend(
                    records
                        .into_iter()
                        .map(|record| ChainEvent::Apply(point.clone(), record)),
                );
            }
        }

        // A reset leaves the sink at its point. An undo takes off the block
        // the sink was at, so all that is known is that it is below it.
        self.sink = Some(match &rollback {
            Rollback::Reset(point) => Sink::At(point.clone()),
            Rollback::Undo(point) => Sink::Below(point.clone()),
        });

        out.push(event);
        out
    }
}

#[derive(Stage)]
#[stage(name = "rollback-buffer", unit = "ChainEvent", worker = "Worker")]
pub struct Stage {
    pub input: FilterInputPort,
    pub output: FilterOutputPort,

    min_depth: usize,

    #[metric]
    ops_count: gasket::metrics::Counter,
}

pub struct Worker {
    buffer: Buffer,
}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(stage: &Stage) -> Result<Self, WorkerError> {
        Ok(Self {
            buffer: Buffer::new(stage.min_depth),
        })
    }

    async fn schedule(
        &mut self,
        stage: &mut Stage,
    ) -> Result<WorkSchedule<ChainEvent>, WorkerError> {
        let msg = stage.input.recv().await.or_panic()?;
        Ok(WorkSchedule::Unit(msg.payload))
    }

    async fn execute(&mut self, unit: &ChainEvent, stage: &mut Stage) -> Result<(), WorkerError> {
        for event in self.buffer.take(unit.clone()) {
            stage.output.send(event.into()).await.or_panic()?;
        }

        stage.ops_count.inc(1);

        Ok(())
    }
}

#[derive(Deserialize)]
pub struct Config {
    pub min_depth: usize,
}

impl Config {
    pub fn bootstrapper(self, _ctx: &Context) -> Result<Stage, Error> {
        info!(capacity = ?self.min_depth, "buffer filter capacity");

        let stage = Stage {
            min_depth: self.min_depth,
            ops_count: Default::default(),
            input: Default::default(),
            output: Default::default(),
        };

        Ok(stage)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The block at `height` on `fork`.
    fn block(height: u64, fork: char) -> Point {
        Point::Specific(height, format!("{height}{fork}").into_bytes())
    }

    fn apply(height: u64, fork: char) -> ChainEvent {
        apply_record(height, fork, "")
    }

    /// One of several records of the block at `height` on `fork`.
    fn apply_record(height: u64, fork: char, part: &str) -> ChainEvent {
        let label = format!("{height}{fork}{part}");
        ChainEvent::Apply(block(height, fork), Record::GenericJson(json!(label)))
    }

    fn undo(height: u64, fork: char) -> ChainEvent {
        undo_record(height, fork, "")
    }

    /// The undo of one of several records of the block at `height` on `fork`.
    fn undo_record(height: u64, fork: char, part: &str) -> ChainEvent {
        let label = format!("{height}{fork}{part}");
        ChainEvent::Undo(block(height, fork), Record::GenericJson(json!(label)))
    }

    fn reset(height: u64, fork: char) -> ChainEvent {
        ChainEvent::Reset(block(height, fork))
    }

    /// An event as its action and its record's label, or its point for a
    /// reset.
    fn describe(event: ChainEvent) -> String {
        match event {
            ChainEvent::Apply(_, Record::GenericJson(label)) => {
                format!("apply {}", label.as_str().unwrap())
            }
            ChainEvent::Undo(_, Record::GenericJson(label)) => {
                format!("undo {}", label.as_str().unwrap())
            }
            ChainEvent::Reset(Point::Origin) => "reset origin".to_owned(),
            ChainEvent::Reset(point) => {
                format!("reset {}", String::from_utf8_lossy(point.id()))
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Feeds `events` to a buffer and describes what it sends on.
    fn feed(buffer: &mut Buffer, events: impl IntoIterator<Item = ChainEvent>) -> Vec<String> {
        events
            .into_iter()
            .flat_map(|event| buffer.take(event))
            .map(describe)
            .collect()
    }

    /// Feeds `events` to a filter with `min_depth` and gives what it sends
    /// on.
    fn run(min_depth: usize, events: Vec<ChainEvent>) -> Vec<String> {
        let mut buffer = Buffer::new(min_depth);
        feed(&mut buffer, events)
    }

    #[test]
    fn records_are_sent_once_they_are_min_depth_deep() {
        let events = (1..=5).map(|height| apply(height, 'a')).collect();

        assert_eq!(run(3, events), ["apply 1a", "apply 2a"]);
    }

    #[test]
    fn a_reset_inside_the_buffer_keeps_the_block_both_forks_share() {
        let mut events: Vec<_> = (1..=5).map(|height| apply(height, 'a')).collect();
        events.push(reset(3, 'a'));
        events.extend((4..=7).map(|height| apply(height, 'b')));

        let sent = run(3, events);

        assert!(sent.contains(&"apply 3a".to_owned()), "{sent:?}");
    }

    #[test]
    fn a_reset_inside_the_buffer_is_not_sent_on() {
        let mut events: Vec<_> = (1..=5).map(|height| apply(height, 'a')).collect();
        events.push(reset(3, 'a'));

        assert_eq!(run(3, events), ["apply 1a", "apply 2a"]);
    }

    #[test]
    fn after_a_reset_inside_the_buffer_the_final_chain_is_sent_once_and_in_order() {
        let mut events: Vec<_> = (1..=5).map(|height| apply(height, 'a')).collect();
        events.push(reset(3, 'a'));
        events.extend((4..=7).map(|height| apply(height, 'b')));

        assert_eq!(
            run(3, events),
            ["apply 1a", "apply 2a", "apply 3a", "apply 4b"]
        );
    }

    #[test]
    fn a_reset_to_the_last_block_sent_is_not_sent_on() {
        let mut events: Vec<_> = (1..=4).map(|height| apply(height, 'a')).collect();
        events.push(reset(2, 'a'));
        events.extend((3..=5).map(|height| apply(height, 'b')));

        assert_eq!(run(2, events), ["apply 1a", "apply 2a", "apply 3b"]);
    }

    #[test]
    fn a_reset_older_than_the_last_block_sent_is_sent_on_and_empties_the_buffer() {
        let mut events: Vec<_> = (1..=4).map(|height| apply(height, 'a')).collect();
        events.push(reset(1, 'a'));
        events.extend((2..=4).map(|height| apply(height, 'b')));

        assert_eq!(
            run(2, events),
            ["apply 1a", "apply 2a", "reset 1a", "apply 2b"]
        );
    }

    #[test]
    fn a_reset_to_a_block_the_buffer_never_saw_older_than_the_last_block_sent_is_sent_on() {
        let mut events: Vec<_> = [10, 20, 30, 40].map(|height| apply(height, 'a')).into();
        events.push(reset(15, 'a'));
        events.extend([20, 30, 40].map(|height| apply(height, 'b')));

        assert_eq!(
            run(2, events),
            ["apply 10a", "apply 20a", "reset 15a", "apply 20b"]
        );
    }

    #[test]
    fn an_undo_inside_the_buffer_takes_the_undone_block_out() {
        let mut events: Vec<_> = (1..=4).map(|height| apply(height, 'a')).collect();
        events.push(undo(4, 'a'));
        events.push(undo(3, 'a'));
        events.extend((3..=6).map(|height| apply(height, 'b')));

        assert_eq!(run(3, events), ["apply 1a", "apply 2a", "apply 3b"]);
    }

    #[test]
    fn an_undo_older_than_the_buffer_is_sent_on_and_empties_the_buffer() {
        let mut events: Vec<_> = (1..=3).map(|height| apply(height, 'a')).collect();
        events.push(undo(1, 'a'));
        events.extend((2..=4).map(|height| apply(height, 'b')));

        assert_eq!(run(2, events), ["apply 1a", "undo 1a", "apply 2b"]);
    }

    #[test]
    fn an_undo_after_a_forwarded_undo_keeps_the_blocks_below_it() {
        // 10a, 20a and 30a are sent. Undoing 30a tells the sink to go back
        // below it, to a block the buffer cannot name. The new fork then
        // starts at 25, which is older than the last block sent was.
        let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
        events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
        events.extend([apply(25, 'b'), apply(26, 'b'), undo(26, 'b')]);
        events.extend([apply(27, 'b'), apply(28, 'b'), apply(29, 'b')]);

        assert_eq!(
            run(2, events),
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                // 25b is older than the block that was undone, and the
                // rollback did not take it off the chain, so it is kept and
                // sent on once it is deep enough. The undo of 26b targets a
                // held block, so it is absorbed.
                "apply 25b",
                "apply 27b",
            ]
        );
    }

    #[test]
    fn undos_of_held_blocks_after_a_forwarded_undo_are_absorbed() {
        let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
        events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
        events.extend([apply(25, 'b'), apply(26, 'b'), undo(26, 'b'), undo(25, 'b')]);
        events.extend([apply(27, 'b'), apply(28, 'b'), apply(29, 'b')]);

        assert_eq!(
            run(2, events),
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                "apply 27b",
            ]
        );
    }

    #[test]
    fn a_reset_at_the_same_index_as_a_forwarded_undo_is_absorbed() {
        let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
        events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
        events.push(reset(30, 'b'));
        events.extend([apply(30, 'b'), apply(31, 'b'), apply(32, 'b')]);

        assert_eq!(
            run(2, events),
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                "apply 30b",
            ]
        );
    }

    #[test]
    fn a_forwarded_reset_sends_older_held_blocks_before_the_reset() {
        let mut buffer = Buffer::new(2);

        let mut sent = feed(
            &mut buffer,
            [10, 20, 30, 40, 50].map(|height| apply(height, 'a')),
        );
        sent.extend(feed(
            &mut buffer,
            [undo(50, 'a'), undo(40, 'a'), undo(30, 'a')],
        ));
        assert_eq!(sent, ["apply 10a", "apply 20a", "apply 30a", "undo 30a"]);
        assert!(matches!(&buffer.sink, Some(Sink::Below(_))));

        sent.extend(feed(&mut buffer, [apply(25, 'b'), apply(26, 'b')]));
        assert_eq!(sent.len(), 4);
        assert!(matches!(&buffer.sink, Some(Sink::Below(_))));

        sent.extend(feed(&mut buffer, [reset(27, 'b')]));
        assert_eq!(
            sent,
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                "apply 25b",
                "apply 26b",
                "reset 27b",
            ]
        );
        assert!(matches!(&buffer.sink, Some(Sink::At(point)) if *point == block(27, 'b')));

        sent.extend(feed(
            &mut buffer,
            [apply(28, 'b'), apply(29, 'b'), apply(30, 'b')],
        ));
        assert_eq!(sent.last().unwrap(), "apply 28b");
    }

    #[test]
    fn a_reset_to_a_held_block_after_a_forwarded_undo_is_absorbed() {
        // The sink is below 30a, and 25b and 26b are held. A reset to 26b
        // leaves both on the chain, so nothing the sink has is taken off.
        let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
        events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
        events.extend([apply(25, 'b'), apply(26, 'b'), reset(26, 'b')]);
        events.extend([apply(27, 'b'), apply(28, 'b')]);

        assert_eq!(
            run(2, events),
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                "apply 25b",
                "apply 26b"
            ]
        );
    }

    #[test]
    fn a_reset_below_the_sink_after_a_forwarded_undo_reaches_it() {
        let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
        events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
        events.push(reset(20, 'a'));
        events.extend([21, 22, 23, 24].map(|height| apply(height, 'b')));

        assert_eq!(
            run(2, events),
            [
                "apply 10a",
                "apply 20a",
                "apply 30a",
                "undo 30a",
                "reset 20a",
                "apply 21b",
                "apply 22b",
            ]
        );
    }

    #[test]
    fn several_records_of_one_block_are_all_sent_in_order() {
        let events = vec![
            apply_record(1, 'a', "-tx1"),
            apply_record(1, 'a', "-tx2"),
            apply(2, 'a'),
            apply(3, 'a'),
        ];

        assert_eq!(run(1, events), ["apply 1a-tx1", "apply 1a-tx2", "apply 2a"]);
    }

    #[test]
    fn per_record_undos_of_held_blocks_keep_the_older_blocks_and_send_nothing() {
        // Held: 1a, then b and c of block 2, then d of block 3.
        let mut events = vec![
            apply(1, 'a'),
            apply_record(2, 'a', "b"),
            apply_record(2, 'a', "c"),
            apply_record(3, 'a', "d"),
            undo_record(3, 'a', "d"),
            undo_record(2, 'a', "b"),
            undo_record(2, 'a', "c"),
        ];
        events.extend((2..=5).map(|height| apply(height, 'x')));

        assert_eq!(run(4, events), ["apply 1a"]);
    }

    #[test]
    fn a_block_is_held_whole_so_its_undos_never_reach_the_sink_half_sent() {
        let mut events = vec![
            apply_record(2, 'a', "b"),
            apply_record(2, 'a', "c"),
            undo_record(2, 'a', "b"),
            undo_record(2, 'a', "c"),
        ];
        events.extend((2..=3).map(|height| apply(height, 'x')));

        assert_eq!(run(1, events), ["apply 2x"]);
    }

    #[test]
    fn a_reset_to_a_block_that_never_reached_the_buffer_keeps_the_older_blocks() {
        // Block 11 had no record, so the buffer never saw it.
        let mut events = vec![
            apply(10, 'a'),
            apply(12, 'b'),
            apply(13, 'c'),
            reset(11, 'a'),
        ];
        events.extend((12..=14).map(|height| apply(height, 'x')));

        assert_eq!(run(3, events), ["apply 10a"]);
    }

    /// What a filter with `min_depth` 3 sends after blocks 1a to 10a, when
    /// the source then takes back the newest `depth` blocks with `rollback`
    /// and sends a new fork.
    fn fork_of_depth(depth: u64, rollback: fn(u64, u64) -> Vec<ChainEvent>) -> Vec<String> {
        let mut events: Vec<_> = (1..=10).map(|height| apply(height, 'a')).collect();
        events.extend(rollback(10 - depth, 10));
        events.extend((11 - depth..=13).map(|height| apply(height, 'b')));

        run(3, events).split_off(7)
    }

    /// A reset to the block both forks share.
    fn by_reset(shared: u64, _tip: u64) -> Vec<ChainEvent> {
        vec![reset(shared, 'a')]
    }

    /// An undo of each block taken back, newest first.
    fn by_undos(shared: u64, tip: u64) -> Vec<ChainEvent> {
        (shared + 1..=tip)
            .rev()
            .map(|height| undo(height, 'a'))
            .collect()
    }

    #[test]
    fn a_fork_up_to_min_depth_blocks_deep_is_hidden_from_the_sink() {
        // One block less than min_depth: the shared block is held.
        assert_eq!(
            fork_of_depth(2, by_reset),
            ["apply 8a", "apply 9b", "apply 10b"]
        );
        assert_eq!(
            fork_of_depth(2, by_undos),
            ["apply 8a", "apply 9b", "apply 10b"]
        );

        // Exactly min_depth: the shared block is the last block sent.
        assert_eq!(
            fork_of_depth(3, by_reset),
            ["apply 8b", "apply 9b", "apply 10b"]
        );
        assert_eq!(
            fork_of_depth(3, by_undos),
            ["apply 8b", "apply 9b", "apply 10b"]
        );
    }

    #[test]
    fn a_fork_deeper_than_min_depth_reaches_the_sink() {
        assert_eq!(
            fork_of_depth(4, by_reset),
            ["reset 6a", "apply 7b", "apply 8b", "apply 9b", "apply 10b"]
        );
        assert_eq!(
            fork_of_depth(4, by_undos),
            ["undo 7a", "apply 7b", "apply 8b", "apply 9b", "apply 10b"]
        );
    }

    #[test]
    fn the_reset_a_source_opens_with_reaches_the_sink() {
        let mut events = vec![reset(5, 'a')];
        events.extend((6..=8).map(|height| apply(height, 'a')));

        assert_eq!(run(2, events), ["reset 5a", "apply 6a"]);
    }

    #[test]
    fn an_opening_reset_to_origin_reaches_the_sink() {
        let mut events = vec![ChainEvent::Reset(Point::Origin)];
        events.extend((0..=2).map(|height| apply(height, 'a')));

        assert_eq!(run(2, events), ["reset origin", "apply 0a"]);
    }

    #[test]
    fn a_reset_to_origin_after_blocks_were_sent_reaches_the_sink() {
        let mut events: Vec<_> = (0..=3).map(|height| apply(height, 'a')).collect();
        events.push(ChainEvent::Reset(Point::Origin));
        events.extend((0..=2).map(|height| apply(height, 'b')));

        assert_eq!(
            run(2, events),
            ["apply 0a", "apply 1a", "reset origin", "apply 0b"]
        );
    }

    #[test]
    fn a_reset_to_origin_before_any_block_was_sent_drops_the_held_blocks_only() {
        let mut events: Vec<_> = (0..=1).map(|height| apply(height, 'a')).collect();
        events.push(ChainEvent::Reset(Point::Origin));
        events.extend((0..=2).map(|height| apply(height, 'b')));

        assert_eq!(run(2, events), ["apply 0b"]);
    }

    #[test]
    fn every_undo_of_a_block_already_sent_reaches_the_sink() {
        let events = vec![
            apply_record(1, 'a', "x"),
            apply_record(1, 'a', "y"),
            apply(2, 'a'),
            undo(2, 'a'),
            undo_record(1, 'a', "x"),
            undo_record(1, 'a', "y"),
        ];

        assert_eq!(
            run(1, events),
            ["apply 1ax", "apply 1ay", "undo 1ax", "undo 1ay"]
        );
    }

    #[test]
    fn after_undos_reach_the_sink_the_undos_of_a_new_fork_it_never_saw_do_not() {
        let mut events: Vec<_> = (1..=5).map(|height| apply(height, 'a')).collect();
        // 1a to 3a are sent; 5a and 4a are dropped, the undos of 3a and 2a go on.
        events.extend([undo(5, 'a'), undo(4, 'a'), undo(3, 'a'), undo(2, 'a')]);
        // A new fork from 1a, taken back before any of it is sent.
        events.extend([
            apply_record(2, 'b', "x"),
            apply_record(2, 'b', "y"),
            apply(3, 'b'),
            undo(3, 'b'),
            undo_record(2, 'b', "x"),
            undo_record(2, 'b', "y"),
        ]);
        events.extend((2..=4).map(|height| apply(height, 'c')));

        assert_eq!(
            run(2, events),
            ["apply 1a", "apply 2a", "apply 3a", "undo 3a", "undo 2a", "apply 2c"]
        );
    }

    #[test]
    fn an_undo_of_origin_reaches_the_sink_for_a_block_at_index_zero() {
        let events = vec![
            ChainEvent::Apply(block(0, 'a'), Record::GenericJson(json!("0a"))),
            apply(1, 'a'),
            ChainEvent::Undo(Point::Origin, Record::GenericJson(json!("origin"))),
        ];

        assert_eq!(run(1, events), ["apply 0a", "undo origin"]);
    }

    #[test]
    fn an_undo_of_origin_removes_a_held_block_at_index_zero() {
        let mut buffer = Buffer::new(2);
        feed(&mut buffer, [apply(0, 'a'), apply(1, 'a')]);
        assert_eq!(buffer.held.len(), 2);

        let sent = feed(
            &mut buffer,
            [ChainEvent::Undo(
                Point::Origin,
                Record::GenericJson(json!("origin")),
            )],
        );

        assert!(sent.is_empty());
        assert!(buffer.held.is_empty());
    }

    #[test]
    fn a_min_depth_of_zero_sends_every_event_on_unchanged() {
        let events = vec![
            reset(1, 'a'),
            apply(2, 'a'),
            apply(3, 'a'),
            undo(3, 'a'),
            reset(2, 'a'),
            apply(3, 'b'),
        ];

        assert_eq!(
            run(0, events),
            ["reset 1a", "apply 2a", "apply 3a", "undo 3a", "reset 2a", "apply 3b"]
        );
    }
}
