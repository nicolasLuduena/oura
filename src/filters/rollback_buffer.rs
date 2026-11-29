use std::collections::{HashMap, VecDeque};

use gasket::framework::*;
use serde::Deserialize;
use tracing::info;

use crate::framework::*;

/// What a rollback did to the buffer.
enum RollbackEffect {
    /// The point was in the buffer. Only newer points were dropped.
    Handled,
    /// The point was not in the buffer. The whole buffer was dropped.
    OutOfScope,
}

/// Points waiting to reach a minimum depth, oldest first.
///
/// It tracks points only. The worker keeps the records next to it, keyed by
/// point.
#[derive(Debug, Default)]
struct Buffer {
    points: VecDeque<Point>,
}

impl Buffer {
    /// Adds a point as the newest one.
    fn roll_forward(&mut self, point: Point) {
        self.points.push_back(point);
    }

    /// Removes and returns the oldest points, leaving the newest `min_depth`.
    fn pop_with_depth(&mut self, min_depth: usize) -> Vec<Point> {
        match self.points.len().checked_sub(min_depth) {
            Some(ready) => self.points.drain(..ready).collect(),
            None => vec![],
        }
    }

    /// Drops every point newer than `point`. If `point` is not in the buffer,
    /// drops everything.
    fn roll_back(&mut self, point: &Point) -> RollbackEffect {
        match self.points.iter().position(|p| p == point) {
            Some(i) => {
                self.points.truncate(i + 1);
                RollbackEffect::Handled
            }
            None => {
                self.points.clear();
                RollbackEffect::OutOfScope
            }
        }
    }

    fn size(&self) -> usize {
        self.points.len()
    }

    fn oldest(&self) -> Option<&Point> {
        self.points.front()
    }

    fn latest(&self) -> Option<&Point> {
        self.points.back()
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

#[derive(Default)]
pub struct Worker {
    buffer: Buffer,
    events: HashMap<Point, Record>,
}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(_: &Stage) -> Result<Self, WorkerError> {
        Ok(Default::default())
    }

    async fn schedule(
        &mut self,
        stage: &mut Stage,
    ) -> Result<WorkSchedule<ChainEvent>, WorkerError> {
        let msg = stage.input.recv().await.or_panic()?;
        Ok(WorkSchedule::Unit(msg.payload))
    }

    async fn execute(&mut self, unit: &ChainEvent, stage: &mut Stage) -> Result<(), WorkerError> {
        match unit {
            ChainEvent::Apply(point, record) => {
                self.events.insert(point.clone(), record.clone());
                self.buffer.roll_forward(point.clone());

                let ready = self.buffer.pop_with_depth(stage.min_depth);
                for point in ready {
                    if let Some(record) = self.events.remove(&point) {
                        stage
                            .output
                            .send(ChainEvent::apply(point, record))
                            .await
                            .or_panic()?;
                    }
                }
            }
            ChainEvent::Undo(point, record) => match self.buffer.roll_back(point) {
                RollbackEffect::Handled => {
                    info!(?point, "handled rollback within buffer");
                    self.events.retain(|x, _| x.index() <= point.index());
                }
                RollbackEffect::OutOfScope => {
                    info!("rollback out of buffer scope, sending event down the pipeline");
                    self.events.clear();
                    stage
                        .output
                        .send(ChainEvent::undo(point.clone(), record.clone()))
                        .await
                        .or_panic()?;
                }
            },
            ChainEvent::Reset(point) => {
                match self.buffer.roll_back(point) {
                    RollbackEffect::Handled => {
                        info!(?point, "handled reset rollback within buffer");
                        self.events.retain(|x, _| x.index() < point.index());
                    }
                    RollbackEffect::OutOfScope => {
                        info!("reset rollback out of buffer scope");
                        self.events.clear();
                    }
                };

                stage
                    .output
                    .send(ChainEvent::reset(point.clone()))
                    .await
                    .or_panic()?;
            }
        };

        info!(
            "rollback buffer state, size: {}, oldest: {:?}, latest: {:?}",
            self.buffer.size(),
            self.buffer.oldest(),
            self.buffer.latest(),
        );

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
    use super::*;

    fn point(index: u64) -> Point {
        Point::Specific(index, index.to_be_bytes().to_vec())
    }

    fn filled(n: u64) -> Buffer {
        let mut buffer = Buffer::default();

        for i in 0..n {
            buffer.roll_forward(point(i));
        }

        buffer
    }

    #[test]
    fn rolling_forward_keeps_points_until_they_are_deep_enough() {
        let mut buffer = filled(5);

        assert_eq!(buffer.size(), 5);
        assert_eq!(buffer.oldest(), Some(&point(0)));
        assert_eq!(buffer.latest(), Some(&point(4)));

        assert_eq!(buffer.pop_with_depth(3), vec![point(0), point(1)]);
        assert_eq!(buffer.size(), 3);
        assert_eq!(buffer.oldest(), Some(&point(2)));

        assert_eq!(buffer.pop_with_depth(3), vec![]);
        assert_eq!(buffer.pop_with_depth(10), vec![]);
        assert_eq!(buffer.size(), 3);
    }

    #[test]
    fn rollback_inside_the_buffer_drops_only_the_newer_points() {
        let mut buffer = filled(5);

        assert!(matches!(
            buffer.roll_back(&point(2)),
            RollbackEffect::Handled
        ));
        assert_eq!(buffer.size(), 3);
        assert_eq!(buffer.oldest(), Some(&point(0)));
        assert_eq!(buffer.latest(), Some(&point(2)));

        buffer.roll_forward(point(7));
        assert_eq!(buffer.pop_with_depth(1), vec![point(0), point(1), point(2)]);
        assert_eq!(buffer.latest(), Some(&point(7)));
    }

    #[test]
    fn rollback_outside_the_buffer_clears_it() {
        let mut buffer = filled(5);
        buffer.pop_with_depth(3);

        assert!(matches!(
            buffer.roll_back(&point(1)),
            RollbackEffect::OutOfScope
        ));
        assert_eq!(buffer.size(), 0);
        assert_eq!(buffer.oldest(), None);
        assert_eq!(buffer.latest(), None);
    }

    #[test]
    fn rollback_to_a_point_with_a_known_number_but_another_id_is_out_of_scope() {
        let mut buffer = filled(5);

        let fork = Point::Specific(2, vec![0xff]);

        assert!(matches!(
            buffer.roll_back(&fork),
            RollbackEffect::OutOfScope
        ));
        assert_eq!(buffer.size(), 0);
    }
}
