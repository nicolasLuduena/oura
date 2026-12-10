//! The shared stage runner in `common`, which the stage tests rely on to see
//! everything a stage sends.

mod common;

use oura::filters;
use oura::framework::*;

fn noop() -> filters::Config {
    filters::Config::Noop(Default::default())
}

fn resets(heights: std::ops::Range<u64>) -> Vec<ChainEvent> {
    heights
        .map(|height| ChainEvent::Reset(Point::Specific(height, vec![0; 32])))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_sends_more_than_the_caller_expects_is_caught() {
    // The stage passes on 3 events where the caller expects 2, so a caller's
    // count or golden comparison sees the third and fails.
    let out = common::run_stage(noop(), resets(0..3), Some(2)).await;

    assert_eq!(out.len(), 3, "{out:?}");
}
