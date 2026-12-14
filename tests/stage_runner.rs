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

#[tokio::test(flavor = "multi_thread")]
async fn a_live_stage_returns_extra_events_and_stays_running() {
    let running = common::run_stage_live(Chain::default(), noop(), resets(0..3), Some(2)).await;

    assert_eq!(running.out.len(), 3, "{:?}", running.out);
    assert_eq!(running.tether.end_cause(), None);
    running.tether.dismiss_stage().ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_sends_fewer_than_the_caller_expects_comes_back_short() {
    let out = common::run_stage(noop(), resets(0..1), Some(2)).await;

    assert_eq!(out.len(), 1, "{out:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn more_events_than_the_ports_hold_do_not_deadlock() {
    let out = common::run_stage(noop(), resets(0..1001), None).await;

    assert_eq!(out.len(), 1001, "{out:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_stage_returns_short_without_panicking_on_send() {
    let mut events = vec![ChainEvent::Apply(
        Point::Origin,
        Record::Cardano(cardano::Record::CborBlock(vec![0xff])),
    )];
    events.extend(resets(0..1500));

    let out = common::run_stage(
        filters::Config::SplitBlock(filters::split_block::Config::default()),
        events,
        Some(1),
    )
    .await;

    assert!(out.is_empty(), "{out:?}");
}
