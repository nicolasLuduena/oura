//! Runs the rollback buffer as a stage, through its ports, the way the daemon
//! wires it.
//!
//! The unit tests in the module drive the private buffer. These drive the
//! stage, so they would have caught the bug they cover in the version before
//! it: a block older than the last rollback was dropped from the buffer and
//! never reached the sink.

use std::time::Duration;

use gasket::messaging::tokio::connect_ports;
use oura::filters;
use oura::framework::*;
use serde_json::json;

/// How long to wait for each event the stage should send.
const TIMEOUT: Duration = Duration::from_secs(5);

fn point(height: u64, fork: char) -> Point {
    Point::Specific(height, vec![fork as u8])
}

fn record(height: u64, fork: char, part: &str) -> Record {
    Record::GenericJson(json!(format!("{height}{fork}{part}")))
}

fn apply_record(height: u64, fork: char, part: &str) -> ChainEvent {
    ChainEvent::Apply(point(height, fork), record(height, fork, part))
}

fn apply(height: u64, fork: char) -> ChainEvent {
    apply_record(height, fork, "")
}

fn undo_record(height: u64, fork: char, part: &str) -> ChainEvent {
    ChainEvent::Undo(point(height, fork), record(height, fork, part))
}

fn undo(height: u64, fork: char) -> ChainEvent {
    undo_record(height, fork, "")
}

/// What a stage sends on, each as its action and its record's label, or its
/// point for a reset.
fn label(event: &ChainEvent) -> String {
    match event {
        ChainEvent::Apply(_, Record::GenericJson(label)) => {
            format!("apply {}", label.as_str().unwrap())
        }
        ChainEvent::Undo(_, Record::GenericJson(label)) => {
            format!("undo {}", label.as_str().unwrap())
        }
        ChainEvent::Reset(point) => format!("reset {}", String::from_utf8_lossy(point.id())),
        other => panic!("unexpected {other:?}"),
    }
}

/// A context the buffer does not read from.
fn context() -> Context {
    Context {
        chain: Chain::default(),
        intersect: IntersectConfig::Origin,
        current_dir: std::env::temp_dir(),
        breadcrumbs: Breadcrumbs::from_points(vec![], 1),
    }
}

/// The policy a stage runs under: no retries, as a filter that fails should
/// not hide the failure.
fn policy() -> gasket::runtime::Policy {
    let retry = gasket::retries::Policy {
        max_retries: 0,
        backoff_unit: Duration::from_millis(1),
        backoff_factor: 1,
        max_backoff: Duration::from_millis(1),
        dismissible: false,
    };

    gasket::runtime::Policy {
        tick_timeout: None,
        bootstrap_retry: retry.clone(),
        work_retry: retry.clone(),
        teardown_retry: retry,
    }
}

/// Sends `events` through a buffer of `min_depth`, collects exactly
/// `expected` events from the stage, and gives what it sends on.
async fn run(min_depth: usize, events: Vec<ChainEvent>, expected: usize) -> Vec<String> {
    let config = filters::Config::RollbackBuffer(filters::rollback_buffer::Config { min_depth });
    let mut stage = config.bootstrapper(&context()).unwrap();

    let mut input = FilterOutputPort::default();
    let mut output = FilterInputPort::default();
    connect_ports(&mut input, stage.borrow_input(), 1000);
    connect_ports(stage.borrow_output(), &mut output, 1000);

    let tether = stage.spawn(policy());

    for event in events {
        input.send(event.into()).await.unwrap();
    }

    let mut out = Vec::new();

    for index in 0..expected {
        let message = tokio::time::timeout(TIMEOUT, output.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for event {} of {expected}", index + 1))
            .unwrap_or_else(|err| {
                panic!(
                    "output closed before event {} of {expected}: {err}",
                    index + 1
                )
            });
        out.push(label(&message.payload));
    }

    tether.dismiss_stage().ok();

    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_older_than_a_forwarded_undo_still_reaches_the_sink() {
    // 10a, 20a and 30a are sent. Undoing 30a tells the sink to go back below
    // it. The new fork then starts at 25, older than the last block sent was.
    let mut events: Vec<_> = [10, 20, 30, 40, 50].map(|height| apply(height, 'a')).into();
    events.extend([undo(50, 'a'), undo(40, 'a'), undo(30, 'a')]);
    events.extend([apply(25, 'b'), apply(26, 'b'), undo(26, 'b')]);
    events.extend([apply(27, 'b'), apply(28, 'b'), apply(29, 'b')]);

    assert_eq!(
        run(2, events, 6).await,
        [
            "apply 10a",
            "apply 20a",
            "apply 30a",
            "undo 30a",
            // The undo of 26b targets a held block, so it is absorbed. The
            // undo of 30a did not take 25b off the chain, so it is held and
            // then sent on like any other block.
            "apply 25b",
            "apply 27b",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn several_records_of_one_block_survive_depth_release_and_per_record_undos() {
    let events = vec![
        apply_record(1, 'a', "-x"),
        apply_record(1, 'a', "-y"),
        apply_record(2, 'a', "-x"),
        apply_record(2, 'a', "-y"),
        apply(3, 'a'),
        apply_record(4, 'a', "-x"),
        apply_record(4, 'a', "-y"),
        undo_record(4, 'a', "-x"),
        undo_record(4, 'a', "-y"),
        apply(5, 'a'),
        apply(6, 'a'),
    ];

    assert_eq!(
        run(2, events, 5).await,
        [
            "apply 1a-x",
            "apply 1a-y",
            "apply 2a-x",
            "apply 2a-y",
            "apply 3a",
        ]
    );
}
