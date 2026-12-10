//! Helpers shared by the integration tests that run Oura's stages.

// Each test crate uses only some of the helpers.
#![allow(dead_code)]

use std::time::Duration;

use gasket::messaging::tokio::connect_ports;
use oura::filters;
use oura::framework::*;

/// How long to wait for a stage's first event. It covers the stage starting
/// up, which can be slow on a busy machine.
const FIRST_EVENT: Duration = Duration::from_secs(5);

/// Once a stage has started writing, how long it must stay quiet before we
/// take its output as complete, when the caller does not say how many events
/// to expect. Each record can take a while on a busy machine, such as one
/// running two test suites at once, so this is far longer than any stage
/// takes on an idle one. A caller that knows how many events to expect
/// passes the count instead, and does not wait for it.
const QUIET: Duration = Duration::from_secs(2);

/// Once a stage has sent as many events as the caller expects, how long we
/// still listen for more. A stage sends the events of one input right after
/// each other, so an extra one comes within milliseconds on an idle machine;
/// this leaves it room on a busy one, and costs each test that much once.
const EXTRA: Duration = Duration::from_millis(250);

/// A pipeline context on `chain`, starting at `intersect`.
pub fn context(chain: Chain, intersect: IntersectConfig) -> Context {
    Context {
        chain,
        intersect,
        current_dir: std::env::temp_dir(),
        breadcrumbs: Breadcrumbs::from_points(vec![], 1),
    }
}

/// A policy that tries each step of a stage up to `max_retries` more times,
/// a millisecond apart.
pub fn policy(max_retries: usize) -> gasket::runtime::Policy {
    let retry = gasket::retries::Policy {
        max_retries,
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

/// Sends events through a running stage and collects what comes out.
///
/// With `expected`, it waits up to [`FIRST_EVENT`] for each event until it
/// has that many, then keeps what else comes until the stage has been quiet
/// for [`EXTRA`], so that a caller's count or golden comparison sees a stage
/// that sends too much. Without it, it waits up to [`FIRST_EVENT`] for the
/// first event and then stops once the stage has been quiet for [`QUIET`].
/// A stage that fails produces nothing, so the result comes back short and
/// the caller's assertion catches it.
pub async fn run_stage(
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Vec<ChainEvent> {
    run_stage_on(Chain::default(), config, events, expected).await
}

/// Runs a stage as [`run_stage`] does, on `chain`.
pub async fn run_stage_on(
    chain: Chain,
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Vec<ChainEvent> {
    let running = run_stage_live(chain, config, events, expected).await;

    running.tether.dismiss_stage().ok();

    running.out
}

/// A stage still running, after [`run_stage_live`] sent it events.
pub struct Running {
    /// What came out of the stage.
    pub out: Vec<ChainEvent>,
    /// The stage, to tell how it is doing.
    pub tether: gasket::runtime::Tether,
    /// The stage's input, kept open so that the stage keeps waiting for
    /// more.
    _input: FilterOutputPort,
}

/// Runs a stage as [`run_stage_on`] does, and leaves it running.
pub async fn run_stage_live(
    chain: Chain,
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Running {
    let context = context(chain, IntersectConfig::Origin);
    let mut stage = config.bootstrapper(&context).unwrap();

    let mut input = FilterOutputPort::default();
    let mut output = FilterInputPort::default();
    connect_ports(&mut input, stage.borrow_input(), 1000);
    connect_ports(stage.borrow_output(), &mut output, 1000);

    let tether = stage.spawn(policy(0));

    for event in events {
        input.send(event.into()).await.unwrap();
    }

    let mut out = Vec::new();

    loop {
        let wait = match expected {
            Some(n) if out.len() >= n => EXTRA,
            Some(_) => FIRST_EVENT,
            None if out.is_empty() => FIRST_EVENT,
            None => QUIET,
        };

        match tokio::time::timeout(wait, output.recv()).await {
            Ok(Ok(message)) => out.push(message.payload),
            _ => break,
        }
    }

    Running {
        out,
        tether,
        _input: input,
    }
}

