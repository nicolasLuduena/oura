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
/// take its output as complete.
const QUIET: Duration = Duration::from_millis(500);

/// A pipeline context on `chain`, starting at `intersect`.
pub fn context(chain: ChainConfig, intersect: IntersectConfig) -> Context {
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
/// With `expected`, it waits up to [`FIRST_EVENT`] for each event and stops
/// once it has that many. Without it, it waits up to [`FIRST_EVENT`] for the
/// first event and then stops once the stage has been quiet for [`QUIET`].
/// A stage that fails produces nothing, so the result comes back short and
/// the caller's assertion catches it.
pub async fn run_stage(
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Vec<ChainEvent> {
    let context = context(ChainConfig::default(), IntersectConfig::Origin);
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

    while expected.is_none_or(|n| out.len() < n) {
        let wait = if out.is_empty() || expected.is_some() {
            FIRST_EVENT
        } else {
            QUIET
        };

        match tokio::time::timeout(wait, output.recv()).await {
            Ok(Ok(message)) => out.push(message.payload),
            _ => break,
        }
    }

    tether.dismiss_stage().ok();

    out
}
