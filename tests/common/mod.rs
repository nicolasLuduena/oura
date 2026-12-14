//! Helpers shared by the integration tests that run Oura's stages.

use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use gasket::error::Error as GasketError;
use gasket::messaging::tokio::{connect_ports, mpsc_channel, ChannelRecvAdapter};
use gasket::messaging::{Message, RecvAdapter};
use oura::filters;
use oura::framework::*;
use tokio::sync::{oneshot, watch};

/// How long a stage gets to finish before the runner gives up on it. This is
/// only a hang guard: completion is observed from the stage's ports, never
/// inferred from how long an output has been quiet.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The capacity of the ports the runner connects the stage to.
const CAPACITY: usize = 1000;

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

/// Sends events through a running stage and returns everything it sends in
/// reply.
///
/// Completion is deterministic: the runner waits until every event has been
/// sent, the stage is idle waiting for more input with none queued, and the
/// stage's output has been drained. Extra events produced while it processes
/// the input are therefore returned for the caller's assertion to catch, and
/// a stage that fails or drops events returns short instead of panicking.
/// `expected` is the number the caller expects; the runner never stops at it
/// or truncates the output, so the caller checks it.
pub async fn run_stage(
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Vec<ChainEvent> {
    run_stage_on(Chain::default(), config, events, expected).await
}

/// Runs a stage as [`run_stage`] does, with a pipeline context on `chain`.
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

/// A stage left running, with the events it sent in reply to its input.
pub struct Running {
    /// What came out of the stage.
    pub out: Vec<ChainEvent>,
    /// The stage, to tell how it is doing.
    pub tether: gasket::runtime::Tether,
    /// The stage's input, kept open so that the stage keeps waiting for more.
    _input: FilterOutputPort,
}

/// Runs a stage as [`run_stage_on`] does, and leaves it running with its
/// input open so the caller can inspect the stage.
pub async fn run_stage_live(
    chain: Chain,
    config: filters::Config,
    events: Vec<ChainEvent>,
    expected: Option<usize>,
) -> Running {
    // The runner observes completion directly instead of stopping at
    // `expected`, so extra output is never missed. Keep the parameter because
    // callers still state the count they assert on.
    let _ = expected;

    let context = context(chain, IntersectConfig::Origin);
    let mut stage = config.bootstrapper(&context).unwrap();

    let (sender, receiver) = mpsc_channel(CAPACITY);
    let mut input = FilterOutputPort::default();
    input.connect(sender);

    let (state, mut idle) = InputState::new();
    stage
        .borrow_input()
        .connect(ObservedInput::new(receiver, Arc::clone(&state)));

    let mut output = FilterInputPort::default();
    connect_ports(stage.borrow_output(), &mut output, CAPACITY);

    let tether = stage.spawn(policy(0));

    let (sent_tx, mut sent_rx) = oneshot::channel();
    let sender = async {
        for event in events {
            state.begin_send();
            if input.send(event.into()).await.is_err() {
                state.abandon_send();
                break;
            }
        }

        let _ = sent_tx.send(());
    };

    let receiver = async {
        let mut out = Vec::new();
        let mut sent_done = false;
        let mut idle_open = true;

        loop {
            if sent_done && *idle.borrow() && output.is_empty() == Some(true) {
                break;
            }

            tokio::select! {
                msg = output.recv() => match msg {
                    Ok(message) => out.push(message.payload),
                    Err(_) => break,
                },
                done = &mut sent_rx, if !sent_done => {
                    let _ = done;
                    sent_done = true;
                }
                changed = idle.changed(), if idle_open => {
                    if changed.is_err() {
                        idle_open = false;
                    }
                }
            }
        }

        out
    };

    let out = tokio::time::timeout(TIMEOUT, async {
        let ((), out) = tokio::join!(sender, receiver);
        out
    })
    .await
    .unwrap_or_else(|_| {
        tether.dismiss_stage().ok();
        panic!("stage did not finish within {TIMEOUT:?}");
    });

    Running {
        out,
        tether,
        _input: input,
    }
}

/// The state shared with an [`ObservedInput`] so the runner can tell when the
/// stage has processed everything sent to it and is waiting for more.
struct InputState {
    /// Messages sent into the stage's input that it has not received yet.
    pending: AtomicUsize,
    /// Whether the stage is currently awaiting a message from its input.
    waiting: AtomicBool,
    /// Whether the input is empty and the stage is awaiting a message.
    idle: watch::Sender<bool>,
}

impl InputState {
    fn new() -> (Arc<Self>, watch::Receiver<bool>) {
        let (idle, receiver) = watch::channel(false);
        let state = Arc::new(Self {
            pending: AtomicUsize::new(0),
            waiting: AtomicBool::new(false),
            idle,
        });

        (state, receiver)
    }

    fn update(&self) {
        let idle = self.pending.load(Ordering::SeqCst) == 0 && self.waiting.load(Ordering::SeqCst);
        self.idle.send_replace(idle);
    }

    fn begin_send(&self) {
        self.pending.fetch_add(1, Ordering::SeqCst);
        self.update();
    }

    fn abandon_send(&self) {
        self.pending.fetch_sub(1, Ordering::SeqCst);
        self.update();
    }

    fn received(&self) {
        self.waiting.store(false, Ordering::SeqCst);
        self.pending.fetch_sub(1, Ordering::SeqCst);
        self.update();
    }

    fn set_waiting(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::SeqCst);
        self.update();
    }
}

/// An input port adapter that reports when the stage is waiting for input.
struct ObservedInput {
    inner: ChannelRecvAdapter<ChainEvent>,
    state: Arc<InputState>,
}

impl ObservedInput {
    fn new(inner: ChannelRecvAdapter<ChainEvent>, state: Arc<InputState>) -> Self {
        Self { inner, state }
    }
}

#[async_trait::async_trait]
impl RecvAdapter<ChainEvent> for ObservedInput {
    async fn recv(&mut self) -> Result<Message<ChainEvent>, GasketError> {
        let state = Arc::clone(&self.state);
        let recv = self.inner.recv();
        tokio::pin!(recv);

        poll_fn(move |cx| match recv.as_mut().poll(cx) {
            Poll::Pending => {
                state.set_waiting(true);
                Poll::Pending
            }
            Poll::Ready(result) => {
                if result.is_ok() {
                    state.received();
                } else {
                    state.set_waiting(false);
                }
                Poll::Ready(result)
            }
        })
        .await
    }
}
