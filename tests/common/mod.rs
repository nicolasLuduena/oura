//! Helpers shared by the integration tests that run Oura's stages.

// Each test crate uses only some of the helpers.
#![allow(dead_code)]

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

/// The Midnight preprod fixtures in `tests/midnight/`: real blocks and the
/// metadata of the runtime that built them.
#[cfg(feature = "midnight")]
pub mod midnight {
    use oura::filters;
    use oura::framework::midnight::{RawBlock, RuntimeMetadata};
    use oura::framework::*;
    use serde_json::Value;

    /// The runtime version that built the fixture blocks.
    pub const PREPROD_VERSION: u32 = 2001100;

    /// The chain settings of Midnight preprod, the network of the fixture
    /// blocks.
    /// The filter tests do not read the chain from the context; the source
    /// config carries the network. A Cardano default is enough here.
    pub const PREPROD: Chain = Chain::Cardano(cardano::ChainConfig::Mainnet);

    /// The settings of Midnight's `ParseBlock` filter.
    pub fn parse_block() -> filters::Config {
        filters::Config::MidnightParseBlock(Default::default())
    }

    /// The settings of Midnight's `SplitBlock` filter.
    pub fn split_block() -> filters::Config {
        filters::Config::MidnightSplitBlock(Default::default())
    }

    /// Bytes from hex, with or without `0x`.
    pub fn unhex(text: &str) -> Vec<u8> {
        hex::decode(text.trim().trim_start_matches("0x")).unwrap()
    }

    /// The fixture blocks. Each one has its `height`, its `hash`, the node's
    /// answer to `chain_getBlock` for it, the block as the chain stores it
    /// under `raw`, and its runtime events under `events`: the node's answer
    /// to `state_getStorage` for `System.Events` in the block's state.
    pub fn preprod_blocks() -> Vec<Value> {
        serde_json::from_str(include_str!("../midnight/preprod_blocks.json")).unwrap()
    }

    /// The fixture block at `height`.
    pub fn preprod_block(height: u64) -> Value {
        preprod_blocks()
            .into_iter()
            .find(|block| block["height"] == height)
            .unwrap()
    }

    /// The metadata of the runtime version that built the fixture blocks.
    pub fn preprod_metadata() -> Vec<u8> {
        unhex(include_str!("../midnight/preprod_metadata.hex"))
    }

    /// The fixture block at `height`, as a point.
    pub fn point(height: u64) -> Point {
        Point::Specific(
            height,
            unhex(preprod_block(height)["hash"].as_str().unwrap()),
        )
    }

    /// The runtime events of the fixture block at `height`, as SCALE bytes.
    pub fn preprod_events(height: u64) -> Vec<u8> {
        unhex(preprod_block(height)["events"].as_str().unwrap())
    }

    /// The fixture block at `height` as a raw block record, with its runtime
    /// events, said to be built by `runtime_version`.
    pub fn raw_block(height: u64, runtime_version: u32) -> midnight::Record {
        raw_block_with_events(height, runtime_version, preprod_events(height))
    }

    /// The fixture block at `height` as a raw block record, said to be built
    /// by `runtime_version`, with `events` for its runtime events.
    pub fn raw_block_with_events(
        height: u64,
        runtime_version: u32,
        events: Vec<u8>,
    ) -> midnight::Record {
        midnight::Record::RawBlock(RawBlock {
            runtime_version,
            bytes: unhex(preprod_block(height)["raw"].as_str().unwrap()),
            events,
        })
    }

    /// A constructed Ledger 9 system transaction, as its bytes: unlocking an
    /// amount from Treasury to Treasury, the simplest operation to build.
    pub fn system_transaction_bytes() -> Vec<u8> {
        use midnight_ledger_v9::structure::SystemTransaction;
        use midnight_serialize::tagged_serialize;

        let transaction = SystemTransaction::UnlockToTreasury { amount: 1 };
        let mut bytes = vec![];
        tagged_serialize(&transaction, &mut bytes).unwrap();
        bytes
    }

    /// A constructed Ledger 8 system transaction, as its bytes: distributing
    /// reserve, the simplest operation to build for that version.
    pub fn system_transaction_v8_bytes() -> Vec<u8> {
        use midnight_ledger_v8::structure::SystemTransaction;
        use midnight_serialize::tagged_serialize;

        let transaction = SystemTransaction::DistributeReserve(1);
        let mut bytes = vec![];
        tagged_serialize(&transaction, &mut bytes).unwrap();
        bytes
    }

    /// The Midnight transaction of the fixture block at height 3379902, a
    /// Ledger 9 transaction, as its extrinsic 3 holds it: the extrinsic ends
    /// with the transaction, which starts with its serialization tag.
    pub fn preprod_transaction() -> Vec<u8> {
        let block = preprod_block(3379902);
        let extrinsic = unhex(
            block["chain_getBlock"]["block"]["extrinsics"][3]
                .as_str()
                .unwrap(),
        );
        let tag = b"midnight:transaction[";
        let start = extrinsic
            .windows(tag.len())
            .position(|window| window == tag)
            .unwrap();

        extrinsic[start..].to_vec()
    }

    /// The serialization tag of a Ledger 9 transaction, such as
    /// [`preprod_transaction`].
    pub const LEDGER_9_TAG: &str =
        "midnight:transaction[v12](signature[v2],proof,pedersen-schnorr[v1]):";

    /// The serialization tag of a Ledger 8 transaction, such as
    /// [`preprod_ledger_8_transaction`].
    pub const LEDGER_8_TAG: &str =
        "midnight:transaction[v9](signature[v1],proof,pedersen-schnorr[v1]):";

    /// A Ledger 8 Midnight transaction from preprod, from before the
    /// network's Ledger 9 fork, as its extrinsic holds it.
    pub fn preprod_ledger_8_transaction() -> Vec<u8> {
        unhex(include_str!("../midnight/preprod_transaction_ledger_8.hex"))
    }

    /// The fixture metadata as a metadata record, said to be of
    /// `runtime_version`.
    pub fn metadata(runtime_version: u32) -> midnight::Record {
        midnight::Record::Metadata(RuntimeMetadata {
            runtime_version,
            bytes: preprod_metadata(),
        })
    }
    /// Runtime events of extrinsic 3, built as `ParseBlock` gives the events
    /// of the preprod runtime: each event of the Midnight pallet has one
    /// unnamed field, a struct of its details, under `"0"`. They are made up;
    /// the fixture blocks hold only applied transactions.
    pub mod runtime_events {
        use oura::midnight::outcome::{
            EXTRINSIC_SUCCESS, SYSTEM_TRANSACTION_APPLIED, TX_PARTIAL_SUCCESS, UNSHIELDED_TOKENS,
        };
        use oura::midnight::{
            Event, Phase, MIDNIGHT_PALLET, MIDNIGHT_SYSTEM_PALLET, SYSTEM_PALLET,
        };
        use serde_json::{json, Value};

        fn event(pallet: &str, name: &str, fields: Value) -> Event {
            Event {
                phase: Phase::ApplyExtrinsic(3),
                pallet: pallet.into(),
                name: name.into(),
                fields: fields.as_object().unwrap().clone(),
                topics: vec![],
            }
        }

        fn midnight(name: &str, details: Value) -> Event {
            event(MIDNIGHT_PALLET, name, json!({ "0": details }))
        }

        pub fn extrinsic_success() -> Event {
            let dispatch_info = json!({ "class": "Normal", "pays_fee": "Yes",
                                        "weight": { "proof_size": "0", "ref_time": "1" } });
            event(
                SYSTEM_PALLET,
                EXTRINSIC_SUCCESS,
                json!({ "dispatch_info": dispatch_info }),
            )
        }

        pub fn tx_partial_success(hash: [u8; 32]) -> Event {
            midnight(TX_PARTIAL_SUCCESS, json!({ "tx_hash": hex::encode(hash) }))
        }

        /// The system pallet's report that it applied `bytes` as the system
        /// transaction with hash `hash`.
        pub fn system_applied_event(bytes: &[u8], hash: [u8; 32]) -> Event {
            event(
                MIDNIGHT_SYSTEM_PALLET,
                SYSTEM_TRANSACTION_APPLIED,
                json!({
                    "0": {
                        "hash": hex::encode(hash),
                        "serialized_system_transaction": hex::encode(bytes),
                    }
                }),
            )
        }

        /// The `UnshieldedTokens` event, spending the coins `spent`, each
        /// named by the hash of the intent that made it and its output
        /// number.
        pub fn unshielded_tokens(spent: &[([u8; 32], u32)]) -> Event {
            let coins: Vec<Value> = spent
                .iter()
                .map(|(intent, output_no)| {
                    json!({
                        "address": hex::encode([0; 32]),
                        "token_type": hex::encode([0; 32]),
                        "intent_hash": hex::encode(intent),
                        "value": "1",
                        "output_no": output_no,
                    })
                })
                .collect();
            midnight(UNSHIELDED_TOKENS, json!({ "spent": coins, "created": [] }))
        }
    }
}
