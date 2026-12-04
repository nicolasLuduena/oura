//! The `JsonRpc` source against a scripted Midnight node.
//!
//! The node speaks JSON-RPC over a WebSocket, for the methods the source
//! uses, from five real consecutive blocks of Midnight preprod in
//! `tests/midnight/`, plus any blocks a test makes up: blocks of another
//! fork, or a whole made-up chain from a genesis block. A test can make the
//! node change fork while the source follows it.
//!
//! The last tests run a whole pipeline against the node: a `daemon.toml`
//! read as `oura daemon` reads it, and the source, filters, sink and cursor
//! it names, wired as the daemon wires them.

#![cfg(feature = "midnight")]
#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use gasket::messaging::tokio::connect_ports;
use oura::framework::*;
use oura::sources;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const PREPROD_VERSION: u32 = 2001100;

fn preprod_blocks() -> Vec<Value> {
    serde_json::from_str(include_str!("midnight/preprod_blocks.json")).unwrap()
}

fn preprod_block(height: u64) -> Value {
    preprod_blocks()
        .into_iter()
        .find(|block| block["height"] == height)
        .unwrap()
}

fn preprod_events(height: u64) -> Vec<u8> {
    let text = preprod_block(height)["events"].as_str().unwrap().to_owned();
    hex::decode(text.trim_start_matches("0x")).unwrap()
}

fn preprod_metadata() -> Vec<u8> {
    let text = include_str!("midnight/preprod_metadata.hex").trim();
    hex::decode(text.trim_start_matches("0x")).unwrap()
}

fn context(intersect: IntersectConfig) -> Context {
    Context {
        chain: Chain::default(),
        intersect,
        current_dir: std::env::temp_dir(),
        breadcrumbs: Breadcrumbs::from_points(vec![], 1),
    }
}

fn policy(max_retries: usize) -> gasket::runtime::Policy {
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

/// The metadata the node gives for runtime version `version`: the real one
/// for the fixture version, made-up bytes that name the version for any
/// other.
fn metadata_of(version: u32) -> Vec<u8> {
    match version {
        PREPROD_VERSION => preprod_metadata(),
        other => format!("the metadata of runtime version {other}").into_bytes(),
    }
}

/// The storage key of `System.Events`, where a block's state holds its
/// runtime events: twox128("System") then twox128("Events").
const EVENTS_KEY: &str = "0x26aa394eea5630e07c48ae0c9558cef780d41e5e16056765bc8461851072c9d7";

/// An error answer to `request`.
fn error_answer(request: &Value, code: i64, message: &str) -> Message {
    let error = json!({
        "jsonrpc": "2.0",
        "id": request["id"],
        "error": { "code": code, "message": message }
    });

    Message::text(error.to_string())
}

/// The hash of Midnight preprod's genesis block, which the node gives for
/// height 0 when it serves no block there: the fixture blocks are preprod
/// blocks.
const PREPROD_GENESIS: &str = "0xdf831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b";

/// How long to wait for each block from the source.
const WAIT: Duration = Duration::from_secs(10);

/// `block` changed to have `parent` as its parent: a block of another fork.
/// Its hash is that of its changed header.
fn with_parent(mut block: Value, parent: &str) -> Value {
    block["chain_getBlock"]["block"]["header"]["parentHash"] = json!(parent);

    let header = &block["chain_getBlock"]["block"]["header"];
    let hash = oura::midnight::Header::from_json(header).unwrap().hash();
    block["hash"] = json!(format!("0x{}", hex::encode(hash)));

    block
}

/// The fixture block at `height`, changed to have `parent` as its parent.
fn forked(height: u64, parent: &str) -> Value {
    with_parent(preprod_block(height), parent)
}

/// A made-up chain of `count` blocks from a genesis block at height 0, each
/// the child of the one before, in the shape of the fixture blocks but
/// without `raw`. Their headers have no digest logs and their bodies no
/// extrinsics.
fn made_up_chain(count: u64) -> Vec<Value> {
    chain_with_heights(&(0..count).collect::<Vec<_>>())
}

/// A made-up chain as [`made_up_chain`] gives, whose blocks carry `heights`
/// in their headers, whatever their place in the chain.
fn chain_with_heights(heights: &[u64]) -> Vec<Value> {
    made_up_blocks(&format!("0x{}", "00".repeat(32)), heights, "11", &[])
}

/// A made-up chain from a genesis block, one block for each of `versions`,
/// each built by that runtime version, as its header says.
fn chain_with_versions(versions: &[u32]) -> Vec<Value> {
    let heights: Vec<_> = (0..versions.len() as u64).collect();

    made_up_blocks(&format!("0x{}", "00".repeat(32)), &heights, "11", versions)
}

/// A made-up fork that leaves `chain` after `block`: blocks up to height
/// `last`, the first one a child of `block`. Its blocks differ from any
/// other made-up chain's at the same heights.
fn fork_after(block: &Value, last: u64) -> Vec<Value> {
    let first = block["height"].as_u64().unwrap() + 1;
    let heights: Vec<_> = (first..=last).collect();

    made_up_blocks(block["hash"].as_str().unwrap(), &heights, "f0", &[])
}

/// A made-up fork as [`fork_after`] gives, one block for each of `versions`,
/// each built by that runtime version.
fn fork_with_versions(block: &Value, versions: &[u32]) -> Vec<Value> {
    let first = block["height"].as_u64().unwrap() + 1;
    let heights: Vec<_> = (first..first + versions.len() as u64).collect();

    made_up_blocks(block["hash"].as_str().unwrap(), &heights, "f0", versions)
}

/// The digest log in which a Midnight header names the runtime version that
/// built its block: a consensus log of the `MNSV` engine.
fn version_log(version: u32) -> String {
    format!("0x044d4e535610{}", hex::encode(version.to_le_bytes()))
}

/// Made-up blocks carrying `heights`, the first a child of `parent`, each the
/// child of the one before, with `state` as each byte of their state root.
///
/// With `versions`, one per block, each header names its block's runtime
/// version, and each block's state holds the next block's version, as after
/// a runtime upgrade the block that enacts it. Without, the headers have no
/// digest logs, and the node gives [`PREPROD_VERSION`] for every state.
fn made_up_blocks(parent: &str, heights: &[u64], state: &str, versions: &[u32]) -> Vec<Value> {
    let mut parent = parent.to_owned();
    let mut chain = vec![];

    for (i, &height) in heights.iter().enumerate() {
        let logs: Vec<_> = versions
            .get(i)
            .map(|v| version_log(*v))
            .into_iter()
            .collect();

        let header = json!({
            "parentHash": parent,
            "number": format!("0x{height:x}"),
            "stateRoot": format!("0x{}", state.repeat(32)),
            "extrinsicsRoot": format!("0x{}", "22".repeat(32)),
            "digest": { "logs": logs }
        });

        let hash = oura::midnight::Header::from_json(&header).unwrap().hash();
        let hash = format!("0x{}", hex::encode(hash));

        let mut block = json!({
            "height": height,
            "hash": hash,
            "chain_getBlock": { "block": { "header": header, "extrinsics": [] }, "justifications": null }
        });

        if let Some(version) = versions.get(i + 1).or(versions.get(i)) {
            block["state_version"] = json!(version);
        }

        chain.push(block);
        parent = hash;
    }

    chain
}

/// The node's answer to one request, after it answered `answered`
/// `chain_getBlock` requests.
///
/// Its chain is made of the first block it has at each height, so a block of
/// another fork, listed after the fixture blocks, is served by its hash but
/// never by its height. A block marked `canonical_after` takes over its
/// height once the node answered that many `chain_getBlock` requests, as
/// when the node changes fork.
fn answer(blocks: &[Value], request: &Value, answered: usize) -> Message {
    // The runtime version in the state of the block named by the first
    // parameter. A block the node does not list, such as the parent of the
    // first fixture block, holds the fixture version.
    let state_version = || {
        blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
            .and_then(|block| block["state_version"].as_u64())
            .map_or(PREPROD_VERSION, |version| version as u32)
    };

    let result = match request["method"].as_str().unwrap() {
        "state_getRuntimeVersion" => {
            json!({ "specName": "midnight", "specVersion": state_version() })
        }
        "state_getMetadata" => json!(format!("0x{}", hex::encode(metadata_of(state_version())))),
        "chain_subscribeNewHeads" => json!("subscription-1"),
        "chain_getBlock" => blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
            .map_or(Value::Null, |block| block["chain_getBlock"].clone()),
        // A block without `events` holds none in its state, as made-up
        // blocks do: the node gives null for the storage key.
        "state_getStorage" => {
            if request["params"][0] != EVENTS_KEY {
                return error_answer(request, -32602, "a storage key the node does not serve");
            }

            match blocks
                .iter()
                .find(|block| block["hash"] == request["params"][1])
            {
                Some(block) => block.get("events").cloned().unwrap_or_default(),
                None => return error_answer(request, 4003, "Unknown block"),
            }
        }
        "chain_getBlockHash" => {
            let at_height = || {
                blocks
                    .iter()
                    .filter(|block| block["height"] == request["params"][0])
            };

            let took_over = at_height().rfind(|block| {
                block["canonical_after"]
                    .as_u64()
                    .is_some_and(|after| answered as u64 >= after)
            });

            match took_over.or_else(|| at_height().next()) {
                Some(block) => block["hash"].clone(),
                None if request["params"][0] == 0 => json!(PREPROD_GENESIS),
                None => Value::Null,
            }
        }
        _ => return error_answer(request, -32601, "Method not found"),
    };

    let answer = json!({ "jsonrpc": "2.0", "id": request["id"], "result": result });

    Message::text(answer.to_string())
}

/// The notification for a new head: the header of `block`.
fn new_head(block: &Value) -> Message {
    let header = block["chain_getBlock"]["block"]["header"].clone();

    let notification = json!({
        "jsonrpc": "2.0",
        "method": "chain_newHead",
        "params": { "subscription": "subscription-1", "result": header }
    });

    Message::text(notification.to_string())
}

/// What the node does on one connection.
struct Session {
    /// The blocks whose headers it announces once the connection subscribes.
    heads: Vec<Value>,
    /// After answering this many `chain_getBlock` requests, the node closes
    /// the connection. `None` keeps it open.
    hang_up_after: Option<usize>,
    /// After answering so many `chain_getBlock` requests, the node
    /// announces these heads too, as new blocks it made meanwhile.
    later: Vec<(usize, Vec<Value>)>,
    /// Heads the node announces one at a time, each once the source has
    /// asked nothing for [`IDLE`]: once it has dealt with the heads before.
    when_idle: Vec<Value>,
}

/// How long the source must ask nothing for the node to take it as idle.
const IDLE: Duration = Duration::from_millis(100);

impl Session {
    fn open(heads: Vec<Value>) -> Self {
        Self {
            heads,
            hang_up_after: None,
            later: vec![],
            when_idle: vec![],
        }
    }

    fn hanging_up_after(blocks: usize, heads: Vec<Value>) -> Self {
        Self {
            hang_up_after: Some(blocks),
            ..Self::open(heads)
        }
    }

    fn then_after(mut self, blocks: usize, heads: Vec<Value>) -> Self {
        self.later.push((blocks, heads));
        self
    }

    fn then_when_idle(mut self, heads: Vec<Value>) -> Self {
        self.when_idle.extend(heads);
        self
    }
}

/// The requests a node received, over all its connections.
#[derive(Clone, Default)]
struct Requests(Arc<Mutex<Vec<Value>>>);

impl Requests {
    /// How many times the node was asked `method` with `param` as its first
    /// parameter.
    fn count(&self, method: &str, param: &Value) -> usize {
        let requests = self.0.lock().unwrap();

        requests
            .iter()
            .filter(|request| request["method"] == method && request["params"][0] == *param)
            .count()
    }

    /// The first parameter of each request for `method`, in order.
    fn firsts(&self, method: &str) -> Vec<Value> {
        let requests = self.0.lock().unwrap();

        requests
            .iter()
            .filter(|request| request["method"] == method)
            .map(|request| request["params"][0].clone())
            .collect()
    }

    /// How many times the node was asked for the runtime events of the
    /// block with `hash`.
    fn count_events(&self, hash: &Value) -> usize {
        let requests = self.0.lock().unwrap();

        requests
            .iter()
            .filter(|request| request["method"] == "state_getStorage")
            .filter(|request| request["params"] == json!([EVENTS_KEY, hash]))
            .count()
    }

    /// How many times the node was asked `method`.
    fn count_method(&self, method: &str) -> usize {
        let requests = self.0.lock().unwrap();

        requests
            .iter()
            .filter(|request| request["method"] == method)
            .count()
    }
}

/// Runs a node on `listener` that serves `blocks`, playing one session per
/// connection, in order. It stops listening after the last session.
fn serve(listener: TcpListener, blocks: Vec<Value>, sessions: Vec<Session>) -> Requests {
    let requests = Requests::default();
    let log = requests.clone();

    tokio::spawn(async move {
        for mut session in sessions {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut blocks_answered = 0;
            let mut subscribed = false;

            loop {
                let next = if subscribed && !session.when_idle.is_empty() {
                    match tokio::time::timeout(IDLE, socket.next()).await {
                        Ok(next) => next,
                        Err(_) => {
                            let head = session.when_idle.remove(0);
                            socket.send(new_head(&head)).await.ok();
                            continue;
                        }
                    }
                } else {
                    socket.next().await
                };

                let Some(Ok(Message::Text(text))) = next else {
                    break;
                };

                let request: Value = serde_json::from_str(&text).unwrap();
                log.0.lock().unwrap().push(request.clone());

                // A block marked `unavailable` is answered with null for its
                // first that many `chain_getBlock` requests.
                let unavailable = blocks
                    .iter()
                    .filter(|_| request["method"] == "chain_getBlock")
                    .find(|block| block["hash"] == request["params"][0])
                    .and_then(|block| block["unavailable"].as_u64())
                    .is_some_and(|times| {
                        log.count("chain_getBlock", &request["params"][0]) as u64 <= times
                    });

                // A block marked `events_unavailable` has its events refused,
                // as by a node that pruned its state, for the first that many
                // `state_getStorage` requests.
                let events_unavailable = blocks
                    .iter()
                    .filter(|_| request["method"] == "state_getStorage")
                    .find(|block| block["hash"] == request["params"][1])
                    .and_then(|block| block["events_unavailable"].as_u64())
                    .is_some_and(|times| log.count_events(&request["params"][1]) as u64 <= times);

                // A block marked `hash_unavailable` has the request for the
                // hash at its height refused, as by a node that cannot answer
                // yet, for the first that many `chain_getBlockHash` requests.
                let hash_unavailable = blocks
                    .iter()
                    .filter(|_| request["method"] == "chain_getBlockHash")
                    .find(|block| block["height"] == request["params"][0])
                    .and_then(|block| block["hash_unavailable"].as_u64())
                    .is_some_and(|times| {
                        log.count("chain_getBlockHash", &request["params"][0]) as u64 <= times
                    });

                if hash_unavailable {
                    socket
                        .send(error_answer(&request, -32603, "the node is still starting"))
                        .await
                        .ok();
                } else if unavailable {
                    let null = json!({ "jsonrpc": "2.0", "id": request["id"], "result": null });
                    socket.send(Message::text(null.to_string())).await.ok();
                } else if events_unavailable {
                    let message = format!("State already discarded for {}", request["params"][1]);
                    socket
                        .send(error_answer(&request, 4003, &message))
                        .await
                        .ok();
                } else {
                    // The block requests answered before this one.
                    let asked = log.count_method("chain_getBlock");
                    let answered = asked - usize::from(request["method"] == "chain_getBlock");
                    socket.send(answer(&blocks, &request, answered)).await.ok();
                }

                if request["method"] == "chain_subscribeNewHeads" {
                    subscribed = true;

                    for head in &session.heads {
                        socket.send(new_head(head)).await.ok();
                    }
                }

                if request["method"] == "chain_getBlock" {
                    blocks_answered += 1;

                    for (_, heads) in session
                        .later
                        .iter()
                        .filter(|(after, _)| *after == blocks_answered)
                    {
                        for head in heads {
                            socket.send(new_head(head)).await.ok();
                        }
                    }

                    if session.hang_up_after == Some(blocks_answered) {
                        socket.close(None).await.ok();
                        break;
                    }
                }
            }
        }
    });

    requests
}

/// A node a test runs, and the Midnight network the source expects it on.
struct Node {
    url: String,
    network: String,
    genesis_hash: Option<String>,
}

/// Runs a node that serves the fixture blocks and `extra`.
///
/// The source expects it on the network it is on: preprod, whose blocks the
/// fixtures are, or, when `extra` has a block with a hash at height 0, the
/// made-up network whose genesis block that is. An entry at height 0 whose
/// hash is null makes the node answer null for that height.
async fn node(extra: Vec<Value>, sessions: Vec<Session>) -> Node {
    node_with_requests(extra, sessions).await.0
}

/// Runs a node as [`node`] does, and returns it and the requests it
/// receives.
async fn node_with_requests(extra: Vec<Value>, sessions: Vec<Session>) -> (Node, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());

    let genesis = extra
        .iter()
        .find(|block| block["height"] == 0)
        .and_then(|block| block["hash"].as_str())
        .unwrap_or(PREPROD_GENESIS);

    let (network, genesis_hash) = match genesis {
        PREPROD_GENESIS => ("preprod".to_owned(), None),
        other => (
            "custom".to_owned(),
            Some(other.trim_start_matches("0x").to_owned()),
        ),
    };

    let requests = serve(listener, [preprod_blocks(), extra].concat(), sessions);

    (
        Node {
            url,
            network,
            genesis_hash,
        },
        requests,
    )
}

fn json_rpc(node: &Node) -> sources::Config {
    sources::Config::MidnightRpc(sources::midnight::Config {
        url: node.url.clone(),
        network: node.network.clone(),
        genesis_hash: node.genesis_hash.clone(),
    })
}

/// Starts the source against `node`, at the node's head, letting
/// each step retry up to `max_retries` times.
fn start(node: Node, max_retries: usize) -> (SinkInputPort, gasket::runtime::Tether) {
    start_from(node, IntersectConfig::Tip, vec![], max_retries)
}

/// Starts the source against `node`, with `intersect` as its
/// `[intersect]` setting and `saved` as the points a cursor saved, newest
/// first.
fn start_from(
    node: Node,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
) -> (SinkInputPort, gasket::runtime::Tether) {
    let mut context = context(intersect);
    context.breadcrumbs = Breadcrumbs::from_points(saved, 10);

    let mut source = json_rpc(&node).bootstrapper(&context).unwrap();

    let mut output = SinkInputPort::default();
    connect_ports(source.borrow_output(), &mut output, 100);

    let tether = source.spawn(policy(max_retries));

    (output, tether)
}

/// Whether `event` carries runtime metadata.
fn is_metadata(event: &ChainEvent) -> bool {
    matches!(
        event.record(),
        Some(Record::Midnight(midnight::Record::Metadata(_)))
    )
}

/// Up to `count` events from the source, waiting up to [`WAIT`] for each,
/// leaving out the runtime metadata.
async fn take(output: &mut SinkInputPort, count: usize) -> Vec<ChainEvent> {
    let mut events = vec![];

    while events.len() < count {
        match tokio::time::timeout(WAIT, output.recv()).await {
            Ok(Ok(message)) if is_metadata(&message.payload) => {}
            Ok(Ok(message)) => events.push(message.payload),
            _ => break,
        }
    }

    events
}

/// Up to `count` events from the source, the runtime metadata among them,
/// waiting up to [`WAIT`] for each.
async fn take_all(output: &mut SinkInputPort, count: usize) -> Vec<ChainEvent> {
    let mut events = vec![];

    while events.len() < count {
        match tokio::time::timeout(WAIT, output.recv()).await {
            Ok(Ok(message)) => events.push(message.payload),
            _ => break,
        }
    }

    events
}

/// Runs the source against `node`, and collects up to `count`
/// events from it.
async fn follow(node: Node, count: usize) -> Vec<ChainEvent> {
    follow_from(node, IntersectConfig::Tip, vec![], count).await
}

/// Runs the source against `node`, starting from `intersect` and
/// the points in `saved`, and collects up to `count` events from it.
async fn follow_from(
    node: Node,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    count: usize,
) -> Vec<ChainEvent> {
    let (mut output, tether) = start_from(node, intersect, saved, 0);
    let events = take(&mut output, count).await;

    tether.dismiss_stage().ok();

    events
}

/// Each event's height, hash and raw block, as hex.
fn summary(events: &[ChainEvent]) -> Vec<(u64, String, String)> {
    events
        .iter()
        .map(|event| match event {
            ChainEvent::Apply(
                Point::Specific(height, hash),
                Record::Midnight(midnight::Record::RawBlock(block)),
            ) => (*height, hex::encode(hash), hex::encode(&block.bytes)),
            other => panic!("expected a raw Midnight block, got {other:?}"),
        })
        .collect()
}

/// Each event's height and hash, as hex with `0x`, for blocks that have no
/// `raw` to compare.
fn positions(events: &[ChainEvent]) -> Vec<(u64, String)> {
    events
        .iter()
        .map(|event| match event {
            ChainEvent::Apply(Point::Specific(height, hash), Record::Midnight(_)) => {
                (*height, format!("0x{}", hex::encode(hash)))
            }
            other => panic!("expected a Midnight block, got {other:?}"),
        })
        .collect()
}

/// The height and hash of each of `blocks`, as `positions` gives them.
fn positions_of(blocks: &[Value]) -> Vec<(u64, String)> {
    blocks
        .iter()
        .map(|block| {
            (
                block["height"].as_u64().unwrap(),
                block["hash"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Each event as its action, then the height and hash, as hex with `0x`, of
/// its block.
fn moves(events: &[ChainEvent]) -> Vec<(&'static str, u64, String)> {
    events
        .iter()
        .map(|event| {
            let (action, point) = match event {
                ChainEvent::Apply(point, Record::Midnight(_)) => ("apply", point),
                ChainEvent::Reset(point) => ("reset", point),
                other => panic!("expected a Midnight block or a reset, got {other:?}"),
            };

            let hash = format!("0x{}", hex::encode(point.id()));
            (action, point.index(), hash)
        })
        .collect()
}

/// An `apply` of each of `blocks`, as `moves` gives it.
fn applies(blocks: &[Value]) -> Vec<(&'static str, u64, String)> {
    positions_of(blocks)
        .into_iter()
        .map(|(height, hash)| ("apply", height, hash))
        .collect()
}

/// A reset to `block`, as `moves` gives it.
fn reset_to(block: &Value) -> (&'static str, u64, String) {
    let (height, hash) = positions_of(std::slice::from_ref(block)).remove(0);
    ("reset", height, hash)
}

/// The fixture blocks from `first` to `last`, as `summary` gives them.
fn expected(first: u64, last: u64) -> Vec<(u64, String, String)> {
    (first..=last)
        .map(|height| {
            let block = preprod_block(height);
            let hash = block["hash"].as_str().unwrap().trim_start_matches("0x");

            (
                height,
                hash.to_owned(),
                block["raw"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn heads(heights: &[u64]) -> Vec<Value> {
    heights
        .iter()
        .map(|height| preprod_block(*height))
        .collect()
}

/// The hash of the fixture block at `height`, as hex without `0x`.
fn hash_at(height: u64) -> String {
    preprod_block(height)["hash"]
        .as_str()
        .unwrap()
        .trim_start_matches("0x")
        .to_owned()
}

/// The fixture block at `height`, as a point.
fn point_at(height: u64) -> Point {
    Point::Specific(height, hex::decode(hash_at(height)).unwrap())
}

async fn sends_more(output: &mut SinkInputPort) -> bool {
    let more = tokio::time::timeout(Duration::from_millis(100), output.recv()).await;

    matches!(more, Ok(Ok(_)))
}

#[tokio::test(flavor = "multi_thread")]
async fn each_new_head_arrives_as_a_raw_block_in_block_order() {
    let session = Session::open(heads(&[3379899]))
        .then_when_idle(heads(&[3379900, 3379901, 3379902, 3379903]));
    let node = node(vec![], vec![session]).await;

    let events = follow(node, 5).await;

    assert_eq!(summary(&events), expected(3379899, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_between_two_heads_are_filled_in_from_their_parents() {
    let session = Session::open(heads(&[3379899])).then_when_idle(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let events = follow(node, 5).await;

    assert_eq!(summary(&events), expected(3379899, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_that_is_not_past_the_last_block_is_skipped() {
    let session = Session::open(heads(&[3379900]))
        .then_when_idle(heads(&[3379899, 3379900, 3379901, 3379902]));
    let node = node(vec![], vec![session]).await;

    let events = follow(node, 3).await;

    assert_eq!(summary(&events), expected(3379900, 3379902));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_resets_to_the_last_shared_block_then_sends_the_new_fork() {
    let (chain, fork) = a_fork();

    let events = events_of_a_fork().await;

    let mut wanted = applies(&chain);
    wanted.push(reset_to(&chain[3]));
    wanted.extend(applies(&fork));

    assert_eq!(moves(&events), wanted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_of_another_fork_at_the_last_height_is_a_rollback() {
    let chain = made_up_chain(5);
    let fork = fork_after(&chain[3], 5);

    let session = Session::open(vec![chain[4].clone()]).then_after(5, fork.clone());
    let node = node([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 8).await;

    let mut wanted = applies(&chain);
    wanted.push(reset_to(&chain[3]));
    wanted.extend(applies(&fork));

    assert_eq!(moves(&events), wanted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_of_another_fork_below_the_last_height_is_a_rollback() {
    let chain = made_up_chain(5);
    let fork = fork_after(&chain[2], 4);

    // The node announces the fork's block at height 3 while the source has
    // sent up to height 4, then the fork's next block.
    let session = Session::open(vec![chain[4].clone()]).then_after(5, fork.clone());
    let node = node([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 8).await;

    let mut wanted = applies(&chain);
    wanted.push(reset_to(&chain[2]));
    wanted.extend(applies(&fork));

    assert_eq!(moves(&events), wanted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_low_head_in_a_gap_of_the_saved_points_is_picked_up_once_its_fork_grows_past() {
    let chain = made_up_chain(6);
    let fork = fork_after(&chain[3], 7);

    // Resumed with the saved points at heights 5 and 2, the source remembers
    // no block at height 4 to compare the fork's first block with, so it
    // skips that head. The fork's block at height 6 is past the last block
    // sent, and leads back to the saved point at height 2.
    let session = Session::open(vec![fork[0].clone()]).then_when_idle(vec![fork[2].clone()]);
    let (node, requests) =
        node_with_requests([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let saved = [&chain[5], &chain[2]]
        .map(|block| {
            let (height, hash) = positions_of(std::slice::from_ref(block)).remove(0);
            let hash = hex::decode(hash.trim_start_matches("0x")).unwrap();
            Point::Specific(height, hash)
        })
        .to_vec();

    let events = follow_from(node, IntersectConfig::Tip, saved, 5).await;

    let mut wanted = vec![reset_to(&chain[2])];
    wanted.extend(applies(&chain[3..4]));
    wanted.extend(applies(&fork[..3]));

    assert_eq!(moves(&events), wanted);

    // The block at height 6 is the first one read, then its parents.
    let read = [&fork[2], &fork[1], &fork[0], &chain[3]].map(|block| block["hash"].clone());
    assert_eq!(requests.firsts("chain_getBlock"), read);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_below_every_block_remembered_stops_the_source() {
    let other_parent = format!("0x{}", "00".repeat(32));
    let fork_900 = forked(3379900, &other_parent);
    let fork_901 = forked(3379901, fork_900["hash"].as_str().unwrap());

    // Started at the head, the source remembers only the block it sent.
    let session = Session::open(heads(&[3379899])).then_when_idle(vec![fork_901.clone()]);
    let node = node(vec![fork_900, fork_901], vec![session]).await;

    let (mut output, tether) = start(node, 0);
    let events = take(&mut output, 1).await;
    let end = end_of(&tether).await;

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !sends_more(&mut output).await,
        "something was sent for the other fork"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_deeper_than_the_blocks_remembered_stops_the_source() {
    let remembered = sources::midnight::REMEMBERED_BLOCKS as u64;
    let count = remembered + 20;

    let chain = made_up_chain(count);
    let fork = fork_after(&chain[5], count + 5);

    // The node changes fork once the source has read the whole chain, which
    // takes one block request per block.
    let session = Session::open(vec![chain[count as usize - 1].clone()])
        .then_after(count as usize, vec![fork.last().unwrap().clone()]);
    let node = node([chain.clone(), fork].concat(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 0);
    let events = take(&mut output, count as usize).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !sends_more(&mut output).await,
        "something was sent for the other fork"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_found_during_a_catch_up_resets_and_the_catch_up_goes_on() {
    let chain = made_up_chain(200);
    let mut fork = fork_after(&chain[19], 199);

    // After 30 blocks read, the node serves the fork at each height it
    // covers, and announces the fork's head.
    for block in &mut fork {
        block["canonical_after"] = json!(30);
    }

    let session = Session::open(vec![chain[199].clone()]).then_after(30, vec![fork[179].clone()]);
    let node = node([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 211).await;

    let mut wanted = applies(&chain[..30]);
    wanted.push(reset_to(&chain[19]));
    wanted.extend(applies(&fork));

    assert_eq!(moves(&events), wanted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_cursor_falls_back_to_an_older_point_the_node_still_has() {
    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    // The newest saved block is of a fork the node no longer has.
    let saved = vec![Point::Specific(3379902, vec![0xab; 32]), point_at(3379900)];
    let events = follow_from(node, IntersectConfig::Tip, saved, 4).await;

    let mut wanted = vec![reset_to(&preprod_block(3379900))];
    wanted.extend(applies(&heads(&[3379901, 3379902, 3379903])));

    assert_eq!(moves(&events), wanted);
}

/// A made-up chain up to height 5, and a fork that leaves it after height 3
/// and goes up to height 7.
fn a_fork() -> (Vec<Value>, Vec<Value>) {
    let chain = made_up_chain(6);
    let fork = fork_after(&chain[3], 7);

    (chain, fork)
}

/// The events the source sends for the fork [`a_fork`] makes: the chain up to
/// height 5, a reset to height 3, and the new fork up to height 7.
async fn events_of_a_fork() -> Vec<ChainEvent> {
    let (chain, fork) = a_fork();

    // The node changes fork once the source has read the first chain: the
    // genesis block, then 5 down to 1 through their parents.
    let session = Session::open(vec![chain[5].clone()]).then_after(6, vec![fork[3].clone()]);
    let node = node([chain, fork].concat(), vec![session]).await;

    follow_from(node, IntersectConfig::Origin, vec![], 11).await
}

fn rollback_buffer(min_depth: usize) -> oura::filters::Config {
    oura::filters::Config::RollbackBuffer(oura::filters::rollback_buffer::Config { min_depth })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_not_up_yet_is_retried() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let node = Node {
        url: format!("ws://{address}"),
        network: "preprod".to_owned(),
        genesis_hash: None,
    };
    let (mut output, tether) = start(node, 5000);

    tokio::time::sleep(Duration::from_millis(200)).await;

    let listener = TcpListener::bind(address).await.unwrap();
    serve(
        listener,
        preprod_blocks(),
        vec![Session::open(heads(&[3379899]))],
    );

    let events = take(&mut output, 1).await;
    tether.dismiss_stage().ok();

    assert_eq!(summary(&events), expected(3379899, 3379899));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_origin_starts_at_the_genesis_block() {
    let chain = made_up_chain(5);
    let session = Session::open(vec![chain[4].clone()]);
    let node = node(chain.clone(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 5).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_cursor_resumes_after_its_newest_point_whatever_intersect_says() {
    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Point(3379899, hash_at(3379899));
    let saved = vec![point_at(3379901), point_at(3379900)];
    let events = follow_from(node, intersect, saved, 2).await;

    assert_eq!(summary(&events), expected(3379902, 3379903));
}

/// Waits up to [`WAIT`] for the stage behind `tether` to end, and tells how
/// it ended.
async fn end_of(tether: &gasket::runtime::Tether) -> Option<gasket::runtime::EndCause> {
    let started = std::time::Instant::now();

    while tether.end_cause().is_none() && started.elapsed() < WAIT {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tether.end_cause()
}
