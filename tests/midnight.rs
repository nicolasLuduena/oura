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

mod common;

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::midnight::{
    preprod_block, preprod_blocks, preprod_events, preprod_metadata, PREPROD, PREPROD_VERSION,
};
use common::{context, policy};
use futures_util::{SinkExt, StreamExt};
use gasket::messaging::tokio::connect_ports;
use oura::framework::*;
use oura::midnight::Network;
use oura::sources;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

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
    network: midnight::ChainConfig,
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

    let network = match genesis {
        PREPROD_GENESIS => midnight::ChainConfig(Network::Preprod),
        other => midnight::ChainConfig(Network::Custom(oura::midnight::parse_hash(other).unwrap())),
    };

    let requests = serve(listener, [preprod_blocks(), extra].concat(), sessions);

    (Node { url, network }, requests)
}

fn json_rpc(url: String) -> sources::Config {
    sources::Config::Midnight(sources::midnight::Config::JsonRpc(
        sources::json_rpc::Config { url },
    ))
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
    let mut context = context(ChainConfig::Midnight(node.network), intersect);
    context.breadcrumbs = Breadcrumbs::from_points(saved, 10);

    let mut source = json_rpc(node.url).bootstrapper(&context).unwrap();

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
    let remembered = sources::json_rpc::REMEMBERED_BLOCKS as u64;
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
async fn a_rollback_buffer_as_deep_as_the_fork_hides_it_from_the_sink() {
    let events = events_of_a_fork().await;
    assert_eq!(events.len(), 11);

    // The fork takes back 2 blocks, heights 4 and 5.
    let delivered = common::run_stage(rollback_buffer(2), events.clone(), Some(6)).await;

    // The final chain is the blocks up to height 3, then the fork's 4 to 7.
    // The newest 2 of them are still held.
    let mut final_chain = events[..4].to_vec();
    final_chain.extend_from_slice(&events[7..]);

    assert_eq!(moves(&delivered), moves(&final_chain[..6]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_deeper_than_the_rollback_buffer_reaches_the_sink_as_a_reset() {
    let events = events_of_a_fork().await;
    assert_eq!(events.len(), 11);

    // The fork takes back 2 blocks, one more than the buffer holds.
    let delivered = common::run_stage(rollback_buffer(1), events.clone(), Some(9)).await;

    // Height 5 was still held when the reset to height 3 came. Height 4 had
    // been delivered, so the reset goes on.
    let mut wanted = moves(&events[..5]);
    wanted.extend(moves(&events[6..10]));

    assert_eq!(moves(&delivered), wanted);
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_dropped_connection_the_blocks_missed_are_filled_in() {
    // The node drops the connection once it has given the second block.
    let sessions = vec![
        Session::hanging_up_after(2, heads(&[3379899])).then_when_idle(heads(&[3379900])),
        Session::open(heads(&[3379903])),
    ];
    let (node, requests) = node_with_requests(vec![], sessions).await;

    let events = follow_all(node, IntersectConfig::Tip, vec![], 6).await;

    // The metadata is sent once: the pipeline kept it over the new
    // connection.
    let mut wanted = vec!["metadata 2001100 at 3379898".to_owned()];
    wanted.extend((3379899..=3379903).map(|height| format!("block {height} v2001100")));

    assert_eq!(trace(&events), wanted);
    assert_eq!(summary(&events[1..]), expected(3379899, 3379903));
    assert_eq!(requests.count_method("state_getMetadata"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_not_up_yet_is_retried() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let node = Node {
        url: format!("ws://{address}"),
        network: midnight::ChainConfig(Network::Preprod),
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

/// How the source ended, whether it sent anything, and what it asked the
/// node.
struct StartCheck {
    end: Option<gasket::runtime::EndCause>,
    sent: bool,
    requests: Requests,
    /// The node's URL, which the source's log lines name.
    url: String,
}

impl StartCheck {
    /// How many times the source asked the node for its block hash at
    /// `height`.
    fn asked(&self, height: u64) -> usize {
        self.requests.count("chain_getBlockHash", &json!(height))
    }

    /// The errors the source logged about this node, from the moment
    /// [`capture_logs`] was first called.
    fn logged_errors(&self) -> Vec<String> {
        let logs = capture_logs().lock().unwrap();
        let url = format!("url={}", self.url);

        String::from_utf8_lossy(&logs)
            .lines()
            .filter(|line| line.contains(" ERROR ") && line.contains(&url))
            .map(str::to_owned)
            .collect()
    }
}

/// Starts the source against `node`, from `intersect` and `saved`, letting
/// each step retry up to `max_retries` times, and tells how the start went.
/// `requests` are the node's.
async fn check_start(
    node: Node,
    requests: Requests,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
) -> StartCheck {
    let url = node.url.clone();

    let (mut output, tether) = start_from(node, intersect, saved, max_retries);
    let end = end_of(&tether).await;
    let sent = sends_more(&mut output).await;

    tether.dismiss_stage().ok();

    StartCheck {
        end,
        sent,
        requests,
        url,
    }
}

/// Starts the source from `intersect` and `saved`, letting each step retry up
/// to `max_retries` times, against a node that has the fixture blocks,
/// announces no new head and takes many connections. It tells how the start
/// went.
async fn start_against_a_quiet_node(
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
) -> StartCheck {
    let (node, requests) = node_with_requests(vec![], reconnecting(20, vec![])).await;

    check_start(node, requests, intersect, saved, max_retries).await
}

/// Every line logged at the error level by the stages of this file's tests,
/// once this is first called. The lines are kept for the whole run; a test
/// picks its own by the node's URL.
fn capture_logs() -> &'static Mutex<Vec<u8>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();

    /// Writes each line logged into the shared buffer.
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    LOGS.get_or_init(|| {
        let logs = Arc::<Mutex<Vec<u8>>>::default();
        let shared = logs.clone();

        tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::ERROR)
            .with_ansi(false)
            .with_writer(move || Capture(shared.clone()))
            .try_init()
            .expect("no other test in this file installs a log subscriber");

        logs
    })
}

/// So many retries that a source that retried could not end within [`WAIT`].
const ENDLESS: usize = 1_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn a_configured_hash_the_node_does_not_have_at_its_height_stops_the_source() {
    let intersect = IntersectConfig::Point(3379900, "ab".repeat(32));

    let check = start_against_a_quiet_node(intersect, vec![], ENDLESS).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked(3379900), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_hash_the_node_does_not_have_at_its_height_stops_the_source() {
    let saved = vec![Point::Specific(3379900, vec![0xab; 32])];

    let check = start_against_a_quiet_node(IntersectConfig::Tip, saved, ENDLESS).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked(3379900), 1);
}

/// The hashes of the genesis blocks of Midnight mainnet and preview.
const MAINNET_GENESIS: &str = "0x1941ca8e2bb88146c14dea084d3be7eb6e96ca7135429c543848b628124f2854";
const PREVIEW_GENESIS: &str = "0x3c096de209e06a1a8c52be7bda109ee8c891a42288c0a9db5495f9616dd13796";

/// What the node gives for height 0 when it lists this: the hash of its
/// genesis block, which tells its network.
fn genesis(hash: &str) -> Value {
    json!({ "height": 0, "hash": hash })
}

/// Starts the source, expecting `network`, against a node that gives
/// `genesis` for height 0, has the fixture blocks and takes many
/// connections, letting each step retry up to `max_retries` times. It tells
/// how the start went.
async fn start_expecting(network: Network, genesis: Value, max_retries: usize) -> StartCheck {
    let sessions = reconnecting(20, heads(&[3379899]));
    let (node, requests) = node_with_requests(vec![genesis], sessions).await;

    let node = Node {
        network: midnight::ChainConfig(network),
        ..node
    };

    check_start(node, requests, IntersectConfig::Tip, vec![], max_retries).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_on_the_network_expected_starts_after_one_check() {
    let networks = [
        (Network::Mainnet, MAINNET_GENESIS),
        (Network::Preprod, PREPROD_GENESIS),
        (Network::Preview, PREVIEW_GENESIS),
    ];

    for (network, genesis_hash) in networks {
        let session = Session::open(heads(&[3379899]));
        let (node, requests) = node_with_requests(vec![genesis(genesis_hash)], vec![session]).await;

        let node = Node {
            network: midnight::ChainConfig(network),
            ..node
        };
        let events = follow(node, 1).await;

        assert_eq!(summary(&events), expected(3379899, 3379899), "{network:?}");
        assert_eq!(
            requests.count("chain_getBlockHash", &json!(0)),
            1,
            "{network:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_on_another_known_network_stops_the_source_at_once() {
    capture_logs();

    let check = start_expecting(Network::Preprod, genesis(PREVIEW_GENESIS), ENDLESS).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked(0), 1);

    let errors = check.logged_errors();
    let wanted = "the Midnight node is not on the network [chain] names: the node is on Midnight \
                  preview, not Midnight preprod. Point the JsonRpc source at a Midnight preprod \
                  node, or set [chain] type = \"preview\" to follow this one";

    assert!(
        errors.iter().any(|line| line.contains(wanted)),
        "{errors:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_on_an_unknown_network_stops_the_source_at_once() {
    let unknown = format!("0x{}", "ab".repeat(32));

    let check = start_expecting(Network::Mainnet, genesis(&unknown), ENDLESS).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked(0), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_has_no_genesis_block_is_retried_then_stops_the_source() {
    // The node, or a proxy in front of it, answers null for height 0. The
    // source cannot tell its network, so it does not start.
    let no_genesis = json!({ "height": 0, "hash": null });

    let check = start_expecting(Network::Preprod, no_genesis, 3).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(
        check.asked(0),
        4,
        "asked once, then once for each of 3 retries"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_give_its_genesis_block_yet_is_retried() {
    let mut genesis = genesis(PREPROD_GENESIS);
    genesis["hash_unavailable"] = json!(3);

    let sessions = reconnecting(5, heads(&[3379899]));
    let (node, requests) = node_with_requests(vec![genesis], sessions).await;

    let (mut output, tether) = start(node, 5);
    let events = take(&mut output, 1).await;
    tether.dismiss_stage().ok();

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert_eq!(
        requests.count("chain_getBlockHash", &json!(0)),
        4,
        "asked once, then once for each of 3 retries"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_network_is_checked_again_after_a_dropped_connection() {
    // The node drops the connection once it has given the second block, before
    // the source has its events, so only the first block is sent. The source
    // connects again to a node of another network, as behind a load
    // balancer.
    let mut moved = genesis(PREVIEW_GENESIS);
    moved["canonical_after"] = json!(2);

    let sessions = vec![
        Session::hanging_up_after(2, heads(&[3379899])).then_when_idle(heads(&[3379900])),
        Session::open(heads(&[3379903])),
    ];
    let (node, requests) =
        node_with_requests(vec![genesis(PREPROD_GENESIS), moved], sessions).await;

    let (mut output, tether) = start(node, ENDLESS);
    let events = take(&mut output, 1).await;
    let end = end_of(&tether).await;

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block was sent after");
    assert_eq!(requests.count("chain_getBlockHash", &json!(0)), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_height_the_node_has_not_reached_stops_the_source_once_retries_run_out() {
    let intersect = IntersectConfig::Point(3379999, hash_at(3379900));

    let check = start_against_a_quiet_node(intersect, vec![], 3).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(
        check.asked(3379999),
        4,
        "asked once, then once for each of 3 retries"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn saved_points_past_the_node_s_chain_are_retried_then_stop_the_source() {
    // The node's chain ends at 3379903, below the newest saved point. The
    // node may still be syncing, so the source waits for it rather than fall
    // back to the older saved point, which it never asks about.
    let newer = Point::Specific(3379999, vec![0xab; 32]);
    let saved = vec![newer, point_at(3379901), point_at(3379900)];

    let check = start_against_a_quiet_node(IntersectConfig::Tip, saved, 3).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(
        check.asked(3379999),
        4,
        "asked once, then once for each of 3 retries"
    );
    assert_eq!(check.asked(3379901), 0, "fell back to an older point");
    assert_eq!(check.asked(3379900), 0, "fell back to an older point");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_catch_up_arrives_in_order_and_then_new_heads_follow() {
    let chain = made_up_chain(260);
    let session = Session::open(vec![chain[249].clone()]).then_after(100, chain[250..].to_vec());
    let node = node(chain.clone(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 260).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_catch_up_keeps_its_progress_over_dropped_connections() {
    let chain = made_up_chain(300);
    let head = || vec![chain[299].clone()];
    let sessions = (0..4)
        .map(|_| Session::hanging_up_after(150, head()))
        .collect();
    let node = node(chain.clone(), sessions).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 300).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_with_a_file_cursor_continues_after_the_saved_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cursor.json");

    // As the file cursor writes it: newest first, each a height and a hash.
    let saved = json!([[3379901, hash_at(3379901)], [3379900, hash_at(3379900)]]);
    std::fs::write(&path, serde_json::to_string_pretty(&saved).unwrap()).unwrap();

    let cursor = oura::cursor::file::Config {
        path: Some(path),
        ..Default::default()
    };
    let saved = cursor.initial_load().unwrap().points();

    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let events = follow_from(node, IntersectConfig::Tip, saved, 2).await;

    assert_eq!(summary(&events), expected(3379902, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn breadcrumbs_start_right_after_their_newest_point() {
    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Breadcrumbs(vec![
        (3379900, hash_at(3379900)),
        (3379901, format!("0x{}", hash_at(3379901))),
        (3379899, hash_at(3379899)),
    ]);
    let events = follow_from(node, intersect, vec![], 2).await;

    assert_eq!(summary(&events), expected(3379902, 3379903));
}

/// The error the source's settings give with `intersect`, if any.
fn config_error(intersect: IntersectConfig) -> Option<String> {
    let context = context(PREPROD, intersect);

    match json_rpc("ws://localhost:9944".into()).bootstrapper(&context) {
        Err(Error::Config(message)) => Some(message),
        Err(other) => panic!("expected a config error, got {other:?}"),
        Ok(_) => None,
    }
}

#[test]
fn a_hash_that_is_not_32_bytes_of_hex_is_a_config_error() {
    let message = config_error(IntersectConfig::Point(3379900, "abcd".into())).unwrap();
    assert!(message.contains("abcd"), "{message}");

    let message = config_error(IntersectConfig::Point(3379900, "zz".repeat(32))).unwrap();
    assert!(message.contains(&"zz".repeat(32)), "{message}");
}

#[test]
fn breadcrumbs_without_a_point_are_a_config_error() {
    let message = config_error(IntersectConfig::Breadcrumbs(vec![])).unwrap();

    assert!(message.contains("Breadcrumbs"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_starts_right_after_its_block() {
    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Point(3379900, hash_at(3379900));
    let events = follow_from(node, intersect, vec![], 3).await;

    assert_eq!(summary(&events), expected(3379901, 3379903));
}

/// `count` connections of a node that announces `heads` on each, so that a
/// source that connects again finds the node again.
fn reconnecting(count: usize, heads: Vec<Value>) -> Vec<Session> {
    (0..count).map(|_| Session::open(heads.clone())).collect()
}

/// Whether the source sends anything more within a moment.
async fn sends_more(output: &mut SinkInputPort) -> bool {
    let more = tokio::time::timeout(Duration::from_millis(100), output.recv()).await;

    matches!(more, Ok(Ok(_)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_the_node_cannot_give_stops_the_source_once_retries_run_out() {
    // A pruned node: it knows the hash at each height, but has thrown away
    // the body of the block at height 60.
    let mut chain = made_up_chain(200);
    chain[60]["chain_getBlock"] = Value::Null;

    let sessions = reconnecting(20, vec![chain[199].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 60).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..60]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block past 59 was sent");
    assert_eq!(requests.count("chain_getBlock", &chain[60]["hash"]), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_does_not_hash_to_the_hash_asked_for_is_refused() {
    // The node answers for the block at height 2 with a block whose header
    // is not the one that hashes to its hash.
    let mut chain = made_up_chain(5);
    chain[2]["chain_getBlock"]["block"]["header"]["stateRoot"] =
        json!(format!("0x{}", "33".repeat(32)));

    let sessions = reconnecting(20, vec![chain[4].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 2);
    let events = take(&mut output, 1).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..1]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !sends_more(&mut output).await,
        "a block past genesis was sent"
    );
    assert_eq!(requests.count("chain_getBlock", &chain[2]["hash"]), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_asked_for_again_is_sent_once_and_in_order() {
    // The node cannot give the block at height 60 the first two times it is
    // asked, then gives it.
    let mut chain = made_up_chain(200);
    chain[60]["unavailable"] = json!(2);

    let session = Session::open(vec![chain[199].clone()]);
    let node = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 200).await;
    tether.dismiss_stage().ok();

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_that_is_not_one_block_lower_is_refused() {
    // Each header hashes right, but the blocks under the head claim its
    // height, so following parents never gets lower.
    let chain = chain_with_heights(&[0, 4, 4, 4, 4]);

    let session = Session::open(vec![chain[4].clone()]);
    let node = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 0);
    let events = take(&mut output, 1).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..1]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !sends_more(&mut output).await,
        "a block past genesis was sent"
    );
}

/// Each event in short: `metadata <version> at <height>` for runtime
/// metadata, `block <height> v<version>` for a raw block, and
/// `reset <height>`. The genesis block's parent is written `origin`.
fn trace(events: &[ChainEvent]) -> Vec<String> {
    let at = |point: &Point| match point {
        Point::Origin => "origin".to_owned(),
        point => point.index().to_string(),
    };

    events
        .iter()
        .map(|event| match event {
            ChainEvent::Apply(point, Record::Midnight(midnight::Record::Metadata(metadata))) => {
                format!("metadata {} at {}", metadata.runtime_version, at(point))
            }
            ChainEvent::Apply(point, Record::Midnight(midnight::Record::RawBlock(block))) => {
                format!("block {} v{}", at(point), block.runtime_version)
            }
            ChainEvent::Reset(point) => format!("reset {}", at(point)),
            other => panic!("unexpected event {other:?}"),
        })
        .collect()
}

/// Runs the source as [`follow_from`] does, and collects up to `count`
/// events, the runtime metadata among them.
async fn follow_all(
    node: Node,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    count: usize,
) -> Vec<ChainEvent> {
    let (mut output, tether) = start_from(node, intersect, saved, 0);
    let events = take_all(&mut output, count).await;

    tether.dismiss_stage().ok();

    events
}

/// The parent of the fixture block at `height`, as a point.
fn parent_point(height: u64) -> Point {
    let parent = preprod_block(height)["chain_getBlock"]["block"]["header"]["parentHash"].clone();
    let parent = hex::decode(parent.as_str().unwrap().trim_start_matches("0x")).unwrap();

    Point::Specific(height - 1, parent)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_metadata_arrives_before_the_first_block_at_the_point_of_its_parent() {
    let session = Session::open(heads(&[3379899])).then_when_idle(heads(&[3379900]));
    let node = node(vec![], vec![session]).await;

    let events = follow_all(node, IntersectConfig::Tip, vec![], 3).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 2001100 at 3379898",
            "block 3379899 v2001100",
            "block 3379900 v2001100",
        ]
    );

    // The metadata names the block before the first one sent, so a cursor
    // that saves it still starts from the first block.
    assert_eq!(events[0].point(), &parent_point(3379899));

    match events[0].record() {
        Some(Record::Midnight(midnight::Record::Metadata(metadata))) => {
            assert_eq!(metadata.bytes, preprod_metadata());
        }
        other => panic!("expected metadata, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_metadata_is_fetched_once_for_blocks_of_one_runtime_version() {
    let session = Session::open(heads(&[3379899])).then_when_idle(heads(&[3379903]));
    let (node, requests) = node_with_requests(vec![], vec![session]).await;

    let events = follow_all(node, IntersectConfig::Tip, vec![], 6).await;

    let mut wanted = vec!["metadata 2001100 at 3379898".to_owned()];
    wanted.extend((3379899..=3379903).map(|height| format!("block {height} v2001100")));

    assert_eq!(trace(&events), wanted);
    assert_eq!(requests.count_method("state_getMetadata"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_runtime_upgrade_sends_the_new_metadata_before_its_first_block() {
    let chain = chain_with_versions(&[1, 1, 1, 2, 2, 3]);
    let session = Session::open(vec![chain[5].clone()]);
    let (node, requests) = node_with_requests(chain, vec![session]).await;

    let events = follow_all(node, IntersectConfig::Origin, vec![], 9).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 1 at origin",
            "block 0 v1",
            "block 1 v1",
            "block 2 v1",
            "metadata 2 at 2",
            "block 3 v2",
            "block 4 v2",
            "metadata 3 at 4",
            "block 5 v3",
        ]
    );

    let bytes: Vec<_> = events
        .iter()
        .filter_map(|event| match event.record() {
            Some(Record::Midnight(midnight::Record::Metadata(metadata))) => {
                Some(metadata.bytes.clone())
            }
            _ => None,
        })
        .collect();

    assert_eq!(bytes, [metadata_of(1), metadata_of(2), metadata_of(3)]);
    assert_eq!(requests.count_method("state_getMetadata"), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catch_up_across_runtime_upgrades_sends_each_version_s_metadata_once() {
    let mut versions = vec![1; 60];
    versions.extend([2; 60]);
    versions.extend([3; 60]);

    let chain = chain_with_versions(&versions);
    let session = Session::open(vec![chain[179].clone()]);
    let (node, requests) = node_with_requests(chain, vec![session]).await;

    let events = follow_all(node, IntersectConfig::Origin, vec![], 183).await;

    let metadata: Vec<_> = trace(&events)
        .into_iter()
        .filter(|event| event.starts_with("metadata"))
        .collect();

    assert_eq!(
        metadata,
        [
            "metadata 1 at origin",
            "metadata 2 at 59",
            "metadata 3 at 119"
        ]
    );
    assert_eq!(events.len(), 183);
    assert_eq!(requests.count_method("state_getMetadata"), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_across_a_runtime_upgrade_sends_the_older_metadata_again() {
    // Block 2 enacts an upgrade, so blocks 3 and 4 are of version 2. The fork
    // leaves after block 1, before the upgrade, and stays on version 1.
    let chain = chain_with_versions(&[1, 1, 1, 2, 2]);
    let fork = fork_with_versions(&chain[1], &[1, 1, 1, 1]);

    let session = Session::open(vec![chain[4].clone()]).then_after(5, vec![fork[3].clone()]);
    let (node, requests) =
        node_with_requests([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let events = follow_all(node, IntersectConfig::Origin, vec![], 13).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 1 at origin",
            "block 0 v1",
            "block 1 v1",
            "block 2 v1",
            "metadata 2 at 2",
            "block 3 v2",
            "block 4 v2",
            "reset 1",
            "metadata 1 at 1",
            "block 2 v1",
            "block 3 v1",
            "block 4 v1",
            "block 5 v1",
        ]
    );

    // Each version's metadata is fetched once: the second time, version 1's
    // is sent from what the source kept.
    assert_eq!(requests.count_method("state_getMetadata"), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_across_an_upgrade_through_a_rollback_buffer_is_parsed_once_in_order() {
    // The fork leaves after block 2 and upgrades at block 4, which the chain
    // it leaves never did.
    let chain = chain_with_versions(&[1, 1, 1, 1, 1]);
    let fork = fork_with_versions(&chain[2], &[1, 2, 2, 2]);

    let session = Session::open(vec![chain[4].clone()]).then_after(5, vec![fork[3].clone()]);
    let node = node([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let mut events = follow_all(node, IntersectConfig::Origin, vec![], 13).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 1 at origin",
            "block 0 v1",
            "block 1 v1",
            "block 2 v1",
            "block 3 v1",
            "block 4 v1",
            "reset 2",
            "metadata 1 at 2",
            "block 3 v1",
            "metadata 2 at 3",
            "block 4 v2",
            "block 5 v2",
            "block 6 v2",
        ]
    );

    // The fake node's metadata of a made-up version is not real metadata.
    // Made-up blocks hold no extrinsics, so the preprod metadata reads them
    // whatever their version.
    for event in &mut events {
        if let ChainEvent::Apply(_, Record::Midnight(midnight::Record::Metadata(metadata))) = event
        {
            metadata.bytes = preprod_metadata();
        }
    }

    // The fork takes back 2 blocks, which the buffer still held, so the sink
    // sees only the final chain, less the newest 2 blocks the buffer holds.
    let final_chain = [&chain[..3], &fork[..2]].concat();

    // The buffer passes on those blocks and 3 metadata records.
    let buffered = common::run_stage_on(
        PREPROD,
        rollback_buffer(2),
        events,
        Some(final_chain.len() + 3),
    )
    .await;

    let parse_block = oura::filters::Config::Midnight(oura::filters::midnight::Config::ParseBlock(
        Default::default(),
    ));
    let running =
        common::run_stage_live(PREPROD, parse_block, buffered, Some(final_chain.len())).await;

    let parsed: Vec<_> = running
        .out
        .iter()
        .map(|event| match event {
            ChainEvent::Apply(point, Record::Midnight(midnight::Record::ParsedBlock(block))) => {
                assert_eq!(point.index(), block.header.height);
                assert!(block.extrinsics.is_empty());

                (
                    block.header.height,
                    format!("0x{}", hex::encode(block.header.hash)),
                )
            }
            other => panic!("expected a parsed block, got {other:?}"),
        })
        .collect();

    assert_eq!(parsed, positions_of(&final_chain));
    assert_eq!(running.tether.end_cause(), None, "the filter stopped");

    running.tether.dismiss_stage().ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_sends_the_metadata_again_before_the_first_block() {
    let session = Session::open(heads(&[3379903]));
    let node = node(vec![], vec![session]).await;

    let saved = vec![point_at(3379901), point_at(3379900)];
    let events = follow_all(node, IntersectConfig::Tip, saved, 3).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 2001100 at 3379901",
            "block 3379902 v2001100",
            "block 3379903 v2001100",
        ]
    );
    assert_eq!(events[0].point(), &point_at(3379901));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_header_that_does_not_name_its_runtime_version_takes_it_from_the_node() {
    // Made-up blocks have no digest logs, so the source asks the node which
    // runtime version is in the state each block was built on.
    let chain = made_up_chain(3);
    let session = Session::open(vec![chain[2].clone()]);
    let node = node(chain, vec![session]).await;

    let events = follow_all(node, IntersectConfig::Origin, vec![], 4).await;

    assert_eq!(
        trace(&events),
        [
            "metadata 2001100 at origin",
            "block 0 v2001100",
            "block 1 v2001100",
            "block 2 v2001100",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_of_another_version_than_the_header_names_stops_the_source() {
    // The header of block 1 says version 2, but the state it was built on,
    // block 0's, holds version 1.
    let mut chain = chain_with_versions(&[1, 2]);
    chain[0]["state_version"] = json!(1);

    let session = Session::open(vec![chain[1].clone()]);
    let node = node(chain, vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 2);
    let events = take_all(&mut output, 2).await;
    let end = end_of(&tether).await;

    assert_eq!(trace(&events), ["metadata 1 at origin", "block 0 v1"]);
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "block 1 was sent");
}

/// The runtime events each raw block carries, by height.
fn events_carried(events: &[ChainEvent]) -> Vec<(u64, Vec<u8>)> {
    events
        .iter()
        .map(|event| match event {
            ChainEvent::Apply(point, Record::Midnight(midnight::Record::RawBlock(block))) => {
                (point.index(), block.events.clone())
            }
            other => panic!("expected a raw Midnight block, got {other:?}"),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_raw_block_carries_its_runtime_events_as_the_node_gives_them() {
    let session = Session::open(heads(&[3379899])).then_when_idle(heads(&[3379903]));
    let (node, requests) = node_with_requests(vec![], vec![session]).await;

    let events = follow(node, 5).await;

    let expected: Vec<_> = (3379899..=3379903)
        .map(|height| (height, preprod_events(height)))
        .collect();

    assert_eq!(events_carried(&events), expected);

    // Each block's events are read from its own state, once.
    for height in 3379899..=3379903 {
        let hash = preprod_block(height)["hash"].clone();
        assert_eq!(requests.count_events(&hash), 1, "height {height}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_whose_state_holds_no_events_carries_an_empty_list() {
    // Made-up blocks have no events, so the node gives null for them.
    let chain = made_up_chain(3);
    let session = Session::open(vec![chain[2].clone()]);
    let node = node(chain.clone(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 3).await;

    assert_eq!(
        events_carried(&events),
        [(0, vec![0x00]), (1, vec![0x00]), (2, vec![0x00])]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_events_the_node_cannot_give_stop_the_source_once_retries_run_out() {
    // A pruned node: it has the block at height 60, but has thrown away the
    // state its events are in.
    let mut chain = made_up_chain(200);
    chain[60]["events_unavailable"] = json!(1000);

    let sessions = reconnecting(20, vec![chain[199].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 60).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..60]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block past 59 was sent");
    assert_eq!(requests.count_events(&chain[60]["hash"]), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_events_asked_for_again_are_sent_once_and_in_order() {
    // The node cannot give the events of the block at height 60 the first
    // two times it is asked, then gives them.
    let mut chain = made_up_chain(200);
    chain[60]["events_unavailable"] = json!(2);

    let session = Session::open(vec![chain[199].clone()]);
    let node = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 200).await;
    tether.dismiss_stage().ok();

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn heads_announced_during_a_catch_up_are_followed_from_the_newest_only() {
    let chain = made_up_chain(120);

    // While the source catches up to block 70, the node announces a block of
    // a fork it then leaves, and then each block from 71 to 119. A node that
    // keeps every block still serves the dead fork's block by its hash.
    let dead = fork_after(&chain[54], 60);
    let mut announced = vec![dead[5].clone()];
    announced.extend_from_slice(&chain[71..]);

    let session = Session::open(vec![chain[70].clone()]).then_after(10, announced);
    let (node, requests) =
        node_with_requests([chain.clone(), dead.clone()].concat(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 120).await;

    // The newest head leads on: no reset, and each block is read once.
    assert_eq!(moves(&events), applies(&chain));
    assert_eq!(requests.count_method("chain_getBlock"), chain.len());

    for block in &dead {
        assert_eq!(requests.count("chain_getBlock", &block["hash"]), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_whose_block_the_node_no_longer_has_is_skipped() {
    let chain = made_up_chain(60);

    // The node announces the head of a fork during the catch-up, then leaves
    // the fork and prunes its blocks, so it has no block for that head. Once
    // asked for it, it announces the head of the chain it went on with.
    let mut abandoned = fork_after(&chain[57], 59);
    for block in &mut abandoned {
        block["unavailable"] = json!(1000);
    }

    let session = Session::open(vec![chain[55].clone()])
        .then_after(10, vec![abandoned[1].clone()])
        .then_after(52, vec![chain[59].clone()]);
    let node = node([chain.clone(), abandoned].concat(), vec![session]).await;

    // No retries: a step that failed would stop the source.
    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 0);
    let events = take(&mut output, 60).await;

    assert_eq!(moves(&events), applies(&chain));
    assert_eq!(tether.end_cause(), None, "the source stopped");

    tether.dismiss_stage().ok();
}

// A whole pipeline: a `daemon.toml`, read as the daemon reads it, then the
// source, the filters, the sink and the cursor, wired as `oura daemon` wires
// them, against the node above.

/// Block 3379902 of another fork: the fixture block's extrinsics and runtime
/// events, under a header with another state root, so another hash. Its
/// transaction is the same, as when a fork takes in the transactions of the
/// blocks it replaces.
fn block_3379902_again() -> Value {
    let mut block = preprod_block(3379902);
    let header = &mut block["chain_getBlock"]["block"]["header"];
    header["stateRoot"] = json!(format!("0x{}", "33".repeat(32)));
    let parent = header["parentHash"].as_str().unwrap().to_owned();

    with_parent(block, &parent)
}

/// The JSON a sink writes for a record of block 3379902, read from its golden
/// file in `tests/record_json/`: the first line's `record`.
fn golden_record(file: &str) -> Value {
    let path = format!("{}/tests/record_json/{file}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).unwrap();
    let first: Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();

    first["record"].clone()
}

/// What a pipeline left behind: each line its sink wrote, as JSON, and the
/// points its cursor file saved, newest first.
struct Ran {
    out: Vec<Value>,
    cursor: Vec<(u64, String)>,
    /// The fork's block 3379902, which the pipeline ended on.
    again: Value,
}

/// Runs the daemon on a `daemon.toml` with `extra` after its filters, against
/// a node that serves the fixture blocks from 3379901, then changes fork:
/// the new fork leaves after 3379901, takes back 3379902 and 3379903, and
/// holds block 3379902 again, then two made-up blocks. It waits until the
/// sink has written `lines` lines and the cursor has saved a point.
async fn run_pipeline(extra: &str, lines: usize) -> Ran {
    let again = block_3379902_again();
    let mut fork = vec![again.clone()];
    fork.extend(fork_after(&again, 3379904));

    // The node announces the fork's head once the source has dealt with
    // 3379903.
    let session =
        Session::open(heads(&[3379903])).then_when_idle(vec![fork.last().unwrap().clone()]);
    let (node, requests) = node_with_requests(fork.clone(), vec![session]).await;

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.jsonl");
    let cursor = dir.path().join("cursor.json");

    let toml = format!(
        r#"
[chain]
name = "midnight"
type = "preprod"

[source]
type = "JsonRpc"
url = "{url}"

[intersect]
type = "Point"
value = [3379900, "{start}"]

[[filters]]
type = "RollbackBuffer"
min_depth = 2

[[filters]]
type = "ParseBlock"

[[filters]]
type = "SplitBlock"

[[filters]]
type = "ParseTransaction"
{extra}
[sink]
type = "FileRotate"
output_path = "{out}"
output_format = "JSONL"
max_total_files = 1
max_bytes_per_file = 5_000_000

[cursor]
type = "File"
path = "{cursor}"
flush_interval = 1
"#,
        url = node.url,
        start = hash_at(3379900),
        out = out.display(),
        cursor = cursor.display(),
    );
    let file = dir.path().join("daemon.toml");
    std::fs::write(&file, toml).unwrap();

    let config = oura::daemon::ConfigRoot::new(&Some(file)).unwrap();
    let daemon = oura::daemon::run_daemon(config).unwrap();

    let read_out = || -> Vec<Value> {
        std::fs::read_to_string(&out)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let read_cursor = || -> Option<Vec<(u64, String)>> {
        let text = std::fs::read_to_string(&cursor).ok()?;
        serde_json::from_str(&text)
            .ok()
            .filter(|saved: &Vec<_>| !saved.is_empty())
    };

    // The sink writes each line before the cursor learns of it, so once the
    // lines are there and the cursor has saved, the cursor names one of
    // them.
    let started = std::time::Instant::now();
    let cursor = loop {
        if read_out().len() >= lines {
            if let Some(saved) = read_cursor() {
                break saved;
            }
        }

        assert_eq!(daemon.stop_reason(), None, "the pipeline stopped");
        assert!(
            started.elapsed() < WAIT,
            "after {WAIT:?}, the sink wrote {:?} and the cursor saved {:?}",
            read_out(),
            read_cursor()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let out = read_out();

    // The source read the first fork to its end, then the new one.
    assert_eq!(
        requests.count("chain_getBlock", &preprod_block(3379903)["hash"]),
        1
    );
    assert_eq!(
        requests.count("chain_getBlock", &fork.last().unwrap()["hash"]),
        1
    );

    tokio::task::spawn_blocking(move || daemon.teardown())
        .await
        .unwrap();

    Ran { out, cursor, again }
}

/// An `apply` of `record` at the fork's block 3379902, as the sink writes it.
fn applied_at(again: &Value, record: Value) -> Value {
    json!({
        "event": "apply",
        "point": {
            "height": 3379902,
            "hash": again["hash"].as_str().unwrap().trim_start_matches("0x"),
        },
        "record": record,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whole_pipeline_sends_the_transaction_and_its_event_once_through_a_fork() {
    let ran = run_pipeline("", 2).await;

    // Block 3379902's transaction, then its contract event, each once, and
    // nothing else: no block, raw transaction or metadata, and no reset.
    // The fork took back 2 blocks, which the buffer of depth 2 still held,
    // so it is absorbed: the sink gets the final chain's block 3379902 only.
    let transaction = golden_record("midnight_transaction.jsonl");
    let event = golden_record("midnight_contract_event.jsonl");

    assert_eq!(transaction["status"], "applied");
    assert_eq!(
        transaction["hash"],
        "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
    );
    assert_eq!(event["name"], "SignBidirectionalEvent");

    assert_eq!(
        ran.out,
        [
            applied_at(&ran.again, transaction),
            applied_at(&ran.again, event)
        ]
    );

    // The cursor saved the block the sink received.
    assert_eq!(ran.cursor, [(3379902, hex_of(&ran.again))], "{:?}", ran.out);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whole_pipeline_with_select_sends_only_the_one_event() {
    let select = r#"
[[filters]]
type = "Select"
contracts = ["798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"]
events = ["SignBidirectionalEvent"]
"#;

    let ran = run_pipeline(select, 1).await;

    let event = golden_record("midnight_contract_event.jsonl");
    assert_eq!(ran.out, [applied_at(&ran.again, event)]);
    assert_eq!(ran.cursor, [(3379902, hex_of(&ran.again))]);
}

/// The hash of `block`, as hex without `0x`.
fn hex_of(block: &Value) -> String {
    block["hash"]
        .as_str()
        .unwrap()
        .trim_start_matches("0x")
        .to_owned()
}
