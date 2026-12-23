//! The `midnight-rpc` source against a scripted Midnight node.
//!
//! The node speaks JSON-RPC over a WebSocket, for the methods the source
//! uses, from five real consecutive blocks of Midnight preprod in
//! `tests/midnight/`, plus any blocks a test makes up: blocks of another
//! fork, or a whole made-up chain from a genesis block. A test can make the
//! node change fork while the source follows it.

#![cfg(feature = "midnight")]
#![allow(dead_code)]

mod common;

use common::midnight::{
    preprod_block, preprod_blocks, preprod_events, preprod_metadata, PREPROD_VERSION,
};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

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

/// The metadata the node gives for runtime version `version` when a block
/// asks for `size` bytes: large enough for cache bounds to matter, and
/// different for each version.
fn sized_metadata(version: u32, size: usize) -> Vec<u8> {
    let mut bytes = vec![version as u8; size];

    for (slot, byte) in bytes.iter_mut().zip(version.to_le_bytes()) {
        *slot = byte;
    }

    bytes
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
    let state_block = || {
        blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
    };

    // The runtime version in the state of the block named by the first
    // parameter. A block the node does not list, such as the parent of the
    // first fixture block, holds the fixture version.
    let state_version = || {
        state_block()
            .and_then(|block| block["state_version"].as_u64())
            .map_or(PREPROD_VERSION, |version| version as u32)
    };

    let result = match request["method"].as_str().unwrap() {
        "state_getRuntimeVersion" => {
            json!({ "specName": "midnight", "specVersion": state_version() })
        }
        "state_getMetadata" => {
            let version = state_version();
            let bytes = match state_block().and_then(|block| block["metadata_size"].as_u64()) {
                Some(size) => sized_metadata(version, size as usize),
                None => metadata_of(version),
            };

            json!(format!("0x{}", hex::encode(bytes)))
        }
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
        "chain_getFinalizedHead" => blocks
            .iter()
            .find(|block| block["finalized"] == json!(true))
            .map_or_else(|| json!(PREPROD_GENESIS), |block| block["hash"].clone()),
        "chain_getHeader" => blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
            .map_or_else(
                || {
                    json!({
                        "parentHash": format!("0x{}", "00".repeat(32)),
                        "number": "0x0",
                        "stateRoot": format!("0x{}", "00".repeat(32)),
                        "extrinsicsRoot": format!("0x{}", "00".repeat(32)),
                        "digest": { "logs": [] }
                    })
                },
                |block| block["chain_getBlock"]["block"]["header"].clone(),
            ),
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

            let chosen = took_over.or_else(|| at_height().next());

            // A block marked `answers_another_hash` is answered for with the
            // block after it, as a node that got its heights wrong does.
            match chosen {
                Some(block) if block["answers_another_hash"] == json!(true) => blocks
                    .iter()
                    .find(|other| other["height"] == block["height"].as_u64().unwrap() + 1)
                    .map_or(Value::Null, |other| other["hash"].clone()),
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
    /// asked nothing for the session's idle window: once it has dealt with the
    /// heads before.
    when_idle: Vec<Value>,
    /// How long the source must ask nothing for the node to take it as idle.
    /// [`IDLE`] unless a test says otherwise: the source is idle once it has
    /// dealt with the previous head, and a test that announces many heads does
    /// not need to wait seconds for each.
    idle: Option<Duration>,
}

/// How long the source must ask nothing for the node to take it as idle.
/// Long enough that a busy CI thread cannot make it look idle while it is
/// still working through the previous heads.
const IDLE: Duration = Duration::from_secs(2);

impl Session {
    fn open(heads: Vec<Value>) -> Self {
        Self {
            heads,
            hang_up_after: None,
            later: vec![],
            when_idle: vec![],
            idle: None,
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

    /// Takes the source as idle after `idle`, instead of [`IDLE`].
    fn idle_after(mut self, idle: Duration) -> Self {
        self.idle = Some(idle);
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
            let socket = tokio_tungstenite::accept_async(stream).await.unwrap();

            serve_one(socket, &blocks, &mut session, &log).await;
        }
    });

    requests
}

/// Serves one session on `socket`, answering `blocks`, and logs each request.
async fn serve_one(
    mut socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    blocks: &[Value],
    session: &mut Session,
    log: &Requests,
) {
    let mut blocks_answered = 0;
    let mut subscribed = false;

    loop {
        let next = if subscribed && !session.when_idle.is_empty() {
            let idle = session.idle.unwrap_or(IDLE);

            match tokio::time::timeout(idle, socket.next()).await {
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

        // A block marked `method_not_found` refuses the listed methods as
        // a node that does not implement them.
        let method_not_found = blocks.iter().any(|block| {
            block["method_not_found"].as_array().is_some_and(|methods| {
                methods
                    .iter()
                    .any(|method| method.as_str() == request["method"].as_str())
            })
        });

        // A block marked `unknown_block` has its block refused as one the
        // node no longer has.
        let unknown_block = blocks
            .iter()
            .filter(|_| request["method"] == "chain_getBlock")
            .find(|block| block["hash"] == request["params"][0])
            .and_then(|block| block["unknown_block"].as_bool())
            .unwrap_or(false);

        // A block marked `block_busy` has its block refused as temporarily
        // unavailable for its first that many `chain_getBlock` requests.
        let block_busy = blocks
            .iter()
            .filter(|_| request["method"] == "chain_getBlock")
            .find(|block| block["hash"] == request["params"][0])
            .and_then(|block| block["block_busy"].as_u64())
            .is_some_and(|times| {
                log.count("chain_getBlock", &request["params"][0]) as u64 <= times
            });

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
        // as by a node that is busy, for the first that many
        // `state_getStorage` requests. It can say with which code and
        // message they are refused.
        let events_block = blocks
            .iter()
            .filter(|_| request["method"] == "state_getStorage")
            .find(|block| block["hash"] == request["params"][1]);

        let events_unavailable = events_block
            .and_then(|block| block["events_unavailable"].as_u64())
            .is_some_and(|times| log.count_events(&request["params"][1]) as u64 <= times);

        let events_unavailable_code = events_block
            .and_then(|block| block["events_unavailable_code"].as_i64())
            .unwrap_or(-32603);

        let events_unavailable_message = events_block
            .and_then(|block| block["events_unavailable_message"].as_str())
            .unwrap_or("the node is busy");

        // A block marked `events_pruned` has its events refused for
        // good, as by a node that threw the state away.
        let events_pruned = events_block
            .and_then(|block| block["events_pruned"].as_bool())
            .unwrap_or(false);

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

        if method_not_found {
            socket
                .send(error_answer(&request, -32601, "Method not found"))
                .await
                .ok();
        } else if hash_unavailable {
            socket
                .send(error_answer(&request, -32603, "the node is still starting"))
                .await
                .ok();
        } else if unknown_block {
            socket
                .send(error_answer(
                    &request,
                    -32000,
                    "Client error: UnknownBlock: Header was not found in the database",
                ))
                .await
                .ok();
        } else if block_busy {
            socket
                .send(error_answer(&request, -32603, "the node is busy"))
                .await
                .ok();
        } else if unavailable {
            let null = json!({ "jsonrpc": "2.0", "id": request["id"], "result": null });
            socket.send(Message::text(null.to_string())).await.ok();
        } else if events_unavailable {
            socket
                .send(error_answer(
                    &request,
                    events_unavailable_code,
                    events_unavailable_message,
                ))
                .await
                .ok();
        } else if events_pruned {
            let message = format!("State already discarded for {}", request["params"][1]);
            socket
                .send(error_answer(&request, -32000, &message))
                .await
                .ok();
        } else {
            // The block requests answered before this one.
            let asked = log.count_method("chain_getBlock");
            let answered = asked - usize::from(request["method"] == "chain_getBlock");
            socket.send(answer(blocks, &request, answered)).await.ok();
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

/// A node a test runs, and the Midnight network the source expects it on.
struct Node {
    url: String,
    network: String,
    genesis_hash: Option<String>,
}

fn with_network(mut node: Node, network: Network) -> Node {
    let (name, genesis_hash) = match network {
        Network::Mainnet => ("mainnet", None),
        Network::Preprod => ("preprod", None),
        Network::Preview => ("preview", None),
        Network::Custom(hash) => ("custom", Some(hex::encode(hash))),
    };

    node.network = name.to_owned();
    node.genesis_hash = genesis_hash;
    node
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

fn json_rpc(node: &Node, max_retries: usize) -> sources::Config {
    sources::Config::MidnightRpc(sources::midnight::Config {
        url: node.url.clone(),
        network: node.network.clone(),
        genesis_hash: node.genesis_hash.clone(),
        retry: sources::midnight::RetryConfig {
            max_retries: Some(max_retries),
            ..Default::default()
        },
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
    let retry = sources::midnight::RetryConfig {
        max_retries: Some(max_retries),
        ..Default::default()
    };

    start_with_retry(node, intersect, saved, max_retries, retry)
}

/// Starts the source against `node` with `retry` as its `[source.retry]`
/// settings, and gasket's step retries set to `max_retries`.
fn start_with_retry(
    node: Node,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
    retry: sources::midnight::RetryConfig,
) -> (SinkInputPort, gasket::runtime::Tether) {
    let mut context = common::context(Chain::default(), intersect);
    context.breadcrumbs = Breadcrumbs::from_points(saved, 10);

    let mut source = sources::Config::MidnightRpc(sources::midnight::Config {
        url: node.url.clone(),
        network: node.network.clone(),
        genesis_hash: node.genesis_hash.clone(),
        retry,
    })
    .bootstrapper(&context)
    .unwrap();

    let mut output = SinkInputPort::default();
    connect_ports(source.borrow_output(), &mut output, 100);

    let tether = source.spawn(common::policy(max_retries));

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
    let more = tokio::time::timeout(Duration::from_millis(500), output.recv()).await;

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
async fn heads_below_the_blocks_sent_stop_the_source_once_they_never_advance() {
    // The node gave the source its head at 99, then announces the heads below
    // it: a chain shorter than the one the source followed, whose heads it
    // can never place. Skipping them for ever would leave the sink on blocks
    // the node no longer has.
    let chain = made_up_chain(100);

    // One head at a time, so the source takes each on its own: a burst is
    // coalesced to the newest.
    let session = Session::open(vec![chain[99].clone()])
        .then_when_idle((89..99).rev().map(|height| chain[height].clone()).collect())
        .idle_after(Duration::from_millis(300));

    let node = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Tip, vec![], 0);
    let events = take(&mut output, 1).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[99..]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block was sent");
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

    // Started at the head, the source remembers only the block it sent. The
    // new fork's lowest block is built on another parent at that height,
    // which the source never sent: it cannot reset the sink to it without
    // dropping the fork's block at 3379900.
    let logs = capture_logs();
    let session = Session::open(heads(&[3379899])).then_when_idle(vec![fork_901.clone()]);
    let node = node(vec![fork_900, fork_901], vec![session]).await;

    let (mut output, tether) = start(node, 0);
    let events = take(&mut output, 2).await;
    let end = end_of(&tether).await;

    assert_eq!(moves(&events), applies(&preprod_blocks()[..1]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "the fork was sent");

    let logs = logs.lock().unwrap();
    let logs = String::from_utf8_lossy(&logs);
    assert!(
        logs.contains("fork that leaves the blocks followed before the lowest one remembered"),
        "the source did not say why it stopped"
    );
    assert!(
        logs.contains("Only the last 1 blocks followed are remembered"),
        "the source did not report the remembered block count: {logs}"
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

    let logs = capture_logs();

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 0);

    // The chain, and then nothing: the fork joins the chain below the oldest
    // block remembered, which the source never sent, so there is no block it
    // can reset the sink to without dropping the fork's blocks in between.
    let events = take(&mut output, count as usize).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "the fork was sent");

    let logs = logs.lock().unwrap();
    let logs = String::from_utf8_lossy(&logs);
    assert!(
        logs.contains("fork that leaves the blocks followed before the lowest one remembered"),
        "the source did not say why it stopped"
    );
    assert!(
        logs.contains(&format!(
            "Only the last {remembered} blocks followed are remembered"
        )),
        "the source did not report the remembered block count: {logs}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_found_during_a_catch_up_resets_and_the_catch_up_goes_on() {
    let chain = made_up_chain(200);
    let mut fork = fork_after(&chain[19], 199);

    // After 30 blocks read, the node serves the fork at each height it
    // covers, and announces the fork's head. The source is reading height 29
    // when the node switches, and the second hash check after reading the
    // block sees the fork: the source never sends the old block at height 29
    // and goes on with the fork's chain from height 20.
    for block in &mut fork {
        block["canonical_after"] = json!(30);
    }

    let session = Session::open(vec![chain[199].clone()]).then_after(30, vec![fork[179].clone()]);
    let node = node([chain.clone(), fork.clone()].concat(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 210).await;

    let mut wanted = applies(&chain[..29]);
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
async fn a_node_that_is_not_up_yet_is_retried() {
    // The listener stays bound for the whole test, so another test cannot take
    // the port: while the node is still starting it hangs up on each
    // connection, and the source retries.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let up = Arc::new(AtomicBool::new(false));
    let blocks = preprod_blocks();
    let requests = Requests::default();

    {
        let up = up.clone();
        let blocks = blocks.clone();
        let requests = requests.clone();

        tokio::spawn(async move {
            let mut session = Session::open(heads(&[3379899]));

            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };

                if !up.load(Ordering::Relaxed) {
                    // Not ready yet: the connection is closed before the
                    // handshake.
                    drop(stream);
                    continue;
                }

                let Ok(socket) = tokio_tungstenite::accept_async(stream).await else {
                    continue;
                };

                serve_one(socket, &blocks, &mut session, &requests).await;
                return;
            }
        });
    }

    let node = Node {
        url: format!("ws://{address}"),
        network: "preprod".to_owned(),
        genesis_hash: None,
    };
    let (mut output, tether) = start(node, 5000);

    tokio::time::sleep(Duration::from_millis(200)).await;
    up.store(true, Ordering::Relaxed);

    let events = take(&mut output, 1).await;
    tether.dismiss_stage().ok();

    assert_eq!(summary(&events), expected(3379899, 3379899));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_connection_after_a_block_waits_before_reconnecting() {
    let retry = sources::midnight::RetryConfig {
        max_retries: Some(4),
        backoff_unit_sec: 1,
        backoff_factor: 2,
        max_backoff_sec: 4,
    };
    let sessions = vec![
        Session::hanging_up_after(2, heads(&[3379899])).then_after(1, heads(&[3379900])),
        Session::open(heads(&[3379903])),
    ];
    let node = node(vec![], sessions).await;

    let (mut output, tether) = start_with_retry(node, IntersectConfig::Tip, vec![], 4, retry);
    let first = take(&mut output, 1).await;
    assert_eq!(summary(&first), expected(3379899, 3379899));

    // A block was sent, then the connection dropped: the reconnected worker
    // still waits before connecting again instead of resetting the backoff
    // when the earlier connection succeeded.
    let early = tokio::time::timeout(Duration::from_millis(300), output.recv()).await;
    assert!(early.is_err(), "reconnected without waiting after a drop");

    let rest = take(&mut output, 4).await;
    tether.dismiss_stage().ok();
    assert_eq!(summary(&rest), expected(3379900, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn reconnect_backoff_grows_across_restarts() {
    let retry = sources::midnight::RetryConfig {
        max_retries: Some(4),
        backoff_unit_sec: 1,
        backoff_factor: 2,
        max_backoff_sec: 4,
    };
    // Each connection hangs up after giving the head block, before the
    // source can send it, so no block resets the backoff.
    let sessions = vec![
        Session::hanging_up_after(1, heads(&[3379899])),
        Session::hanging_up_after(1, heads(&[3379899])),
        Session::open(heads(&[3379899])),
    ];
    let node = node(vec![], sessions).await;

    let started = std::time::Instant::now();
    let (mut output, tether) = start_with_retry(node, IntersectConfig::Tip, vec![], 4, retry);
    let events = take(&mut output, 1).await;
    let elapsed = started.elapsed();
    tether.dismiss_stage().ok();

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert!(
        elapsed >= Duration::from_millis(2500),
        "reconnect delays did not grow across restarts: {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn max_retries_counts_restarts() {
    let retry = sources::midnight::RetryConfig {
        max_retries: Some(1),
        backoff_unit_sec: 1,
        backoff_factor: 2,
        max_backoff_sec: 4,
    };
    let sessions = vec![
        Session::hanging_up_after(1, heads(&[3379899])),
        Session::hanging_up_after(1, heads(&[3379899])),
        Session::open(heads(&[3379899])),
    ];
    let (node, requests) = node_with_requests(vec![], sessions).await;

    let (mut output, tether) = start_with_retry(node, IntersectConfig::Tip, vec![], 1, retry);
    let end = end_of(&tether).await;

    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block was sent");
    assert_eq!(
        requests.count_method("chain_getBlock"),
        2,
        "the source reconnected more than max_retries allows"
    );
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

/// Each event in short: `metadata <version> at <height>` for runtime
/// metadata, `block <height> v<version>` for a raw block, and `reset <height>`.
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
async fn many_runtime_versions_with_large_metadata_evict_and_refetch_metadata() {
    // Each runtime version lasts two blocks, so its metadata is fetched once
    // per run. The metadata is large enough that the cache bound evicts the
    // first version before it returns at the end, so the source must fetch it
    // again while still sending every block in order.
    let mut versions = Vec::new();
    for version in 1..=10u32 {
        versions.extend([version, version]);
    }
    versions.extend([1, 1]);

    let mut chain = chain_with_versions(&versions);
    for block in &mut chain {
        block["metadata_size"] = json!(300_000);
    }

    let session = Session::open(vec![chain.last().unwrap().clone()]);
    let (node, requests) = node_with_requests(chain.clone(), vec![session]).await;

    let events = follow_all(node, IntersectConfig::Origin, vec![], chain.len() + 11).await;

    let mut expected_metadata = vec!["metadata 1 at origin".to_owned()];
    for version in 2..=10 {
        expected_metadata.push(format!("metadata {version} at {}", 2 * (version - 2) + 1));
    }
    expected_metadata.push("metadata 1 at 19".to_owned());

    let trace = trace(&events);
    let metadata: Vec<_> = trace
        .iter()
        .filter(|event| event.starts_with("metadata"))
        .cloned()
        .collect();
    let blocks = trace
        .iter()
        .filter(|event| event.starts_with("block"))
        .count();

    assert_eq!(metadata, expected_metadata);
    assert_eq!(blocks, chain.len());
    assert_eq!(events.len(), chain.len() + 11);
    assert_eq!(
        requests.count_method("state_getMetadata"),
        11,
        "the evicted version was not fetched again"
    );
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
        common::midnight::PREPROD,
        rollback_buffer(2),
        events,
        Some(final_chain.len() + 3),
    )
    .await;

    let parse_block = oura::filters::Config::MidnightParseBlock(Default::default());
    let running = common::run_stage_live(
        common::midnight::PREPROD,
        parse_block,
        buffered,
        Some(final_chain.len()),
    )
    .await;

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
async fn runtime_events_of_a_block_the_node_pruned_stop_the_source_at_once() {
    // A pruned node: it has the block at height 60, but has thrown away the
    // state its events are in. Asking again cannot bring it back.
    let mut chain = made_up_chain(200);
    chain[60]["events_pruned"] = json!(true);

    let sessions = reconnecting(20, vec![chain[199].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 60).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..60]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block past 59 was sent");
    assert_eq!(
        requests.count_events(&chain[60]["hash"]),
        1,
        "the source asked again for a state that is gone"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn transient_events_that_mention_pruning_are_sent_once_and_in_order() {
    // The node refuses the events of the block at height 60 twice with
    // Substrate's server-error code and a message that mentions pruning, but
    // not one of the causes that says the state is gone for good. The source
    // must ask again and then send the block, not stop as if it were pruned.
    let mut chain = made_up_chain(200);
    chain[60]["events_unavailable"] = json!(2);
    chain[60]["events_unavailable_code"] = json!(-32000);
    chain[60]["events_unavailable_message"] = json!("the state has been pruned");

    let session = Session::open(vec![chain[199].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 200).await;
    tether.dismiss_stage().ok();

    assert_eq!(positions(&events), positions_of(&chain));
    assert_eq!(requests.count_events(&chain[60]["hash"]), 3);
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

#[tokio::test(flavor = "multi_thread")]
async fn after_a_dropped_connection_the_blocks_missed_are_filled_in() {
    let sessions = vec![
        Session::hanging_up_after(2, heads(&[3379899])).then_when_idle(heads(&[3379900])),
        Session::open(heads(&[3379903])),
    ];
    let (node, requests) = node_with_requests(vec![], sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Tip, vec![], 2);
    let events = take_all(&mut output, 6).await;
    tether.dismiss_stage().ok();

    let mut wanted = vec!["metadata 2001100 at 3379898".to_owned()];
    wanted.extend((3379899..=3379903).map(|height| format!("block {height} v2001100")));

    assert_eq!(trace(&events), wanted);
    assert_eq!(summary(&events[1..]), expected(3379899, 3379903));
    assert_eq!(requests.count_method("state_getMetadata"), 1);
}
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

    let node = with_network(node, network);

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

        let node = with_network(node, network);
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
    let wanted =
        "the Midnight node is not on the network `[source] network` names: the node is on \
                  Midnight preview, not Midnight preprod. Point the midnight-rpc source at a \
                  Midnight preprod node, or set [source] network = \"preview\" to follow this one";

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
async fn a_method_the_node_does_not_have_stops_the_bootstrap_at_once() {
    for (method, requests_subscribe) in [("chain_getBlockHash", 0), ("chain_subscribeNewHeads", 1)]
    {
        let mut genesis = genesis(PREPROD_GENESIS);
        genesis["method_not_found"] = json!([method]);

        let sessions = reconnecting(20, heads(&[3379899]));
        let (node, requests) = node_with_requests(vec![genesis], sessions).await;
        let node = with_network(node, Network::Preprod);

        let check = check_start(node, requests, IntersectConfig::Tip, vec![], ENDLESS).await;

        assert_eq!(
            check.end,
            Some(gasket::runtime::EndCause::Errored),
            "{method}"
        );
        assert!(!check.sent, "{method}: a block was sent");
        assert_eq!(check.asked(0), 1, "{method}: asked again");
        assert_eq!(
            check.requests.count_method("chain_subscribeNewHeads"),
            requests_subscribe,
            "{method}"
        );
    }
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
async fn catch_up_below_the_finalized_head_fetches_windows_concurrently() {
    let mut chain = made_up_chain(71);
    chain[60]["finalized"] = json!(true);
    let session = Session::open(vec![chain[70].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), vec![session]).await;

    let events = follow_from(node, IntersectConfig::Origin, vec![], 71).await;

    assert_eq!(positions(&events), positions_of(&chain));
    assert_eq!(requests.count_method("chain_getFinalizedHead"), 1);

    // Blocks below the finalized head use the hash once, with no recheck.
    let hashes = requests.firsts("chain_getBlockHash");
    let hash_calls = |height: u64| hashes.iter().filter(|h| **h == json!(height)).count();
    assert_eq!(hash_calls(1), 1, "{hashes:?}");
    assert_eq!(hash_calls(40), 1, "{hashes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_catch_up_keeps_its_progress_over_dropped_connections() {
    let chain = made_up_chain(300);
    let head = || vec![chain[299].clone()];
    let sessions = (0..4)
        .map(|_| Session::hanging_up_after(150, head()))
        .collect();
    let node = node(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 4);
    let events = take(&mut output, 300).await;
    tether.dismiss_stage().ok();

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
    let context = common::context(Chain::default(), intersect);
    let node = Node {
        url: "ws://localhost:9944".into(),
        network: "preprod".into(),
        genesis_hash: None,
    };

    match json_rpc(&node, 0).bootstrapper(&context) {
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

#[tokio::test(flavor = "multi_thread")]
async fn a_block_the_node_no_longer_has_stops_the_source_at_once() {
    // A pruned node: it knows the hash at each height, but has thrown away
    // the body of the block at height 60. Asking again cannot bring it back.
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
    assert_eq!(requests.count("chain_getBlock", &chain[60]["hash"]), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pruned_parent_during_a_fork_walk_stops_the_source_at_once() {
    // The node announces a fork head whose parent it has pruned. The walk
    // cannot go on, and asking again cannot bring the parent back.
    let chain = made_up_chain(6);
    let mut fork = fork_after(&chain[2], 8);
    fork[4]["unknown_block"] = json!(true);

    let pruned = fork[4]["hash"].clone();
    let session =
        Session::open(vec![chain[5].clone()]).then_after(6, vec![fork.last().unwrap().clone()]);
    let (node, requests) = node_with_requests([chain.clone(), fork].concat(), vec![session]).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, chain.len()).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !sends_more(&mut output).await,
        "a block of the fork was sent"
    );
    assert_eq!(
        requests.count("chain_getBlock", &pruned),
        1,
        "the source asked again for a pruned parent"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_does_not_hash_to_the_hash_asked_for_is_refused_at_once() {
    // The node answers for the block at height 2 with a block whose header
    // is not the one that hashes to its hash. The block is gone for good.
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
    assert_eq!(requests.count("chain_getBlock", &chain[2]["hash"]), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_answered_for_at_another_height_is_refused() {
    // The node knows the hash of the block at height 60, but answers for it
    // with the block at 61: a source that trusted the height would read the
    // wrong block, so the client checks the header's number.
    let mut chain = made_up_chain(200);
    chain[60]["answers_another_hash"] = json!(true);

    let sessions = reconnecting(20, vec![chain[199].clone()]);
    let (node, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(node, IntersectConfig::Origin, vec![], 3);
    let events = take(&mut output, 60).await;
    let end = end_of(&tether).await;

    assert_eq!(positions(&events), positions_of(&chain[..60]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block past 59 was sent");
    assert_eq!(requests.count("chain_getBlockHash", &json!(60)), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_asked_for_again_is_sent_once_and_in_order() {
    // The node is busy and refuses the block at height 60 the first two
    // times it is asked, then gives it.
    let mut chain = made_up_chain(200);
    chain[60]["block_busy"] = json!(2);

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
