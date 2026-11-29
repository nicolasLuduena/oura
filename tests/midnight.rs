//! The `JsonRpc` source against a scripted Midnight node.
//!
//! The node speaks JSON-RPC over a WebSocket, for the methods the source
//! uses, from five real consecutive blocks of Midnight preprod in
//! `tests/midnight/`, plus any blocks a test makes up from them.

#![cfg(feature = "midnight")]

mod common;

use std::time::Duration;

use common::{context, policy};
use futures_util::{SinkExt, StreamExt};
use gasket::messaging::tokio::connect_ports;
use oura::framework::*;
use oura::sources;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const FIXTURE: &str = include_str!("midnight/preprod_blocks.json");

/// How long to wait for each block from the source.
const WAIT: Duration = Duration::from_secs(10);

/// The fixture's blocks. Each one has its `height`, its `hash`, the node's
/// answer to `chain_getBlock` for it, and the block as the chain stores it
/// under `raw`.
fn blocks() -> Vec<Value> {
    serde_json::from_str(FIXTURE).unwrap()
}

fn by_height(height: u64) -> Value {
    blocks()
        .into_iter()
        .find(|block| block["height"] == height)
        .unwrap()
}

/// The fixture block at `height`, changed to have `parent` as its parent:
/// a block of another fork. Its hash is that of its changed header.
fn forked(height: u64, parent: &str) -> Value {
    let mut block = by_height(height);
    block["chain_getBlock"]["block"]["header"]["parentHash"] = json!(parent);

    let header = &block["chain_getBlock"]["block"]["header"];
    let hash = oura::midnight::Header::from_json(header).unwrap().hash();
    block["hash"] = json!(format!("0x{}", hex::encode(hash)));

    block
}

/// The node's answer to one request.
fn answer(blocks: &[Value], request: &Value) -> Message {
    let result = match request["method"].as_str().unwrap() {
        "chain_subscribeNewHeads" => json!("subscription-1"),
        "chain_getBlock" => blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
            .map_or(Value::Null, |block| block["chain_getBlock"].clone()),
        _ => {
            let error = json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": { "code": -32601, "message": "Method not found" }
            });

            return Message::text(error.to_string());
        }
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
}

impl Session {
    fn open(heads: Vec<Value>) -> Self {
        Self {
            heads,
            hang_up_after: None,
        }
    }

    fn hanging_up_after(blocks: usize, heads: Vec<Value>) -> Self {
        Self {
            heads,
            hang_up_after: Some(blocks),
        }
    }
}

/// Runs a node on `listener` that serves `blocks`, playing one session per
/// connection, in order.
fn serve(listener: TcpListener, blocks: Vec<Value>, sessions: Vec<Session>) {
    tokio::spawn(async move {
        for session in sessions {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut blocks_answered = 0;

            while let Some(Ok(Message::Text(text))) = socket.next().await {
                let request: Value = serde_json::from_str(&text).unwrap();

                socket.send(answer(&blocks, &request)).await.ok();

                if request["method"] == "chain_subscribeNewHeads" {
                    for head in &session.heads {
                        socket.send(new_head(head)).await.ok();
                    }
                }

                if request["method"] == "chain_getBlock" {
                    blocks_answered += 1;

                    if session.hang_up_after == Some(blocks_answered) {
                        socket.close(None).await.ok();
                        break;
                    }
                }
            }
        }
    });
}

/// Runs a node that serves the fixture blocks and `extra`, and returns its
/// URL.
async fn node(extra: Vec<Value>, sessions: Vec<Session>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());

    serve(listener, [blocks(), extra].concat(), sessions);

    url
}

fn json_rpc(url: String) -> sources::Config {
    sources::Config::Midnight(sources::midnight::Config::JsonRpc(
        sources::json_rpc::Config { url },
    ))
}

/// Starts the source against the node at `url`, letting each step retry up
/// to `max_retries` times.
fn start(url: String, max_retries: usize) -> (SinkInputPort, gasket::runtime::Tether) {
    let context = context(ChainConfig::Midnight, IntersectConfig::Tip);
    let mut source = json_rpc(url).bootstrapper(&context).unwrap();

    let mut output = SinkInputPort::default();
    connect_ports(source.borrow_output(), &mut output, 100);

    let tether = source.spawn(policy(max_retries));

    (output, tether)
}

/// Up to `count` events from the source, waiting up to [`WAIT`] for each.
async fn take(output: &mut SinkInputPort, count: usize) -> Vec<ChainEvent> {
    let mut events = vec![];

    while events.len() < count {
        match tokio::time::timeout(WAIT, output.recv()).await {
            Ok(Ok(message)) => events.push(message.payload),
            _ => break,
        }
    }

    events
}

/// Runs the source against the node at `url`, and collects up to `count`
/// events from it.
async fn follow(url: String, count: usize) -> Vec<ChainEvent> {
    let (mut output, tether) = start(url, 0);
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
                Record::Midnight(midnight::Record::RawBlock(bytes)),
            ) => (*height, hex::encode(hash), hex::encode(bytes)),
            other => panic!("expected a raw Midnight block, got {other:?}"),
        })
        .collect()
}

/// The fixture blocks from `first` to `last`, as `summary` gives them.
fn expected(first: u64, last: u64) -> Vec<(u64, String, String)> {
    (first..=last)
        .map(|height| {
            let block = by_height(height);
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
    heights.iter().map(|height| by_height(*height)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_new_head_arrives_as_a_raw_block_in_block_order() {
    let session = Session::open(heads(&[3379899, 3379900, 3379901, 3379902, 3379903]));
    let url = node(vec![], vec![session]).await;

    let events = follow(url, 5).await;

    assert_eq!(summary(&events), expected(3379899, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_between_two_heads_are_filled_in_from_their_parents() {
    let session = Session::open(heads(&[3379899, 3379903]));
    let url = node(vec![], vec![session]).await;

    let events = follow(url, 5).await;

    assert_eq!(summary(&events), expected(3379899, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_that_is_not_past_the_last_block_is_skipped() {
    let session = Session::open(heads(&[3379900, 3379899, 3379900, 3379901, 3379902]));
    let url = node(vec![], vec![session]).await;

    let events = follow(url, 3).await;

    assert_eq!(summary(&events), expected(3379900, 3379902));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_of_another_fork_at_the_last_height_is_skipped() {
    let parent = by_height(3379899)["hash"].as_str().unwrap().to_owned();
    let sibling = forked(3379900, &parent);

    let mut announced = heads(&[3379899, 3379900]);
    announced.push(sibling.clone());
    announced.extend(heads(&[3379901]));

    let url = node(vec![sibling], vec![Session::open(announced)]).await;

    let events = follow(url, 3).await;

    assert_eq!(summary(&events), expected(3379899, 3379901));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_of_another_fork_stops_the_source_before_its_blocks_are_sent() {
    let other_parent = format!("0x{}", "00".repeat(32));
    let fork_900 = forked(3379900, &other_parent);
    let fork_901 = forked(3379901, fork_900["hash"].as_str().unwrap());

    let mut announced = heads(&[3379899]);
    announced.push(fork_901.clone());

    let url = node(vec![fork_900, fork_901], vec![Session::open(announced)]).await;

    let (mut output, tether) = start(url, 0);
    let events = take(&mut output, 1).await;

    let started = std::time::Instant::now();

    while tether.end_cause().is_none() && started.elapsed() < WAIT {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let more = tokio::time::timeout(Duration::from_millis(100), output.recv()).await;

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert_eq!(tether.end_cause(), Some(gasket::runtime::EndCause::Errored));
    assert!(
        !matches!(more, Ok(Ok(_))),
        "a block of the other fork was sent"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_dropped_connection_the_blocks_missed_are_filled_in() {
    let sessions = vec![
        Session::hanging_up_after(1, heads(&[3379899])),
        Session::open(heads(&[3379903])),
    ];
    let url = node(vec![], sessions).await;

    let events = follow(url, 5).await;

    assert_eq!(summary(&events), expected(3379899, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_not_up_yet_is_retried() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let (mut output, tether) = start(format!("ws://{address}"), 5000);

    tokio::time::sleep(Duration::from_millis(200)).await;

    let listener = TcpListener::bind(address).await.unwrap();
    serve(listener, blocks(), vec![Session::open(heads(&[3379899]))]);

    let events = take(&mut output, 1).await;
    tether.dismiss_stage().ok();

    assert_eq!(summary(&events), expected(3379899, 3379899));
}

#[test]
fn the_source_only_starts_at_the_tip() {
    let config = json_rpc("ws://localhost:9944".into());
    let context = context(ChainConfig::Midnight, IntersectConfig::Origin);

    match config.bootstrapper(&context) {
        Err(Error::Config(message)) => assert!(message.contains("Tip"), "{message}"),
        Err(other) => panic!("expected a config error, got {other:?}"),
        Ok(_) => panic!("the source should not start at the origin"),
    }
}
