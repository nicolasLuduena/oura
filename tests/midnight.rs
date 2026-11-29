//! The `JsonRpc` source against a scripted Midnight node.
//!
//! The node speaks JSON-RPC over a WebSocket, for the methods the source
//! uses, from five real consecutive blocks of Midnight preprod in
//! `tests/midnight/`, plus any blocks a test makes up: blocks of another
//! fork, or a whole made-up chain from a genesis block.

#![cfg(feature = "midnight")]

mod common;

use std::sync::{Arc, Mutex};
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
    with_parent(by_height(height), parent)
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
    let mut parent = format!("0x{}", "00".repeat(32));
    let mut chain = vec![];

    for &height in heights {
        let header = json!({
            "parentHash": parent,
            "number": format!("0x{height:x}"),
            "stateRoot": format!("0x{}", "11".repeat(32)),
            "extrinsicsRoot": format!("0x{}", "22".repeat(32)),
            "digest": { "logs": [] }
        });

        let hash = oura::midnight::Header::from_json(&header).unwrap().hash();
        let hash = format!("0x{}", hex::encode(hash));

        chain.push(json!({
            "height": height,
            "hash": hash,
            "chain_getBlock": { "block": { "header": header, "extrinsics": [] }, "justifications": null }
        }));

        parent = hash;
    }

    chain
}

/// The node's answer to one request.
///
/// Its chain is made of the first block it has at each height, so a block of
/// another fork, listed after the fixture blocks, is served by its hash but
/// never by its height.
fn answer(blocks: &[Value], request: &Value) -> Message {
    let result = match request["method"].as_str().unwrap() {
        "chain_subscribeNewHeads" => json!("subscription-1"),
        "chain_getBlock" => blocks
            .iter()
            .find(|block| block["hash"] == request["params"][0])
            .map_or(Value::Null, |block| block["chain_getBlock"].clone()),
        "chain_getBlockHash" => blocks
            .iter()
            .find(|block| block["height"] == request["params"][0])
            .map_or(Value::Null, |block| block["hash"].clone()),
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
    /// After answering this many `chain_getBlock` requests, the node
    /// announces these heads too, as new blocks it made meanwhile.
    later: Option<(usize, Vec<Value>)>,
}

impl Session {
    fn open(heads: Vec<Value>) -> Self {
        Self {
            heads,
            hang_up_after: None,
            later: None,
        }
    }

    fn hanging_up_after(blocks: usize, heads: Vec<Value>) -> Self {
        Self {
            hang_up_after: Some(blocks),
            ..Self::open(heads)
        }
    }

    fn then_after(self, blocks: usize, heads: Vec<Value>) -> Self {
        Self {
            later: Some((blocks, heads)),
            ..self
        }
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
}

/// Runs a node on `listener` that serves `blocks`, playing one session per
/// connection, in order. It stops listening after the last session.
fn serve(listener: TcpListener, blocks: Vec<Value>, sessions: Vec<Session>) -> Requests {
    let requests = Requests::default();
    let log = requests.clone();

    tokio::spawn(async move {
        for session in sessions {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut blocks_answered = 0;

            while let Some(Ok(Message::Text(text))) = socket.next().await {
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

                if unavailable {
                    let null = json!({ "jsonrpc": "2.0", "id": request["id"], "result": null });
                    socket.send(Message::text(null.to_string())).await.ok();
                } else {
                    socket.send(answer(&blocks, &request)).await.ok();
                }

                if request["method"] == "chain_subscribeNewHeads" {
                    for head in &session.heads {
                        socket.send(new_head(head)).await.ok();
                    }
                }

                if request["method"] == "chain_getBlock" {
                    blocks_answered += 1;

                    if let Some((_, heads)) = session
                        .later
                        .as_ref()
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

/// Runs a node that serves the fixture blocks and `extra`, and returns its
/// URL.
async fn node(extra: Vec<Value>, sessions: Vec<Session>) -> String {
    node_with_requests(extra, sessions).await.0
}

/// Runs a node as [`node`] does, and returns its URL and the requests it
/// receives.
async fn node_with_requests(extra: Vec<Value>, sessions: Vec<Session>) -> (String, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());

    let requests = serve(listener, [blocks(), extra].concat(), sessions);

    (url, requests)
}

fn json_rpc(url: String) -> sources::Config {
    sources::Config::Midnight(sources::midnight::Config::JsonRpc(
        sources::json_rpc::Config { url },
    ))
}

/// Starts the source against the node at `url`, at the node's head, letting
/// each step retry up to `max_retries` times.
fn start(url: String, max_retries: usize) -> (SinkInputPort, gasket::runtime::Tether) {
    start_from(url, IntersectConfig::Tip, vec![], max_retries)
}

/// Starts the source against the node at `url`, with `intersect` as its
/// `[intersect]` setting and `saved` as the points a cursor saved, newest
/// first.
fn start_from(
    url: String,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
) -> (SinkInputPort, gasket::runtime::Tether) {
    let mut context = context(ChainConfig::Midnight, intersect);
    context.breadcrumbs = Breadcrumbs::from_points(saved, 10);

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
    follow_from(url, IntersectConfig::Tip, vec![], count).await
}

/// Runs the source against the node at `url`, starting from `intersect` and
/// the points in `saved`, and collects up to `count` events from it.
async fn follow_from(
    url: String,
    intersect: IntersectConfig,
    saved: Vec<Point>,
    count: usize,
) -> Vec<ChainEvent> {
    let (mut output, tether) = start_from(url, intersect, saved, 0);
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

/// The hash of the fixture block at `height`, as hex without `0x`.
fn hash_at(height: u64) -> String {
    by_height(height)["hash"]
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
    let end = end_of(&tether).await;
    let more = tokio::time::timeout(Duration::from_millis(100), output.recv()).await;

    assert_eq!(summary(&events), expected(3379899, 3379899));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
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

#[tokio::test(flavor = "multi_thread")]
async fn the_origin_starts_at_the_genesis_block() {
    let chain = made_up_chain(5);
    let session = Session::open(vec![chain[4].clone()]);
    let url = node(chain.clone(), vec![session]).await;

    let events = follow_from(url, IntersectConfig::Origin, vec![], 5).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_cursor_resumes_after_its_newest_point_whatever_intersect_says() {
    let session = Session::open(heads(&[3379903]));
    let url = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Point(3379899, hash_at(3379899));
    let saved = vec![point_at(3379901), point_at(3379900)];
    let events = follow_from(url, intersect, saved, 2).await;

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

/// How the source ended, whether it sent anything, and how many times it
/// asked the node for its block hash at `height`.
struct StartCheck {
    end: Option<gasket::runtime::EndCause>,
    sent: bool,
    asked: usize,
}

/// Starts the source from `intersect` and `saved`, letting each step retry up
/// to `max_retries` times, against a node that has the fixture blocks,
/// announces no new head and takes many connections. It tells how the start
/// check at `height` went.
async fn start_against_a_quiet_node(
    intersect: IntersectConfig,
    saved: Vec<Point>,
    max_retries: usize,
    height: u64,
) -> StartCheck {
    let (url, requests) = node_with_requests(vec![], reconnecting(20, vec![])).await;

    let (mut output, tether) = start_from(url, intersect, saved, max_retries);
    let end = end_of(&tether).await;
    let sent = sends_more(&mut output).await;

    tether.dismiss_stage().ok();

    StartCheck {
        end,
        sent,
        asked: requests.count("chain_getBlockHash", &json!(height)),
    }
}

/// So many retries that a source that retried could not end within [`WAIT`].
const ENDLESS: usize = 1_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn a_configured_hash_the_node_does_not_have_at_its_height_stops_the_source() {
    let intersect = IntersectConfig::Point(3379900, "ab".repeat(32));

    let check = start_against_a_quiet_node(intersect, vec![], ENDLESS, 3379900).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_hash_the_node_does_not_have_at_its_height_stops_the_source() {
    let saved = vec![Point::Specific(3379900, vec![0xab; 32])];

    let check = start_against_a_quiet_node(IntersectConfig::Tip, saved, ENDLESS, 3379900).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(check.asked, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_height_the_node_has_not_reached_stops_the_source_once_retries_run_out() {
    let intersect = IntersectConfig::Point(3379999, hash_at(3379900));

    let check = start_against_a_quiet_node(intersect, vec![], 3, 3379999).await;

    assert_eq!(check.end, Some(gasket::runtime::EndCause::Errored));
    assert!(!check.sent, "a block was sent");
    assert_eq!(
        check.asked, 4,
        "asked once, then once for each of 3 retries"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_catch_up_arrives_in_order_and_then_new_heads_follow() {
    let chain = made_up_chain(260);
    let session = Session::open(vec![chain[249].clone()]).then_after(100, chain[250..].to_vec());
    let url = node(chain.clone(), vec![session]).await;

    let events = follow_from(url, IntersectConfig::Origin, vec![], 260).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_catch_up_keeps_its_progress_over_dropped_connections() {
    let chain = made_up_chain(300);
    let head = || vec![chain[299].clone()];
    let sessions = (0..4)
        .map(|_| Session::hanging_up_after(150, head()))
        .collect();
    let url = node(chain.clone(), sessions).await;

    let events = follow_from(url, IntersectConfig::Origin, vec![], 300).await;

    assert_eq!(positions(&events), positions_of(&chain));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catch_up_stops_at_a_block_that_does_not_follow_the_last_one_sent() {
    let mut chain = made_up_chain(200);
    chain[60] = with_parent(chain[60].clone(), &format!("0x{}", "00".repeat(32)));

    let session = Session::open(vec![chain[199].clone()]);
    let url = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(url, IntersectConfig::Origin, vec![], 0);
    let events = take(&mut output, 60).await;
    let end = end_of(&tether).await;
    let more = tokio::time::timeout(Duration::from_millis(100), output.recv()).await;

    assert_eq!(positions(&events), positions_of(&chain[..60]));
    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(
        !matches!(more, Ok(Ok(_))),
        "a block of the other fork was sent"
    );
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
    let url = node(vec![], vec![session]).await;

    let events = follow_from(url, IntersectConfig::Tip, saved, 2).await;

    assert_eq!(summary(&events), expected(3379902, 3379903));
}

#[tokio::test(flavor = "multi_thread")]
async fn breadcrumbs_start_right_after_their_newest_point() {
    let session = Session::open(heads(&[3379903]));
    let url = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Breadcrumbs(vec![
        (3379900, hash_at(3379900)),
        (3379901, format!("0x{}", hash_at(3379901))),
        (3379899, hash_at(3379899)),
    ]);
    let events = follow_from(url, intersect, vec![], 2).await;

    assert_eq!(summary(&events), expected(3379902, 3379903));
}

/// The error the source's settings give with `intersect`, if any.
fn config_error(intersect: IntersectConfig) -> Option<String> {
    let context = context(ChainConfig::Midnight, intersect);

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
    let url = node(vec![], vec![session]).await;

    let intersect = IntersectConfig::Point(3379900, hash_at(3379900));
    let events = follow_from(url, intersect, vec![], 3).await;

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
    let (url, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(url, IntersectConfig::Origin, vec![], 3);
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
    let (url, requests) = node_with_requests(chain.clone(), sessions).await;

    let (mut output, tether) = start_from(url, IntersectConfig::Origin, vec![], 2);
    let end = end_of(&tether).await;

    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block was sent");
    assert_eq!(requests.count("chain_getBlock", &chain[2]["hash"]), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_asked_for_again_is_sent_once_and_in_order() {
    // The node cannot give the block at height 60 the first two times it is
    // asked, then gives it.
    let mut chain = made_up_chain(200);
    chain[60]["unavailable"] = json!(2);

    let session = Session::open(vec![chain[199].clone()]);
    let url = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(url, IntersectConfig::Origin, vec![], 3);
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
    let url = node(chain.clone(), vec![session]).await;

    let (mut output, tether) = start_from(url, IntersectConfig::Origin, vec![], 0);
    let end = end_of(&tether).await;

    assert_eq!(end, Some(gasket::runtime::EndCause::Errored));
    assert!(!sends_more(&mut output).await, "a block was sent");
}
