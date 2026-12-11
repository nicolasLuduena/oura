//! Runs a whole Midnight pipeline against a scripted node: the source, the
//! rollback buffer, `MidnightParseBlock`, a file sink and a file cursor.
//!
//! The node serves preprod blocks 3379900 to 3379903, then changes to a fork
//! that leaves after 3379901 and holds 3379902 again under another header,
//! followed by three made-up blocks. The rollback buffer is deep enough to
//! hold both blocks the fork takes back, so the sink sees no reset.

#![cfg(feature = "midnight")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const VERSION: u32 = 2001100;
const START: u64 = 3379900;
const HEAD: u64 = 3379903;
const FORK_ABOVE: u64 = 3379905;
const WAIT: Duration = Duration::from_secs(20);

/// Midnight preprod's genesis block, which the node gives for height 0.
const GENESIS: &str = "0xdf831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b";

fn fixture() -> Vec<Value> {
    serde_json::from_str(include_str!("midnight/preprod_blocks.json")).unwrap()
}

fn block(height: u64) -> Value {
    fixture()
        .into_iter()
        .find(|block| block["height"] == height)
        .unwrap()
}

fn hash(block: &Value) -> String {
    block["hash"].as_str().unwrap().to_owned()
}

fn hash_bytes(block: &Value) -> String {
    hash(block).trim_start_matches("0x").to_owned()
}

fn metadata() -> Vec<u8> {
    let hex = include_str!("midnight/preprod_metadata.hex");

    hex::decode(hex.trim().trim_start_matches("0x")).unwrap()
}

fn events(block: &Value) -> String {
    block["events"].as_str().unwrap().to_owned()
}

/// `block` changed to have `parent` as its parent, with the hash of its new
/// header.
fn with_parent(mut block: Value, parent: &str) -> Value {
    block["chain_getBlock"]["block"]["header"]["parentHash"] = json!(parent);

    let header = &block["chain_getBlock"]["block"]["header"];
    let hash = oura::midnight::Header::from_json(header).unwrap().hash();

    block["hash"] = json!(format!("0x{}", hex::encode(hash)));
    block
}

/// The fixture block 3379902 under another state root: the same transaction
/// and events, but a header of another fork.
fn block_3379902_again() -> Value {
    let mut block = block(3379902);
    let header = &mut block["chain_getBlock"]["block"]["header"];
    header["stateRoot"] = json!(format!("0x{}", "33".repeat(32)));

    let parent = header["parentHash"].as_str().unwrap().to_owned();

    with_parent(block, &parent)
}

/// A made-up block at `height`, a child of `parent`, with no extrinsics and
/// no events.
fn made_up(height: u64, parent: &str, state: &str) -> Value {
    let mut block = json!({
        "height": height,
        "hash": "",
        "events": "0x00",
        "chain_getBlock": {
            "block": {
                "header": {
                    "parentHash": parent,
                    "number": format!("0x{height:x}"),
                    "stateRoot": format!("0x{state:0<64}"),
                    "extrinsicsRoot": format!("0x{}", "44".repeat(32)),
                    "digest": { "logs": [] },
                },
                "extrinsics": [],
            },
            "justifications": null,
        },
    });

    let header = &block["chain_getBlock"]["block"]["header"];
    let hash = oura::midnight::Header::from_json(header).unwrap().hash();
    block["hash"] = json!(format!("0x{}", hex::encode(hash)));

    block
}

/// The fork: block 3379902 again, then three made-up blocks after it.
fn fork() -> Vec<Value> {
    let again = block_3379902_again();
    let mut parent = hash(&again);
    let mut blocks = vec![again];

    for height in 3379903..=FORK_ABOVE {
        let block = made_up(height, &parent, &format!("{height:x}"));
        parent = hash(&block);
        blocks.push(block);
    }

    blocks
}

#[derive(Default)]
struct Counts {
    metadata: usize,
    fork_head: bool,
}

fn answer(request: &Value, result: Value) -> Message {
    Message::text(json!({ "jsonrpc": "2.0", "id": request["id"], "result": result }).to_string())
}

fn note(header: &Value) -> Message {
    Message::text(
        json!({
            "jsonrpc": "2.0",
            "method": "chain_newHead",
            "params": { "result": header },
        })
        .to_string(),
    )
}

async fn serve(
    mut socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    by_hash: Arc<HashMap<String, Value>>,
    by_height: Arc<HashMap<u64, String>>,
    counts: Arc<Mutex<Counts>>,
    fork_head: Value,
) {
    let head = block(HEAD)["chain_getBlock"]["block"]["header"].clone();

    while let Some(Ok(Message::Text(text))) = socket.next().await {
        let request: Value = serde_json::from_str(&text).unwrap();
        let method = request["method"].as_str().unwrap();

        let result = match method {
            "chain_subscribeNewHeads" => json!("subscription-1"),
            "chain_getBlockHash" => {
                let height = request["params"][0].as_u64().unwrap();

                match height {
                    0 => json!(GENESIS),
                    height => by_height
                        .get(&height)
                        .map(|hash| json!(hash))
                        .unwrap_or(Value::Null),
                }
            }
            "chain_getBlock" => {
                let hash = request["params"][0].as_str().unwrap();

                by_hash
                    .get(hash)
                    .map(|block| block["chain_getBlock"].clone())
                    .unwrap_or(Value::Null)
            }
            "state_getRuntimeVersion" => json!({ "specVersion": VERSION }),
            "state_getMetadata" => {
                counts.lock().unwrap().metadata += 1;
                json!(format!("0x{}", hex::encode(metadata())))
            }
            "state_getStorage" => {
                let hash = request["params"][1].as_str().unwrap();

                by_hash
                    .get(hash)
                    .map(|block| json!(events(block)))
                    .unwrap_or_else(|| json!("0x00"))
            }
            other => panic!("unexpected method {other}"),
        };

        socket.send(answer(&request, result)).await.unwrap();

        if method == "chain_subscribeNewHeads" {
            socket.send(note(&head)).await.unwrap();
        }

        if method == "chain_getBlock" {
            let asked = request["params"][0].as_str().unwrap();

            if asked == hash(&block(HEAD)) {
                let announce = {
                    let mut counts = counts.lock().unwrap();

                    if counts.fork_head {
                        false
                    } else {
                        counts.fork_head = true;
                        true
                    }
                };

                if announce {
                    let header = fork_head["chain_getBlock"]["block"]["header"].clone();
                    socket.send(note(&header)).await.unwrap();
                }
            }
        }
    }
}

fn read_cursor(path: &std::path::Path) -> Option<Vec<(u64, String)>> {
    let text = std::fs::read_to_string(path).ok()?;

    serde_json::from_str(&text)
        .ok()
        .filter(|saved: &Vec<_>| !saved.is_empty())
}

fn read_out(path: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_fork_sends_the_transaction_and_event_once() {
    let (lines, cursor) = run_pipeline("").await;

    let transaction = lines
        .iter()
        .find(|line| {
            line["record"]["hash"]
                == "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
        })
        .expect("the transaction did not reach the sink");
    assert_eq!(transaction["record"]["status"], "applied");

    let event = lines
        .iter()
        .find(|line| line["record"]["name"] == "SignBidirectionalEvent")
        .expect("the contract event did not reach the sink");
    assert_eq!(
        event["record"]["contract"],
        "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"
    );

    assert_eq!(lines.len(), 2, "the sink wrote {lines:?}");
    assert!(
        lines.iter().all(|line| line["event"] != "reset"),
        "the short fork reached the sink as a reset: {lines:?}"
    );

    assert_eq!(
        cursor.first().map(|(height, _)| *height),
        Some(3379902),
        "the cursor does not end on the fork block"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_select_keeps_only_the_one_event() {
    let select = r#"
[[filters]]
type = "MidnightSelect"
contracts = ["798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"]
events = ["SignBidirectionalEvent"]
"#;

    let (lines, cursor) = run_pipeline(select).await;

    assert_eq!(lines.len(), 1, "the sink wrote {lines:?}");
    assert_eq!(lines[0]["record"]["name"], "SignBidirectionalEvent");
    assert_eq!(
        lines[0]["record"]["contract"],
        "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"
    );

    assert_eq!(
        cursor.first().map(|(height, _)| *height),
        Some(3379902),
        "the cursor does not end on the fork block"
    );
}

/// Runs the daemon on the pipeline with `extra` after its filters, against the
/// node above, and collects the lines the sink wrote and the points the cursor
/// saved, newest first.
async fn run_pipeline(extra: &str) -> (Vec<Value>, Vec<(u64, String)>) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .try_init();

    let original = fixture();
    let fork = fork();
    let fork_head = fork.last().unwrap().clone();

    let mut by_hash = HashMap::new();
    let mut by_height = HashMap::new();

    for block in original.iter().chain(fork.iter()) {
        by_hash.insert(hash(block), block.clone());
    }

    for block in &original {
        by_height.insert(block["height"].as_u64().unwrap(), hash(block));
    }

    let by_hash = Arc::new(by_hash);
    let by_height = Arc::new(by_height);
    let counts = Arc::new(Mutex::new(Counts::default()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = {
        let counts = counts.clone();
        let fork_head = fork_head.clone();

        tokio::spawn(async move {
            // Accept again after a dropped connection: the source reconnects
            // when its worker is started again.
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(socket) = tokio_tungstenite::accept_async(stream).await else {
                    continue;
                };

                serve(
                    socket,
                    by_hash.clone(),
                    by_height.clone(),
                    counts.clone(),
                    fork_head.clone(),
                )
                .await;
            }
        })
    };

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.jsonl");
    let cursor = dir.path().join("cursor.json");

    let toml = format!(
        r#"
[source]
type = "midnight-rpc"
url = "ws://{address}"
network = "preprod"

[intersect]
type = "Point"
value = [{START}, "{start}"]

[[filters]]
type = "RollbackBuffer"
min_depth = 2

[[filters]]
type = "MidnightParseBlock"

[[filters]]
type = "MidnightSplitBlock"

[[filters]]
type = "MidnightParseTransaction"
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
        start = hash_bytes(&block(START)),
        out = out.display(),
        cursor = cursor.display(),
    );

    let file = dir.path().join("daemon.toml");
    std::fs::write(&file, toml).unwrap();

    // Only this file: no `/etc/oura/daemon.toml`, no `./oura.toml`, no
    // `OURA_*` variables, so the machine the test runs on cannot change it.
    let config = oura::daemon::ConfigRoot::from_file(&file).unwrap();
    let daemon = oura::daemon::run_daemon(config).unwrap();

    // The fork's 3379902 is the last block that reaches the sink: the blocks
    // after it carry no transactions, so the sink writes nothing for them and
    // the cursor does not move past it.
    let fork_3379902 = hash_bytes(&block_3379902_again());
    let started = Instant::now();

    let saved = loop {
        let now = read_cursor(&cursor);
        let lines = read_out(&out);

        // The cursor can hold the fork block before the sink has written
        // everything the block holds: the sink tracks the cursor as it goes.
        // Wait for its last record too, so a test compares a finished run.
        let wrote_the_event = lines.iter().any(|line| {
            line["event"] == "apply"
                && line["point"]["slot"] == 3379902
                && line["record"]["name"] == "SignBidirectionalEvent"
        });

        let ends_on_the_head = now
            .as_ref()
            .and_then(|saved| saved.first())
            .is_some_and(|(height, hash)| *height == 3379902 && hash == &fork_3379902);

        if ends_on_the_head && wrote_the_event {
            break now.unwrap();
        }

        assert_eq!(daemon.stop_reason(), None, "the pipeline stopped");
        assert!(
            started.elapsed() < WAIT,
            "after {WAIT:?}, the sink wrote {:?} and the cursor saved {:?}",
            read_out(&out),
            read_cursor(&cursor)
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let lines = read_out(&out);

    assert_eq!(
        counts.lock().unwrap().metadata,
        1,
        "the source fetched metadata more than once"
    );
    assert!(
        counts.lock().unwrap().fork_head,
        "the fork head was not announced"
    );

    tokio::task::spawn_blocking(move || daemon.teardown())
        .await
        .unwrap();

    // A panic in the scripted node would otherwise be lost in the task, and
    // the test would fail as a timeout that blames the sink.
    server.abort();
    if let Err(error) = server.await {
        assert!(!error.is_panic(), "the scripted node panicked");
    }

    (lines, saved)
}

#[test]
fn the_midnight_example_config_loads() {
    let path =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/midnight/daemon.toml");

    oura::daemon::ConfigRoot::from_file(&path).unwrap();
}
