//! Runs a whole Midnight pipeline against a scripted node: the source, the
//! rollback buffer, `MidnightParseBlock`, a file sink and a file cursor.
//!
//! The node serves preprod blocks 3379900 to 3379903, then changes to a fork
//! whose head is the made-up block 3379905: it leaves the original chain
//! after 3379901 and holds 3379902 again under another header, followed by
//! made-up blocks up to 3379905. The rollback buffer has `min_depth = 2`, so
//! it absorbs the fork and holds the newest two blocks, 3379904 and 3379905:
//! the sink and cursor end on 3379903, the last block the buffer releases.

#![cfg(feature = "midnight")]

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

const VERSION: u32 = 2001100;
const START: u64 = 3379900;
const ORIGINAL_HEAD: u64 = 3379903;
const FORK_FIRST: u64 = 3379902;
const FORK_HEAD: u64 = 3379905;
/// A hang guard for the waits, not their stopping condition: completion is
/// observed from the sink, cursor and stage metrics.
const WAIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(20);

/// Midnight preprod's genesis block, which the node gives for height 0.
const GENESIS: &str = "0xdf831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b";

/// Serializes the test that changes the process working directory and
/// environment with the pipeline's config load, so it cannot affect it.
static HOST_STATE: Mutex<()> = Mutex::new(());

fn lock_host() -> std::sync::MutexGuard<'static, ()> {
    HOST_STATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn fixture() -> &'static [Value] {
    static FIXTURE: OnceLock<Vec<Value>> = OnceLock::new();

    FIXTURE
        .get_or_init(|| serde_json::from_str(include_str!("midnight/preprod_blocks.json")).unwrap())
}

fn block(height: u64) -> Value {
    fixture()
        .iter()
        .find(|block| block["height"] == height)
        .unwrap()
        .clone()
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

/// Stores the hash of `block`'s header under `hash`.
fn rehash(block: &mut Value) {
    let header = &block["chain_getBlock"]["block"]["header"];
    let hash = oura::midnight::Header::from_json(header).unwrap().hash();

    block["hash"] = json!(format!("0x{}", hex::encode(hash)));
}

/// `block` changed to have `parent` as its parent, with the hash of its new
/// header.
fn with_parent(mut block: Value, parent: &str) -> Value {
    block["chain_getBlock"]["block"]["header"]["parentHash"] = json!(parent);
    rehash(&mut block);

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

    rehash(&mut block);

    block
}

/// The fork: block 3379902 again, then three made-up blocks after it, up to
/// the fork head at 3379905.
fn fork() -> Vec<Value> {
    let again = block_3379902_again();
    let mut parent = hash(&again);
    let mut blocks = vec![again];

    for height in (FORK_FIRST + 1)..=FORK_HEAD {
        let block = made_up(height, &parent, &format!("{height:x}"));
        parent = hash(&block);
        blocks.push(block);
    }

    blocks
}

struct NodeState {
    metadata_requests: usize,
    fork_announced: bool,
    /// The hash the node gives for each height on its current chain. It is
    /// the original chain until the fork is announced, then the fork's blocks
    /// replace the original ones at their heights.
    by_height: HashMap<u64, String>,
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
    fork_by_height: Arc<HashMap<u64, String>>,
    state: Arc<Mutex<NodeState>>,
    fork_head: Value,
) {
    let original_head = block(ORIGINAL_HEAD);
    let original_head_hash = hash(&original_head);
    let original_head_header = original_head["chain_getBlock"]["block"]["header"].clone();
    let fork_head_header = fork_head["chain_getBlock"]["block"]["header"].clone();

    while let Some(Ok(Message::Text(text))) = socket.next().await {
        let request: Value = serde_json::from_str(&text).unwrap();
        let method = request["method"].as_str().unwrap();

        let result = match method {
            "chain_subscribeNewHeads" => json!("subscription-1"),
            "chain_getBlockHash" => {
                let height = request["params"][0].as_u64().unwrap();

                let hash = if height == 0 {
                    Some(GENESIS.to_owned())
                } else {
                    state.lock().unwrap().by_height.get(&height).cloned()
                };

                hash.map_or(Value::Null, Value::from)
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
                state.lock().unwrap().metadata_requests += 1;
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
            socket.send(note(&original_head_header)).await.unwrap();
        }

        if method == "chain_getBlock" {
            let asked = request["params"][0].as_str().unwrap();

            if asked == original_head_hash {
                let announce = {
                    let mut state = state.lock().unwrap();

                    if state.fork_announced {
                        false
                    } else {
                        state.fork_announced = true;
                        // The node is now on the fork: its heights answer for
                        // the fork's blocks, not the original ones.
                        state.by_height.extend(
                            fork_by_height
                                .iter()
                                .map(|(height, hash)| (*height, hash.clone())),
                        );
                        true
                    }
                };

                if announce {
                    socket.send(note(&fork_head_header)).await.unwrap();
                }
            }
        }
    }
}

fn read_cursor(path: &Path) -> Option<Vec<(u64, String)>> {
    let text = std::fs::read_to_string(path).ok()?;

    serde_json::from_str(&text)
        .ok()
        .filter(|saved: &Vec<_>| !saved.is_empty())
}

/// Parses every complete line of `text`, panicking on a line that is not
/// valid JSON. Returns the records and the bytes after the last newline,
/// which the sink may still be writing.
fn parse_out<'a>(path: &Path, text: &'a str) -> (Vec<Value>, &'a str) {
    let mut records = Vec::new();
    let mut rest = text;

    while let Some((line, after)) = rest.split_once('\n') {
        let value = serde_json::from_str(line).unwrap_or_else(|error| {
            panic!(
                "line {} of {} is not valid JSON: {error}: {line:?}",
                records.len() + 1,
                path.display()
            )
        });

        records.push(value);
        rest = after;
    }

    (records, rest)
}

/// Reads the sink's JSONL output if it exists. A missing file is `None`
/// while the sink has not written yet; any other read error, or any malformed
/// complete line, fails the test.
fn try_read_out(path: &Path) -> Option<Vec<Value>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => panic!("cannot read the sink output {}: {error}", path.display()),
    };

    Some(parse_out(path, &text).0)
}

/// Reads the sink's JSONL output after the test expects it: the file must
/// exist, end on a complete line, and have valid JSON on every line.
fn read_out(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read the sink output {}: {error}", path.display()));
    let (records, trailing) = parse_out(path, &text);

    assert!(
        trailing.is_empty(),
        "the sink output {} ends with an incomplete line: {trailing:?}",
        path.display()
    );

    records
}

/// The parsed fixture block at `height`, as pinned by the JSON golden test:
/// the payload the parse filter gives for the real preprod block.
fn golden_record(height: u64) -> Value {
    let event = include_str!("record_json/midnight_parsed_block.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|event| event["record"]["header"]["height"] == height)
        .unwrap_or_else(|| panic!("the golden has no parsed block at height {height}"));

    event["record"].clone()
}

/// The test-local config loader. Unlike `ConfigRoot::new`, it reads one file
/// and nothing else: no `/etc/oura/daemon.toml`, no `./oura.toml`, and no
/// `OURA_*` variables, so the machine running the test cannot change it.
fn load_config(path: &Path) -> Result<oura::daemon::ConfigRoot, config::ConfigError> {
    config::Config::builder()
        .add_source(config::File::from(path.to_path_buf()).required(true))
        .build()?
        .try_deserialize()
}

/// The scripted node's task, with its panic surfaced immediately instead of
/// letting the wait time out and blame the sink or cursor.
struct ScriptedNode {
    handle: Option<JoinHandle<()>>,
}

impl ScriptedNode {
    fn new(handle: JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn check(&mut self) {
        if self
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_finished())
        {
            let handle = self.handle.take().expect("checked above");
            fail_node_exit(handle.await);
        }
    }

    /// Waits briefly for the next poll, or fails at once if the node's task
    /// ends.
    async fn tick(&mut self) {
        self.check().await;

        let mut handle = self.handle.take().expect("the scripted node was stopped");

        tokio::select! {
            _ = tokio::time::sleep(POLL) => {
                self.handle = Some(handle);
            }
            joined = &mut handle => fail_node_exit(joined),
        }
    }

    async fn stop(mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();

            match handle.await {
                Ok(()) => panic!("the scripted node stopped before the test finished"),
                Err(error) if error.is_panic() => {
                    std::panic::resume_unwind(error.into_panic());
                }
                Err(_) => {}
            }
        }
    }
}

impl Drop for ScriptedNode {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

fn fail_node_exit(joined: Result<(), tokio::task::JoinError>) -> ! {
    match joined {
        Ok(()) => panic!("the scripted node stopped before the test finished"),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => panic!("the scripted node ended before the test finished: {error}"),
    }
}

/// The running daemon, dismissed if an assertion fails before its explicit
/// teardown.
struct RunningPipeline {
    daemon: Option<gasket::daemon::Daemon>,
}

impl RunningPipeline {
    fn new(daemon: gasket::daemon::Daemon) -> Self {
        Self {
            daemon: Some(daemon),
        }
    }

    fn daemon(&self) -> &gasket::daemon::Daemon {
        self.daemon.as_ref().expect("the pipeline is still running")
    }

    async fn teardown(mut self) {
        if let Some(daemon) = self.daemon.take() {
            tokio::task::spawn_blocking(move || daemon.teardown())
                .await
                .unwrap();
        }
    }
}

impl Drop for RunningPipeline {
    fn drop(&mut self) {
        if let Some(daemon) = &self.daemon {
            for tether in daemon.tethers() {
                let _ = tether.dismiss_stage();
            }
        }
    }
}

/// Waits for `probe` to give a value, checking the node and the pipeline on
/// every pass. A node panic, a stopped pipeline and the timeout all fail
/// here, so both waits report the same causes.
async fn wait_for<T>(
    what: &str,
    daemon: &gasket::daemon::Daemon,
    node: &mut ScriptedNode,
    mut probe: impl FnMut() -> Option<T>,
    describe: impl Fn() -> String,
) -> T {
    let started = Instant::now();

    loop {
        node.check().await;

        if let Some(value) = probe() {
            return value;
        }

        assert_eq!(
            daemon.stop_reason(),
            None,
            "the pipeline stopped while waiting for {what}"
        );
        assert!(
            started.elapsed() < WAIT,
            "after {WAIT:?}, waiting for {what}: {}",
            describe()
        );

        node.tick().await;
    }
}

fn stage_metric(
    daemon: &gasket::daemon::Daemon,
    stage: &str,
    name: &str,
) -> Option<gasket::metrics::Reading> {
    let tether = daemon.tethers().find(|tether| tether.name() == stage)?;
    let readings = tether.read_metrics().ok()?;

    readings
        .into_iter()
        .find(|(key, _)| *key == name)
        .map(|(_, reading)| reading)
}

fn stage_counter(daemon: &gasket::daemon::Daemon, stage: &str, name: &str) -> Option<u64> {
    match stage_metric(daemon, stage, name)? {
        gasket::metrics::Reading::Count(count) => Some(count),
        _ => None,
    }
}

fn stage_gauge(daemon: &gasket::daemon::Daemon, stage: &str, name: &str) -> Option<i64> {
    match stage_metric(daemon, stage, name)? {
        gasket::metrics::Reading::Gauge(value) => Some(value),
        _ => None,
    }
}

struct StartedNode {
    address: std::net::SocketAddr,
    node: ScriptedNode,
    state: Arc<Mutex<NodeState>>,
    fork: Vec<Value>,
}

async fn start_node() -> StartedNode {
    let fork = fork();
    let fork_head = fork.last().unwrap().clone();

    let mut by_hash = HashMap::new();
    let mut by_height = HashMap::new();

    for block in fixture().iter().chain(fork.iter()) {
        by_hash.insert(hash(block), block.clone());
    }

    for block in fixture() {
        by_height.insert(block["height"].as_u64().unwrap(), hash(block));
    }

    let fork_by_height: HashMap<u64, String> = fork
        .iter()
        .map(|block| (block["height"].as_u64().unwrap(), hash(block)))
        .collect();

    let by_hash = Arc::new(by_hash);
    let fork_by_height = Arc::new(fork_by_height);
    let state = Arc::new(Mutex::new(NodeState {
        metadata_requests: 0,
        fork_announced: false,
        by_height,
    }));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = {
        let state = state.clone();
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
                    fork_by_height.clone(),
                    state.clone(),
                    fork_head.clone(),
                )
                .await;
            }
        })
    };

    StartedNode {
        address,
        node: ScriptedNode::new(server),
        state,
        fork,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_fork_is_absorbed_and_the_buffer_holds_the_fork_head() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .try_init();

    let StartedNode {
        address,
        mut node,
        state,
        fork,
    } = start_node().await;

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
    let daemon = {
        let _host = lock_host();
        let config = load_config(&file).unwrap();
        RunningPipeline::new(oura::daemon::run_daemon(config).unwrap())
    };
    let running = daemon.daemon();

    let fork_3379902 = hash_bytes(&fork[0]);
    let fork_3379903 = hash_bytes(&fork[1]);
    let wanted = vec![
        json!({
            "event": "apply",
            "point_slot": 3379901,
            "point_hash": hash_bytes(&block(3379901)),
            "height": 3379901,
            "hash": hash_bytes(&block(3379901)),
        }),
        json!({
            "event": "apply",
            "point_slot": 3379902,
            "point_hash": fork_3379902,
            "height": 3379902,
            "hash": fork_3379902,
        }),
        json!({
            "event": "apply",
            "point_slot": 3379903,
            "point_hash": fork_3379903,
            "height": 3379903,
            "hash": fork_3379903,
        }),
    ];

    // Wait for the last block the buffer releases. With min_depth = 2 the
    // fork's 3379904 and 3379905 stay held, so 3379903 is the last block the
    // sink and cursor can see.
    wait_for(
        "the sink to write the last released block (3379903)",
        running,
        &mut node,
        || {
            let lines = try_read_out(&out)?;
            let found = lines.iter().any(|line| {
                line["event"] == "apply"
                    && line["record"]["header"]["height"] == 3379903
                    && line["record"]["header"]["hash"] == fork_3379903
            });

            found.then_some(())
        },
        || {
            format!(
                "the sink wrote {:?} and the cursor saved {:?}",
                try_read_out(&out),
                read_cursor(&cursor)
            )
        },
    )
    .await;

    // The sink, exactly: the chain's own 3379901, then the fork's blocks from
    // 3379902. The buffer held both blocks the fork took back, so no reset
    // reached the sink and the block both forks share came out once.
    let lines = read_out(&out);
    assert_eq!(lines.len(), 3, "the sink wrote {lines:?}");
    let got: Vec<Value> = lines
        .iter()
        .map(|line| {
            assert_eq!(
                line["event"], "apply",
                "the sink wrote a non-apply event: {line:?}"
            );
            json!({
                "event": line["event"],
                "point_slot": line["point"]["slot"],
                "point_hash": line["point"]["hash"],
                "height": line["record"]["header"]["height"],
                "hash": line["record"]["header"]["hash"],
            })
        })
        .collect();

    assert_eq!(
        got, wanted,
        "the sink did not write the final released chain exactly"
    );

    // The sink records are parsed blocks, not only headers: the fork's
    // 3379902 keeps the real block's intrinsics and events under its own
    // header.
    let original_payload = golden_record(3379901);
    assert_eq!(
        lines[0]["record"]["extrinsics"], original_payload["extrinsics"],
        "the parsed extrinsics at 3379901 do not match the fixture"
    );
    assert_eq!(
        lines[0]["record"]["events"], original_payload["events"],
        "the parsed events at 3379901 do not match the fixture"
    );

    let fork_3379902_record = &lines[1]["record"];
    let fork_payload = golden_record(3379902);
    assert_eq!(
        fork_3379902_record["header"]["state_root"],
        json!("33".repeat(32)),
        "the fork block's header is not the fork header"
    );
    assert!(fork_3379902_record.get("events_error").is_none());
    assert_eq!(
        fork_3379902_record["extrinsics"], fork_payload["extrinsics"],
        "the fork block's parsed extrinsics do not match the fixture's 3379902"
    );
    assert_eq!(
        fork_3379902_record["events"], fork_payload["events"],
        "the fork block's parsed events do not match the fixture's 3379902"
    );
    assert_eq!(fork_3379902_record["extrinsics"][3]["pallet"], "Midnight");
    assert_eq!(
        fork_3379902_record["extrinsics"][3]["call"],
        "send_mn_transaction"
    );
    assert!(
        fork_3379902_record["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| {
                event["pallet"] == "Midnight"
                    && event["event"] == "TxApplied"
                    && event["fields"]["0"]["tx_hash"]
                        == "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
            }),
        "the fork block lost the fixture's Midnight transaction event"
    );

    assert_eq!(lines[2]["record"]["extrinsics"], json!([]));
    assert_eq!(lines[2]["record"]["events"], json!([]));

    // The cursor ends on the last block the buffer released, not on the fork
    // head: 3379904 and 3379905 are still held at min_depth = 2.
    let saved = wait_for(
        "the cursor to flush the last released block (3379903)",
        running,
        &mut node,
        || {
            read_cursor(&cursor).filter(|saved| {
                saved
                    .first()
                    .is_some_and(|(height, hash)| *height == 3379903 && hash == &fork_3379903)
            })
        },
        || format!("the cursor saved {:?}", read_cursor(&cursor)),
    )
    .await;

    assert_eq!(
        saved.first(),
        Some(&(3379903, fork_3379903.clone())),
        "the cursor does not end on 3379903, the last block the rollback buffer released; \
         the fork's 3379904 and 3379905 stay held at min_depth = 2"
    );

    // The RollbackBuffer sits ahead of MidnightParseBlock, so the two blocks
    // it still holds never reach the parse filter or sink. The source did
    // process them: it sent all seven blocks of the final chain and reached
    // the fork head at 3379905.
    let (source_ops, source_height) = wait_for(
        "the source to process the final chain through its head at 3379905",
        running,
        &mut node,
        || {
            let ops = stage_counter(running, "source", "ops_count")?;
            let height = stage_gauge(running, "source", "current_height")?;

            (ops == 7 && height == FORK_HEAD as i64).then_some((ops, height))
        },
        || {
            format!(
                "the source sent {:?} blocks and is at height {:?}",
                stage_counter(running, "source", "ops_count"),
                stage_gauge(running, "source", "current_height")
            )
        },
    )
    .await;

    assert_eq!(
        source_ops, 7,
        "the source did not send the seven blocks of the final chain"
    );
    assert_eq!(
        source_height, FORK_HEAD as i64,
        "the source did not reach the fork head at 3379905"
    );
    assert_eq!(
        stage_counter(running, "source", "rollback_count"),
        Some(1),
        "the source did not roll back exactly once to the common block"
    );

    {
        let state = state.lock().unwrap();
        assert_eq!(
            state.metadata_requests, 1,
            "the source fetched metadata more than once"
        );
        assert!(
            state.fork_announced,
            "the fork head was not announced by the scripted node"
        );
    }

    daemon.teardown().await;
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_select_keeps_only_the_event_it_names() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .try_init();

    let StartedNode {
        address,
        mut node,
        state,
        fork,
    } = start_node().await;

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

[[filters]]
type = "MidnightSelect"
contracts = ["798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"]
events = ["SignBidirectionalEvent"]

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

    let daemon = {
        let _host = lock_host();
        let config = load_config(&file).unwrap();
        RunningPipeline::new(oura::daemon::run_daemon(config).unwrap())
    };
    let running = daemon.daemon();

    wait_for(
        "the sink to write the selected event and the cursor to pass 3379902",
        running,
        &mut node,
        || {
            let lines = try_read_out(&out)?;
            let event = lines.iter().find(|line| {
                line["event"] == "apply"
                    && line["point"]["slot"] == 3379902
                    && line["record"]["name"] == "SignBidirectionalEvent"
            })?;
            let saved = read_cursor(&cursor)?;
            let ends_on_the_fork_block = saved
                .first()
                .is_some_and(|(height, _)| *height == 3379902);
            let ops = stage_counter(running, "source", "ops_count")?;
            let height = stage_gauge(running, "source", "current_height")?;

            (ends_on_the_fork_block && ops == 7 && height == FORK_HEAD as i64)
                .then_some(event.clone())
        },
        || {
            format!(
                "the sink wrote {:?}, the cursor saved {:?}, and the source sent {:?} blocks to height {:?}",
                try_read_out(&out),
                read_cursor(&cursor),
                stage_counter(running, "source", "ops_count"),
                stage_gauge(running, "source", "current_height")
            )
        },
    )
    .await;

    let lines = read_out(&out);
    assert_eq!(lines.len(), 1, "the sink wrote {lines:?}");
    assert_eq!(lines[0]["event"], "apply");
    assert_eq!(lines[0]["point"]["slot"], 3379902);
    assert_eq!(lines[0]["point"]["hash"], hash_bytes(&fork[0]));
    assert_eq!(lines[0]["record"]["name"], "SignBidirectionalEvent");
    assert_eq!(
        lines[0]["record"]["contract"],
        "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e"
    );

    let saved = read_cursor(&cursor).unwrap();
    assert_eq!(
        saved.first().map(|(height, _)| *height),
        Some(3379902),
        "the cursor does not end on the fork block"
    );

    {
        let state = state.lock().unwrap();
        assert_eq!(
            state.metadata_requests, 1,
            "the source fetched metadata more than once"
        );
        assert!(
            state.fork_announced,
            "the fork head was not announced by the scripted node"
        );
    }

    daemon.teardown().await;
    node.stop().await;
}

/// The local loader must ignore a conflicting `./oura.toml` and `OURA_*`
/// environment, as it is the test's only isolation from the host.
#[test]
fn the_test_config_loader_reads_only_its_file() {
    let _host = lock_host();

    let dir = tempfile::tempdir().unwrap();
    let chosen = dir.path().join("chosen.toml");
    std::fs::write(
        &chosen,
        r#"
[source]
type = "midnight-rpc"
url = "ws://chosen"
network = "preprod"

[intersect]
type = "Origin"

[sink]
type = "FileRotate"
output_path = "/chosen/out.jsonl"

[cursor]
type = "File"
path = "/chosen/cursor.json"
"#,
    )
    .unwrap();

    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(
        cwd.join("oura.toml"),
        r#"
[source]
type = "midnight-rpc"
url = "ws://cwd"
network = "preprod"

[intersect]
type = "Origin"

[[filters]]
type = "Noop"

[sink]
type = "FileRotate"
output_path = "/cwd/out.jsonl"

[cursor]
type = "File"
path = "/cwd/cursor.json"
"#,
    )
    .unwrap();

    struct HostRestore {
        directory: PathBuf,
        env_key: &'static str,
        previous_env: Option<OsString>,
    }

    impl Drop for HostRestore {
        fn drop(&mut self) {
            match &self.previous_env {
                Some(value) => std::env::set_var(self.env_key, value),
                None => std::env::remove_var(self.env_key),
            }
            let _ = std::env::set_current_dir(&self.directory);
        }
    }

    let env_key = "OURA_SOURCE_URL";
    let _restore = HostRestore {
        directory: std::env::current_dir().unwrap(),
        env_key,
        previous_env: std::env::var_os(env_key),
    };

    std::env::set_var(env_key, "ws://env");
    std::env::set_current_dir(&cwd).unwrap();

    let config = load_config(&chosen).unwrap();

    match &config.source {
        oura::sources::Config::MidnightRpc(source) => {
            assert_eq!(source.url.as_str(), "ws://chosen");
        }
        _ => panic!("expected a midnight-rpc source"),
    }
    assert!(
        config.filters.is_none(),
        "the loader merged filters from ./oura.toml"
    );
    match &config.sink {
        oura::sinks::Config::FileRotate(sink) => {
            assert_eq!(sink.output_path.as_deref(), Some("/chosen/out.jsonl"));
        }
        _ => panic!("expected a FileRotate sink"),
    }
    match &config.cursor {
        Some(oura::cursor::Config::File(cursor)) => {
            assert_eq!(
                cursor.path.as_deref(),
                Some(Path::new("/chosen/cursor.json"))
            );
        }
        _ => panic!("expected a File cursor"),
    }

    let missing = dir.path().join("missing.toml");
    assert!(
        load_config(&missing).is_err(),
        "a missing config file must be an error, not an empty config"
    );
}

#[test]
fn the_midnight_example_config_loads() {
    let path =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/midnight/daemon.toml");

    let config = load_config(&path).unwrap();

    assert!(matches!(
        config.source,
        oura::sources::Config::MidnightRpc(_)
    ));
    let filters = config.filters.expect("the example has a filter");
    assert_eq!(filters.len(), 1);
    assert!(matches!(
        filters[0],
        oura::filters::Config::MidnightParseBlock(_)
    ));
}

/// The optional filters documented as commented snippets in
/// `examples/midnight/daemon.toml` all load together, with the documented
/// `MidnightSelect` settings and a Terminal sink using its options.
#[test]
fn the_midnight_example_optional_filters_load_together() {
    let path =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/midnight/daemon.toml");
    let example = std::fs::read_to_string(&path).unwrap();

    // Activate exactly the commented optional filter snippets from the example,
    // leaving the prose comments and the base ParseBlock filter alone.
    let active = example
        .replace(
            "# [[filters]]\n# type = \"RollbackBuffer\"\n# min_depth = 6",
            "[[filters]]\ntype = \"RollbackBuffer\"\nmin_depth = 6",
        )
        .replace(
            "# [[filters]]\n# type = \"MidnightSplitBlock\"",
            "[[filters]]\ntype = \"MidnightSplitBlock\"",
        )
        .replace(
            "# [[filters]]\n# type = \"MidnightParseTransaction\"",
            "[[filters]]\ntype = \"MidnightParseTransaction\"",
        )
        .replace(
            "# [[filters]]\n# type = \"MidnightSelect\"\n# contracts = [\"798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e\"]\n# events = [\"SignBidirectionalEvent\"]",
            "[[filters]]\ntype = \"MidnightSelect\"\ncontracts = [\"0x798E602D58CA65BAE159464F43091BD790B3EF23F10ABB49D962BC0EFEB00C5E\"]\nevents = [\"SignBidirectionalEvent\"]",
        )
        .replace(
            "[sink]\ntype = \"Stdout\"",
            "[sink]\ntype = \"Terminal\"\nthrottle_min_span_millis = 500\nwrap = true",
        );

    assert_ne!(
        active, example,
        "the example snippets to activate were not found"
    );

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("daemon.toml");
    std::fs::write(&file, active).unwrap();

    let config = load_config(&file).unwrap();

    let filters = config.filters.expect("the activated config has filters");
    let types: Vec<&str> = filters
        .iter()
        .map(|filter| match filter {
            oura::filters::Config::RollbackBuffer(_) => "RollbackBuffer",
            oura::filters::Config::MidnightParseBlock(_) => "MidnightParseBlock",
            oura::filters::Config::MidnightSplitBlock(_) => "MidnightSplitBlock",
            oura::filters::Config::MidnightParseTransaction(_) => "MidnightParseTransaction",
            oura::filters::Config::MidnightSelect(_) => "MidnightSelect",
            _ => "other",
        })
        .collect();
    assert_eq!(
        types,
        [
            "RollbackBuffer",
            "MidnightParseBlock",
            "MidnightSplitBlock",
            "MidnightParseTransaction",
            "MidnightSelect",
        ]
    );
    match config.sink {
        oura::sinks::Config::Terminal(sink) => {
            assert_eq!(sink.throttle_min_span_millis, Some(500));
            assert_eq!(sink.wrap, Some(true));
        }
        _ => panic!("expected the documented Terminal sink"),
    }
}
