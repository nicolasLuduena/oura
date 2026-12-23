//! A JSON-RPC client for a Midnight node, over one WebSocket.
//!
//! Requests and the new-head subscription share the connection. There is one
//! caller, which sends a request and waits for its answer, so the client
//! needs no background task: a head announced while it waits for an answer is
//! kept until the caller asks for the next head.
//!
//! Only the newest head announced is kept. The node announces each new best
//! block, so a newer head replaces an older one, even of another fork the
//! node has left since. The caller reaches the blocks in between through the
//! newest head's parents, so heads that pile up while it is busy, such as
//! during a long catch-up, cost nothing.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::block::{hash, hex_hash};
use super::{Block, Error, Hash, Header};

/// How long the WebSocket handshake may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// How long the answer to a request may take.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(60);

/// How long to wait for a new head before taking the connection for dead. A
/// Midnight node makes a block every few seconds.
const HEAD_TIMEOUT: Duration = Duration::from_secs(120);

/// The notification the node sends for each new head.
const NEW_HEAD: &str = "chain_newHead";

/// The storage key of `System.Events`, where the chain's state holds a
/// block's runtime events: twox128("System") then twox128("Events").
const EVENTS_KEY: &str = "0x26aa394eea5630e07c48ae0c9558cef780d41e5e16056765bc8461851072c9d7";

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Client {
    socket: Socket,
    next_id: u64,
    /// The ids of requests sent and not yet answered.
    pending: HashSet<u64>,
    /// Answers received for pending ids before they were awaited.
    answers: HashMap<u64, Value>,
    /// The newest head announced by the node and not yet taken.
    head: Option<Header>,
    /// How long sending a request and waiting for its answer may take.
    answer_timeout: Duration,
}

struct Request {
    id: u64,
    method: String,
    started: Instant,
}

fn lost(reason: impl std::fmt::Display) -> Error {
    Error::Connection(reason.to_string())
}

/// The JSON-RPC server error code Substrate uses for client errors, such as a
/// missing block or a discarded state.
const SERVER_ERROR: i64 = -32000;

/// Whether a JSON-RPC error says the node cannot give what the call asked for.
///
/// Only Substrate's client-error server code and one of its explicit causes,
/// for a method that asks for a block or state, count. Free text that merely
/// mentions availability, pruning or discarding, and transient server errors,
/// stays retryable.
fn gone(method: &str, code: Option<i64>, message: &str) -> bool {
    if code != Some(SERVER_ERROR) {
        return false;
    }

    let state_method = matches!(
        method,
        "state_getStorage" | "state_getMetadata" | "state_getRuntimeVersion" | "state_call"
    );
    let block_method = matches!(
        method,
        "chain_getBlock" | "chain_getHeader" | "chain_getBlockHash" | "chain_getFinalizedHead"
    );

    if !state_method && !block_method {
        return false;
    }

    // Substrate sends `Client error: <cause>` for client errors; some
    // endpoints send the cause alone.
    let cause = message.strip_prefix("Client error: ").unwrap_or(message);

    cause.starts_with("UnknownBlock:")
        || (state_method && cause.starts_with("State already discarded"))
}

fn read_answer(method: &str, mut message: Value) -> Result<Value, Error> {
    if let Some(error) = message.get("error").filter(|error| !error.is_null()) {
        return Err(rejected(method, error));
    }

    match message.get_mut("result") {
        Some(result) => Ok(Value::take(result)),
        None => Err(Error::Shape(
            "the answer has neither result nor error".into(),
        )),
    }
}

fn parse_events(hash: &Hash, answer: Value) -> Result<Vec<u8>, Error> {
    match answer {
        Value::Null => Ok(vec![0x00]),
        Value::String(text) => hex::decode(text.trim_start_matches("0x")).map_err(|error| {
            Error::Shape(format!(
                "the runtime events of block {} are not hex: {error}",
                hex::encode(hash)
            ))
        }),
        other => Err(Error::Shape(format!(
            "the node gave no runtime events for block {}: {other}",
            hex::encode(hash)
        ))),
    }
}

/// The permanent error for a block the node no longer has.
fn missing_block(hash: &Hash) -> Error {
    Error::Gone {
        method: "chain_getBlock".to_owned(),
        code: None,
        message: format!("the node no longer has block {}", hex::encode(hash)),
    }
}

/// A JSON-RPC error from the node. A state or a block it pruned, or a block
/// that does not hash to the hash asked for, is gone for good, and keeps the
/// code the node sent, when it sent an integer code.
fn rejected(method: &str, error: &Value) -> Error {
    let code = error.get("code").and_then(Value::as_i64);
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map_or_else(|| error.to_string(), str::to_owned);

    if gone(method, code, &message) {
        return Error::Gone {
            method: method.to_owned(),
            code,
            message,
        };
    }

    Error::Rejected {
        method: method.to_owned(),
        code,
        message,
    }
}

impl Client {
    /// Connect to the node at a `ws://` or `wss://` URL.
    ///
    /// A `wss://` connection needs a rustls crypto provider. Installing the
    /// ring provider here is idempotent and lets callers outside the `oura`
    /// binary, whose `main` installs it globally, use TLS too.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let _ = rustls::crypto::ring::default_provider().install_default();

        let (socket, _) =
            tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(url))
                .await
                .map_err(|_| lost(format!("timed out connecting to {url}")))?
                .map_err(lost)?;

        Ok(Self {
            socket,
            next_id: 1,
            pending: HashSet::new(),
            answers: HashMap::new(),
            head: None,
            answer_timeout: ANSWER_TIMEOUT,
        })
    }

    /// Ask the node to announce each new head of its chain. The node starts
    /// with the head it has now.
    pub async fn subscribe_new_heads(&mut self) -> Result<(), Error> {
        self.call("chain_subscribeNewHeads", json!([])).await?;

        Ok(())
    }

    /// The newest head the node announced and the caller has not taken,
    /// waiting for one if there is none.
    pub async fn next_head(&mut self) -> Result<Header, Error> {
        loop {
            if let Some(head) = self.newest_head()? {
                return Ok(head);
            }

            let message = tokio::time::timeout(HEAD_TIMEOUT, self.receive())
                .await
                .map_err(|_| lost("the node announced no new head for too long"))??;

            self.note(&message)?;
        }
    }

    /// The newest head the node announced and the caller has not taken,
    /// without waiting: what the node has already sent is read first, so
    /// that a head still on its way does not hide a newer one behind it.
    pub fn newest_head(&mut self) -> Result<Option<Header>, Error> {
        while let Some(message) = self.receive().now_or_never().transpose()? {
            self.note(&message)?;
        }

        Ok(self.head.take())
    }

    /// The hash of the block at `height` on the node's chain, or `None` when
    /// the node has no block there yet.
    pub async fn block_hash(&mut self, height: u64) -> Result<Option<Hash>, Error> {
        let answer = self.call("chain_getBlockHash", json!([height])).await?;

        if answer.is_null() {
            return Ok(None);
        }

        hash(&answer).map(Some)
    }

    /// The block with the given hash.
    ///
    /// The header is verified: it must hash to `hash`. The extrinsics are
    /// trusted from the node; they are not checked against the header's
    /// extrinsics root.
    ///
    /// A missing block, a pruned block or one that hashes to another hash is
    /// permanently gone: asking the node again for the same hash cannot fix
    /// it.
    pub async fn block(&mut self, hash: &Hash) -> Result<Block, Error> {
        self.block_if_kept(hash)
            .await?
            .ok_or_else(|| missing_block(hash))
    }

    /// The block with the given hash, as [`Client::block`] gives it, or
    /// `None` when the node does not have it: a node that prunes keeps no
    /// block of a fork it left.
    ///
    /// A block whose header does not hash to `hash` is a permanent [`Error::Gone`]:
    /// the node cannot give the requested block, and asking again cannot
    /// change what its answer hashes to.
    pub async fn block_if_kept(&mut self, hash: &Hash) -> Result<Option<Block>, Error> {
        let answer = self.call("chain_getBlock", json!([hex_hash(hash)])).await?;

        if answer.is_null() {
            return Ok(None);
        }

        let block = Block::from_json(&answer)?;

        if block.hash() != *hash {
            return Err(Error::Gone {
                method: "chain_getBlock".to_owned(),
                code: None,
                message: format!(
                    "asked for block {}, got one that hashes to {}",
                    hex::encode(hash),
                    hex::encode(block.hash())
                ),
            });
        }

        Ok(Some(block))
    }

    /// The block with the given hash and its runtime events, fetched in
    /// parallel.
    pub async fn block_and_events(&mut self, hash: &Hash) -> Result<(Block, Vec<u8>), Error> {
        self.block_and_events_if_kept(hash)
            .await?
            .ok_or_else(|| missing_block(hash))
    }

    /// The block with the given hash and its runtime events, or `None` when
    /// the node does not have the block.
    pub async fn block_and_events_if_kept(
        &mut self,
        hash: &Hash,
    ) -> Result<Option<(Block, Vec<u8>)>, Error> {
        let block_request = self
            .start_call("chain_getBlock", json!([hex_hash(hash)]))
            .await?;
        let events_request = match self
            .start_call("state_getStorage", json!([EVENTS_KEY, hex_hash(hash)]))
            .await
        {
            Ok(request) => request,
            Err(error) => {
                self.pending.remove(&block_request.id);
                return Err(error);
            }
        };

        let block_answer = self.finish_call(block_request).await;
        let events_answer = self.finish_call(events_request).await;

        let block_answer = block_answer?;
        if block_answer.is_null() {
            return Ok(None);
        }
        let events_answer = events_answer?;

        let block = Block::from_json(&block_answer)?;
        if block.hash() != *hash {
            return Err(Error::Gone {
                method: "chain_getBlock".to_owned(),
                code: None,
                message: format!(
                    "asked for block {}, got one that hashes to {}",
                    hex::encode(hash),
                    hex::encode(block.hash())
                ),
            });
        }

        Ok(Some((block, parse_events(hash, events_answer)?)))
    }

    /// The block at `height` on the node's chain.
    ///
    /// Its header is verified as [`Client::block`] does, and must carry
    /// `height`. The hash is asked for again after the block is read, so a
    /// reorg between the two calls is reported as a retryable
    /// [`Error::Shape`] rather than returning another fork's block.
    pub async fn block_at(&mut self, height: u64) -> Result<Block, Error> {
        let hash = self
            .block_hash(height)
            .await?
            .ok_or_else(|| Error::Shape(format!("the node has no block at height {height}")))?;

        let block = self.block(&hash).await?;
        self.check_at_height(height, &hash, &block).await?;

        Ok(block)
    }

    /// Like [`Client::block_at`], fetching the block and its runtime events
    /// in parallel.
    pub async fn block_at_with_events(&mut self, height: u64) -> Result<(Block, Vec<u8>), Error> {
        let hash = self
            .block_hash(height)
            .await?
            .ok_or_else(|| Error::Shape(format!("the node has no block at height {height}")))?;

        let (block, events) = self.block_and_events(&hash).await?;
        self.check_at_height(height, &hash, &block).await?;

        Ok((block, events))
    }

    async fn check_at_height(
        &mut self,
        height: u64,
        hash: &Hash,
        block: &Block,
    ) -> Result<(), Error> {
        if block.header.number != height {
            return Err(Error::Shape(format!(
                "asked for the block at height {height}, got one at height {}",
                block.header.number
            )));
        }

        let current = self.block_hash(height).await?;

        if current.as_ref() != Some(hash) {
            let current = current.map_or_else(|| "no block".to_owned(), hex::encode);
            return Err(Error::Shape(format!(
                "the node's block at height {height} changed from {} to {current} while it was \
                 read",
                hex::encode(hash),
            )));
        }

        Ok(())
    }

    /// The header of the node's finalized chain head.
    pub async fn finalized_head(&mut self) -> Result<Header, Error> {
        let answer = self.call("chain_getFinalizedHead", json!([])).await?;
        let hash = hash(&answer)?;
        let answer = self
            .call("chain_getHeader", json!([hex_hash(&hash)]))
            .await?;

        Header::from_json(&answer)
    }

    /// The spec version of the runtime in the state of the block with the
    /// given hash: the runtime that builds that block's children.
    pub async fn runtime_version(&mut self, hash: &Hash) -> Result<u32, Error> {
        let answer = self
            .call("state_getRuntimeVersion", json!([hex_hash(hash)]))
            .await?;

        answer
            .get("specVersion")
            .and_then(Value::as_u64)
            .and_then(|version| u32::try_from(version).ok())
            .ok_or_else(|| {
                Error::Shape(format!(
                    "the runtime version of block {} has no spec version: {answer}",
                    hex::encode(hash)
                ))
            })
    }

    /// The runtime metadata in the state of the block with the given hash,
    /// as SCALE bytes.
    pub async fn metadata(&mut self, hash: &Hash) -> Result<Vec<u8>, Error> {
        let answer = self
            .call("state_getMetadata", json!([hex_hash(hash)]))
            .await?;

        let text = answer.as_str().ok_or_else(|| {
            Error::Shape(format!(
                "the node gave no metadata for block {}",
                hex::encode(hash)
            ))
        })?;

        hex::decode(text.trim_start_matches("0x"))
            .map_err(|error| Error::Shape(format!("the metadata is not hex: {error}")))
    }

    /// The runtime events of the block with the given hash: the value of
    /// `System.Events` in the state after the block, as SCALE bytes.
    ///
    /// A state that holds no value there recorded no events, as at the
    /// genesis block, and gives an empty list, `[0x00]`, which is what the
    /// runtime reads for it. A node that no longer has the block's state,
    /// such as one that prunes old state, rejects the request instead.
    pub async fn events(&mut self, hash: &Hash) -> Result<Vec<u8>, Error> {
        let answer = self
            .call("state_getStorage", json!([EVENTS_KEY, hex_hash(hash)]))
            .await?;

        parse_events(hash, answer)
    }

    /// The hashes of the blocks at `heights`, requested and answered
    /// concurrently.
    pub async fn hashes_at(&mut self, heights: &[u64]) -> Result<Vec<Option<Hash>>, Error> {
        let requests = heights
            .iter()
            .map(|height| ("chain_getBlockHash", json!([height])))
            .collect();
        let started = self.start_many(requests).await?;
        let answers = self.finish_many(started).await;

        answers
            .into_iter()
            .map(|answer| {
                let answer = answer?;
                if answer.is_null() {
                    Ok(None)
                } else {
                    hash(&answer).map(Some)
                }
            })
            .collect()
    }

    /// The runtime events of the blocks with `hashes`, requested
    /// concurrently.
    pub async fn events_for(&mut self, hashes: &[Hash]) -> Result<Vec<Vec<u8>>, Error> {
        let requests = hashes
            .iter()
            .map(|hash| ("state_getStorage", json!([EVENTS_KEY, hex_hash(hash)])))
            .collect();
        let started = self.start_many(requests).await?;
        let answers = self.finish_many(started).await;

        answers
            .into_iter()
            .zip(hashes)
            .map(|(answer, hash)| parse_events(hash, answer?))
            .collect()
    }

    /// The blocks with `hashes` and their runtime events, requested
    /// concurrently. A block the node does not have is `None`; its events
    /// answer is ignored.
    pub async fn blocks_and_events(
        &mut self,
        hashes: &[Hash],
    ) -> Result<Vec<Option<(Block, Vec<u8>)>>, Error> {
        let mut requests = Vec::with_capacity(hashes.len() * 2);
        for hash in hashes {
            let hex = hex_hash(hash);
            requests.push(("chain_getBlock", json!([hex.clone()])));
            requests.push(("state_getStorage", json!([EVENTS_KEY, hex])));
        }
        let started = self.start_many(requests).await?;
        let answers = self.finish_many(started).await;

        let mut answers = answers.into_iter();
        let mut blocks = Vec::with_capacity(hashes.len());
        for hash in hashes {
            let block_answer = answers.next().expect("one block answer per hash")?;
            let events_answer = answers.next().expect("one events answer per hash");
            if block_answer.is_null() {
                blocks.push(None);
                continue;
            }

            let block = Block::from_json(&block_answer)?;
            if block.hash() != *hash {
                return Err(Error::Gone {
                    method: "chain_getBlock".to_owned(),
                    code: None,
                    message: format!(
                        "asked for block {}, got one that hashes to {}",
                        hex::encode(hash),
                        hex::encode(block.hash())
                    ),
                });
            }

            blocks.push(Some((block, parse_events(hash, events_answer?)?)));
        }

        Ok(blocks)
    }

    async fn start_many(&mut self, requests: Vec<(&str, Value)>) -> Result<Vec<Request>, Error> {
        let mut started = Vec::with_capacity(requests.len());
        for (method, params) in requests {
            match self.start_call(method, params).await {
                Ok(request) => started.push(request),
                Err(error) => {
                    for request in &started {
                        self.pending.remove(&request.id);
                    }
                    return Err(error);
                }
            }
        }

        Ok(started)
    }

    async fn finish_many(&mut self, requests: Vec<Request>) -> Vec<Result<Value, Error>> {
        let mut answers = Vec::with_capacity(requests.len());
        for request in requests {
            answers.push(self.finish_call(request).await);
        }
        answers
    }

    /// The spec version of the runtime that built the block with `header`:
    /// as the header says, or else as the node says for the state the block
    /// was built on.
    pub async fn block_runtime_version(&mut self, header: &Header) -> Result<u32, Error> {
        match header.runtime_version() {
            Some(version) => Ok(version),
            None => self.runtime_version(&header.built_on()).await,
        }
    }

    /// The metadata of runtime `version`, which built the block with
    /// `header`. It is read from the state the block was built on, after
    /// checking that this state holds that version.
    pub async fn block_metadata(
        &mut self,
        header: &Header,
        version: u32,
    ) -> Result<Vec<u8>, Error> {
        let state = header.built_on();
        let held = self.runtime_version(&state).await?;

        if held != version {
            return Err(Error::Shape(format!(
                "{} was built by runtime version {version}, but the state it was built on holds \
                 version {held}",
                header.block_ref()
            )));
        }

        self.metadata(&state).await
    }

    /// Send one request and wait for its answer.
    async fn call(&mut self, method: &str, params: Value) -> Result<Value, Error> {
        let request = self.start_call(method, params).await?;
        self.finish_call(request).await
    }

    async fn start_call(&mut self, method: &str, params: Value) -> Result<Request, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let timeout = self.answer_timeout;

        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.pending.insert(id);

        if let Err(error) = tokio::time::timeout(
            timeout,
            self.socket.send(Message::text(request.to_string())),
        )
        .await
        .map_err(|_| lost(format!("the node took too long to receive `{method}`")))
        .and_then(|sent| sent.map_err(lost))
        {
            self.pending.remove(&id);
            return Err(error);
        }

        Ok(Request {
            id,
            method: method.to_owned(),
            started: Instant::now(),
        })
    }

    async fn finish_call(&mut self, request: Request) -> Result<Value, Error> {
        let remaining = self
            .answer_timeout
            .saturating_sub(request.started.elapsed());
        let result = tokio::time::timeout(remaining, self.answer(request.id, &request.method))
            .await
            .map_err(|_| {
                lost(format!(
                    "the node took too long to answer `{}`",
                    request.method
                ))
            })
            .and_then(|answer| answer);

        self.pending.remove(&request.id);
        if result.is_err() {
            self.answers.remove(&request.id);
        }

        result
    }

    async fn answer(&mut self, id: u64, method: &str) -> Result<Value, Error> {
        if let Some(message) = self.answers.remove(&id) {
            return read_answer(method, message);
        }

        loop {
            let message = self.receive().await?;

            if message.get("method").is_some() {
                self.note(&message)?;
                continue;
            }

            // An error answer may carry a null or absent id, as JSON-RPC 2.0
            // sends for parse and invalid-request errors. Skip another numeric
            // id, unless it belongs to a request still pending.
            if let Some(Value::Number(other)) = message.get("id") {
                if other.as_u64() != Some(id) {
                    if let Some(other) = other.as_u64() {
                        if self.pending.contains(&other) {
                            self.answers.insert(other, message);
                        }
                    }
                    continue;
                }
            }

            return read_answer(method, message);
        }
    }

    /// Keep a new head the node announced, in place of any older one not
    /// taken. Other notifications are not ours.
    fn note(&mut self, message: &Value) -> Result<(), Error> {
        if message.get("method").and_then(Value::as_str) != Some(NEW_HEAD) {
            return Ok(());
        }

        let header = message
            .pointer("/params/result")
            .ok_or_else(|| Error::Shape("a new head without a header".into()))?;

        self.head = Some(Header::from_json(header)?);

        Ok(())
    }

    /// The next JSON message from the node.
    async fn receive(&mut self) -> Result<Value, Error> {
        loop {
            let frame = match self.socket.next().await {
                Some(Ok(frame)) => frame,
                Some(Err(error)) => return Err(lost(error)),
                None => return Err(lost("the node closed the connection")),
            };

            match frame {
                Message::Text(text) => {
                    return serde_json::from_str(&text)
                        .map_err(|error| Error::Shape(format!("unreadable message: {error}")));
                }
                Message::Close(_) => return Err(lost("the node closed the connection")),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::midnight::parse_hash;
    use crate::midnight::tests::{result_answer, scripted_server};
    use std::sync::{Arc, Mutex};

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    const HEIGHT: u64 = 3379902;
    const VERSION: u32 = 2001100;

    fn fixture() -> Value {
        let blocks: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/midnight/preprod_blocks.json")).unwrap();

        blocks
            .into_iter()
            .find(|block| block["height"] == HEIGHT)
            .unwrap()
    }

    fn metadata_bytes() -> Vec<u8> {
        let hex = include_str!("../../tests/midnight/preprod_metadata.hex");

        hex::decode(hex.trim().trim_start_matches("0x")).unwrap()
    }

    fn events_bytes(fixture: &Value) -> Vec<u8> {
        hex::decode(fixture["events"].as_str().unwrap().trim_start_matches("0x")).unwrap()
    }

    #[test]
    fn the_client_answers_and_keeps_the_newest_head() {
        let fixture = fixture();
        let hash = parse_hash(fixture["hash"].as_str().unwrap()).unwrap();
        let metadata = metadata_bytes();
        let events = events_bytes(&fixture);

        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let header = fixture["chain_getBlock"]["block"]["header"].clone();

                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let id = request["id"].clone();
                    let method = request["method"].as_str().unwrap();

                    let result = match method {
                        "chain_subscribeNewHeads" => json!("subscription-1"),
                        "chain_getBlockHash" => fixture["hash"].clone(),
                        "chain_getBlock" => fixture["chain_getBlock"].clone(),
                        "state_getRuntimeVersion" => json!({ "specVersion": VERSION }),
                        "state_getMetadata" => {
                            json!(format!("0x{}", hex::encode(metadata_bytes())))
                        }
                        "state_getStorage" => fixture["events"].clone(),
                        other => panic!("unexpected method {other}"),
                    };

                    let answer = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                    socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .unwrap();

                    if method == "chain_subscribeNewHeads" {
                        let note = json!({
                            "jsonrpc": "2.0",
                            "method": NEW_HEAD,
                            "params": { "result": header },
                        });
                        socket.send(Message::text(note.to_string())).await.unwrap();
                    }
                }
            });

            let mut client = Client::connect(&format!("ws://{address}")).await.unwrap();
            client.subscribe_new_heads().await.unwrap();

            let head = client.next_head().await.unwrap();
            assert_eq!(head.number, HEIGHT);

            assert_eq!(client.block_hash(HEIGHT).await.unwrap(), Some(hash));

            let block = client.block(&hash).await.unwrap();
            assert_eq!(block.hash(), hash);

            assert_eq!(client.block_at(HEIGHT).await.unwrap().hash(), hash);

            assert_eq!(client.runtime_version(&hash).await.unwrap(), VERSION);
            assert_eq!(client.metadata(&hash).await.unwrap(), metadata);
            assert_eq!(client.events(&hash).await.unwrap(), events);

            drop(client);
            server.abort();
        });
    }
    #[test]
    fn a_pruned_state_is_gone_for_good() {
        let error = rejected(
            "state_getStorage",
            &json!({
                "code": -32000,
                "message": "Client error: State already discarded for BlockId::Hash(0xab)"
            }),
        );

        assert!(
            matches!(
                error,
                Error::Gone {
                    code: Some(-32000),
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(error.is_permanent());
    }

    #[test]
    fn a_pruned_block_is_gone_and_keeps_the_node_code() {
        let error = rejected(
            "chain_getBlock",
            &json!({
                "code": -32000,
                "message": "Client error: UnknownBlock: Header was not found in the database: 0xab"
            }),
        );

        assert!(
            matches!(
                error,
                Error::Gone {
                    code: Some(-32000),
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(error.is_permanent());
    }

    #[test]
    fn transient_errors_and_availability_text_are_not_permanent() {
        for (method, message) in [
            ("state_getStorage", "service temporarily not available"),
            (
                "state_getStorage",
                "Client error: service temporarily not available",
            ),
            ("chain_getBlock", "Client error: the node is busy"),
            ("state_getStorage", "the state has been pruned"),
            ("state_getStorage", "the state was discarded earlier"),
        ] {
            let error = rejected(method, &json!({ "code": -32000, "message": message }));

            assert!(
                matches!(
                    error,
                    Error::Rejected {
                        code: Some(-32000),
                        ..
                    }
                ),
                "{method} {message}: {error:?}"
            );
            assert!(!error.is_permanent(), "{method} {message}");
        }
    }

    #[test]
    fn a_missing_or_non_integer_code_is_kept_none_not_zero() {
        for error in [
            json!({ "message": "Client error: State already discarded" }),
            json!({ "code": "-32000", "message": "Client error: State already discarded" }),
            json!({ "code": null, "message": "the node is busy" }),
        ] {
            let error = rejected("state_getStorage", &error);

            assert!(
                matches!(error, Error::Rejected { code: None, .. }),
                "{error:?}"
            );
            assert!(!error.to_string().contains("with code 0"), "{error}");
            assert!(!error.to_string().contains("code 0"), "{error}");
            assert!(!error.is_permanent());
        }
    }

    #[test]
    fn an_unknown_method_is_permanent() {
        let error = rejected(
            "state_getStorage",
            &json!({ "code": -32601, "message": "Method not found" }),
        );

        assert!(matches!(
            error,
            Error::Rejected {
                code: Some(-32601),
                ..
            }
        ));
        assert!(error.is_permanent());
    }

    #[test]
    fn parse_and_invalid_request_errors_are_permanent() {
        for code in [-32700, -32600] {
            let error = rejected(
                "chain_getBlock",
                &json!({ "code": code, "message": "bad request" }),
            );

            assert!(
                matches!(
                    error,
                    Error::Rejected {
                        code: Some(found),
                        ..
                    } if found == code
                ),
                "{error:?}"
            );
            assert!(error.is_permanent());
        }
    }

    #[test]
    fn another_server_error_may_be_asked_again() {
        let error = rejected(
            "chain_getBlock",
            &json!({ "code": -32000, "message": "Client error: the node is busy" }),
        );

        assert!(matches!(
            error,
            Error::Rejected {
                code: Some(-32000),
                ..
            }
        ));
        assert!(!error.is_permanent());
    }

    #[test]
    fn a_missing_block_is_none_when_kept_and_gone_when_required() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let server = scripted_server(|request| vec![result_answer(request, Value::Null)]).await;
            let mut client = Client::connect(&server.url).await.unwrap();
            let hash = [0xab; 32];

            assert_eq!(client.block_if_kept(&hash).await.unwrap(), None);

            let error = client.block(&hash).await.unwrap_err();
            match &error {
                Error::Gone {
                    method,
                    code: None,
                    message,
                } => {
                    assert_eq!(method, "chain_getBlock");
                    assert!(
                        message.contains("the node no longer has block"),
                        "{message}"
                    );
                    assert!(message.contains(&hex::encode(hash)), "{message}");
                }
                other => panic!("expected Gone, got {other:?}"),
            }
            assert!(error.is_permanent());
            assert_eq!(server.count("chain_getBlock"), 2);
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn a_block_with_another_hash_is_permanently_gone() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let fixture = fixture();
            let block_result = fixture["chain_getBlock"].clone();
            let server =
                scripted_server(move |request| vec![result_answer(request, block_result.clone())])
                    .await;
            let mut client = Client::connect(&server.url).await.unwrap();
            let asked = [0xab; 32];

            let error = client.block_if_kept(&asked).await.unwrap_err();
            match &error {
                Error::Gone {
                    method,
                    code: None,
                    message,
                } => {
                    assert_eq!(method, "chain_getBlock");
                    assert!(message.contains("asked for block"), "{message}");
                    assert!(message.contains("hashes to"), "{message}");
                    assert!(message.contains(&hex::encode(asked)), "{message}");
                }
                other => panic!("expected Gone, got {other:?}"),
            }
            assert!(error.is_permanent());
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn block_at_checks_the_height_and_rechecks_the_hash() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let fixture = fixture();
            let hash = fixture["hash"].clone();
            let block_result = fixture["chain_getBlock"].clone();

            // The node has no block at the height yet.
            let server = scripted_server(|request| {
                vec![result_answer(request, Value::Null)]
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();
            let error = client.block_at(HEIGHT).await.unwrap_err();
            assert!(
                matches!(&error, Error::Shape(message) if message.contains("no block at height")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            drop(client);
            server.abort();

            // The node returns a block of another height.
            let hash_for_height = hash.clone();
            let block_for_height = block_result.clone();
            let server = scripted_server(move |request| match request["method"].as_str() {
                Some("chain_getBlockHash") => vec![result_answer(request, hash_for_height.clone())],
                Some("chain_getBlock") => vec![result_answer(request, block_for_height.clone())],
                other => panic!("unexpected method {other:?}"),
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();
            let error = client.block_at(HEIGHT + 1).await.unwrap_err();
            assert!(
                matches!(&error, Error::Shape(message) if message.contains("asked for the block at height")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            drop(client);
            server.abort();

            // A reorg between asking for the hash and reading the block is
            // caught by asking for the hash again.
            let mut hash_asks = 0;
            let block_for_hash = block_result.clone();
            let server = scripted_server(move |request| match request["method"].as_str() {
                Some("chain_getBlockHash") => {
                    hash_asks += 1;
                    let result = if hash_asks == 1 {
                        hash.clone()
                    } else {
                        json!(format!("0x{}", "cd".repeat(32)))
                    };
                    vec![result_answer(request, result)]
                }
                Some("chain_getBlock") => vec![result_answer(request, block_for_hash.clone())],
                other => panic!("unexpected method {other:?}"),
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();
            let error = client.block_at(HEIGHT).await.unwrap_err();
            assert!(
                matches!(&error, Error::Shape(message) if message.contains("changed from")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            assert_eq!(server.count("chain_getBlockHash"), 2);
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn errors_with_a_null_or_absent_id_are_read() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            for (id, code) in [(Some(Value::Null), -32700), (None, -32600)] {
                let server = scripted_server(move |_| {
                    let mut answer = json!({
                        "jsonrpc": "2.0",
                        "error": { "code": code, "message": "bad request" },
                    });
                    if let Some(id) = &id {
                        answer["id"] = id.clone();
                    }
                    vec![answer]
                })
                .await;
                let mut client = Client::connect(&server.url).await.unwrap();

                let error = client.block_hash(HEIGHT).await.unwrap_err();
                assert!(
                    matches!(error, Error::Rejected { code: Some(found), .. } if found == code),
                    "{error:?}"
                );
                assert!(error.is_permanent());
                drop(client);
                server.abort();
            }
        });
    }

    #[test]
    fn unrelated_numeric_id_messages_are_skipped() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let fixture = fixture();
            let expected = fixture["hash"].clone();
            let result = expected.clone();
            let server = scripted_server(move |request| {
                vec![
                    json!({ "jsonrpc": "2.0", "id": 999, "result": null }),
                    json!({
                        "jsonrpc": "2.0",
                        "id": 999,
                        "error": { "code": -32000, "message": "another request" },
                    }),
                    result_answer(request, result.clone()),
                ]
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();

            let hash = client.block_hash(HEIGHT).await.unwrap();
            assert_eq!(hash, Some(parse_hash(expected.as_str().unwrap()).unwrap()));
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn block_and_events_match_answers_returned_out_of_order() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let fixture = fixture();
            let hash = parse_hash(fixture["hash"].as_str().unwrap()).unwrap();
            let block_result = fixture["chain_getBlock"].clone();
            let events_result = fixture["events"].clone();
            let first_block_request = Arc::new(Mutex::new(None::<Value>));
            let stored = Arc::clone(&first_block_request);

            let server = scripted_server(move |request| match request["method"].as_str() {
                Some("chain_getBlock") => {
                    *stored.lock().unwrap() = Some(request.clone());
                    vec![]
                }
                Some("state_getStorage") => {
                    let block_request = stored
                        .lock()
                        .unwrap()
                        .take()
                        .expect("the block request first");
                    vec![
                        result_answer(request, events_result.clone()),
                        result_answer(&block_request, block_result.clone()),
                    ]
                }
                other => panic!("unexpected method {other:?}"),
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();

            let (block, events) = client.block_and_events(&hash).await.unwrap();
            assert_eq!(block.hash(), hash);
            assert_eq!(events, events_bytes(&fixture));
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn an_answer_with_neither_result_nor_error_is_a_shape_error() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let server = scripted_server(|request| {
                vec![json!({ "jsonrpc": "2.0", "id": request["id"].clone() })]
            })
            .await;
            let mut client = Client::connect(&server.url).await.unwrap();

            let error = client.block_hash(HEIGHT).await.unwrap_err();
            assert!(
                matches!(&error, Error::Shape(message) if message.contains("neither result nor error")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn a_peer_that_never_answers_times_out() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let server = scripted_server(|_| vec![]).await;
            let mut client = Client::connect(&server.url).await.unwrap();
            client.answer_timeout = Duration::from_millis(100);

            let error = client.block_hash(HEIGHT).await.unwrap_err();
            assert!(
                matches!(&error, Error::Connection(reason) if reason.contains("took too long to answer")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn a_non_reading_peer_times_out_while_sending() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let _socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                std::future::pending::<()>().await;
            });

            let mut client = Client::connect(&format!("ws://{address}")).await.unwrap();
            client.answer_timeout = Duration::from_millis(100);

            // A payload larger than the socket buffers makes the send wait
            // for a peer that never reads.
            let params = json!(["x".repeat(16 * 1024 * 1024)]);
            let error = client.call("chain_getBlockHash", params).await.unwrap_err();
            assert!(
                matches!(&error, Error::Connection(reason) if reason.contains("took too long to receive")),
                "{error:?}"
            );
            assert!(!error.is_permanent());
            drop(client);
            server.abort();
        });
    }

    #[test]
    fn tls_connect_installs_a_crypto_provider() {
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                drop(stream);
            });

            let error = Client::connect(&format!("wss://{address}"))
                .await
                .err()
                .expect("the connection must fail");
            assert!(matches!(error, Error::Connection(_)), "{error:?}");
            server.await.unwrap();
        });
    }
}
