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

use std::time::Duration;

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
    /// The newest head announced by the node and not yet taken.
    head: Option<Header>,
}

fn lost(reason: impl std::fmt::Display) -> Error {
    Error::Connection(reason.to_string())
}

/// A JSON-RPC error from the node. A state or a block it pruned is gone for
/// good, whatever its code: Substrate reports it as a server error whose
/// message says so.
fn rejected(method: &str, error: &Value) -> Error {
    let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map_or_else(|| error.to_string(), str::to_owned);

    let gone = message.contains("not available")
        || message.contains("discarded")
        || message.contains("pruned");

    if gone {
        return Error::Gone {
            method: method.to_owned(),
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
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let (socket, _) =
            tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(url))
                .await
                .map_err(|_| lost(format!("timed out connecting to {url}")))?
                .map_err(lost)?;

        Ok(Self {
            socket,
            next_id: 1,
            head: None,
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
    pub async fn block(&mut self, hash: &Hash) -> Result<Block, Error> {
        self.block_if_kept(hash)
            .await?
            .ok_or_else(|| Error::Shape(format!("the node has no block {}", hex::encode(hash))))
    }

    /// The block with the given hash, as [`Client::block`] gives it, or
    /// `None` when the node does not have it: a node that prunes keeps no
    /// block of a fork it left.
    pub async fn block_if_kept(&mut self, hash: &Hash) -> Result<Option<Block>, Error> {
        let answer = self.call("chain_getBlock", json!([hex_hash(hash)])).await?;

        if answer.is_null() {
            return Ok(None);
        }

        let block = Block::from_json(&answer)?;

        if block.hash() != *hash {
            return Err(Error::Shape(format!(
                "asked for block {}, got one that hashes to {}",
                hex::encode(hash),
                hex::encode(block.hash())
            )));
        }

        Ok(Some(block))
    }

    /// The block at `height` on the node's chain.
    ///
    /// Its header is verified as [`Client::block`] does, and must carry
    /// `height`.
    pub async fn block_at(&mut self, height: u64) -> Result<Block, Error> {
        let hash = self
            .block_hash(height)
            .await?
            .ok_or_else(|| Error::Shape(format!("the node has no block at height {height}")))?;

        let block = self.block(&hash).await?;

        if block.header.number != height {
            return Err(Error::Shape(format!(
                "asked for the block at height {height}, got one at height {}",
                block.header.number
            )));
        }

        Ok(block)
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
        let id = self.next_id;
        self.next_id += 1;

        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });

        self.socket
            .send(Message::text(request.to_string()))
            .await
            .map_err(lost)?;

        tokio::time::timeout(ANSWER_TIMEOUT, self.answer(id, method))
            .await
            .map_err(|_| lost(format!("the node took too long to answer `{method}`")))?
    }

    async fn answer(&mut self, id: u64, method: &str) -> Result<Value, Error> {
        loop {
            let mut message = self.receive().await?;

            if message.get("method").is_some() {
                self.note(&message)?;
                continue;
            }

            if message.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }

            if let Some(error) = message.get("error") {
                return Err(rejected(method, error));
            }

            return Ok(message
                .get_mut("result")
                .map(Value::take)
                .unwrap_or_default());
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

        assert!(matches!(error, Error::Gone { .. }), "{error:?}");
        assert!(error.is_permanent());
    }

    #[test]
    fn an_unknown_method_is_permanent() {
        let error = rejected(
            "state_getStorage",
            &json!({ "code": -32601, "message": "Method not found" }),
        );

        assert!(matches!(error, Error::Rejected { code: -32601, .. }));
        assert!(error.is_permanent());
    }

    #[test]
    fn another_server_error_may_be_asked_again() {
        let error = rejected(
            "chain_getBlock",
            &json!({ "code": -32000, "message": "Client error: the node is busy" }),
        );

        assert!(!error.is_permanent());
    }
}
