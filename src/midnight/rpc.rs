//! A JSON-RPC client for a Midnight node, over one WebSocket.
//!
//! Requests and the new-head subscription share the connection. There is one
//! caller, which sends a request and waits for its answer, so the client
//! needs no background task: notifications that arrive while it waits for an
//! answer are kept until the caller asks for the next head.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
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

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Client {
    socket: Socket,
    next_id: u64,
    /// New heads announced by the node and not yet taken, oldest first.
    heads: VecDeque<Header>,
}

fn lost(reason: impl std::fmt::Display) -> Error {
    Error::Connection(reason.to_string())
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
            heads: VecDeque::new(),
        })
    }

    /// Ask the node to announce each new head of its chain. The node starts
    /// with the head it has now.
    pub async fn subscribe_new_heads(&mut self) -> Result<(), Error> {
        self.call("chain_subscribeNewHeads", json!([])).await?;

        Ok(())
    }

    /// The next head the node announced, waiting for one if there is none.
    pub async fn next_head(&mut self) -> Result<Header, Error> {
        loop {
            if let Some(head) = self.heads.pop_front() {
                return Ok(head);
            }

            let message = tokio::time::timeout(HEAD_TIMEOUT, self.receive())
                .await
                .map_err(|_| lost("the node announced no new head for too long"))??;

            self.note(&message)?;
        }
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
        let answer = self.call("chain_getBlock", json!([hex_hash(hash)])).await?;

        if answer.is_null() {
            return Err(Error::Shape(format!(
                "the node has no block {}",
                hex::encode(hash)
            )));
        }

        let block = Block::from_json(&answer)?;

        if block.hash() != *hash {
            return Err(Error::Shape(format!(
                "asked for block {}, got one that hashes to {}",
                hex::encode(hash),
                hex::encode(block.hash())
            )));
        }

        Ok(block)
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
                return Err(Error::Rejected {
                    method: method.to_owned(),
                    message: error
                        .get("message")
                        .and_then(Value::as_str)
                        .map_or_else(|| error.to_string(), str::to_owned),
                });
            }

            return Ok(message
                .get_mut("result")
                .map(Value::take)
                .unwrap_or_default());
        }
    }

    /// Keep a new head the node announced. Other notifications are not ours.
    fn note(&mut self, message: &Value) -> Result<(), Error> {
        if message.get("method").and_then(Value::as_str) != Some(NEW_HEAD) {
            return Ok(());
        }

        let header = message
            .pointer("/params/result")
            .ok_or_else(|| Error::Shape("a new head without a header".into()))?;

        self.heads.push_back(Header::from_json(header)?);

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
