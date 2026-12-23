//! Reads Midnight blocks with the runtime metadata that built them.
//!
//! This is the chain-specific core, not the pipeline. It knows the shape of a
//! block, how to read its extrinsics and runtime events with the runtime
//! metadata, and nothing about Oura's stages or records.
//!
//! The items re-exported here are the public library interface that the
//! Midnight source layer builds on, including the node client, trail and
//! network check.

mod block;
mod metadata;
mod network;
mod rpc;
mod trail;

pub use block::{parse_hash, Block, BlockRef, Hash, Header};
pub use metadata::{Call, Event, Extrinsic, Metadata, Phase};
pub use network::{Network, WrongNetwork};
pub use rpc::Client;
pub use trail::{
    find_start, rejoin, Found, Place, Rejoin, RejoinError, StartOnNode, Step, TooDeep, Trail,
};

#[derive(Debug)]
pub enum Error {
    Connection(String),

    Rejected {
        method: String,
        /// The code the node sent, or `None` when its answer had no integer
        /// code.
        code: Option<i64>,
        message: String,
    },

    /// The node cannot give what the call asked for, as for a state or a
    /// block it pruned or a block that does not match the hash asked for, and
    /// asking again cannot help.
    Gone {
        method: String,
        /// The JSON-RPC code the node sent, when it sent one.
        code: Option<i64>,
        message: String,
    },

    Shape(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Connection(reason) => write!(f, "connection to the node failed: {reason}"),
            Error::Rejected {
                method,
                code: Some(code),
                message,
            } => write!(
                f,
                "the node rejected `{method}` with code {code}: {message}"
            ),
            Error::Rejected {
                method,
                code: None,
                message,
            } => write!(f, "the node rejected `{method}`: {message}"),
            Error::Gone {
                method,
                code: Some(code),
                message,
            } => write!(
                f,
                "the node no longer has what `{method}` asked for (code {code}): {message}"
            ),
            Error::Gone {
                method,
                code: None,
                message,
            } => write!(
                f,
                "the node no longer has what `{method}` asked for: {message}"
            ),
            Error::Shape(message) => write!(f, "unexpected answer from the node: {message}"),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// Whether asking the node again cannot help. The JSON-RPC codes for a
    /// request it cannot parse, does not accept, or has no method for say the
    /// source and the node disagree about the call, which a retry does not
    /// change; every other answer, such as a block it cannot serve yet, may.
    pub fn is_permanent(&self) -> bool {
        match self {
            Error::Rejected {
                code: Some(code), ..
            } => matches!(*code, -32700 | -32600 | -32601 | -32602),
            Error::Gone { .. } => true,
            _ => false,
        }
    }
}

/// Bytes that cannot be read as what they should be: a block, an extrinsic or
/// the runtime metadata.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub String);

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;

    /// The entries of a block fixture file under `tests/midnight`.
    pub(super) fn fixture_file(name: &str) -> Vec<serde_json::Value> {
        let text = match name {
            "preprod_blocks.json" => include_str!("../../tests/midnight/preprod_blocks.json"),
            "mainnet_blocks.json" => include_str!("../../tests/midnight/mainnet_blocks.json"),
            "preview_blocks.json" => include_str!("../../tests/midnight/preview_blocks.json"),
            "devnet_blocks.json" => include_str!("../../tests/midnight/devnet_blocks.json"),
            other => panic!("unknown fixture file {other}"),
        };

        serde_json::from_str(text).unwrap()
    }

    /// The fixture entry of `name` at `height`.
    pub(super) fn fixture_from(name: &str, height: u64) -> serde_json::Value {
        fixture_file(name)
            .into_iter()
            .find(|block| block["height"] == height)
            .unwrap()
    }

    /// The fixture entry of the preprod block at `height`.
    pub(super) fn fixture(height: u64) -> serde_json::Value {
        fixture_from("preprod_blocks.json", height)
    }

    /// The hash of the fixture block at `height`.
    pub(super) fn fixture_hash(height: u64) -> Hash {
        parse_hash(fixture(height)["hash"].as_str().unwrap()).unwrap()
    }

    /// A JSON-RPC answer with `result` for `request`.
    pub(super) fn result_answer(request: &Value, result: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": request["id"].clone(), "result": result })
    }

    /// A one-connection WebSocket server that records each request and sends
    /// back every frame `handler` returns for it. A handler that returns no
    /// frame leaves the request unanswered.
    pub(super) struct ScriptedServer {
        pub(super) url: String,
        pub(super) requests: Arc<Mutex<Vec<Value>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl ScriptedServer {
        pub(super) fn requests(&self) -> Vec<Value> {
            self.requests.lock().unwrap().clone()
        }

        pub(super) fn count(&self, method: &str) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == method)
                .count()
        }

        pub(super) fn abort(&self) {
            self.task.abort();
        }
    }

    pub(super) async fn scripted_server<F>(mut handler: F) -> ScriptedServer
    where
        F: FnMut(&Value) -> Vec<Value> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);

        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();

            while let Some(Ok(Message::Text(text))) = socket.next().await {
                let request: Value = serde_json::from_str(&text).unwrap();
                recorded.lock().unwrap().push(request.clone());

                for answer in handler(&request) {
                    if socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });

        ScriptedServer {
            url: format!("ws://{address}"),
            requests,
            task,
        }
    }

    #[test]
    fn a_connection_error_says_what_failed() {
        let error = Error::Connection("the socket closed".into());

        assert_eq!(
            error.to_string(),
            "connection to the node failed: the socket closed"
        );
    }

    #[test]
    fn only_a_request_the_node_cannot_accept_is_permanent() {
        let rejected = |code| Error::Rejected {
            method: "chain_getBlock".into(),
            code: Some(code),
            message: String::new(),
        };

        // Parse error, invalid request, no such method, invalid params.
        for code in [-32700, -32600, -32601, -32602] {
            assert!(rejected(code).is_permanent(), "{code}");
        }

        // A server error, such as a state the node has pruned: the answer may
        // change, so the source asks again.
        assert!(!rejected(-32000).is_permanent());
        assert!(!rejected(-32603).is_permanent());

        assert!(!Error::Rejected {
            method: "chain_getBlock".into(),
            code: None,
            message: String::new(),
        }
        .is_permanent());

        assert!(Error::Gone {
            method: "state_getStorage".into(),
            code: Some(-32000),
            message: "State already discarded".into(),
        }
        .is_permanent());

        assert!(!Error::Connection("closed".into()).is_permanent());
        assert!(!Error::Shape("odd answer".into()).is_permanent());
    }

    #[test]
    fn a_rejection_names_the_method_and_what_the_node_said() {
        let error = Error::Rejected {
            method: "state_getStorage".into(),
            code: Some(-32000),
            message: "the state has been pruned".into(),
        };

        assert_eq!(
            error.to_string(),
            "the node rejected `state_getStorage` with code -32000: the state has been pruned"
        );
    }

    #[test]
    fn a_rejection_without_a_code_does_not_fabricate_one() {
        let error = Error::Rejected {
            method: "state_getStorage".into(),
            code: None,
            message: "the node is busy".into(),
        };

        assert_eq!(
            error.to_string(),
            "the node rejected `state_getStorage`: the node is busy"
        );
    }

    #[test]
    fn a_gone_error_keeps_the_node_code_when_it_sent_one() {
        let error = Error::Gone {
            method: "state_getStorage".into(),
            code: Some(-32000),
            message: "State already discarded".into(),
        };

        assert_eq!(
            error.to_string(),
            "the node no longer has what `state_getStorage` asked for (code -32000): State \
             already discarded"
        );
    }
}
