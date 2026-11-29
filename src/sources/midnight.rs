//! The sources that read a Midnight chain.

use serde::Deserialize;

use crate::framework::*;

use super::{json_rpc, Bootstrapper};

/// A Midnight source, named by `type` in `[source]` when `[chain]` names
/// Midnight.
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Config {
    JsonRpc(json_rpc::Config),
}

impl Config {
    /// The source's name, as written in the `type` key of `[source]`.
    pub fn name(&self) -> &'static str {
        match self {
            Config::JsonRpc(_) => "JsonRpc",
        }
    }

    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        match self {
            Config::JsonRpc(c) => Ok(Bootstrapper::JsonRpc(c.bootstrapper(ctx)?)),
        }
    }
}
