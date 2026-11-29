//! The filters a Midnight pipeline can name: the filters that read records
//! of any chain, and Midnight's own.

use serde::Deserialize;

use crate::framework::*;

use super::{into_json, noop, rollback_buffer, work_stats, Bootstrapper};

#[cfg(feature = "wasm")]
use super::wasm_plugin;

pub mod parse_block;
pub mod parse_transaction;
pub mod split_block;

/// One of Midnight's own filters.
pub enum Config {
    ParseBlock(parse_block::Config),
    SplitBlock(split_block::Config),
    ParseTransaction(parse_transaction::Config),
}

impl Config {
    /// The filter's name, as written in the `type` key of `[[filters]]`.
    pub fn name(&self) -> &'static str {
        match self {
            Config::ParseBlock(_) => "ParseBlock",
            Config::SplitBlock(_) => "SplitBlock",
            Config::ParseTransaction(_) => "ParseTransaction",
        }
    }

    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        match self {
            Config::ParseBlock(c) => Ok(Bootstrapper::ParseBlock(c.bootstrapper(ctx)?)),
            Config::SplitBlock(c) => Ok(Bootstrapper::MidnightSplitBlock(c.bootstrapper(ctx)?)),
            Config::ParseTransaction(c) => Ok(Bootstrapper::ParseTransaction(c.bootstrapper(ctx)?)),
        }
    }
}

/// A filter, named by `type` in `[[filters]]` when `[chain]` names Midnight:
/// one of the filters that read records of any chain, or one of Midnight's
/// own.
///
/// Serde reads only the names an enum lists, so each filter that reads any
/// chain is listed here as well as in [`super::Config`].
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Listed {
    Noop(noop::Config),
    IntoJson(into_json::Config),
    RollbackBuffer(rollback_buffer::Config),
    WorkStats(work_stats::Config),

    #[cfg(feature = "wasm")]
    WasmPlugin(wasm_plugin::Config),

    ParseBlock(parse_block::Config),
    SplitBlock(split_block::Config),
    ParseTransaction(parse_transaction::Config),
}

impl From<Listed> for super::Config {
    fn from(value: Listed) -> Self {
        use super::Config as Any;

        match value {
            Listed::Noop(c) => Any::Noop(c),
            Listed::IntoJson(c) => Any::IntoJson(c),
            Listed::RollbackBuffer(c) => Any::RollbackBuffer(c),
            Listed::WorkStats(c) => Any::WorkStats(c),

            #[cfg(feature = "wasm")]
            Listed::WasmPlugin(c) => Any::WasmPlugin(c),

            Listed::ParseBlock(c) => Any::Midnight(Config::ParseBlock(c)),
            Listed::SplitBlock(c) => Any::Midnight(Config::SplitBlock(c)),
            Listed::ParseTransaction(c) => Any::Midnight(Config::ParseTransaction(c)),
        }
    }
}
