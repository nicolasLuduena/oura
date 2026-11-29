//! The filters a Midnight pipeline can name.

use serde::Deserialize;

use super::{into_json, noop, rollback_buffer, work_stats, Config};

#[cfg(feature = "wasm")]
use super::wasm_plugin;

/// A filter, named by `type` in `[[filters]]` when `[chain]` names Midnight:
/// one of the filters that read records of any chain.
///
/// Serde reads only the names an enum lists, so each filter that reads any
/// chain is listed here as well as in [`Config`].
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Listed {
    Noop(noop::Config),
    IntoJson(into_json::Config),
    RollbackBuffer(rollback_buffer::Config),
    WorkStats(work_stats::Config),

    #[cfg(feature = "wasm")]
    WasmPlugin(wasm_plugin::Config),
}

impl From<Listed> for Config {
    fn from(value: Listed) -> Self {
        match value {
            Listed::Noop(c) => Config::Noop(c),
            Listed::IntoJson(c) => Config::IntoJson(c),
            Listed::RollbackBuffer(c) => Config::RollbackBuffer(c),
            Listed::WorkStats(c) => Config::WorkStats(c),

            #[cfg(feature = "wasm")]
            Listed::WasmPlugin(c) => Config::WasmPlugin(c),
        }
    }
}
