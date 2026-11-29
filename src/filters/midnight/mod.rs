//! The filters a Midnight pipeline can name: the filters that read records
//! of any chain, and Midnight's own.

use serde::Deserialize;

use crate::framework::*;

use super::{into_json, noop, rollback_buffer, work_stats, Bootstrapper};

#[cfg(feature = "wasm")]
use super::wasm_plugin;

pub mod parse_block;
pub mod parse_transaction;
pub mod select;
pub mod split_block;

/// One of Midnight's own filters.
pub enum Config {
    ParseBlock(parse_block::Config),
    SplitBlock(split_block::Config),
    ParseTransaction(parse_transaction::Config),
    Select(select::Config),
}

impl Config {
    /// The filter's name, as written in the `type` key of `[[filters]]`.
    pub fn name(&self) -> &'static str {
        match self {
            Config::ParseBlock(_) => "ParseBlock",
            Config::SplitBlock(_) => "SplitBlock",
            Config::ParseTransaction(_) => "ParseTransaction",
            Config::Select(_) => "Select",
        }
    }

    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        match self {
            Config::ParseBlock(c) => Ok(Bootstrapper::ParseBlock(c.bootstrapper(ctx)?)),
            Config::SplitBlock(c) => Ok(Bootstrapper::MidnightSplitBlock(c.bootstrapper(ctx)?)),
            Config::ParseTransaction(c) => Ok(Bootstrapper::ParseTransaction(c.bootstrapper(ctx)?)),
            Config::Select(c) => Ok(Bootstrapper::MidnightSelect(c.bootstrapper(ctx)?)),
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
    Select(select::Config),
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
            Listed::Select(c) => Any::Midnight(Config::Select(c)),
        }
    }
}

/// What a filter that splits records sends for `event`: for an `apply` or
/// an `undo`, the records `split` makes of its record, at the same point, in
/// order for an `apply` and last first for an `undo`, so that undoing
/// reverses applying. A record `split` does not split it gives back alone.
/// A `reset` goes on as it is.
fn split_each<E>(
    event: ChainEvent,
    split: impl FnOnce(&Point, Record) -> Result<Vec<Record>, E>,
) -> Result<Vec<ChainEvent>, E> {
    let (point, record, undo) = match event {
        ChainEvent::Apply(point, record) => (point, record, false),
        ChainEvent::Undo(point, record) => (point, record, true),
        other => return Ok(vec![other]),
    };

    let mut records = split(&point, record)?;
    if undo {
        records.reverse();
    }

    Ok(records
        .into_iter()
        .map(|record| match undo {
            false => ChainEvent::Apply(point.clone(), record),
            true => ChainEvent::Undo(point.clone(), record),
        })
        .collect())
}
