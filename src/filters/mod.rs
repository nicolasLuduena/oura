use gasket::runtime::Tether;
use serde::Deserialize;

use crate::framework::*;

pub mod into_json;
pub mod legacy_v1;
pub mod noop;
pub mod parse_cbor;
pub mod rollback_buffer;
pub mod select;
pub mod split_block;
pub mod work_stats;

#[cfg(feature = "wasm")]
pub mod wasm_plugin;

#[cfg(feature = "midnight")]
pub mod midnight;

#[allow(clippy::large_enum_variant)]
pub enum Bootstrapper {
    Noop(noop::Stage),
    SplitBlock(split_block::Stage),
    IntoJson(into_json::Stage),
    LegacyV1(legacy_v1::Stage),
    ParseCbor(parse_cbor::Stage),
    Select(select::Stage),
    RollbackBuffer(rollback_buffer::Stage),
    WorkStats(work_stats::Stage),

    #[cfg(feature = "wasm")]
    WasmPlugin(wasm_plugin::Stage),

    #[cfg(feature = "midnight")]
    ParseBlock(midnight::parse_block::Stage),

    /// Midnight's `SplitBlock`. Cardano's is [`Bootstrapper::SplitBlock`].
    #[cfg(feature = "midnight")]
    MidnightSplitBlock(midnight::split_block::Stage),

    #[cfg(feature = "midnight")]
    ParseTransaction(midnight::parse_transaction::Stage),

    /// Midnight's `Select`. Cardano's is [`Bootstrapper::Select`].
    #[cfg(feature = "midnight")]
    MidnightSelect(midnight::select::Stage),
}

impl Bootstrapper {
    pub fn borrow_input(&mut self) -> &mut FilterInputPort {
        match self {
            Bootstrapper::Noop(p) => &mut p.input,
            Bootstrapper::SplitBlock(p) => &mut p.input,
            Bootstrapper::IntoJson(p) => &mut p.input,
            Bootstrapper::LegacyV1(p) => &mut p.input,
            Bootstrapper::ParseCbor(p) => &mut p.input,
            Bootstrapper::Select(p) => &mut p.input,
            Bootstrapper::RollbackBuffer(p) => &mut p.input,
            Bootstrapper::WorkStats(p) => &mut p.input,

            #[cfg(feature = "wasm")]
            Bootstrapper::WasmPlugin(p) => &mut p.input,

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseBlock(p) => &mut p.input,

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSplitBlock(p) => &mut p.input,

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseTransaction(p) => &mut p.input,

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSelect(p) => &mut p.input,
        }
    }

    pub fn borrow_output(&mut self) -> &mut FilterOutputPort {
        match self {
            Bootstrapper::Noop(p) => &mut p.output,
            Bootstrapper::SplitBlock(p) => &mut p.output,
            Bootstrapper::IntoJson(p) => &mut p.output,
            Bootstrapper::LegacyV1(p) => &mut p.output,
            Bootstrapper::ParseCbor(p) => &mut p.output,
            Bootstrapper::Select(p) => &mut p.output,
            Bootstrapper::RollbackBuffer(p) => &mut p.output,
            Bootstrapper::WorkStats(p) => &mut p.output,

            #[cfg(feature = "wasm")]
            Bootstrapper::WasmPlugin(p) => &mut p.output,

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseBlock(p) => &mut p.output,

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSplitBlock(p) => &mut p.output,

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseTransaction(p) => &mut p.output,

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSelect(p) => &mut p.output,
        }
    }

    pub fn spawn(self, policy: gasket::runtime::Policy) -> Tether {
        match self {
            Bootstrapper::Noop(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::SplitBlock(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::IntoJson(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::LegacyV1(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::ParseCbor(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::Select(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::RollbackBuffer(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::WorkStats(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "wasm")]
            Bootstrapper::WasmPlugin(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseBlock(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSplitBlock(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "midnight")]
            Bootstrapper::ParseTransaction(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "midnight")]
            Bootstrapper::MidnightSelect(x) => gasket::runtime::spawn_stage(x, policy),
        }
    }
}

/// A filter, as set in `[[filters]]`.
///
/// Some filters read records of any chain, and the others read one chain's
/// records: [`ChainStage::reads`] tells which. Each chain has its own list of
/// filters, looked up by the `type` key: the filters that read any chain, and
/// the chain's own. The filters that read any chain and the Cardano ones sit
/// directly in this enum, as they did before Oura followed other chains, so
/// deserializing a `Config` reads a filter of the Cardano list. Another
/// chain's own filters sit under that chain's variant and are never read from
/// here: `daemon::ConfigRoot` reads `[chain]` first and looks `type` up in
/// that chain's list. Two chains may each have a filter of the same name.
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Config {
    Noop(noop::Config),
    SplitBlock(split_block::Config),
    IntoJson(into_json::Config),
    LegacyV1(legacy_v1::Config),
    ParseCbor(parse_cbor::Config),
    Select(select::Config),
    RollbackBuffer(rollback_buffer::Config),
    WorkStats(work_stats::Config),

    #[cfg(feature = "wasm")]
    WasmPlugin(wasm_plugin::Config),

    #[cfg(feature = "midnight")]
    #[serde(skip)]
    Midnight(midnight::Config),
}

impl ChainStage for Config {
    const KIND: &'static str = "filter";
    const SECTION: &'static str = "[[filters]]";

    #[cfg(feature = "midnight")]
    type Midnight = midnight::Listed;

    fn name(&self) -> &'static str {
        match self {
            Config::Noop(_) => "Noop",
            Config::SplitBlock(_) => "SplitBlock",
            Config::IntoJson(_) => "IntoJson",
            Config::LegacyV1(_) => "LegacyV1",
            Config::ParseCbor(_) => "ParseCbor",
            Config::Select(_) => "Select",
            Config::RollbackBuffer(_) => "RollbackBuffer",
            Config::WorkStats(_) => "WorkStats",

            #[cfg(feature = "wasm")]
            Config::WasmPlugin(_) => "WasmPlugin",

            #[cfg(feature = "midnight")]
            Config::Midnight(c) => c.name(),
        }
    }

    /// A filter that reads records of any chain must also be in each other
    /// chain's list, such as `midnight::Listed`.
    fn reads(&self) -> Option<Chain> {
        match self {
            Config::SplitBlock(_)
            | Config::LegacyV1(_)
            | Config::ParseCbor(_)
            | Config::Select(_) => Some(Chain::Cardano),

            Config::Noop(_)
            | Config::IntoJson(_)
            | Config::RollbackBuffer(_)
            | Config::WorkStats(_) => None,

            #[cfg(feature = "wasm")]
            Config::WasmPlugin(_) => None,

            #[cfg(feature = "midnight")]
            Config::Midnight(_) => Some(Chain::Midnight),
        }
    }
}

impl Config {
    /// Prepares the filter, after checking that it reads the chain named in
    /// `[chain]`.
    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        self.check_chain(ctx.chain.chain())?;

        match self {
            Config::Noop(c) => Ok(Bootstrapper::Noop(c.bootstrapper(ctx)?)),
            Config::SplitBlock(c) => Ok(Bootstrapper::SplitBlock(c.bootstrapper(ctx)?)),
            Config::IntoJson(c) => Ok(Bootstrapper::IntoJson(c.bootstrapper(ctx)?)),
            Config::LegacyV1(c) => Ok(Bootstrapper::LegacyV1(c.bootstrapper(ctx)?)),
            Config::ParseCbor(c) => Ok(Bootstrapper::ParseCbor(c.bootstrapper(ctx)?)),
            Config::Select(c) => Ok(Bootstrapper::Select(c.bootstrapper(ctx)?)),
            Config::RollbackBuffer(c) => Ok(Bootstrapper::RollbackBuffer(c.bootstrapper(ctx)?)),
            Config::WorkStats(c) => Ok(Bootstrapper::WorkStats(c.bootstrapper(ctx)?)),

            #[cfg(feature = "wasm")]
            Config::WasmPlugin(c) => Ok(Bootstrapper::WasmPlugin(c.bootstrapper(ctx)?)),

            #[cfg(feature = "midnight")]
            Config::Midnight(c) => c.bootstrapper(ctx),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Config::LegacyV1(Default::default())
    }
}
