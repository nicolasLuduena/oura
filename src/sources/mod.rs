use gasket::runtime::Tether;
use serde::Deserialize;

use crate::framework::*;

//#[cfg(target_family = "unix")]
//pub mod n2c;

mod pallas_point;

pub mod n2c;
pub mod n2n;

#[cfg(feature = "hydra")]
pub mod hydra;

#[cfg(feature = "u5c")]
pub mod u5c;

#[cfg(feature = "aws")]
pub mod s3;

#[cfg(feature = "mithril")]
pub mod mithril;

#[cfg(feature = "midnight")]
pub mod json_rpc;

#[cfg(feature = "midnight")]
pub mod midnight;

pub enum Bootstrapper {
    N2N(n2n::Stage),

    #[cfg(target_family = "unix")]
    N2C(n2c::Stage),

    #[cfg(feature = "hydra")]
    Hydra(hydra::Stage),

    #[cfg(feature = "u5c")]
    U5C(u5c::Stage),

    #[cfg(feature = "aws")]
    S3(s3::Stage),

    #[cfg(feature = "mithril")]
    Mithril(mithril::Stage),

    #[cfg(feature = "midnight")]
    JsonRpc(json_rpc::Stage),
}

impl Bootstrapper {
    pub fn borrow_output(&mut self) -> &mut SourceOutputPort {
        match self {
            Bootstrapper::N2N(p) => &mut p.output,

            #[cfg(target_family = "unix")]
            Bootstrapper::N2C(p) => &mut p.output,

            #[cfg(feature = "hydra")]
            Bootstrapper::Hydra(p) => &mut p.output,

            #[cfg(feature = "u5c")]
            Bootstrapper::U5C(p) => &mut p.output,

            #[cfg(feature = "aws")]
            Bootstrapper::S3(p) => &mut p.output,

            #[cfg(feature = "mithril")]
            Bootstrapper::Mithril(p) => &mut p.output,

            #[cfg(feature = "midnight")]
            Bootstrapper::JsonRpc(p) => &mut p.output,
        }
    }

    pub fn spawn(self, policy: gasket::runtime::Policy) -> Tether {
        match self {
            Bootstrapper::N2N(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(target_family = "unix")]
            Bootstrapper::N2C(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "hydra")]
            Bootstrapper::Hydra(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "u5c")]
            Bootstrapper::U5C(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "aws")]
            Bootstrapper::S3(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "mithril")]
            Bootstrapper::Mithril(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "midnight")]
            Bootstrapper::JsonRpc(x) => gasket::runtime::spawn_stage(x, policy),
        }
    }
}

/// A source, as set in `[source]`.
///
/// Each chain has its own list of sources, looked up by the `type` key. The
/// Cardano sources sit directly in this enum, as they did before Oura
/// followed other chains, so deserializing a `Config` reads a Cardano source.
/// Another chain's sources sit under that chain's variant and are never read
/// from here: `daemon::ConfigRoot` reads `[chain]` first and looks `type` up
/// in that chain's list. Two chains may each have a source of the same name.
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Config {
    N2N(n2n::Config),

    #[cfg(target_family = "unix")]
    N2C(n2c::Config),

    #[cfg(feature = "hydra")]
    Hydra(hydra::Config),

    #[cfg(feature = "u5c")]
    U5C(u5c::Config),

    #[cfg(feature = "aws")]
    S3(s3::Config),

    #[cfg(feature = "mithril")]
    Mithril(mithril::Config),

    #[cfg(feature = "midnight")]
    #[serde(skip)]
    Midnight(midnight::Config),
}

impl Config {
    /// The source's name, as written in the `type` key of `[source]`.
    pub fn name(&self) -> &'static str {
        match self {
            Config::N2N(_) => "N2N",

            #[cfg(target_family = "unix")]
            Config::N2C(_) => "N2C",

            #[cfg(feature = "hydra")]
            Config::Hydra(_) => "Hydra",

            #[cfg(feature = "u5c")]
            Config::U5C(_) => "U5C",

            #[cfg(feature = "aws")]
            Config::S3(_) => "S3",

            #[cfg(feature = "mithril")]
            Config::Mithril(_) => "Mithril",

            #[cfg(feature = "midnight")]
            Config::Midnight(c) => c.name(),
        }
    }

    /// The chain the source reads.
    pub fn chain(&self) -> Chain {
        match self {
            #[cfg(feature = "midnight")]
            Config::Midnight(_) => Chain::Midnight,

            _ => Chain::Cardano,
        }
    }

    /// Prepares the source, after checking that it reads the chain named in
    /// `[chain]`. A loaded `daemon.toml` always passes this check; a config
    /// put together in code may not.
    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        let chain = ctx.chain.chain();

        if self.chain() != chain {
            return Err(Error::config(format!(
                "the {} source reads a {} chain, but [chain] name is \"{chain}\"",
                self.name(),
                self.chain(),
            )));
        }

        match self {
            Config::N2N(c) => Ok(Bootstrapper::N2N(c.bootstrapper(ctx)?)),

            #[cfg(target_family = "unix")]
            Config::N2C(c) => Ok(Bootstrapper::N2C(c.bootstrapper(ctx)?)),

            #[cfg(feature = "hydra")]
            Config::Hydra(c) => Ok(Bootstrapper::Hydra(c.bootstrapper(ctx)?)),

            #[cfg(feature = "u5c")]
            Config::U5C(c) => Ok(Bootstrapper::U5C(c.bootstrapper(ctx)?)),

            #[cfg(feature = "aws")]
            Config::S3(c) => Ok(Bootstrapper::S3(c.bootstrapper(ctx)?)),

            #[cfg(feature = "mithril")]
            Config::Mithril(c) => Ok(Bootstrapper::Mithril(c.bootstrapper(ctx)?)),

            #[cfg(feature = "midnight")]
            Config::Midnight(c) => c.bootstrapper(ctx),
        }
    }
}
