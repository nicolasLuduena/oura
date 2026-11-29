//! Which chain a pipeline follows, and what that chain calls things

use std::fmt;

use serde::{de, de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{json, Value as JsonValue};

#[cfg(feature = "midnight")]
use super::midnight;
use super::{cardano, Error, Point};

/// Cardano's name, as written in the `name` key of `[chain]`.
const CARDANO: &str = "cardano";

/// Midnight's name, as written in the `name` key of `[chain]`.
const MIDNIGHT: &str = "midnight";

/// A chain Oura can follow.
///
/// Stages are not generic over the chain. Each one learns the chain from the
/// [`super::Context`] when the pipeline starts, and refuses to start on a
/// chain it cannot read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Chain {
    #[default]
    Cardano,

    #[cfg(feature = "midnight")]
    Midnight,
}

impl Chain {
    /// The chain's name, as written in the `name` key of `[chain]`.
    pub fn name(self) -> &'static str {
        match self {
            Chain::Cardano => CARDANO,

            #[cfg(feature = "midnight")]
            Chain::Midnight => MIDNIGHT,
        }
    }

    /// What the chain calls the number in a [`Point`]: a slot on Cardano, a
    /// block height on Midnight.
    pub fn index_name(self) -> &'static str {
        match self {
            Chain::Cardano => "slot",

            #[cfg(feature = "midnight")]
            Chain::Midnight => "height",
        }
    }

    /// A point as JSON: `"origin"`, or an object with the point's number under
    /// the chain's name for it and its id bytes in hex under `hash`.
    pub fn point_json(self, point: &Point) -> JsonValue {
        match point {
            Point::Origin => JsonValue::from("origin"),
            point => json!({ self.index_name(): point.index(), "hash": hex::encode(point.id()) }),
        }
    }
}

/// The settings of a kind of stage whose names each chain lists on its own,
/// such as a source or a filter.
///
/// `daemon.toml` names the stage by its `type` key, which is looked up in the
/// list of the chain named in `[chain]`. Deserializing the type itself reads
/// Cardano's list, as before Oura followed other chains. Each other chain's
/// list is a type of its own that converts into this one.
pub trait ChainStage: DeserializeOwned {
    /// What the stage is called in an error, such as `source`.
    const KIND: &'static str;

    /// Where `daemon.toml` sets the stage, such as `[source]`.
    const SECTION: &'static str;

    /// Midnight's list.
    #[cfg(feature = "midnight")]
    type Midnight: DeserializeOwned + Into<Self>;

    /// The stage's name, as written in its `type` key.
    fn name(&self) -> &'static str;

    /// The chain whose records the stage reads, or `None` for a stage that
    /// reads records of any chain.
    fn reads(&self) -> Option<Chain>;

    /// Checks that the stage can run on `chain`. A loaded `daemon.toml`
    /// always passes this check; settings put together in code may not.
    fn check_chain(&self, chain: Chain) -> Result<(), Error> {
        match self.reads() {
            Some(reads) if reads != chain => Err(Error::config(format!(
                "the {} {} reads a {reads} chain, but [chain] name is \"{chain}\"",
                self.name(),
                Self::KIND,
            ))),
            _ => Ok(()),
        }
    }
}

impl fmt::Display for Chain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The `[chain]` block: which chain the pipeline follows, and that chain's own
/// settings. A block without a `name` is Cardano, so files written before
/// Oura knew other chains keep their meaning.
#[derive(Clone)]
pub enum ChainConfig {
    Cardano(cardano::ChainConfig),

    #[cfg(feature = "midnight")]
    Midnight(midnight::ChainConfig),
}

impl Default for ChainConfig {
    fn default() -> Self {
        ChainConfig::Cardano(Default::default())
    }
}

impl ChainConfig {
    /// The chain these settings are for.
    pub fn chain(&self) -> Chain {
        match self {
            ChainConfig::Cardano(_) => Chain::Cardano,

            #[cfg(feature = "midnight")]
            ChainConfig::Midnight(_) => Chain::Midnight,
        }
    }

    /// The Cardano network settings, for a stage that cannot run without them.
    /// `stage` names that stage in the error given on any other chain.
    pub fn cardano(&self, stage: &str) -> Result<&cardano::ChainConfig, Error> {
        match self {
            ChainConfig::Cardano(x) => Ok(x),

            #[allow(unreachable_patterns)]
            other => Err(Error::config(format!(
                "{stage} needs a Cardano chain, but [chain] name is \"{}\"",
                other.chain()
            ))),
        }
    }

    /// The Midnight network settings, for a stage that cannot run without
    /// them. `stage` names that stage in the error given on any other chain.
    #[cfg(feature = "midnight")]
    pub fn midnight(&self, stage: &str) -> Result<&midnight::ChainConfig, Error> {
        match self {
            ChainConfig::Midnight(x) => Ok(x),
            other => Err(Error::config(format!(
                "{stage} needs a Midnight chain, but [chain] name is \"{}\"",
                other.chain()
            ))),
        }
    }
}

impl<'de> Deserialize<'de> for ChainConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let mut settings = JsonValue::deserialize(deserializer)?;

        let name = match settings.as_object_mut().and_then(|x| x.remove("name")) {
            None => None,
            Some(JsonValue::String(name)) => Some(name),
            Some(other) => {
                return Err(de::Error::custom(format!(
                    "[chain] name must be a string, not {other}"
                )))
            }
        };

        match name.as_deref() {
            None | Some(CARDANO) => cardano::ChainConfig::deserialize(settings)
                .map(ChainConfig::Cardano)
                .map_err(de::Error::custom),

            #[cfg(feature = "midnight")]
            Some(MIDNIGHT) => midnight::ChainConfig::deserialize(settings)
                .map(ChainConfig::Midnight)
                .map_err(de::Error::custom),

            #[cfg(not(feature = "midnight"))]
            Some(MIDNIGHT) => Err(de::Error::custom(format!(
                "[chain] name is \"{MIDNIGHT}\", but this Oura was built without the `midnight` feature",
            ))),

            Some(other) => Err(de::Error::custom(format!(
                "unknown chain \"{other}\" in [chain] name, expected \"{CARDANO}\" or \"{MIDNIGHT}\""
            ))),
        }
    }
}
