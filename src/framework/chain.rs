//! Which chain a pipeline follows, and what that chain calls things

use std::fmt;

use serde::{de, Deserialize, Deserializer};
use serde_json::{json, Value as JsonValue};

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
    Midnight,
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
            ChainConfig::Midnight => Chain::Midnight,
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
            Some(MIDNIGHT) => Ok(ChainConfig::Midnight),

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
