use gasket::daemon::Daemon;
use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::{cursor, filters, framework::*, sinks, sources};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    pub address: Option<String>,
}

/// A whole `daemon.toml`.
///
/// `[chain]` is read first, and the `type` of `[source]` and of each
/// `[[filters]]` is looked up among the stages of that chain. A name the chain
/// does not have stops the file from loading.
#[derive(Deserialize)]
#[serde(try_from = "FileConfigRoot")]
pub struct ConfigRoot {
    pub source: sources::Config,
    pub filters: Option<Vec<filters::Config>>,
    pub sink: sinks::Config,
    pub intersect: IntersectConfig,
    pub chain: Option<ChainConfig>,
    pub retries: Option<gasket::retries::Policy>,
    pub cursor: Option<cursor::Config>,
    pub metrics: Option<MetricsConfig>,
}

/// `daemon.toml` as written, before `[source]` and `[[filters]]` are looked
/// up in its chain.
#[derive(Deserialize)]
struct FileConfigRoot {
    source: config::Value,
    filters: Option<Vec<config::Value>>,
    sink: sinks::Config,
    intersect: IntersectConfig,
    chain: Option<ChainConfig>,
    retries: Option<gasket::retries::Policy>,
    cursor: Option<cursor::Config>,
    metrics: Option<MetricsConfig>,
}

impl TryFrom<FileConfigRoot> for ConfigRoot {
    type Error = String;

    fn try_from(file: FileConfigRoot) -> Result<Self, Self::Error> {
        let chain = file
            .chain
            .as_ref()
            .map_or(Chain::Cardano, ChainConfig::chain);

        Ok(ConfigRoot {
            source: read_in_chain(chain, file.source)?,
            filters: file
                .filters
                .map(|filters| {
                    filters
                        .into_iter()
                        .map(|filter| read_in_chain(chain, filter))
                        .collect::<Result<_, _>>()
                })
                .transpose()?,
            sink: file.sink,
            intersect: file.intersect,
            chain: file.chain,
            retries: file.retries,
            cursor: file.cursor,
            metrics: file.metrics,
        })
    }
}

/// Reads a stage's settings from the list of `chain`: the stage's `type` is
/// looked up among that chain's stages of its kind.
fn read_in_chain<T: ChainStage>(chain: Chain, value: config::Value) -> Result<T, String> {
    let read = match chain {
        Chain::Cardano => value.try_deserialize::<T>(),

        #[cfg(feature = "midnight")]
        Chain::Midnight => value.try_deserialize::<T::Midnight>().map(Into::into),
    };

    read.map_err(|error| format!("{} on the {chain} chain: {error}", T::SECTION))
}

impl ConfigRoot {
    pub fn new(explicit_file: &Option<std::path::PathBuf>) -> Result<Self, config::ConfigError> {
        let mut s = config::Config::builder();

        // our base config will always be in /etc/scrolls
        s = s.add_source(config::File::with_name("/etc/oura/daemon.toml").required(false));

        // but we can override it by having a file in the working dir
        s = s.add_source(config::File::with_name("oura.toml").required(false));

        // if an explicit file was passed, then we load it as mandatory
        if let Some(explicit) = explicit_file.as_ref().and_then(|x| x.to_str()) {
            s = s.add_source(config::File::with_name(explicit).required(true));
        }

        // finally, we use env vars to make some last-step overrides
        s = s.add_source(config::Environment::with_prefix("OURA").separator("_"));

        s.build()?.try_deserialize()
    }
}

fn define_gasket_policy(config: Option<&gasket::retries::Policy>) -> gasket::runtime::Policy {
    let default_policy = gasket::retries::Policy {
        max_retries: 20,
        backoff_unit: Duration::from_secs(1),
        backoff_factor: 2,
        max_backoff: Duration::from_secs(60),
        dismissible: false,
    };

    gasket::runtime::Policy {
        tick_timeout: None,
        bootstrap_retry: config.cloned().unwrap_or(default_policy.clone()),
        work_retry: config.cloned().unwrap_or(default_policy.clone()),
        teardown_retry: config.cloned().unwrap_or(default_policy.clone()),
    }
}

fn connect_stages(
    mut source: sources::Bootstrapper,
    mut filters: Vec<filters::Bootstrapper>,
    mut sink: sinks::Bootstrapper,
    mut cursor: cursor::Bootstrapper,
    policy: gasket::runtime::Policy,
) -> Result<Daemon, Error> {
    let mut prev = source.borrow_output();

    for filter in filters.iter_mut() {
        gasket::messaging::tokio::connect_ports(prev, filter.borrow_input(), 100);
        prev = filter.borrow_output();
    }

    gasket::messaging::tokio::connect_ports(prev, sink.borrow_input(), 100);
    let prev = sink.borrow_cursor();

    gasket::messaging::tokio::connect_ports(prev, cursor.borrow_track(), 100);

    let mut tethers = vec![];
    tethers.push(source.spawn(policy.clone()));
    tethers.extend(filters.into_iter().map(|x| x.spawn(policy.clone())));
    tethers.push(sink.spawn(policy.clone()));
    tethers.push(cursor.spawn(policy));

    let runtime = Daemon::new(tethers);

    Ok(runtime)
}

pub fn run_daemon(config: ConfigRoot) -> Result<Daemon, Error> {
    let chain = config.chain.unwrap_or_default();
    let intersect = config.intersect;
    let current_dir = std::env::current_dir().unwrap();
    let cursor = config.cursor.unwrap_or_default();
    let breadcrumbs = cursor.initial_load()?;
    let ctx = Context {
        chain,
        intersect,
        current_dir,
        breadcrumbs,
    };
    let source = config.source.bootstrapper(&ctx)?;
    let filters = config
        .filters
        .into_iter()
        .flatten()
        .map(|x| x.bootstrapper(&ctx))
        .collect::<Result<_, _>>()?;
    let sink = config.sink.bootstrapper(&ctx)?;
    let cursor = cursor.bootstrapper(&ctx)?;
    let retries = define_gasket_policy(config.retries.as_ref());
    let daemon = connect_stages(source, filters, sink, cursor, retries)?;
    Ok(daemon)
}
