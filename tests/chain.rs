//! The `[chain]` block of `daemon.toml`: which chain a pipeline follows,
//! which stages may run on it, and what the chain calls a point's number.

mod common;

use std::io::Write;

use oura::daemon::ConfigRoot;
use oura::framework::*;
use oura::sources;

/// Loads a `daemon.toml` with the given text, or gives the loading error.
fn try_load(toml: &str) -> Result<ConfigRoot, String> {
    let mut file = tempfile::Builder::new().suffix(".toml").tempfile().unwrap();
    file.write_all(toml.as_bytes()).unwrap();

    ConfigRoot::new(&Some(file.path().to_path_buf())).map_err(|error| error.to_string())
}

/// Loads a `daemon.toml` with the given text.
fn load(toml: &str) -> ConfigRoot {
    try_load(toml).unwrap()
}

/// The error `ConfigRoot::new` gives for a file that should not load.
fn load_error(toml: &str) -> String {
    match try_load(toml) {
        Err(error) => error,
        Ok(_) => panic!("the file should not load"),
    }
}

#[test]
fn a_chain_without_a_name_is_cardano() {
    let config = load(
        r#"
        [source]
        type = "N2N"
        peers = ["localhost:3001"]

        [intersect]
        type = "Tip"

        [chain]
        type = "preprod"

        [sink]
        type = "Stdout"
        "#,
    );

    let chain = config.chain.unwrap();

    assert_eq!(chain.chain(), Chain::Cardano);
    assert!(matches!(
        chain,
        ChainConfig::Cardano(cardano::ChainConfig::PreProd)
    ));
    assert!(matches!(config.source, sources::Config::N2N(_)));
}

#[test]
fn a_missing_chain_block_is_cardano_mainnet() {
    assert!(matches!(
        ChainConfig::default(),
        ChainConfig::Cardano(cardano::ChainConfig::Mainnet)
    ));
}

#[test]
fn a_chain_named_cardano_keeps_its_network() {
    let config = load(
        r#"
        [source]
        type = "N2N"
        peers = ["localhost:3001"]

        [intersect]
        type = "Tip"

        [chain]
        name = "cardano"
        type = "preview"

        [sink]
        type = "Stdout"
        "#,
    );

    assert!(matches!(
        config.chain.unwrap(),
        ChainConfig::Cardano(cardano::ChainConfig::Preview)
    ));
}

#[test]
fn an_unknown_source_names_the_chain_and_its_sources() {
    let error = load_error(
        r#"
        [source]
        type = "Bogus"

        [intersect]
        type = "Tip"

        [sink]
        type = "Stdout"
        "#,
    );

    assert!(error.contains("cardano"), "{error}");
    assert!(error.contains("Bogus"), "{error}");
    assert!(error.contains("N2N"), "{error}");
}

#[test]
fn a_cardano_point_prints_its_slot() {
    let point = Point::Specific(42, vec![0xab, 0xcd]);

    assert_eq!(
        Chain::Cardano.point_json(&point),
        serde_json::json!({ "slot": 42, "hash": "abcd" })
    );
}

#[test]
fn the_origin_prints_as_origin_on_any_chain() {
    assert_eq!(
        ChainEvent::Reset(Point::Origin).into_json(Chain::Cardano),
        serde_json::json!({ "event": "reset", "point": "origin" })
    );
}

#[test]
fn an_unknown_chain_name_is_refused() {
    let error = load_error(
        r#"
        [chain]
        name = "bitcoin"

        [source]
        type = "N2N"
        peers = ["localhost:3001"]

        [intersect]
        type = "Tip"

        [sink]
        type = "Stdout"
        "#,
    );

    assert!(error.contains("bitcoin"), "{error}");
}

#[cfg(not(feature = "midnight"))]
#[test]
fn midnight_needs_the_midnight_feature() {
    let error = load_error(
        r#"
        [chain]
        name = "midnight"

        [source]
        type = "N2N"
        peers = ["localhost:3001"]

        [intersect]
        type = "Tip"

        [sink]
        type = "Stdout"
        "#,
    );

    assert!(error.contains("`midnight` feature"), "{error}");
}

/// Every example's `daemon.toml` loads. It needs every feature the examples
/// use, so it runs with `--all-features`.
#[cfg(all(
    feature = "aws",
    feature = "elasticsearch",
    feature = "gcp",
    feature = "hydra",
    feature = "kafka",
    feature = "midnight",
    feature = "mithril",
    feature = "rabbitmq",
    feature = "redis",
    feature = "sql",
    feature = "u5c",
    feature = "wasm",
    feature = "zeromq",
))]
#[test]
fn every_example_loads() {
    let mut loaded = 0;

    for entry in std::fs::read_dir("examples").unwrap() {
        let path = entry.unwrap().path().join("daemon.toml");

        if path.exists() {
            if let Err(error) = ConfigRoot::new(&Some(path.clone())) {
                panic!("{} does not load: {error}", path.display());
            }

            loaded += 1;
        }
    }

    assert!(loaded > 20, "found only {loaded} examples");
}

#[cfg(feature = "midnight")]
mod midnight {
    use super::*;
    use oura::daemon::run_daemon;
    use oura::midnight::Network;

    fn start(config: ConfigRoot) -> Result<(), Error> {
        run_daemon(config).map(|daemon| daemon.teardown())
    }

    fn start_error(config: ConfigRoot) -> String {
        match start(config) {
            Err(Error::Config(message)) => message,
            Err(other) => panic!("expected a config error, got {other:?}"),
            Ok(()) => panic!("expected a config error, but the pipeline started"),
        }
    }

    const JSON_RPC_UNDER_MIDNIGHT: &str = r#"
        [chain]
        name = "midnight"
        type = "preprod"

        [source]
        type = "JsonRpc"
        url = "ws://localhost:9944"

        [intersect]
        type = "Tip"

        [sink]
        type = "Stdout"
        "#;

    /// A Midnight pipeline whose `[chain]` block has these lines after
    /// `name`.
    fn midnight_chain(lines: &str) -> String {
        format!(
            r#"
            [chain]
            name = "midnight"
            {lines}

            [source]
            type = "JsonRpc"
            url = "ws://localhost:9944"

            [intersect]
            type = "Tip"

            [sink]
            type = "Stdout"
            "#
        )
    }

    #[test]
    fn each_midnight_network_loads_by_its_type() {
        let networks = [
            (
                "mainnet",
                oura::framework::midnight::ChainConfig(Network::Mainnet),
            ),
            (
                "preprod",
                oura::framework::midnight::ChainConfig(Network::Preprod),
            ),
            (
                "preview",
                oura::framework::midnight::ChainConfig(Network::Preview),
            ),
        ];

        for (name, network) in networks {
            let config = load(&midnight_chain(&format!("type = \"{name}\"")));

            assert_eq!(
                config.chain.unwrap().midnight("a test").unwrap(),
                &network,
                "{name}"
            );
        }
    }

    #[test]
    fn a_custom_midnight_network_loads_with_its_genesis_hash() {
        let hash = "ab".repeat(32);
        let config = load(&midnight_chain(&format!(
            "type = \"custom\"\ngenesis_hash = \"0x{hash}\""
        )));

        assert_eq!(
            config.chain.unwrap().midnight("a test").unwrap(),
            &oura::framework::midnight::ChainConfig(Network::Custom([0xab; 32]))
        );
    }

    #[test]
    fn a_custom_midnight_network_without_a_good_genesis_hash_is_refused() {
        let error = load_error(&midnight_chain("type = \"custom\""));
        assert!(error.contains("genesis_hash"), "{error}");

        let error = load_error(&midnight_chain(
            "type = \"custom\"\ngenesis_hash = \"abcd\"",
        ));
        assert!(error.contains("genesis_hash"), "{error}");
        assert!(error.contains("abcd"), "{error}");
    }

    #[test]
    fn a_midnight_chain_without_a_type_is_refused_with_the_networks() {
        let error = load_error(&midnight_chain(""));

        assert!(error.contains("[chain] type"), "{error}");
        for network in ["mainnet", "preprod", "preview", "custom"] {
            assert!(error.contains(network), "{error}");
        }
    }

    #[test]
    fn an_unknown_midnight_network_is_refused_with_the_networks() {
        let error = load_error(&midnight_chain("type = \"testnet\""));

        assert!(error.contains("testnet"), "{error}");
        for network in ["mainnet", "preprod", "preview", "custom"] {
            assert!(error.contains(network), "{error}");
        }
    }

    #[test]
    fn a_midnight_type_that_is_not_a_name_is_refused_with_the_networks() {
        let error = load_error(&midnight_chain("type = 5"));

        assert!(error.contains("[chain] type"), "{error}");
        assert!(error.contains('5'), "{error}");
        for network in ["mainnet", "preprod", "preview", "custom"] {
            assert!(error.contains(network), "{error}");
        }
    }

    #[test]
    fn a_genesis_hash_under_a_built_in_midnight_network_is_refused() {
        let error = load_error(&midnight_chain(&format!(
            "type = \"mainnet\"\ngenesis_hash = \"{}\"",
            "ab".repeat(32)
        )));

        assert!(error.contains("genesis_hash"), "{error}");
        assert!(error.contains("type = \"custom\""), "{error}");
    }

    #[test]
    fn an_unknown_key_under_midnight_is_refused_by_its_name() {
        let hash = "ab".repeat(32);

        for lines in [
            format!("type = \"preview\"\ngenesis_hsh = \"{hash}\""),
            format!("type = \"custom\"\ngenesis_hash = \"{hash}\"\ngenesis_hsh = \"{hash}\""),
            format!("type = \"custom\"\ngenesis_hsh = \"{hash}\""),
        ] {
            let error = load_error(&midnight_chain(&lines));

            assert!(error.contains("unknown key"), "{lines}: {error}");
            assert!(error.contains("genesis_hsh"), "{lines}: {error}");
        }
    }

    #[test]
    fn a_midnight_point_prints_its_height() {
        let point = Point::Specific(3379899, vec![0x81, 0xe8]);

        assert_eq!(
            ChainEvent::Reset(point).into_json(Chain::Midnight),
            serde_json::json!({
                "event": "reset",
                "point": { "height": 3379899, "hash": "81e8" }
            })
        );
    }

    #[test]
    fn a_chain_named_midnight_loads_with_the_json_rpc_source() {
        let config = load(JSON_RPC_UNDER_MIDNIGHT);

        assert_eq!(config.chain.unwrap().chain(), Chain::Midnight);
        assert!(matches!(
            config.source,
            sources::Config::Midnight(sources::midnight::Config::JsonRpc(_))
        ));
    }

    #[test]
    fn a_cardano_source_under_midnight_is_refused_when_the_file_loads() {
        let error = load_error(
            r#"
            [chain]
            name = "midnight"
            type = "preprod"

            [source]
            type = "N2N"
            peers = ["localhost:3001"]

            [intersect]
            type = "Tip"

            [sink]
            type = "Stdout"
            "#,
        );

        assert!(error.contains("midnight"), "{error}");
        assert!(error.contains("N2N"), "{error}");
        assert!(error.contains("JsonRpc"), "{error}");
    }

    #[test]
    fn the_json_rpc_source_under_cardano_is_refused_when_the_file_loads() {
        let error = load_error(
            r#"
            [source]
            type = "JsonRpc"
            url = "ws://localhost:9944"

            [intersect]
            type = "Tip"

            [sink]
            type = "Stdout"
            "#,
        );

        assert!(error.contains("cardano"), "{error}");
        assert!(error.contains("JsonRpc"), "{error}");
        assert!(error.contains("N2N"), "{error}");
    }

    /// A pipeline on `chain`, as written in `name`, with these `[[filters]]`.
    fn with_filters(chain: &str, filters: &str) -> String {
        let (network, source) = match chain {
            "midnight" => (
                "type = \"preprod\"",
                "type = \"JsonRpc\"\nurl = \"ws://localhost:9944\"",
            ),
            _ => (
                "type = \"mainnet\"",
                "type = \"N2N\"\npeers = [\"localhost:3001\"]",
            ),
        };

        format!(
            r#"
            [chain]
            name = "{chain}"
            {network}

            [source]
            {source}

            [intersect]
            type = "Tip"

            {filters}

            [sink]
            type = "Stdout"
            "#
        )
    }

    /// The filters that read records of any chain, as `[[filters]]`.
    const NEUTRAL_FILTERS: &str = r#"
        [[filters]]
        type = "Noop"

        [[filters]]
        type = "IntoJson"

        [[filters]]
        type = "RollbackBuffer"
        min_depth = 2

        [[filters]]
        type = "WorkStats"
        "#;

    #[test]
    fn filters_that_read_any_chain_load_under_both_chains() {
        for chain in ["cardano", "midnight"] {
            let config = load(&with_filters(chain, NEUTRAL_FILTERS));
            let filters = config.filters.unwrap();

            assert!(
                matches!(
                    filters.as_slice(),
                    [
                        oura::filters::Config::Noop(_),
                        oura::filters::Config::IntoJson(_),
                        oura::filters::Config::RollbackBuffer(_),
                        oura::filters::Config::WorkStats(_),
                    ]
                ),
                "under {chain}"
            );
        }
    }

    #[test]
    fn filters_that_read_any_chain_start_under_midnight() {
        let config = load(&with_filters("midnight", NEUTRAL_FILTERS));

        start(config).unwrap();
    }

    /// Each Cardano filter, as a `[[filters]]` entry that loads under Cardano,
    /// but for `SplitBlock` and `Select`, which Midnight has too.
    const CARDANO_FILTERS: [(&str, &str); 2] = [
        ("ParseCbor", "[[filters]]\ntype = \"ParseCbor\""),
        ("LegacyV1", "[[filters]]\ntype = \"LegacyV1\""),
    ];

    /// Cardano's `Select`, as a `[[filters]]` entry that loads under Cardano.
    const CARDANO_SELECT: &str = "[[filters]]\ntype = \"Select\"\nskip_uncertain = false\npredicate = \"addr1qx2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3n0d3vllmyqwsx5wktcd8cc3sq835lu7drv2xwl2wywfgse35a3x\"";

    /// Midnight's `Select`, as a `[[filters]]` entry that loads under
    /// Midnight.
    const MIDNIGHT_SELECT: &str = "[[filters]]\ntype = \"Select\"\nkinds = [\"transaction\"]";

    #[test]
    fn each_cardano_filter_entry_loads_under_cardano() {
        for (filter, entry) in CARDANO_FILTERS {
            let config = load(&with_filters("cardano", entry));

            assert_eq!(config.filters.unwrap().len(), 1, "{filter}");
        }
    }

    #[test]
    fn a_cardano_filter_under_midnight_is_refused_when_the_file_loads() {
        for (filter, filters) in CARDANO_FILTERS {
            let error = load_error(&with_filters("midnight", filters));

            assert!(error.contains("midnight"), "{error}");
            assert!(error.contains("[[filters]]"), "{error}");
            assert!(error.contains(filter), "{error}");
            assert!(error.contains("RollbackBuffer"), "{error}");
        }
    }

    #[test]
    fn the_parse_block_filter_loads_under_midnight() {
        let config = load(&with_filters(
            "midnight",
            "[[filters]]\ntype = \"ParseBlock\"",
        ));

        assert!(matches!(
            config.filters.unwrap().as_slice(),
            [oura::filters::Config::Midnight(
                oura::filters::midnight::Config::ParseBlock(_)
            )]
        ));
    }

    /// The filter the only `[[filters]]` entry of `toml` builds into, on the
    /// chain `toml` names.
    fn built_filter(toml: &str) -> oura::filters::Bootstrapper {
        let mut config = load(toml);
        let filter = config.filters.take().unwrap().into_iter().next().unwrap();

        let context = common::context(config.chain.unwrap(), IntersectConfig::Tip);

        match filter.bootstrapper(&context) {
            Ok(filter) => filter,
            Err(error) => panic!("the filter does not build: {error:?}"),
        }
    }

    #[test]
    fn split_block_builds_each_chain_s_own_filter() {
        let split_block = "[[filters]]\ntype = \"SplitBlock\"";

        let cardano = load(&with_filters("cardano", split_block));
        assert!(matches!(
            cardano.filters.unwrap().as_slice(),
            [oura::filters::Config::SplitBlock(_)]
        ));
        assert!(matches!(
            built_filter(&with_filters("cardano", split_block)),
            oura::filters::Bootstrapper::SplitBlock(_)
        ));

        let midnight = load(&with_filters("midnight", split_block));
        assert!(matches!(
            midnight.filters.unwrap().as_slice(),
            [oura::filters::Config::Midnight(
                oura::filters::midnight::Config::SplitBlock(_)
            )]
        ));
        assert!(matches!(
            built_filter(&with_filters("midnight", split_block)),
            oura::filters::Bootstrapper::MidnightSplitBlock(_)
        ));
    }

    #[test]
    fn select_builds_each_chain_s_own_filter() {
        let cardano = load(&with_filters("cardano", CARDANO_SELECT));
        assert!(matches!(
            cardano.filters.unwrap().as_slice(),
            [oura::filters::Config::Select(_)]
        ));
        assert!(matches!(
            built_filter(&with_filters("cardano", CARDANO_SELECT)),
            oura::filters::Bootstrapper::Select(_)
        ));

        let midnight = load(&with_filters("midnight", MIDNIGHT_SELECT));
        assert!(matches!(
            midnight.filters.unwrap().as_slice(),
            [oura::filters::Config::Midnight(
                oura::filters::midnight::Config::Select(_)
            )]
        ));
        assert!(matches!(
            built_filter(&with_filters("midnight", MIDNIGHT_SELECT)),
            oura::filters::Bootstrapper::MidnightSelect(_)
        ));
    }

    #[test]
    fn cardano_s_select_settings_under_midnight_are_refused_with_midnight_s_keys() {
        let error = load_error(&with_filters("midnight", CARDANO_SELECT));

        // It names the first of Cardano's keys it reads.
        assert!(error.contains("midnight"), "{error}");
        assert!(
            error.contains("`predicate`") || error.contains("`skip_uncertain`"),
            "{error}"
        );
        assert!(error.contains("kinds"), "{error}");
        assert!(error.contains("contracts"), "{error}");
    }

    #[test]
    fn midnight_s_select_settings_are_checked_when_the_file_loads() {
        let kind = "[[filters]]\ntype = \"Select\"\nkinds = [\"blocks\"]";
        let error = load_error(&with_filters("midnight", kind));
        assert!(error.contains("blocks"), "{error}");
        assert!(error.contains("contract_event"), "{error}");

        let contract = "[[filters]]\ntype = \"Select\"\ncontracts = [\"0x1234\"]";
        let error = load_error(&with_filters("midnight", contract));
        assert!(error.contains("`0x1234`"), "{error}");
        assert!(error.contains("32 bytes in hex"), "{error}");
    }

    #[test]
    fn parse_transaction_builds_under_midnight_and_is_refused_under_cardano() {
        let parse_transaction = "[[filters]]\ntype = \"ParseTransaction\"";

        assert!(matches!(
            built_filter(&with_filters("midnight", parse_transaction)),
            oura::filters::Bootstrapper::ParseTransaction(_)
        ));

        let error = load_error(&with_filters("cardano", parse_transaction));
        assert!(error.contains("ParseTransaction"), "{error}");
        assert!(error.contains("cardano"), "{error}");
    }

    #[test]
    fn midnight_s_split_block_set_in_code_under_cardano_fails_at_start() {
        let mut config = load(&with_filters("cardano", ""));
        config.filters = Some(vec![oura::filters::Config::Midnight(
            oura::filters::midnight::Config::SplitBlock(Default::default()),
        )]);

        let message = start_error(config);

        assert!(message.contains("SplitBlock"), "{message}");
        assert!(message.contains("cardano"), "{message}");
    }

    #[test]
    fn the_parse_block_filter_under_cardano_is_refused_when_the_file_loads() {
        let error = load_error(&with_filters(
            "cardano",
            "[[filters]]\ntype = \"ParseBlock\"",
        ));

        assert!(error.contains("cardano"), "{error}");
        assert!(error.contains("[[filters]]"), "{error}");
        assert!(error.contains("ParseBlock"), "{error}");
        assert!(error.contains("ParseCbor"), "{error}");
    }

    #[test]
    fn the_parse_block_filter_set_in_code_under_cardano_fails_at_start() {
        let mut config = load(&with_filters("cardano", ""));
        config.filters = Some(vec![oura::filters::Config::Midnight(
            oura::filters::midnight::Config::ParseBlock(Default::default()),
        )]);

        let message = start_error(config);

        assert!(message.contains("ParseBlock"), "{message}");
        assert!(message.contains("cardano"), "{message}");
    }

    #[test]
    fn a_cardano_filter_set_in_code_under_midnight_fails_at_start() {
        let mut config = load(JSON_RPC_UNDER_MIDNIGHT);
        config.filters = Some(vec![oura::filters::Config::SplitBlock(Default::default())]);

        let message = start_error(config);

        assert!(message.contains("SplitBlock"), "{message}");
        assert!(message.contains("midnight"), "{message}");
    }

    #[test]
    fn a_source_set_in_code_for_another_chain_fails_at_start() {
        let mut config = load(JSON_RPC_UNDER_MIDNIGHT);
        config.chain = None;

        let message = start_error(config);

        assert!(message.contains("JsonRpc"), "{message}");
        assert!(message.contains("cardano"), "{message}");
    }

    #[test]
    fn a_filter_that_needs_cardano_settings_fails_at_start_under_midnight() {
        let mut config = load(JSON_RPC_UNDER_MIDNIGHT);
        config.filters = Some(vec![oura::filters::Config::LegacyV1(Default::default())]);

        let message = start_error(config);

        assert!(message.contains("LegacyV1"), "{message}");
        assert!(message.contains("midnight"), "{message}");
    }

    #[cfg(feature = "elasticsearch")]
    #[test]
    fn the_elasticsearch_sink_fails_at_start_under_midnight() {
        let config = load(
            r#"
            [chain]
            name = "midnight"
            type = "preprod"

            [source]
            type = "JsonRpc"
            url = "ws://localhost:9944"

            [intersect]
            type = "Tip"

            [sink]
            type = "ElasticSearch"
            url = "http://localhost:9200"
            index = "oura"
            "#,
        );

        let message = start_error(config);

        assert!(message.contains("ElasticSearch"), "{message}");
        assert!(message.contains("midnight"), "{message}");
    }
}
