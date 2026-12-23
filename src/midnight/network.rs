//! Which Midnight network a node is on, told by its genesis block.
//!
//! Every block of a chain descends from its genesis block, so the hash of the
//! block at height 0 tells one network from another.

use std::fmt;

use super::Hash;

/// A Midnight network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    Mainnet,
    Preprod,
    Preview,
    /// Another network, such as a private one, known by the hash of its
    /// genesis block.
    Custom(Hash),
}

/// The hash of mainnet's genesis block: the answer to `chain_getBlockHash(0)`
/// of the public endpoint `https://rpc.ankr.com/midnight_mainnet`, read on
/// 2026-11-29, where `system_chain` answers "Midnight Mainnet".
const MAINNET_GENESIS: Hash =
    hex_literal("1941ca8e2bb88146c14dea084d3be7eb6e96ca7135429c543848b628124f2854");

/// The hash of preprod's genesis block: the answer to `chain_getBlockHash(0)`
/// of the public endpoint `https://rpc.ankr.com/midnight_testnet`, read on
/// 2026-11-29, where `system_chain` answers "Midnight Preprod". Its hash for
/// block 3379899 is that of the preprod block of that height in
/// `tests/midnight/`.
const PREPROD_GENESIS: Hash =
    hex_literal("df831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b");

/// The hash of preview's genesis block: the answer to `chain_getBlockHash(0)`
/// of the public endpoint `https://rpc.preview.midnight.network`, read on
/// 2026-11-29, where `system_chain` answers "Midnight Preview".
const PREVIEW_GENESIS: Hash =
    hex_literal("3c096de209e06a1a8c52be7bda109ee8c891a42288c0a9db5495f9616dd13796");

/// 32 bytes from 64 hex digits, at compile time.
const fn hex_literal(text: &str) -> Hash {
    const fn digit(c: u8) -> u8 {
        match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            _ => panic!("not a lowercase hex digit"),
        }
    }

    let text = text.as_bytes();
    assert!(text.len() == 64, "not 32 bytes of hex");

    let mut hash = [0; 32];
    let mut i = 0;

    while i < 32 {
        hash[i] = (digit(text[2 * i]) << 4) | digit(text[2 * i + 1]);
        i += 1;
    }

    hash
}

impl Network {
    /// The networks whose genesis block is built in.
    pub const KNOWN: [Network; 3] = [Network::Mainnet, Network::Preprod, Network::Preview];

    /// The name of every network but the built-in ones.
    pub const CUSTOM: &'static str = "custom";

    /// The network's name: [`Network::CUSTOM`] for every network but the
    /// built-in ones.
    pub fn name(&self) -> &'static str {
        match self {
            Network::Mainnet => "mainnet",
            Network::Preprod => "preprod",
            Network::Preview => "preview",
            Network::Custom(_) => Self::CUSTOM,
        }
    }

    /// The built-in network called `name`.
    pub fn known(name: &str) -> Option<Network> {
        Self::KNOWN
            .into_iter()
            .find(|network| network.name() == name)
    }

    /// The hash of the network's genesis block.
    pub fn genesis_hash(&self) -> Hash {
        match self {
            Network::Mainnet => MAINNET_GENESIS,
            Network::Preprod => PREPROD_GENESIS,
            Network::Preview => PREVIEW_GENESIS,
            Network::Custom(hash) => *hash,
        }
    }

    /// Checks that a node whose genesis block has the hash `node_genesis` is
    /// on this network.
    pub fn check(&self, node_genesis: &Hash) -> Result<(), WrongNetwork> {
        if *node_genesis == self.genesis_hash() {
            return Ok(());
        }

        Err(WrongNetwork {
            expected: *self,
            node_genesis: *node_genesis,
        })
    }
}

/// A node on another network than the one expected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrongNetwork {
    /// The network expected.
    pub expected: Network,
    /// The hash of the node's genesis block.
    pub node_genesis: Hash,
}

impl WrongNetwork {
    /// The built-in network the node is on, if it is on one.
    pub fn node_network(&self) -> Option<Network> {
        Network::KNOWN
            .into_iter()
            .find(|network| network.genesis_hash() == self.node_genesis)
    }
}

impl std::error::Error for WrongNetwork {}

/// Names the node's network or genesis hash and the expected network or
/// genesis hash, as each is known: both networks, a network and a hash, or
/// both hashes.
impl fmt::Display for WrongNetwork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let node = hex::encode(self.node_genesis);

        match (self.node_network(), self.expected) {
            (Some(network), Network::Custom(hash)) => write!(
                f,
                "the node is on Midnight {network}, not the custom network whose genesis block \
                 is {}",
                hex::encode(hash)
            ),
            (Some(network), expected) => {
                write!(
                    f,
                    "the node is on Midnight {network}, not Midnight {expected}"
                )
            }
            (None, Network::Custom(hash)) => write!(
                f,
                "the node's genesis block is {node}, not {}, the genesis block of the custom \
                 network",
                hex::encode(hash)
            ),
            (None, expected) => write!(
                f,
                "the node's genesis block is {node}, not {}, the genesis block of Midnight \
                 {expected}",
                hex::encode(expected.genesis_hash())
            ),
        }
    }
}

/// The network's name.
impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The genesis block hashes, as read from nodes of each network.
    const MAINNET: &str = "1941ca8e2bb88146c14dea084d3be7eb6e96ca7135429c543848b628124f2854";
    const PREPROD: &str = "df831b09a8baa92badf47762ce5ac439b7e47e3ed3d39600cfdd44fad552361b";
    const PREVIEW: &str = "3c096de209e06a1a8c52be7bda109ee8c891a42288c0a9db5495f9616dd13796";

    fn hash(text: &str) -> Hash {
        super::super::parse_hash(text).unwrap()
    }

    #[test]
    fn a_node_on_the_network_expected_passes() {
        assert_eq!(Network::Mainnet.check(&hash(MAINNET)), Ok(()));
        assert_eq!(Network::Preprod.check(&hash(PREPROD)), Ok(()));
        assert_eq!(Network::Preview.check(&hash(PREVIEW)), Ok(()));
    }

    #[test]
    fn a_node_on_another_known_network_is_named_with_the_network_expected() {
        let error = Network::Preprod.check(&hash(PREVIEW)).unwrap_err();

        assert_eq!(
            error.to_string(),
            "the node is on Midnight preview, not Midnight preprod"
        );
    }

    #[test]
    fn a_node_on_an_unknown_network_is_named_by_both_genesis_hashes() {
        let error = Network::Mainnet.check(&[0xab; 32]).unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "the node's genesis block is {}, not {MAINNET}, the genesis block of Midnight \
                 mainnet",
                "ab".repeat(32)
            )
        );
    }

    #[test]
    fn a_custom_network_passes_a_node_with_its_genesis_hash() {
        assert_eq!(Network::Custom([0xab; 32]).check(&[0xab; 32]), Ok(()));
    }

    #[test]
    fn a_node_on_an_unknown_network_against_a_custom_one_names_each_hash_once() {
        let error = Network::Custom([0xab; 32]).check(&[0xcd; 32]).unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "the node's genesis block is {}, not {}, the genesis block of the custom network",
                "cd".repeat(32),
                "ab".repeat(32)
            )
        );
    }

    #[test]
    fn each_built_in_network_is_found_by_its_name() {
        for (name, network) in [
            ("mainnet", Network::Mainnet),
            ("preprod", Network::Preprod),
            ("preview", Network::Preview),
        ] {
            assert_eq!(Network::known(name), Some(network));
            assert_eq!(network.to_string(), name);
        }

        assert_eq!(Network::known("custom"), None);
        assert_eq!(Network::Custom([0xab; 32]).to_string(), "custom");
    }

    #[test]
    fn a_node_on_a_known_network_is_named_against_a_custom_one() {
        let error = Network::Custom([0xab; 32])
            .check(&hash(PREPROD))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "the node is on Midnight preprod, not the custom network whose genesis block is \
                 {}",
                "ab".repeat(32)
            )
        );
    }
}
