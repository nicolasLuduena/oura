//! A viewing key and the shielded address it belongs to.
//!
//! A Midnight wallet receives shielded coins at a *shielded address*: a coin
//! public key and an encryption public key, 64 bytes together. The sender
//! encrypts the coin's value and token type to the encryption public key.
//!
//! The matching *viewing key* is the encryption secret key. It can decrypt
//! those outputs, but it cannot spend or sign anything. It is still secret:
//! whoever holds it can read every shielded output sent to the wallet.
//!
//! Both come from the wallet SDK as Bech32m strings:
//!
//! - `mn_shield-esk...` for the viewing key;
//! - `mn_shield-addr...` for the shielded address, optionally with a network
//!   segment such as `mn_shield-addr_preprod...`.
//!
//! The address is public; the viewing key is not. This module reads both,
//! checks that they belong together, and keeps the key in a type that wipes
//! it on drop.

use std::collections::HashMap;
use std::env;
use std::path::Path;

use bech32::primitives::decode::CheckedHrpstring;
use bech32::Bech32m;
use midnight_serialize::Deserializable;
use zeroize::{Zeroize, Zeroizing};

const VIEWING_KEY_HRP: &str = "mn_shield-esk";
const SHIELDED_ADDRESS_HRP: &str = "mn_shield-addr";

const VIEWING_KEY_LEN: usize = 32;
const SHIELDED_ADDRESS_LEN: usize = 64;

/// A Midnight viewing key and the public coin key it can receive coins for.

pub struct ViewingKey {
    encryption_secret_key: [u8; VIEWING_KEY_LEN],
    coin_public_key: [u8; VIEWING_KEY_LEN],
}

impl ViewingKey {
    /// Build a key from its raw bytes.
    pub fn new(
        encryption_secret_key: [u8; VIEWING_KEY_LEN],
        coin_public_key: [u8; VIEWING_KEY_LEN],
    ) -> Self {
        Self {
            encryption_secret_key,
            coin_public_key,
        }
    }

    pub fn encryption_secret_key(&self) -> &[u8; VIEWING_KEY_LEN] {
        &self.encryption_secret_key
    }

    pub fn coin_public_key(&self) -> &[u8; VIEWING_KEY_LEN] {
        &self.coin_public_key
    }

    /// Read a viewing key and its shielded address from their Bech32m forms,
    /// and check that they belong together.
    pub fn parse(viewing_key: &str, shielded_address: &str) -> Result<Self, String> {
        let (viewing_hrp, viewing_bytes) = decode(viewing_key, "viewing key", VIEWING_KEY_HRP)?;
        let viewing_bytes = Zeroizing::new(viewing_bytes);
        let (address_hrp, address_bytes) =
            decode(shielded_address, "shielded address", SHIELDED_ADDRESS_HRP)?;

        if address_bytes.len() != SHIELDED_ADDRESS_LEN {
            return Err(format!(
                "the shielded address holds {} bytes, not {SHIELDED_ADDRESS_LEN}",
                address_bytes.len()
            ));
        }

        let coin_public_key: [u8; VIEWING_KEY_LEN] = address_bytes[..VIEWING_KEY_LEN]
            .try_into()
            .expect("the address is longer than the key");
        let address_encryption_public_key: [u8; VIEWING_KEY_LEN] = address_bytes[VIEWING_KEY_LEN..]
            .try_into()
            .expect("the address is longer than the key");

        let mut candidates = secret_candidates(viewing_bytes.as_slice());
        let mut last_error = "it is not a valid Zswap encryption secret key".to_string();

        for secret in &candidates {
            match check_secret(secret, &address_encryption_public_key) {
                Ok(()) => {
                    let key = Self::new(*secret, coin_public_key);

                    for secret in &mut candidates {
                        secret.zeroize();
                    }

                    return Ok(key);
                }
                Err(why) => last_error = why,
            }
        }

        for secret in &mut candidates {
            secret.zeroize();
        }

        Err(format!(
            "the viewing key ({viewing_hrp}) and shielded address ({address_hrp}) do not \
             belong together: {last_error}"
        ))
    }
}

impl Drop for ViewingKey {
    fn drop(&mut self) {
        self.encryption_secret_key.zeroize();
    }
}

/// The environment file and the process environment, with the process taking
/// precedence.
struct EnvFile(HashMap<String, String>);

impl EnvFile {
    fn load(path: &Path) -> Result<Self, String> {
        let mut values = HashMap::new();

        let entries = dotenvy::from_path_iter(path).map_err(|error| env_file_error(path, error))?;

        for entry in entries {
            let (name, value) = entry.map_err(|error| env_file_error(path, error))?;
            values.insert(name, value);
        }

        Ok(Self(values))
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
}

impl Drop for EnvFile {
    fn drop(&mut self) {
        for value in self.0.values_mut() {
            value.zeroize();
        }
    }
}

/// Resolve a viewing key and shielded address from environment variables,
/// optionally reading the variables from `env_file` when they are not in the
/// process environment.
pub fn resolve(
    viewing_key_env: &str,
    shielded_address_env: &str,
    env_file: Option<&Path>,
) -> Result<ViewingKey, String> {
    let file = match env_file {
        Some(path) => Some(EnvFile::load(path)?),
        None => None,
    };

    let mut viewing_key = lookup(viewing_key_env, file.as_ref(), env_file)?;
    let shielded_address = lookup(shielded_address_env, file.as_ref(), env_file)?;

    let key = ViewingKey::parse(viewing_key.trim(), shielded_address.trim());
    viewing_key.zeroize();
    key
}

fn lookup(name: &str, file: Option<&EnvFile>, path: Option<&Path>) -> Result<String, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        Ok(_) => Err(format!(
            "the environment variable {name} is empty{}",
            source(path)
        )),
        Err(env::VarError::NotPresent) => file
            .and_then(|file| file.get(name))
            .filter(|value| !value.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| format!("the environment variable {name} is not set{}", source(path))),
        Err(env::VarError::NotUnicode(_)) => Err(format!(
            "the environment variable {name} is not valid Unicode{}",
            source(path)
        )),
    }
}

/// A file error that never repeats a line from the file: a malformed `.env`
/// line can hold a viewing key.
fn env_file_error(path: &Path, error: dotenvy::Error) -> String {
    match error {
        dotenvy::Error::LineParse(_, at) => format!(
            "cannot read the viewing keys file {}: a line is malformed at byte {at}",
            path.display()
        ),
        other => format!(
            "cannot read the viewing keys file {}: {other}",
            path.display()
        ),
    }
}

fn source(path: Option<&Path>) -> String {
    match path {
        Some(path) => format!(" (checked the process environment and {})", path.display()),
        None => " (checked the process environment)".into(),
    }
}

fn decode(text: &str, what: &str, expected: &str) -> Result<(String, Vec<u8>), String> {
    let parsed = CheckedHrpstring::new::<Bech32m>(text)
        .map_err(|error| format!("the {what} is not a Bech32m string: {error}"))?;

    let hrp = parsed.hrp().to_lowercase();

    if !has_hrp(&hrp, expected) {
        return Err(format!(
            "the {what} has the prefix {hrp}, not {expected} or {expected}_<network>"
        ));
    }

    Ok((hrp, parsed.byte_iter().collect()))
}

fn has_hrp(hrp: &str, expected: &str) -> bool {
    hrp == expected
        || hrp
            .strip_prefix(expected)
            .is_some_and(|suffix| suffix.starts_with('_') && suffix.len() > 1)
}

/// The wallet serializes the encryption secret key as the ledger's untagged
/// form: a SCALE compact big integer, 32 or 33 bytes for a Jubjub scalar.
/// Some wallets also write the raw 32-byte field representation, so try that
/// too. Each candidate is checked against the address before use.
fn secret_candidates(bytes: &[u8]) -> Vec<[u8; VIEWING_KEY_LEN]> {
    let mut candidates = Vec::new();

    if let Ok(compact) = decode_compact(bytes) {
        candidates.push(compact);
    }

    if let Ok(raw) = <[u8; VIEWING_KEY_LEN]>::try_from(bytes) {
        candidates.push(raw);

        let mut reversed = raw;
        reversed.reverse();
        candidates.push(reversed);
    }

    candidates.dedup();
    candidates
}

fn decode_compact(bytes: &[u8]) -> Result<[u8; VIEWING_KEY_LEN], String> {
    let mut value = [0u8; VIEWING_KEY_LEN];

    let Some(first) = bytes.first().copied() else {
        return Err("the viewing key is empty".into());
    };

    match first & 3 {
        0 => {
            if bytes.len() != 1 {
                return Err("the viewing key has trailing bytes".into());
            }
            value[0] = first >> 2;
        }
        1 => {
            if bytes.len() != 2 {
                return Err("the viewing key has the wrong length".into());
            }
            let low = u32::from(first >> 2) | u32::from(bytes[1]) << 6;
            value[..4].copy_from_slice(&low.to_le_bytes());
        }
        2 => {
            if bytes.len() != 4 {
                return Err("the viewing key has the wrong length".into());
            }
            let low = u32::from(first >> 2)
                | u32::from(bytes[1]) << 6
                | u32::from(bytes[2]) << 14
                | u32::from(bytes[3]) << 22;
            value[..4].copy_from_slice(&low.to_le_bytes());
        }
        3 => {
            let tail = usize::from(first >> 2);
            if bytes.len() != 5 + tail {
                return Err("the viewing key has the wrong length".into());
            }

            let mut little = Vec::with_capacity(4 + tail);
            little.extend_from_slice(&bytes[1..5]);
            little.extend_from_slice(&bytes[5..]);

            if little.len() > VIEWING_KEY_LEN {
                return Err("the viewing key is larger than a Zswap encryption secret key".into());
            }

            value[..little.len()].copy_from_slice(&little);
            little.zeroize();
        }
        _ => unreachable!(),
    }

    Ok(value)
}

/// Check that `secret` can decrypt outputs addressed to `address_public_key`.
///
/// The encryption key must parse with both ledger versions Oura reads, and its
/// public key must be the second half of the shielded address.
fn check_secret(
    secret: &[u8; VIEWING_KEY_LEN],
    address_public_key: &[u8; VIEWING_KEY_LEN],
) -> Result<(), String> {
    let v9 = midnight_transient_crypto::encryption::SecretKey::from_repr(secret)
        .into_option()
        .ok_or("it is not a valid Zswap encryption secret key")?;
    let v8 = midnight_transient_crypto_v8::encryption::SecretKey::from_repr(secret)
        .into_option()
        .ok_or("it is not a valid Zswap encryption secret key")?;

    let v9_address = midnight_transient_crypto::encryption::PublicKey::deserialize(
        &mut &address_public_key[..],
        0,
    )
    .map_err(|_| "the shielded address has an invalid encryption public key")?;
    let v8_address = midnight_transient_crypto_v8::encryption::PublicKey::deserialize(
        &mut &address_public_key[..],
        0,
    )
    .map_err(|_| "the shielded address has an invalid encryption public key")?;

    if v9.public_key() != v9_address || v8.public_key() != v8_address {
        return Err("the address's encryption public key is another key's".into());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    /// A viewing key and shielded address from Midnight's documentation, for
    /// the same wallet.
    const VIEWING_KEY: &str =
        "mn_shield-esk_preprod1wwycjs08eklms3hn83c4jt5vsc2er3dkly5f03wx699c85z0ywaqwwg6fef";
    const SHIELDED_ADDRESS: &str =
        "mn_shield-addr_preprod1a4aykv8z0ghss2fj7892ug7392g73dal4dz3v35yjzx5unz6mx8t5udpkknzg3rhy2wyxjtgws7qypft8sccwe4x72pm934guhshcxsyp2my7";

    #[test]
    fn a_documented_viewing_key_and_address_pair_parses() {
        let key = ViewingKey::parse(VIEWING_KEY, SHIELDED_ADDRESS).unwrap();

        assert_eq!(key.encryption_secret_key().len(), 32);
        assert_eq!(key.coin_public_key().len(), 32);
    }

    #[test]
    fn a_32_byte_compact_viewing_key_parses() {
        let key = ViewingKey::parse(
            "mn_shield-esk_undeployed1dlyj7u8juj68fd4psnkqhjxh32sec0q480vzswg8kd485e2kljcs9ete5h",
            "mn_shield-addr_undeployed1r020sfa7jllsz0z2wqhykz8npmphsu5223nsea7vjt9ekxs5almtvtnrpgpszud4uyd0yjrlqyp7v5xvwqljsng2g79j5w4al9c4kuqy0xtw4",
        )
        .unwrap();

        assert_eq!(key.encryption_secret_key().len(), 32);
    }

    #[test]
    fn a_viewing_key_from_another_address_is_refused() {
        let other = ViewingKey::parse(
            "mn_shield-esk_undeployed1dlyj7u8juj68fd4psnkqhjxh32sec0q480vzswg8kd485e2kljcs9ete5h",
            SHIELDED_ADDRESS,
        );

        assert!(other.is_err());
    }

    #[test]
    fn a_string_of_the_wrong_kind_is_refused() {
        assert!(ViewingKey::parse(SHIELDED_ADDRESS, SHIELDED_ADDRESS).is_err());
        assert!(ViewingKey::parse(VIEWING_KEY, VIEWING_KEY).is_err());
    }

    #[test]
    fn an_environment_file_supplies_both_values() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "TEST_VIEWING_KEY={VIEWING_KEY}").unwrap();
        writeln!(file, "TEST_SHIELDED_ADDRESS={SHIELDED_ADDRESS}").unwrap();

        let key = resolve(
            "TEST_VIEWING_KEY",
            "TEST_SHIELDED_ADDRESS",
            Some(file.path()),
        )
        .unwrap();

        assert_eq!(key.encryption_secret_key().len(), 32);
    }

    #[test]
    fn a_malformed_file_does_not_repeat_a_secret_in_its_error() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "=a-secret-that-must-not-be-logged").unwrap();

        let error = match resolve(
            "TEST_MALFORMED_VIEWING_KEY",
            "TEST_MALFORMED_SHIELDED_ADDRESS",
            Some(file.path()),
        ) {
            Ok(_) => panic!("a malformed file must not resolve"),
            Err(error) => error,
        };

        assert!(!error.contains("a-secret-that-must-not-be-logged"));
    }

    #[test]
    fn a_missing_value_names_the_variable_and_the_file() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "ONLY_ONE=set").unwrap();

        let error = match resolve(
            "TEST_MISSING_VIEWING_KEY",
            "TEST_MISSING_SHIELDED_ADDRESS",
            Some(file.path()),
        ) {
            Ok(_) => panic!("a missing variable must not resolve"),
            Err(error) => error,
        };

        assert!(error.contains("TEST_MISSING_VIEWING_KEY"));
        assert!(error.contains(&file.path().display().to_string()));
    }
}
