//! A Midnight runtime's metadata, and the extrinsics and runtime events it
//! lets us read.
//!
//! SCALE, the encoding a Substrate chain uses, carries no field names and no
//! type tags. The bytes of an extrinsic make sense only next to the metadata
//! of the runtime that built the block: it lists every type, and so says how
//! to read the call an extrinsic makes, and the events the runtime recorded.
//! Reading through the metadata needs no code per runtime version, so a
//! runtime upgrade needs no new Oura.

use std::collections::BTreeMap;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, META_RESERVED};
use parity_scale_codec::{Compact, Decode};
use scale_info::{form::PortableForm, PortableRegistry, TypeDef, TypeDefPrimitive};
use scale_value::{Composite, Primitive, Value, ValueDef};
use serde_json::{json, Map, Value as Json};

use super::DecodeError;

mod events;

pub use events::{Event, Phase};

/// The format version of an extrinsic, in the low 6 bits of its first byte.
const FORMAT_VERSION: u8 = 0b0011_1111;

/// The kind of an extrinsic, in the top 2 bits of its first byte.
mod kind {
    pub const MASK: u8 = 0b1100_0000;
    /// No signature and no transaction extensions: an inherent, or a
    /// Midnight transaction. Formats 4 and 5.
    pub const BARE: u8 = 0b0000_0000;
    /// A signature, then the transaction extensions. Format 4 only.
    pub const SIGNED: u8 = 0b1000_0000;
    /// The version of its transaction extensions, then the extensions, and
    /// no signature. Format 5 only.
    pub const GENERAL: u8 = 0b0100_0000;
}

/// The transaction extension version a signed extrinsic of format 4 uses:
/// format 4 carries no version byte, and metadata version 16 lists its
/// extensions under version 0.
const SIGNED_EXTENSION_VERSION: u8 = 0;

/// The runtime metadata: the types a runtime reads and writes.
#[derive(Debug)]
pub struct Metadata {
    types: PortableRegistry,
    /// The runtime's call enum, which every extrinsic carries one of.
    call_type: u32,
    /// What a signed extrinsic carries before its transaction extensions.
    signature: Signature,
    /// The transaction extensions a signed or general extrinsic carries
    /// before its call.
    extensions: Extensions,
    /// The type of `System.Events`, the runtime events of a block, when the
    /// metadata lists it.
    events_type: Option<u32>,
}

/// The types of what a signed extrinsic carries before its transaction
/// extensions: who signed it, and the signature.
#[derive(Debug)]
struct Signature {
    address: u32,
    signature: u32,
}

/// The types of the data of an extrinsic's transaction extensions.
#[derive(Debug)]
enum Extensions {
    /// Metadata versions 14 and 15: the data of every signed extension, as
    /// one type. These versions do not say which extension version that is,
    /// so a general extrinsic cannot be read with them.
    Unversioned(u32),
    /// Metadata version 16: for each transaction extension version, the type
    /// of each extension's data, in the order the extrinsic carries them.
    ByVersion(BTreeMap<u8, Vec<u32>>),
}

/// What an extrinsic does: the pallet and call it names, and the call's
/// arguments.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    pub pallet: String,
    pub name: String,
    /// The arguments, as [`Metadata::extrinsic`] writes them.
    pub args: Map<String, Json>,
}

/// An extrinsic read with the metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct Extrinsic {
    /// Whether the extrinsic carries a signature. Midnight transactions and
    /// the node's own inherents do not.
    pub signed: bool,
    pub call: Call,
}

/// The type of the `System.Events` storage value in a metadata version's
/// list of pallets.
macro_rules! events_type {
    ($metadata:expr) => {
        $metadata
            .pallets
            .iter()
            .find(|pallet| pallet.name == "System")
            .and_then(|pallet| pallet.storage.as_ref())
            .and_then(|storage| storage.entries.iter().find(|entry| entry.name == "Events"))
            .and_then(|entry| match &entry.ty {
                frame_metadata::v14::StorageEntryType::Plain(ty) => Some(ty.id),
                _ => None,
            })
    };
}

fn unreadable(what: &str, error: impl std::fmt::Display) -> DecodeError {
    DecodeError(format!("{what}: {error}"))
}

/// The type of the parameter called `name` of the type `id`, as metadata
/// version 14 names the parts of an extrinsic.
fn type_param(types: &PortableRegistry, id: u32, name: &str) -> Result<u32, DecodeError> {
    types
        .resolve(id)
        .and_then(|ty| ty.type_params.iter().find(|param| param.name == name))
        .and_then(|param| param.ty)
        .map(|ty| ty.id)
        .ok_or_else(|| {
            DecodeError(format!(
                "the runtime metadata does not give the type of an extrinsic's {name}"
            ))
        })
}

/// The pallet, the variant and the variant's fields, of a value of an enum
/// of pallets each wrapping its own enum, as the runtime's call and event
/// enums are.
fn pallet_variant(value: &Value<u32>) -> Option<(&str, &str, &Composite<u32>)> {
    let ValueDef::Variant(pallet) = &value.value else {
        return None;
    };

    let Composite::Unnamed(inner) = &pallet.values else {
        return None;
    };

    let ValueDef::Variant(variant) = &inner.first()?.value else {
        return None;
    };

    Some((&pallet.name, &variant.name, &variant.values))
}

/// The type of each transaction extension's data, in order, for each
/// transaction extension version metadata version 16 lists.
///
/// Fails when a version names an extension the metadata does not list.
fn extensions_by_version(
    extrinsic: &frame_metadata::v16::ExtrinsicMetadata<PortableForm>,
) -> Result<BTreeMap<u8, Vec<u32>>, DecodeError> {
    extrinsic
        .transaction_extensions_by_version
        .iter()
        .map(|(&version, indexes)| {
            let types = indexes
                .iter()
                .map(|index| {
                    usize::try_from(index.0)
                        .ok()
                        .and_then(|index| extrinsic.transaction_extensions.get(index))
                        .map(|extension| extension.ty.id)
                        .ok_or_else(|| {
                            DecodeError(format!(
                                "transaction extension version {version} of the runtime metadata \
                                 names extension {}, but the metadata lists {}",
                                index.0,
                                extrinsic.transaction_extensions.len()
                            ))
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;

            Ok((version, types))
        })
        .collect()
}

impl Metadata {
    /// Reads the bytes a node gives for `state_getMetadata`. Metadata
    /// versions 14, 15 and 16 are read.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        // The first word says these are runtime metadata, not some other blob
        // the node sent. Check it before decoding the rest, so a wrong answer
        // is refused without trying to read it as metadata.
        let prefix = bytes.get(..4).ok_or_else(|| {
            DecodeError(format!(
                "the node's answer is {} bytes long, too short to be runtime metadata",
                bytes.len()
            ))
        })?;
        let magic = u32::from_le_bytes(prefix.try_into().expect("4 bytes were taken"));

        if magic != META_RESERVED {
            return Err(DecodeError(format!(
                "the node's answer is not runtime metadata: it starts with {magic:#010x}, not \
                 the metadata magic {META_RESERVED:#010x}",
            )));
        }

        let mut input = bytes;

        let prefixed = RuntimeMetadataPrefixed::decode(&mut input)
            .map_err(|error| unreadable("cannot read the runtime metadata", error))?;
        debug_assert_eq!(prefixed.0, META_RESERVED);

        // A metadata blob is one value. Bytes after it mean the node sent
        // something else, or the encoding changed, and reading them as
        // metadata would be a guess.
        if !input.is_empty() {
            return Err(DecodeError(format!(
                "the runtime metadata ends {} bytes before the answer does",
                input.len(),
            )));
        }

        match prefixed.1 {
            RuntimeMetadata::V14(metadata) => {
                // Version 14 names the parts of an extrinsic only as the
                // parameters of the extrinsic's type.
                let types = metadata.types;
                let extrinsic = metadata.extrinsic.ty.id;

                Ok(Self {
                    events_type: events_type!(metadata),
                    call_type: type_param(&types, extrinsic, "Call")?,
                    signature: Signature {
                        address: type_param(&types, extrinsic, "Address")?,
                        signature: type_param(&types, extrinsic, "Signature")?,
                    },
                    extensions: Extensions::Unversioned(type_param(&types, extrinsic, "Extra")?),
                    types,
                })
            }
            RuntimeMetadata::V15(metadata) => Ok(Self {
                events_type: events_type!(metadata),
                call_type: metadata.extrinsic.call_ty.id,
                signature: Signature {
                    address: metadata.extrinsic.address_ty.id,
                    signature: metadata.extrinsic.signature_ty.id,
                },
                extensions: Extensions::Unversioned(metadata.extrinsic.extra_ty.id),
                types: metadata.types,
            }),
            RuntimeMetadata::V16(metadata) => Ok(Self {
                events_type: events_type!(metadata),
                call_type: metadata.extrinsic.call_ty.id,
                signature: Signature {
                    address: metadata.extrinsic.address_ty.id,
                    signature: metadata.extrinsic.signature_ty.id,
                },
                extensions: Extensions::ByVersion(extensions_by_version(&metadata.extrinsic)?),
                types: metadata.types,
            }),
            other => Err(DecodeError(format!(
                "the runtime metadata is version {}; Oura reads versions 14, 15 and 16",
                other.version()
            ))),
        }
    }

    /// Reads an extrinsic as a block holds it: its length, then the
    /// extrinsic.
    ///
    /// The call's arguments, like a runtime event's fields, are always an
    /// object: named ones by their names, unnamed ones by their place from
    /// `"0"`, and none at all an empty object. So a runtime upgrade that adds
    /// an argument adds a key and moves none. Each value is written as JSON
    /// this way:
    ///
    /// - bytes, as a list or a fixed array of `u8`, are hex;
    /// - integers of up to 32 bits are numbers, wider ones are decimal text,
    ///   since a JSON reader such as JavaScript's rounds integers past 2^53;
    ///   a compact integer goes by the width of its type;
    /// - an `Option` is `null` or its value;
    /// - an enum variant without fields is its name, otherwise an object
    ///   with its name as the only key;
    /// - a struct with named fields is an object, one with a single unnamed
    ///   field is that field, one with several is a list;
    /// - lists, arrays and tuples are lists.
    pub fn extrinsic(&self, bytes: &[u8]) -> Result<Extrinsic, DecodeError> {
        let mut input = bytes;

        let length = Compact::<u32>::decode(&mut input)
            .map_err(|error| unreadable("an extrinsic has no length", error))?;

        if length.0 as usize != input.len() {
            return Err(DecodeError(format!(
                "an extrinsic says it is {} bytes long, but it is {}",
                length.0,
                input.len()
            )));
        }

        let (&first, rest) = input
            .split_first()
            .ok_or_else(|| DecodeError("an extrinsic is empty".into()))?;
        input = rest;

        // The first byte is the extrinsic's kind, then its format version.
        // Formats 4 and 5 write a bare extrinsic the same way: that byte,
        // then the call. Format 4 puts a signature and the transaction
        // extensions before the call of a signed one.
        let signed = match (first & kind::MASK, first & FORMAT_VERSION) {
            (kind::BARE, 4 | 5) => false,
            (kind::SIGNED, 4) => {
                for (part, ty) in [
                    ("signer", self.signature.address),
                    ("signature", self.signature.signature),
                ] {
                    self.value(&mut input, ty).map_err(|error| {
                        unreadable(&format!("cannot read an extrinsic's {part}"), error)
                    })?;
                }

                match &self.extensions {
                    Extensions::Unversioned(extra) => {
                        self.value(&mut input, *extra).map_err(|error| {
                            unreadable("cannot read an extrinsic's signed extensions", error)
                        })?;
                    }
                    Extensions::ByVersion(by_version) => {
                        self.transaction_extensions(
                            &mut input,
                            by_version,
                            SIGNED_EXTENSION_VERSION,
                        )?;
                    }
                }

                true
            }
            // Format 5 puts the version of the transaction extensions, then
            // their data, before the call of a general extrinsic. Metadata
            // versions 14 and 15 list one set of extensions and do not say
            // which version it is, so its data cannot be read for sure.
            (kind::GENERAL, 5) => {
                let Extensions::ByVersion(by_version) = &self.extensions else {
                    return Err(DecodeError(
                        "a general extrinsic, not supported yet: its transaction extensions \
                         cannot be read with metadata version 14 or 15"
                            .into(),
                    ));
                };

                let (&version, rest) = input.split_first().ok_or_else(|| {
                    DecodeError(
                        "a general extrinsic ends before its transaction extension version".into(),
                    )
                })?;
                input = rest;

                self.transaction_extensions(&mut input, by_version, version)?;

                false
            }
            _ => {
                return Err(DecodeError(format!(
                    "an extrinsic starts with {first:#04x}, which is not an extrinsic format \
                     Oura reads: bare in format 4 or 5, signed in format 4, or general in format 5"
                )))
            }
        };

        let call = self.last_value(input, self.call_type, "an extrinsic's call")?;

        Ok(Extrinsic {
            signed,
            call: self.call(call)?,
        })
    }

    /// Reads the data of the transaction extensions of `version` from the
    /// start of `input`, and moves `input` past them.
    fn transaction_extensions(
        &self,
        input: &mut &[u8],
        by_version: &BTreeMap<u8, Vec<u32>>,
        version: u8,
    ) -> Result<(), DecodeError> {
        let types = by_version.get(&version).ok_or_else(|| {
            DecodeError(format!(
                "an extrinsic's transaction extensions are version {version}, which the runtime \
                 metadata does not list"
            ))
        })?;

        for &ty in types {
            self.value(input, ty).map_err(|error| {
                unreadable(
                    &format!(
                        "cannot read an extrinsic's transaction extensions of version {version}"
                    ),
                    error,
                )
            })?;
        }

        Ok(())
    }

    /// Reads a value of type `ty` from the start of `input`, and moves
    /// `input` past it.
    fn value(&self, input: &mut &[u8], ty: u32) -> Result<Value<u32>, DecodeError> {
        scale_value::scale::decode_as_type(input, ty, &self.types)
            .map_err(|error| DecodeError(error.to_string()))
    }

    /// Reads a value of type `ty` that takes all of `input`. `what` names
    /// the value in errors.
    fn last_value(&self, mut input: &[u8], ty: u32, what: &str) -> Result<Value<u32>, DecodeError> {
        let value = self
            .value(&mut input, ty)
            .map_err(|error| unreadable(&format!("cannot read {what}"), error))?;

        if !input.is_empty() {
            return Err(DecodeError(format!(
                "{} bytes are left over after {what}",
                input.len()
            )));
        }

        Ok(value)
    }

    /// The call in a value of the runtime's call enum: an enum of pallets,
    /// each wrapping that pallet's own enum of calls.
    fn call(&self, value: Value<u32>) -> Result<Call, DecodeError> {
        let (pallet, name, args) = pallet_variant(&value)
            .ok_or_else(|| DecodeError("an extrinsic's call is not a pallet's call".into()))?;

        Ok(Call {
            pallet: pallet.to_owned(),
            name: name.to_owned(),
            args: self.by_name(args),
        })
    }

    /// The fields of a call or a runtime event as an object, as
    /// [`Metadata::extrinsic`] describes: named fields by their names,
    /// unnamed ones by their place, from `"0"`.
    fn by_name(&self, fields: &Composite<u32>) -> Map<String, Json> {
        match fields {
            Composite::Named(fields) => fields
                .iter()
                .map(|(name, value)| (name.clone(), self.json(value)))
                .collect(),
            Composite::Unnamed(fields) => fields
                .iter()
                .enumerate()
                .map(|(i, value)| (i.to_string(), self.json(value)))
                .collect(),
        }
    }

    fn type_def(&self, id: u32) -> Option<&TypeDef<PortableForm>> {
        self.types.resolve(id).map(|ty| &ty.type_def)
    }

    /// A decoded value as JSON, as [`Metadata::extrinsic`] describes.
    fn json(&self, value: &Value<u32>) -> Json {
        match &value.value {
            ValueDef::Primitive(primitive) => self.primitive(primitive, value.context),
            ValueDef::BitSequence(bits) => {
                Json::String(bits.iter().map(|bit| if bit { '1' } else { '0' }).collect())
            }
            ValueDef::Variant(variant) => {
                if self.is_option(value.context) {
                    return match variant.name.as_str() {
                        "None" => Json::Null,
                        _ => self.fields(&variant.values),
                    };
                }

                if variant.values.is_empty() {
                    Json::String(variant.name.clone())
                } else {
                    json!({ variant.name.as_str(): self.fields(&variant.values) })
                }
            }
            ValueDef::Composite(composite) => match self.type_def(value.context) {
                Some(TypeDef::Sequence(_) | TypeDef::Array(_) | TypeDef::Tuple(_)) => {
                    let Composite::Unnamed(items) = composite else {
                        return self.fields(composite);
                    };

                    match self.bytes(value.context, items) {
                        Some(bytes) => Json::String(hex::encode(bytes)),
                        None => Json::Array(items.iter().map(|item| self.json(item)).collect()),
                    }
                }
                _ => self.fields(composite),
            },
        }
    }

    /// The fields of a struct or of an enum variant inside a value.
    fn fields(&self, composite: &Composite<u32>) -> Json {
        match composite {
            Composite::Named(fields) => Json::Object(
                fields
                    .iter()
                    .map(|(name, value)| (name.clone(), self.json(value)))
                    .collect(),
            ),
            Composite::Unnamed(values) => match values.as_slice() {
                [] => Json::Null,
                [only] => self.json(only),
                many => Json::Array(many.iter().map(|value| self.json(value)).collect()),
            },
        }
    }

    /// The bytes of a list, when the list's type is a list of `u8`.
    fn bytes(&self, list_type: u32, items: &[Value<u32>]) -> Option<Vec<u8>> {
        let element = match self.type_def(list_type)? {
            TypeDef::Sequence(sequence) => sequence.type_param.id,
            TypeDef::Array(array) => array.type_param.id,
            _ => return None,
        };

        if !matches!(
            self.type_def(element)?,
            TypeDef::Primitive(TypeDefPrimitive::U8)
        ) {
            return None;
        }

        items
            .iter()
            .map(|item| match item.value {
                ValueDef::Primitive(Primitive::U128(byte)) => u8::try_from(byte).ok(),
                _ => None,
            })
            .collect()
    }

    fn is_option(&self, id: u32) -> bool {
        self.types
            .resolve(id)
            .is_some_and(|ty| ty.path.segments == ["Option"])
    }

    /// Whether an integer type has at most 32 bits, so that it is written as
    /// a JSON number that any JSON reader reads exactly.
    fn fits_a_json_number(&self, id: u32) -> bool {
        use TypeDefPrimitive::*;

        match self.type_def(id) {
            Some(TypeDef::Compact(compact)) => self.fits_a_json_number(compact.type_param.id),
            Some(TypeDef::Primitive(U8 | U16 | U32 | I8 | I16 | I32)) => true,
            _ => false,
        }
    }

    fn primitive(&self, primitive: &Primitive, type_id: u32) -> Json {
        match primitive {
            Primitive::Bool(value) => Json::Bool(*value),
            Primitive::Char(value) => Json::String(value.to_string()),
            Primitive::String(value) => Json::String(value.clone()),
            Primitive::U128(value) => match u64::try_from(*value) {
                Ok(small) if self.fits_a_json_number(type_id) => json!(small),
                _ => Json::String(value.to_string()),
            },
            Primitive::I128(value) => match i64::try_from(*value) {
                Ok(small) if self.fits_a_json_number(type_id) => json!(small),
                _ => Json::String(value.to_string()),
            },
            Primitive::U256(bytes) | Primitive::I256(bytes) => Json::String(hex::encode(bytes)),
        }
    }
}

/// Fixtures and helpers the tests of this module and of [`events`] share.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::midnight::parse_hash;
    use crate::midnight::tests::{fixture, fixture_file, fixture_from, fixture_hash};
    use crate::midnight::Block;

    /// The metadata of the Midnight preprod runtime, spec version 2001100.
    pub(super) fn preprod_metadata() -> Metadata {
        let hex = include_str!("../../tests/midnight/preprod_metadata.hex");
        let bytes = hex::decode(hex.trim().trim_start_matches("0x")).unwrap();

        Metadata::decode(&bytes).unwrap()
    }

    /// The metadata bytes the preprod node answers with, as they arrive.
    fn preprod_metadata_bytes() -> Vec<u8> {
        let hex = include_str!("../../tests/midnight/preprod_metadata.hex");
        hex::decode(hex.trim().trim_start_matches("0x")).unwrap()
    }

    /// The metadata fixture of the runtime with spec version `spec_version`.
    fn metadata_bytes(spec_version: u32) -> Vec<u8> {
        let hex = match spec_version {
            1_000_000 => include_str!("../../tests/midnight/metadata_1000000.hex"),
            1_000_300 => include_str!("../../tests/midnight/metadata_1000300.hex"),
            2_001_100 => include_str!("../../tests/midnight/metadata_2001100.hex"),
            other => panic!("no metadata fixture for spec version {other}"),
        };

        hex::decode(hex.trim().trim_start_matches("0x")).unwrap()
    }

    fn metadata_for(spec_version: u32) -> Metadata {
        Metadata::decode(&metadata_bytes(spec_version)).unwrap()
    }

    #[test]
    fn an_answer_too_short_for_the_metadata_magic_is_refused() {
        for bytes in [&b""[..], &b"\x6d"[..], &b"\x6d\x65\x74"[..]] {
            let Err(error) = Metadata::decode(bytes) else {
                panic!("the metadata was accepted");
            };
            let error = error.to_string();

            assert!(
                error.contains("too short to be runtime metadata"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_wrong_magic_is_refused_before_the_metadata_is_decoded() {
        // A wrong magic followed by a byte that could not be metadata.
        let Err(error) = Metadata::decode(&[0xef, 0xbe, 0xad, 0xde, 0xff]) else {
            panic!("the metadata was accepted");
        };
        let error = error.to_string();

        assert!(error.contains("not runtime metadata"), "{error}");
        assert!(error.contains("0xdeadbeef"), "{error}");
        assert!(
            !error.contains("cannot read the runtime metadata"),
            "{error}"
        );
    }

    #[test]
    fn an_answer_that_is_not_runtime_metadata_is_refused() {
        let mut bytes = preprod_metadata_bytes();
        bytes[..4].copy_from_slice(&0xdead_beefu32.to_le_bytes());

        let Err(error) = Metadata::decode(&bytes) else {
            panic!("the metadata was accepted");
        };

        assert!(
            error.to_string().contains("not runtime metadata"),
            "{error}"
        );
    }

    #[test]
    fn an_answer_with_the_metadata_magic_is_decoded() {
        let bytes = preprod_metadata_bytes();

        assert_eq!(&bytes[..4], &META_RESERVED.to_le_bytes());
        assert!(Metadata::decode(&bytes).is_ok());
    }

    #[test]
    fn metadata_with_bytes_after_it_is_refused() {
        let mut bytes = preprod_metadata_bytes();
        bytes.push(0);

        let Err(error) = Metadata::decode(&bytes) else {
            panic!("the metadata was accepted");
        };

        assert!(error.to_string().contains("ends 1 bytes before"), "{error}");
    }

    #[test]
    fn a_cut_metadata_blob_is_refused() {
        let mut bytes = preprod_metadata_bytes();
        bytes.truncate(bytes.len() / 2);

        let Err(error) = Metadata::decode(&bytes) else {
            panic!("the metadata was accepted");
        };

        assert!(
            error
                .to_string()
                .contains("cannot read the runtime metadata"),
            "{error}"
        );
    }

    /// The value of `System.Events` in the state of the preprod block at
    /// `height`, as a preprod node gives it.
    pub(super) fn preprod_events(height: u64) -> Vec<u8> {
        hex::decode(
            fixture(height)["events"]
                .as_str()
                .unwrap()
                .trim_start_matches("0x"),
        )
        .unwrap()
    }

    /// The preprod block at `height`, as the chain stores it.
    fn raw(height: u64) -> Vec<u8> {
        hex::decode(fixture(height)["raw"].as_str().unwrap()).unwrap()
    }

    fn calls(height: u64) -> Vec<Extrinsic> {
        let metadata = preprod_metadata();
        let block = Block::decode(&raw(height)).unwrap();

        block
            .extrinsics
            .iter()
            .map(|extrinsic| metadata.extrinsic(extrinsic).unwrap())
            .collect()
    }

    fn names(extrinsics: &[Extrinsic]) -> Vec<String> {
        extrinsics
            .iter()
            .map(|extrinsic| format!("{}.{}", extrinsic.call.pallet, extrinsic.call.name))
            .collect()
    }

    #[test]
    fn a_real_block_reads_back_its_header() {
        let block = Block::decode(&raw(3379902)).unwrap();
        let header = &block.header;

        assert_eq!(header.number, 3379902);
        assert_eq!(header.hash(), fixture_hash(3379902));
        assert_eq!(header.parent_hash, fixture_hash(3379901));
        assert_eq!(
            hex::encode(header.state_root),
            "75af5c4a040769291d800cf943ddeca5c6f30bf32ca8bf6bc712869c12d08b05"
        );
        assert_eq!(
            hex::encode(header.extrinsics_root),
            "b1685348db4e2d44e6344309f61adac51aba2a621584e52e746f6f089c9ec23f"
        );
        assert_eq!(header.runtime_version(), Some(2001100));
        assert_eq!(block.extrinsics.len(), 4);
    }

    #[test]
    fn every_fixture_block_reads_back_to_the_same_bytes() {
        for height in 3379899..=3379903 {
            let block = Block::decode(&raw(height)).unwrap();

            assert_eq!(block.hash(), fixture_hash(height), "height {height}");
            assert_eq!(block.encode(), raw(height), "height {height}");
        }
    }

    #[test]
    fn a_real_block_s_extrinsics_read_as_their_calls() {
        let extrinsics = calls(3379902);
        let names = names(&extrinsics);

        assert_eq!(names.len(), 4, "{names:?}");
        assert_eq!(names[0], "Timestamp.set");
        assert_eq!(names[3], "Midnight.send_mn_transaction");
        assert!(extrinsics.iter().all(|extrinsic| !extrinsic.signed));
    }

    #[test]
    fn the_timestamp_is_the_aura_slot_times_the_slot_duration() {
        // The block's Aura pre-runtime digest names slot 0x11d372bc, and a
        // Midnight slot lasts 6 seconds.
        let now = 0x11d3_72bc_u64 * 6000;

        let extrinsics = calls(3379902);

        assert_eq!(extrinsics[0].call.args["now"], json!(now.to_string()));
    }

    #[test]
    fn a_midnight_transaction_is_its_bytes_in_hex() {
        let extrinsics = calls(3379902);
        let transaction = extrinsics[3].call.args["midnight_tx"].as_str().unwrap();

        assert!(
            transaction.starts_with(&hex::encode("midnight:transaction[v12]")),
            "{}",
            &transaction[..80]
        );
    }

    #[test]
    fn every_fixture_block_s_extrinsics_read() {
        for height in 3379899..=3379903 {
            let extrinsics = calls(height);

            assert_eq!(names(&extrinsics)[0], "Timestamp.set", "height {height}");
        }
    }

    fn decode_hex(text: &str) -> Vec<u8> {
        hex::decode(text.trim_start_matches("0x")).unwrap()
    }

    #[test]
    fn every_network_fixture_block_reads_back_to_the_same_bytes() {
        for name in ["mainnet_blocks.json", "preview_blocks.json"] {
            for entry in fixture_file(name) {
                let height = entry["height"].as_u64().unwrap();
                let block = Block::from_json(&entry["chain_getBlock"]).unwrap();
                let raw = decode_hex(entry["raw"].as_str().unwrap());
                let hash = parse_hash(entry["hash"].as_str().unwrap()).unwrap();

                assert_eq!(block.encode(), raw, "{name} height {height}");
                assert_eq!(block.hash(), hash, "{name} height {height}");
                assert_eq!(
                    Block::decode(&raw).unwrap(),
                    block,
                    "{name} height {height}"
                );
            }
        }
    }

    #[test]
    fn every_network_fixture_block_s_extrinsics_and_events_read() {
        for name in [
            "preprod_blocks.json",
            "mainnet_blocks.json",
            "preview_blocks.json",
        ] {
            for entry in fixture_file(name) {
                let height = entry["height"].as_u64().unwrap();
                let raw = decode_hex(entry["raw"].as_str().unwrap());
                let block = Block::decode(&raw).unwrap();
                let spec_version = block.header.runtime_version().unwrap();
                let metadata = if name == "preprod_blocks.json" {
                    preprod_metadata()
                } else {
                    metadata_for(spec_version)
                };

                for (index, extrinsic) in block.extrinsics.iter().enumerate() {
                    metadata.extrinsic(extrinsic).unwrap_or_else(|error| {
                        panic!("{name} height {height} extrinsic {index}: {error}")
                    });
                }

                metadata
                    .events(&decode_hex(entry["events"].as_str().unwrap()))
                    .unwrap_or_else(|error| panic!("{name} height {height} events: {error}"));
            }
        }
    }

    #[test]
    fn real_v16_metadata_fixtures_decode() {
        for spec_version in [1_000_000, 1_000_300, 2_001_100] {
            let bytes = metadata_bytes(spec_version);

            assert_eq!(bytes[4], 16, "spec version {spec_version}");
            Metadata::decode(&bytes).unwrap();
        }
    }

    #[test]
    fn devnet_fixture_blocks_extrinsics_and_events_read() {
        for entry in fixture_file("devnet_blocks.json") {
            let height = entry["height"].as_u64().unwrap();
            let spec_version = u32::try_from(entry["spec_version"].as_u64().unwrap()).unwrap();
            let metadata = metadata_for(spec_version);

            for (index, extrinsic) in entry["extrinsics"].as_array().unwrap().iter().enumerate() {
                let bytes = decode_hex(extrinsic.as_str().unwrap());
                metadata.extrinsic(&bytes).unwrap_or_else(|error| {
                    panic!("devnet height {height} extrinsic {index}: {error}")
                });
            }

            if let Some(events) = entry["events"].as_str() {
                metadata
                    .events(&decode_hex(events))
                    .unwrap_or_else(|error| panic!("devnet height {height} events: {error}"));
            }
        }
    }

    #[test]
    fn devnet_block_has_system_and_midnight_transactions() {
        let entry = fixture_from("devnet_blocks.json", 0);
        let metadata = metadata_for(1000300);
        let extrinsics: Vec<_> = entry["extrinsics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hex| {
                metadata
                    .extrinsic(&decode_hex(hex.as_str().unwrap()))
                    .unwrap()
            })
            .collect();
        let names = names(&extrinsics);

        assert!(
            names
                .iter()
                .filter(|name| name.as_str() == "MidnightSystem.send_mn_system_transaction")
                .count()
                >= 3,
            "{names:?}"
        );
        assert!(
            names
                .iter()
                .filter(|name| name.as_str() == "Midnight.send_mn_transaction")
                .count()
                >= 2,
            "{names:?}"
        );
    }

    /// The Timestamp.set extrinsic of block 3379902, in format 4 and
    /// signed, as hand-encoded parts of a Substrate signed extrinsic.
    fn signed_timestamp() -> Vec<u8> {
        let unsigned = Block::decode(&raw(3379902)).unwrap().extrinsics.remove(0);
        // The length (1 byte), then the version (1 byte), then the call.
        let call = &unsigned[2..];

        let mut body = vec![0x84];
        // MultiAddress::Id, an account id of 32 bytes.
        body.push(0x00);
        body.extend([0x11; 32]);
        // MultiSignature::Sr25519, 64 bytes.
        body.push(0x01);
        body.extend([0x22; 64]);
        body.extend(signed_extensions());
        body.extend_from_slice(call);

        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend(body);
        extrinsic
    }

    /// The extra data each of the preprod runtime's signed extensions adds
    /// to a signed extrinsic, as an immortal extrinsic with nonce 0 adds it.
    fn signed_extensions() -> Vec<u8> {
        let metadata = preprod_metadata();
        let Extensions::Unversioned(extra) = metadata.extensions else {
            panic!("the preprod metadata is version 14");
        };
        let extra = metadata.types.resolve(extra).unwrap();

        let TypeDef::Tuple(extensions) = &extra.type_def else {
            panic!("the extra data is not a tuple: {:?}", extra.type_def);
        };

        extensions
            .fields
            .iter()
            .map(|field| {
                let ty = metadata.types.resolve(field.id).unwrap();
                let name = ty.path.segments.last().unwrap().as_str();

                match name {
                    // An immortal era is one zero byte, and a nonce of 0 is
                    // one zero byte in compact form.
                    "CheckMortality" | "CheckNonce" => vec![0x00],
                    // Each of these adds nothing to the extrinsic.
                    "AuthorizeCall" | "CheckNonZeroSender" | "CheckSpecVersion"
                    | "CheckTxVersion" | "CheckGenesis" | "CheckWeight" | "CheckCallFilter"
                    | "CheckThrottle" | "WeightReclaim" => vec![],
                    other => panic!("a signed extension the test does not know: {other}"),
                }
            })
            .collect::<Vec<_>>()
            .concat()
    }

    use parity_scale_codec::Encode;

    #[test]
    fn a_signed_extrinsic_reads_as_its_call_and_says_it_is_signed() {
        let extrinsic = preprod_metadata().extrinsic(&signed_timestamp()).unwrap();

        assert!(extrinsic.signed);
        assert_eq!(extrinsic.call.pallet, "Timestamp");
        assert_eq!(extrinsic.call.name, "set");
        assert_eq!(
            extrinsic.call.args["now"],
            json!((0x11d3_72bc_u64 * 6000).to_string())
        );
    }

    #[test]
    fn an_extrinsic_with_the_wrong_length_is_an_error() {
        let mut extrinsic = Block::decode(&raw(3379902)).unwrap().extrinsics.remove(0);
        extrinsic.push(0);

        let error = preprod_metadata().extrinsic(&extrinsic).unwrap_err();

        assert!(error.to_string().contains("long"), "{error}");
    }

    #[test]
    fn an_extrinsic_of_an_unknown_format_is_an_error() {
        // Length 2, then format 3, then a byte.
        let error = preprod_metadata()
            .extrinsic(&[0x08, 0x03, 0x00])
            .unwrap_err();

        assert!(error.to_string().contains("0x03"), "{error}");
    }

    /// The Timestamp.set extrinsic of block 3379902 with `first` as its
    /// first byte, in place of format 5 bare, as preprod writes it.
    fn timestamp_starting_with(first: u8) -> Vec<u8> {
        let mut extrinsic = Block::decode(&raw(3379902)).unwrap().extrinsics.remove(0);
        // The length is one byte, then the format.
        assert_eq!(extrinsic[1], 0x05);
        extrinsic[1] = first;
        extrinsic
    }

    #[test]
    fn a_bare_extrinsic_of_format_4_reads_as_its_call() {
        // Preprod writes format 5; format 4 writes a bare extrinsic the same.
        let extrinsic = preprod_metadata()
            .extrinsic(&timestamp_starting_with(0x04))
            .unwrap();

        assert!(!extrinsic.signed);
        assert_eq!(extrinsic.call.name, "set");
    }

    #[test]
    fn a_general_extrinsic_is_refused_as_not_supported_yet() {
        // Format 5, kind 1: general. Its transaction extensions' version and
        // data come before the call, and metadata versions 14 and 15 do not
        // say which extensions each version has.
        let mut extrinsic = vec![0x45, 0x00];
        extrinsic.extend_from_slice(&timestamp_starting_with(0x05)[2..]);

        let mut prefixed = vec![];
        Compact(extrinsic.len() as u32).encode_to(&mut prefixed);
        prefixed.extend(extrinsic);

        let error = preprod_metadata().extrinsic(&prefixed).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("general extrinsic, not supported yet"),
            "{error}"
        );
    }

    #[test]
    fn kinds_that_do_not_go_with_their_format_are_an_error() {
        // Signed in format 5, general in format 4, and kind 3, which no
        // format has.
        for first in [0x85, 0x44, 0xc4] {
            let error = preprod_metadata()
                .extrinsic(&timestamp_starting_with(first))
                .unwrap_err();

            assert!(
                error.to_string().contains(&format!("{first:#04x}")),
                "{error}"
            );
        }
    }

    #[test]
    fn a_call_cut_short_is_an_error() {
        let extrinsic = Block::decode(&raw(3379902)).unwrap().extrinsics.remove(3);

        // The same extrinsic, its length cut by 10 bytes and its end with it.
        let mut input = &extrinsic[..];
        let length = Compact::<u32>::decode(&mut input).unwrap().0;
        let mut short = vec![];
        Compact(length - 10).encode_to(&mut short);
        short.extend_from_slice(&input[..input.len() - 10]);

        assert!(preprod_metadata().extrinsic(&short).is_err());
    }

    use scale_info::build::{Fields, Variants};
    use scale_info::{Path, PortableRegistryBuilder, Type};

    /// A type of the hand-made metadata below.
    fn named(
        name: &str,
    ) -> scale_info::build::TypeBuilder<PortableForm, scale_info::build::state::PathAssigned> {
        Type::builder_portable().path(Path::from_segments_unchecked([name.to_owned()]))
    }

    /// Hand-made metadata whose call enum is `RuntimeCall`, with one pallet,
    /// `Utility`, at index 0, whose calls are `call`. `call` gets the id of
    /// `Call` and registers it and any other type.
    fn hand_made(call: impl FnOnce(&mut PortableRegistryBuilder, u32)) -> Metadata {
        let mut types = PortableRegistryBuilder::new();

        let runtime_call = types.next_type_id();
        let utility_call = runtime_call + 1;

        types.register_type(named("RuntimeCall").variant(Variants::new().variant(
            "Utility".into(),
            |variant| {
                variant
                    .index(0)
                    .fields(Fields::unnamed().field_portable(|field| field.ty(utility_call)))
            },
        )));
        call(&mut types, runtime_call);

        Metadata {
            types: types.finish(),
            events_type: None,
            call_type: runtime_call,
            // Only unsigned extrinsics are read with it.
            signature: Signature {
                address: runtime_call,
                signature: runtime_call,
            },
            extensions: Extensions::Unversioned(runtime_call),
        }
    }

    /// Hand-made metadata where `Utility.nest` takes a call, as
    /// `Utility.batch` or `Sudo.sudo` take a `Box<RuntimeCall>`, and
    /// `Utility.leaf` takes nothing.
    fn nesting_metadata() -> Metadata {
        hand_made(|types, runtime_call| {
            types.register_type(
                named("Call").variant(
                    Variants::new()
                        .variant("nest".into(), |variant| {
                            variant.index(0).fields(
                                Fields::named().field_portable(|field| {
                                    field.name("call".into()).ty(runtime_call)
                                }),
                            )
                        })
                        .variant_unit("leaf".into(), 1),
                ),
            );
        })
    }

    /// An unsigned extrinsic of `call`, a call's bytes.
    fn unsigned(call: &[u8]) -> Vec<u8> {
        let mut extrinsic = vec![];
        Compact(call.len() as u32 + 1).encode_to(&mut extrinsic);
        extrinsic.push(0x04);
        extrinsic.extend_from_slice(call);
        extrinsic
    }

    #[test]
    fn a_call_s_unnamed_arguments_are_an_object_of_them_by_place() {
        // `Utility.pair` takes two unnamed `u32`.
        let metadata = hand_made(|types, _| {
            let call = types.next_type_id();
            let number = call + 1;

            types.register_type(named("Call").variant(Variants::new().variant(
                "pair".into(),
                |variant| {
                    variant.index(0).fields(
                        Fields::unnamed()
                            .field_portable(|field| field.ty(number))
                            .field_portable(|field| field.ty(number)),
                    )
                },
            )));
            types.register_type(Type::new(
                Path::default(),
                vec![],
                TypeDefPrimitive::U32,
                vec![],
            ));
        });

        let extrinsic = metadata
            .extrinsic(&unsigned(&[0x00, 0x00, 1, 0, 0, 0, 2, 0, 0, 0]))
            .unwrap();

        assert_eq!(json!(extrinsic.call.args), json!({ "0": 1, "1": 2 }));
    }

    #[test]
    fn a_call_without_arguments_has_an_empty_object_of_them() {
        // `Utility.leaf`.
        let extrinsic = nesting_metadata()
            .extrinsic(&unsigned(&[0x00, 0x01]))
            .unwrap();

        assert_eq!(extrinsic.call.name, "leaf");
        assert_eq!(json!(extrinsic.call.args), json!({}));
    }

    #[test]
    fn integers_of_64_bits_are_decimal_text_and_narrower_ones_numbers() {
        use scale_info::TypeDefCompact;

        // `Utility.call` takes a u8, a u32, a u64, an i64, a compact u32 and
        // a compact u64, unnamed.
        let metadata = hand_made(|types, _| {
            let call = types.next_type_id();
            let [u8_, u32_, u64_, i64_, compact_u32, compact_u64] =
                [1, 2, 3, 4, 5, 6].map(|i| call + i);

            types.register_type(named("Call").variant(Variants::new().variant(
                "call".into(),
                |variant| {
                    let mut fields = Fields::unnamed();
                    for ty in [u8_, u32_, u64_, i64_, compact_u32, compact_u64] {
                        fields = fields.field_portable(|field| field.ty(ty));
                    }
                    variant.index(0).fields(fields)
                },
            )));

            for primitive in [
                TypeDefPrimitive::U8,
                TypeDefPrimitive::U32,
                TypeDefPrimitive::U64,
                TypeDefPrimitive::I64,
            ] {
                types.register_type(Type::new(Path::default(), vec![], primitive, vec![]));
            }
            for inner in [u32_, u64_] {
                types.register_type(Type::new(
                    Path::default(),
                    vec![],
                    TypeDefCompact::new(inner.into()),
                    vec![],
                ));
            }
        });

        // 2^53 + 1, which a JSON number in JavaScript cannot hold.
        let big = (1u64 << 53) + 1;

        let mut call = vec![0x00, 0x00, 3];
        call.extend(7u32.to_le_bytes());
        call.extend(big.to_le_bytes());
        call.extend((-5i64).to_le_bytes());
        Compact(9u32).encode_to(&mut call);
        Compact(big).encode_to(&mut call);

        let extrinsic = metadata.extrinsic(&unsigned(&call)).unwrap();

        assert_eq!(
            json!(extrinsic.call.args),
            json!({
                "0": 3,
                "1": 7,
                "2": big.to_string(),
                "3": "-5",
                "4": 9,
                "5": big.to_string(),
            })
        );
    }

    #[test]
    fn bytes_that_are_not_metadata_are_an_error() {
        let error = Metadata::decode(b"not metadata").err().unwrap();

        assert!(error.to_string().contains("metadata"), "{error}");
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V15Address([u8; 2]);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V15Signature([u8; 3]);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V15Extra([u8; 1]);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V15Call {
        Utility(V15UtilityCall),
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V15UtilityCall {
        Ping(u32),
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V15Event {
        Utility(V15UtilityEvent),
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V15UtilityEvent {
        Pong(u32),
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V15Phase {
        Initialization,
        ApplyExtrinsic(u32),
        Finalization,
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V15EventRecord {
        phase: V15Phase,
        event: V15Event,
        topics: Vec<[u8; 32]>,
    }

    /// Valid metadata version 15 whose extrinsic types and `System.Events`
    /// storage entry are the hand-made types above.
    fn v15_metadata_bytes() -> Vec<u8> {
        use frame_metadata::v15::{
            CustomMetadata, ExtrinsicMetadata, OuterEnums, PalletMetadata, PalletStorageMetadata,
            RuntimeMetadataV15, StorageEntryMetadata, StorageEntryModifier, StorageEntryType,
        };

        let system = PalletMetadata {
            name: "System",
            storage: Some(PalletStorageMetadata {
                prefix: "System",
                entries: vec![StorageEntryMetadata {
                    name: "Events",
                    modifier: StorageEntryModifier::Default,
                    ty: StorageEntryType::Plain(scale_info::meta_type::<Vec<V15EventRecord>>()),
                    default: vec![],
                    docs: vec![],
                }],
            }),
            calls: None,
            event: None,
            constants: vec![],
            error: None,
            index: 0,
            docs: vec![],
        };

        let extrinsic = ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<V15Address>(),
            call_ty: scale_info::meta_type::<V15Call>(),
            signature_ty: scale_info::meta_type::<V15Signature>(),
            extra_ty: scale_info::meta_type::<V15Extra>(),
            signed_extensions: vec![],
        };

        let outer_enums = OuterEnums {
            call_enum_ty: scale_info::meta_type::<V15Call>(),
            event_enum_ty: scale_info::meta_type::<V15Event>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        };

        let metadata = RuntimeMetadataV15::new(
            vec![system],
            extrinsic,
            scale_info::meta_type::<()>(),
            vec![],
            outer_enums,
            CustomMetadata {
                map: std::collections::BTreeMap::new(),
            },
        );

        RuntimeMetadataPrefixed::from(metadata).encode()
    }

    #[test]
    fn metadata_v15_decodes_and_reads_extrinsics_and_events() {
        let bytes = v15_metadata_bytes();

        assert_eq!(&bytes[..4], &META_RESERVED.to_le_bytes());
        let metadata = Metadata::decode(&bytes).unwrap();

        // A signed format 4 extrinsic: address, signature, extra data, call.
        let mut body = vec![0x84];
        body.extend_from_slice(&V15Address([0x11, 0x22]).encode());
        body.extend_from_slice(&V15Signature([0x33, 0x44, 0x55]).encode());
        body.extend_from_slice(&V15Extra([0x66]).encode());
        body.extend_from_slice(&V15Call::Utility(V15UtilityCall::Ping(7)).encode());

        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend(body);

        let read = metadata.extrinsic(&extrinsic).unwrap();

        assert!(read.signed);
        assert_eq!(read.call.pallet, "Utility");
        assert_eq!(read.call.name, "Ping");
        assert_eq!(json!(read.call.args), json!({ "0": 7 }));

        let records = vec![V15EventRecord {
            phase: V15Phase::ApplyExtrinsic(2),
            event: V15Event::Utility(V15UtilityEvent::Pong(9)),
            topics: vec![[0xab; 32]],
        }];
        let events = metadata.events(&records.encode()).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].phase, Phase::ApplyExtrinsic(2));
        assert_eq!(events[0].pallet, "Utility");
        assert_eq!(events[0].name, "Pong");
        assert_eq!(json!(events[0].fields), json!({ "0": 9 }));
        assert_eq!(events[0].topics, vec![[0xab; 32]]);
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V16Address(u8);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V16Signature(u8);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V16ExtU8(u8);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V16ExtU32(u32);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    struct V16ExtU64(u64);

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V16Call {
        Utility(V16UtilityCall),
    }

    #[derive(scale_info::TypeInfo, parity_scale_codec::Encode)]
    #[allow(dead_code)]
    enum V16UtilityCall {
        Ping { tag: u8 },
        Nop,
    }

    /// Valid metadata version 16 with extension versions 0, 1 and 2.
    fn v16_metadata_bytes(by_version: BTreeMap<u8, Vec<Compact<u32>>>) -> Vec<u8> {
        use frame_metadata::v16::{
            CustomMetadata, EnumDeprecationInfo, ExtrinsicMetadata, ItemDeprecationInfo,
            OuterEnums, PalletCallMetadata, PalletMetadata, RuntimeMetadataV16,
            TransactionExtensionMetadata,
        };

        let extrinsic = ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: scale_info::meta_type::<V16Address>(),
            call_ty: scale_info::meta_type::<V16Call>(),
            signature_ty: scale_info::meta_type::<V16Signature>(),
            transaction_extensions_by_version: by_version,
            transaction_extensions: vec![
                TransactionExtensionMetadata {
                    identifier: "ExtU8",
                    ty: scale_info::meta_type::<V16ExtU8>(),
                    implicit: scale_info::meta_type::<()>(),
                },
                TransactionExtensionMetadata {
                    identifier: "ExtU32",
                    ty: scale_info::meta_type::<V16ExtU32>(),
                    implicit: scale_info::meta_type::<()>(),
                },
                TransactionExtensionMetadata {
                    identifier: "ExtU64",
                    ty: scale_info::meta_type::<V16ExtU64>(),
                    implicit: scale_info::meta_type::<()>(),
                },
            ],
        };

        let pallet = PalletMetadata {
            name: "Utility",
            storage: None,
            calls: Some(PalletCallMetadata {
                ty: scale_info::meta_type::<V16UtilityCall>(),
                deprecation_info: EnumDeprecationInfo::nothing_deprecated(),
            }),
            event: None,
            constants: vec![],
            error: None,
            associated_types: vec![],
            view_functions: vec![],
            index: 0,
            docs: vec![],
            deprecation_info: ItemDeprecationInfo::NotDeprecated,
        };

        let outer_enums = OuterEnums {
            call_enum_ty: scale_info::meta_type::<V16Call>(),
            event_enum_ty: scale_info::meta_type::<()>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        };

        let metadata = RuntimeMetadataV16::new(
            vec![pallet],
            extrinsic,
            vec![],
            outer_enums,
            CustomMetadata {
                map: BTreeMap::new(),
            },
        );

        RuntimeMetadataPrefixed::from(metadata).encode()
    }

    fn default_v16_versions() -> BTreeMap<u8, Vec<Compact<u32>>> {
        // Version 0 selects ExtU64 then ExtU8, version 1 ExtU32, version 2 none.
        BTreeMap::from([
            (0, vec![Compact(2), Compact(0)]),
            (1, vec![Compact(1)]),
            (2, vec![]),
        ])
    }

    fn prefixed_extrinsic(body: &[u8]) -> Vec<u8> {
        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend_from_slice(body);
        extrinsic
    }

    fn v16_call() -> Vec<u8> {
        V16Call::Utility(V16UtilityCall::Ping { tag: 42 }).encode()
    }

    #[test]
    fn metadata_v16_decodes_signed_and_general_extrinsics() {
        let bytes = v16_metadata_bytes(default_v16_versions());
        let metadata = Metadata::decode(&bytes).unwrap();
        let call = v16_call();

        for first in [0x04, 0x05] {
            let mut body = vec![first];
            body.extend_from_slice(&call);
            let read = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap();

            assert!(!read.signed);
            assert_eq!(read.call.pallet, "Utility");
            assert_eq!(read.call.name, "Ping");
            assert_eq!(json!(read.call.args), json!({ "tag": 42 }));
        }

        // Signed format 4 uses extension version 0: ExtU64, then ExtU8.
        let mut body = vec![0x84, 0xaa, 0xbb];
        body.extend_from_slice(&0x0102_0304_0506_0708_u64.to_le_bytes());
        body.push(0x99);
        body.extend_from_slice(&call);
        let read = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap();

        assert!(read.signed);
        assert_eq!(read.call.name, "Ping");

        // General format 5 reads the version byte, then that version's extensions.
        let mut body = vec![0x45, 1];
        body.extend_from_slice(&0x0102_0304_u32.to_le_bytes());
        body.extend_from_slice(&call);
        let read = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap();

        assert!(!read.signed);
        assert_eq!(read.call.name, "Ping");

        let mut body = vec![0x45, 2];
        body.extend_from_slice(&call);
        let read = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap();

        assert!(!read.signed);
        assert_eq!(read.call.name, "Ping");
    }

    #[test]
    fn metadata_v16_refuses_unknown_or_missing_extension_versions() {
        let metadata = Metadata::decode(&v16_metadata_bytes(default_v16_versions())).unwrap();
        let call = v16_call();

        let mut body = vec![0x45, 3];
        body.extend_from_slice(&call);
        let error = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap_err();

        assert!(
            error.to_string().contains("version 3") && error.to_string().contains("does not list"),
            "{error}"
        );

        let error = metadata
            .extrinsic(&prefixed_extrinsic(&[0x45]))
            .unwrap_err();

        assert!(error.to_string().contains("extension version"), "{error}");
    }

    #[test]
    fn metadata_v16_refuses_extension_version_naming_a_missing_extension() {
        let by_version = BTreeMap::from([(0, vec![Compact(99)])]);
        let bytes = v16_metadata_bytes(by_version);
        let error = Metadata::decode(&bytes).unwrap_err();

        assert!(error.to_string().contains("names extension 99"), "{error}");
    }

    #[test]
    fn metadata_v16_refuses_trailing_bytes() {
        let mut bytes = v16_metadata_bytes(default_v16_versions());
        bytes.push(0);
        let error = Metadata::decode(&bytes).unwrap_err();

        assert!(error.to_string().contains("ends 1 bytes before"), "{error}");
    }

    #[test]
    fn metadata_v15_refuses_general_format_5_extrinsics() {
        let metadata = Metadata::decode(&v15_metadata_bytes()).unwrap();
        let call = V15Call::Utility(V15UtilityCall::Ping(7)).encode();
        let mut body = vec![0x45, 0x00];
        body.extend_from_slice(&call);

        let error = metadata.extrinsic(&prefixed_extrinsic(&body)).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("general extrinsic, not supported yet"),
            "{error}"
        );
    }
}
