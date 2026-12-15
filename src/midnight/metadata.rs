//! A Midnight runtime's metadata, and the extrinsics and runtime events it
//! lets us read.
//!
//! SCALE, the encoding a Substrate chain uses, carries no field names and no
//! type tags. The bytes of an extrinsic make sense only next to the metadata
//! of the runtime that built the block: it lists every type, and so says how
//! to read the call an extrinsic makes, and the events the runtime recorded.
//! Reading through the metadata needs no code per runtime version, so a
//! runtime upgrade needs no new Oura.

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, META_RESERVED};
use parity_scale_codec::{Compact, Decode};
use scale_info::{form::PortableForm, PortableRegistry, TypeDef, TypeDefPrimitive};
use scale_value::{Composite, Primitive, Value, ValueDef};
use serde_json::{json, Map, Value as Json};

use super::{bounds, DecodeError};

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

/// The runtime metadata: the types a runtime reads and writes.
pub struct Metadata {
    types: PortableRegistry,
    /// The runtime's call enum, which every extrinsic carries one of.
    call_type: u32,
    /// What a signed extrinsic carries before its call.
    signature: Signature,
    /// The type of `System.Events`, the runtime events of a block, when the
    /// metadata lists it.
    events_type: Option<u32>,
}

/// The types of what a signed extrinsic carries before its call: who signed
/// it, the signature, and the extra data of each signed extension.
struct Signature {
    address: u32,
    signature: u32,
    extra: u32,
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

impl Metadata {
    /// Reads the bytes a node gives for `state_getMetadata`. Metadata
    /// versions 14 and 15 are read.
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
                        extra: type_param(&types, extrinsic, "Extra")?,
                    },
                    types,
                })
            }
            RuntimeMetadata::V15(metadata) => Ok(Self {
                events_type: events_type!(metadata),
                call_type: metadata.extrinsic.call_ty.id,
                signature: Signature {
                    address: metadata.extrinsic.address_ty.id,
                    signature: metadata.extrinsic.signature_ty.id,
                    extra: metadata.extrinsic.extra_ty.id,
                },
                types: metadata.types,
            }),
            other => Err(DecodeError(format!(
                "the runtime metadata is version {}; Oura reads versions 14 and 15",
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
                    ("signed extensions", self.signature.extra),
                ] {
                    self.value(&mut input, ty).map_err(|error| {
                        unreadable(&format!("cannot read an extrinsic's {part}"), error)
                    })?;
                }

                true
            }
            // Format 5 puts the version of the transaction extensions, then
            // their data, before the call of a general extrinsic. Metadata
            // versions 14 and 15 list one set of extensions and do not say
            // which version it is, so its data cannot be read for sure.
            (kind::GENERAL, 5) => {
                return Err(DecodeError(
                    "a general extrinsic, not supported yet: its transaction extensions \
                     cannot be read with metadata version 14 or 15"
                        .into(),
                ))
            }
            _ => {
                return Err(DecodeError(format!(
                    "an extrinsic starts with {first:#04x}, which is not an extrinsic format \
                     Oura reads: bare in format 4 or 5, or signed in format 4"
                )))
            }
        };

        let call = self.last_value(input, self.call_type, "an extrinsic's call")?;

        Ok(Extrinsic {
            signed,
            call: self.call(call)?,
        })
    }

    /// Reads a value of type `ty` from the start of `input`, and moves
    /// `input` past it. The bytes are checked against [`bounds`] first, so
    /// that `scale-value` neither allocates for a length the bytes cannot
    /// hold nor nests deep enough to overflow the stack.
    fn value(&self, input: &mut &[u8], ty: u32) -> Result<Value<u32>, DecodeError> {
        bounds::check(&self.types, ty, input)?;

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
    use crate::midnight::tests::{fixture, fixture_hash};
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

    fn call_variant<'a>(
        metadata: &'a Metadata,
        pallet: &str,
        name: &str,
    ) -> &'a scale_info::Variant<PortableForm> {
        let call = metadata.types.resolve(metadata.call_type).unwrap();
        let TypeDef::Variant(pallets) = &call.type_def else {
            panic!("the call type is not an enum: {:?}", call.type_def);
        };
        let pallet_variant = pallets
            .variants
            .iter()
            .find(|variant| variant.name == pallet)
            .unwrap_or_else(|| panic!("the metadata has no {pallet} pallet"));
        let call_field = pallet_variant
            .fields
            .first()
            .unwrap_or_else(|| panic!("{pallet} has no call enum"));
        let calls = metadata.types.resolve(call_field.ty.id).unwrap();
        let TypeDef::Variant(calls) = &calls.type_def else {
            panic!("{pallet}'s calls are not an enum: {:?}", calls.type_def);
        };
        calls
            .variants
            .iter()
            .find(|variant| variant.name == name)
            .unwrap_or_else(|| panic!("{pallet} has no {name} call"))
    }

    #[test]
    fn the_real_preprod_metadata_has_the_transaction_calls_and_byte_arguments() {
        let metadata = preprod_metadata();

        for (pallet, name, argument) in [
            ("Midnight", "send_mn_transaction", "midnight_tx"),
            (
                "MidnightSystem",
                "send_mn_system_transaction",
                "midnight_system_tx",
            ),
        ] {
            let variant = call_variant(&metadata, pallet, name);

            assert_eq!(variant.fields.len(), 1, "{pallet}.{name}");
            let field = &variant.fields[0];
            assert_eq!(field.name.as_deref(), Some(argument), "{pallet}.{name}");
            assert_eq!(
                field.type_name.as_deref(),
                Some("Vec<u8>"),
                "{pallet}.{name}"
            );

            let ty = metadata.types.resolve(field.ty.id).unwrap();
            let TypeDef::Sequence(sequence) = &ty.type_def else {
                panic!(
                    "{pallet}.{name}'s {argument} is not a sequence: {:?}",
                    ty.type_def
                );
            };
            let element = metadata.types.resolve(sequence.type_param.id).unwrap();
            assert!(
                matches!(element.type_def, TypeDef::Primitive(TypeDefPrimitive::U8)),
                "{pallet}.{name}'s {argument} element is not u8: {:?}",
                element.type_def
            );
        }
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
        let extra = metadata.types.resolve(metadata.signature.extra).unwrap();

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

    /// A bare `Midnight.send_mn_transaction` extrinsic whose `midnight_tx`
    /// starts with `length`, a compact length, and has nothing after it.
    fn send_mn_transaction_claiming(length: &[u8]) -> Vec<u8> {
        // Format 4 unsigned, then pallet 5 (Midnight) and call 0.
        let mut body = vec![0x04, 0x05, 0x00];
        body.extend_from_slice(length);

        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend(body);
        extrinsic
    }

    #[test]
    fn a_list_length_past_any_memory_is_an_error_not_a_panic() {
        // 2^60 - 1 items, in compact form.
        let extrinsic = send_mn_transaction_claiming(&hex::decode("13ffffffffffffff0f").unwrap());
        assert_eq!(extrinsic.len(), 13, "12 bytes and their length");

        let error = preprod_metadata().extrinsic(&extrinsic).unwrap_err();

        assert!(error.to_string().contains("bytes are left"), "{error}");
    }

    #[test]
    fn a_list_length_near_2_pow_32_is_an_error_not_an_allocation() {
        // u32::MAX items, in compact form.
        let extrinsic = send_mn_transaction_claiming(&[0x03, 0xff, 0xff, 0xff, 0xff]);

        let error = preprod_metadata().extrinsic(&extrinsic).unwrap_err();

        assert!(error.to_string().contains("4294967295"), "{error}");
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
                extra: runtime_call,
            },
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

    /// An unsigned extrinsic whose call is `Utility.nest` `levels` times
    /// over, around `Utility.leaf`: two bytes a level.
    fn nested_call(levels: usize) -> Vec<u8> {
        let mut body = vec![0x04];
        body.extend([0x00, 0x00].repeat(levels));
        body.extend([0x00, 0x01]);

        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend(body);
        extrinsic
    }

    /// Runs `read` on a thread with 2 MiB of stack, what Rust gives a thread
    /// by default and so what each pipeline stage runs on.
    pub(super) fn on_a_default_stack<T: Send + 'static>(
        read: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(read)
            .unwrap()
            .join()
            .unwrap()
    }

    #[test]
    fn a_call_nested_in_itself_too_deep_is_an_error_not_a_stack_overflow() {
        // About 200 KB of bytes, nesting 100 000 times.
        let error =
            on_a_default_stack(|| nesting_metadata().extrinsic(&nested_call(100_000))).unwrap_err();

        assert!(error.to_string().contains("256 levels"), "{error}");
    }

    #[test]
    fn a_call_nested_up_to_the_limit_reads_on_a_default_stack() {
        // Each nesting is two levels, the call enum and the pallet's, and the
        // leaf two more: 127 nestings are 256 levels.
        let read = on_a_default_stack(|| nesting_metadata().extrinsic(&nested_call(127)));

        let mut args = &read.unwrap().call.args;
        let mut levels = 0;

        while let Some(inner) = args.get("call") {
            levels += 1;
            args = inner["Utility"]["nest"].as_object().unwrap_or(args);

            if inner["Utility"] == json!("leaf") {
                break;
            }
        }

        assert_eq!(levels, 127);

        let error = nesting_metadata().extrinsic(&nested_call(128)).unwrap_err();
        assert!(error.to_string().contains("256 levels"), "{error}");
    }

    #[test]
    fn a_type_whose_only_field_is_itself_is_an_error_not_a_loop() {
        // `Utility.call` takes a `Loop`, a struct whose only field is a
        // `Loop`: it takes no bytes, however deep it goes.
        let metadata = hand_made(|types, _| {
            let call = types.next_type_id();
            let looping = call + 1;

            types.register_type(named("Call").variant(Variants::new().variant(
                "call".into(),
                |variant| {
                    variant.index(0).fields(
                        Fields::named().field_portable(|field| field.name("x".into()).ty(looping)),
                    )
                },
            )));
            types.register_type(
                named("Loop")
                    .composite(Fields::unnamed().field_portable(|field| field.ty(looping))),
            );
        });

        // Format 4 unsigned, then Utility.call.
        let error =
            on_a_default_stack(move || metadata.extrinsic(&[0x0c, 0x04, 0x00, 0x00])).unwrap_err();

        assert!(error.to_string().contains("256 levels"), "{error}");
    }

    #[test]
    fn arrays_of_arrays_of_nothing_are_an_error_not_billions_of_values() {
        // `Utility.call` takes `[[[(); 1000]; 1000]; 1000]`: a billion values
        // from no bytes at all.
        let metadata = hand_made(|types, _| {
            let call = types.next_type_id();
            let outer = call + 1;

            types.register_type(named("Call").variant(Variants::new().variant(
                "call".into(),
                |variant| {
                    variant.index(0).fields(
                        Fields::named().field_portable(|field| field.name("x".into()).ty(outer)),
                    )
                },
            )));

            let unit = outer + 3;
            for (id, inner) in [
                (outer, outer + 1),
                (outer + 1, outer + 2),
                (outer + 2, unit),
            ] {
                let registered = types.register_type(Type::new(
                    Path::default(),
                    vec![],
                    scale_info::TypeDefArray::new(1000, inner.into()),
                    vec![],
                ));
                assert_eq!(registered, id);
            }
            types.register_type(Type::new(
                Path::default(),
                vec![],
                scale_info::TypeDefTuple::new_portable(vec![]),
                vec![],
            ));
        });

        // 1000 bytes of padding make each array fit the bytes left.
        let mut body = vec![0x04, 0x00, 0x00];
        body.extend([0; 1000]);
        let mut extrinsic = vec![];
        Compact(body.len() as u32).encode_to(&mut extrinsic);
        extrinsic.extend(body);

        let error = metadata.extrinsic(&extrinsic).unwrap_err();

        assert!(error.to_string().contains("values"), "{error}");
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

    /// Hand-made metadata where `Utility.call` takes `[[(); inner]; outer]`.
    fn arrays_of_empty_tuples(outer: u32, inner: u32) -> Metadata {
        hand_made(|types, _| {
            let call = types.next_type_id();
            let argument = call + 1;

            types.register_type(named("Call").variant(Variants::new().variant(
                "call".into(),
                |variant| {
                    variant.index(0).fields(
                        Fields::named().field_portable(|field| field.name("x".into()).ty(argument)),
                    )
                },
            )));

            for (len, item) in [(outer, argument + 1), (inner, argument + 2)] {
                types.register_type(Type::new(
                    Path::default(),
                    vec![],
                    scale_info::TypeDefArray::new(len, item.into()),
                    vec![],
                ));
            }
            types.register_type(Type::new(
                Path::default(),
                vec![],
                scale_info::TypeDefTuple::new_portable(vec![]),
                vec![],
            ));
        })
    }

    #[test]
    fn many_values_that_take_no_bytes_are_refused_whatever_the_bytes_after_them() {
        // 80 001 values from no bytes. The padding after them makes the
        // extrinsic long enough for that many values by its length alone.
        let mut call = vec![0x00, 0x00];
        call.extend([0; 10_000]);

        let error = arrays_of_empty_tuples(10_000, 7)
            .extrinsic(&unsigned(&call))
            .unwrap_err();

        assert!(error.to_string().contains("take no bytes"), "{error}");
    }

    #[test]
    fn a_large_array_of_values_that_take_no_bytes_within_the_budget_reads() {
        // 1000 arrays of 3 empty tuples: 3001 values from no bytes, within
        // the empty-value budget. A runtime upgrade may add such a type.
        let read = arrays_of_empty_tuples(1000, 3).extrinsic(&unsigned(&[0x00, 0x00]));

        assert!(read.is_ok(), "{:?}", read.err());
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
}
