//! A first pass over SCALE bytes, before `scale-value` decodes them.
//!
//! `scale-value` reads a value by following its type in the metadata, and it
//! trusts what the bytes say. It sizes a list from the length in front of it
//! before it reads any item, so a length of 2^60 makes the allocation panic
//! and one near 2^32 asks for hundreds of gigabytes. Nothing limits how
//! deep it follows nested types, one stack frame or more per level, so a call
//! nested in itself many times, or a type in the metadata whose only field is
//! itself, overflows the stack. A panic stops the pipeline; a stack overflow
//! or a failed allocation aborts the whole process. The bytes come from the
//! node, and so does the metadata.
//!
//! This pass walks the same bytes against the same types, reading them as
//! `scale-decode` does, and only skips: it allocates nothing and goes at most
//! [`MAX_DEPTH`] levels deep. It refuses a list or array that says it holds
//! more items than the bytes can possibly encode, counting the smallest
//! encoding of one item, a value nested deeper than [`MAX_DEPTH`], and more
//! values than the bytes allow. A type is measured once, and only as deep as
//! a value may be read, so metadata that nests types to make the measurement
//! run forever or overflow the stack cannot. Once it passes, `scale-value`
//! reads the same structure within the same bounds.
//!
//! Values are counted in two budgets. A value that carries data itself, such
//! as an integer, an enum tag, a list or a bit sequence, draws from
//! [`values_allowed`], which grows with the bytes. A structural value, such
//! as a struct, tuple, array or compact type, only wraps the values inside
//! it: when those take bytes it draws from neither budget, so a chain of
//! newtype wrappers around one byte does not exhaust the data budget. When a
//! value takes no bytes, such as an empty tuple or struct, an array of them,
//! or any wrapper around them, it draws from [`MAX_EMPTY_VALUES`], which does
//! not grow: an array repeats such a value as often as the metadata says, so
//! arrays of arrays of it could make billions of values from a few bytes. An
//! item that can encode to no bytes is the only case where an item count may
//! exceed the bytes left; it is held to that second budget instead.
//!
//! `scale-value` takes 80 bytes of memory for each value, and 24 more for a
//! field with a name, plus the name itself, copied from the metadata. So the
//! data-bearing values read from `n` bytes take at most `(3 * n + 1024) * 104`
//! bytes, plus their field and enum variant names, which may be at most
//! [`MAX_NAME_BYTES`] each and are copied once per value. The structural
//! wrappers around them add at most [`MAX_DEPTH`] nodes per value, and the
//! [`MAX_EMPTY_VALUES`] values that take no bytes, with their wrappers, add a
//! fixed few hundred kilobytes.

use std::collections::HashMap;

use parity_scale_codec::{Compact, Decode};
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

use super::DecodeError;

/// The deepest a value may nest: each type a value is read through, such as
/// a call, a struct, an enum or a list, is a level. Substrate refuses an
/// extrinsic nested deeper than 256 levels too, though it counts only boxes
/// and lists.
pub const MAX_DEPTH: usize = 256;

/// The most values that take bytes the pass lets `scale-value` make from
/// `bytes` bytes.
///
/// The extrinsics and runtime events of real Midnight preprod blocks make at
/// most 1.1 values per byte: most values take a byte or more, and the structs
/// and enums around them few. Three per byte leaves room for structs of small
/// compact integers, which make up to about 2.5, and the constant for short
/// inputs.
pub fn values_allowed(bytes: usize) -> usize {
    bytes.saturating_mul(3).saturating_add(1024)
}

/// The longest a field or enum variant name may be. `scale-value` copies a
/// field's name for every value of its type, and an enum variant's name for
/// every value of the variant, so a struct or enum with one long name and a
/// field that takes no bytes, repeated by an array, would copy the name many
/// times over: about 400 MB from 100 KB of metadata and a three-byte
/// extrinsic. Real names are Rust identifiers.
pub const MAX_NAME_BYTES: usize = 256;

/// The most values that take no bytes the pass lets `scale-value` make from
/// one input, however long. Real extrinsics and events make none, or a
/// handful, such as the transaction extensions of a signed extrinsic that
/// add no data. A runtime upgrade could introduce a larger fixed-size array
/// of a zero-sized type, so this leaves room beyond what real data uses while
/// still bounding what a few bytes of metadata can ask us to allocate.
pub const MAX_EMPTY_VALUES: usize = 4096;

/// Checks that a value of type `ty`, read from the start of `bytes`, stays
/// within the bounds above. Bytes after the value are not looked at.
pub fn check(types: &PortableRegistry, ty: u32, bytes: &[u8]) -> Result<(), DecodeError> {
    let mut walk = Walk::new(types, bytes);

    walk.value(ty, false, 1)
}

/// The fewest bytes a value of type `id` can take, or 0 for a type that can
/// encode to nothing, such as an empty struct or an array of them.
///
/// This is a lower bound: a variable-size value, such as a list, a string or
/// a compact integer, can take more than this. It lets [`Walk::fits`] reject
/// only counts the bytes cannot possibly hold.
///
/// A type is measured once, however many paths reach it. A type whose fields
/// are both the type below it is otherwise measured once per path, so twenty
/// levels make a million calls and forty make more than can ever finish. The
/// depth is capped at [`MAX_DEPTH`], which is as deep as a value may be read,
/// so a chain of types cannot overflow the stack here either. A type at the
/// cap is taken as taking no bytes, which is still a lower bound.
struct MinSizes<'a> {
    types: &'a PortableRegistry,
    /// What each type measured so far takes.
    measured: HashMap<u32, usize>,
    /// The types being measured, to stop at one that holds itself.
    visiting: Vec<u32>,
}

impl<'a> MinSizes<'a> {
    fn new(types: &'a PortableRegistry) -> Self {
        Self {
            types,
            measured: HashMap::new(),
            visiting: Vec::new(),
        }
    }

    /// The fewest bytes a value of type `id` can take, `depth` levels into
    /// the measurement.
    fn of(&mut self, id: u32, depth: usize) -> usize {
        if let Some(size) = self.measured.get(&id) {
            return *size;
        }

        if depth > MAX_DEPTH {
            return 0;
        }

        // A recursive type has to go through a variant or a list, each of
        // which takes a byte, before it can come back to itself.
        if self.visiting.contains(&id) {
            return 1;
        }

        let types = self.types;

        let Some(ty) = types.resolve(id) else {
            return 1;
        };

        self.visiting.push(id);

        let size = match &ty.type_def {
            TypeDef::Composite(composite) => composite.fields.iter().fold(0usize, |sum, field| {
                sum.saturating_add(self.of(field.ty.id, depth + 1))
            }),
            TypeDef::Tuple(tuple) => tuple.fields.iter().fold(0usize, |sum, field| {
                sum.saturating_add(self.of(field.id, depth + 1))
            }),
            TypeDef::Variant(_) => 1,
            TypeDef::Sequence(_) => 1,
            TypeDef::Array(array) => {
                (array.len as usize).saturating_mul(self.of(array.type_param.id, depth + 1))
            }
            TypeDef::Compact(_) => 1,
            TypeDef::Primitive(primitive) => min_primitive_size(primitive),
            TypeDef::BitSequence(_) => 1,
        };

        self.visiting.pop();
        self.measured.insert(id, size);

        size
    }
}

fn min_primitive_size(primitive: &TypeDefPrimitive) -> usize {
    use TypeDefPrimitive::*;

    match primitive {
        U16 | I16 => 2,
        Char | U32 | I32 => 4,
        U64 | I64 => 8,
        U128 | I128 => 16,
        U256 | I256 => 32,
        // A string starts with a compact length, which takes at least a byte.
        Bool | U8 | I8 | Str => 1,
    }
}

struct Walk<'a> {
    types: &'a PortableRegistry,
    input: &'a [u8],
    /// The values that take bytes the input allows.
    allowed: usize,
    values_left: usize,
    empty_values_left: usize,
    /// The smallest sizes of the types met so far, kept across all the list
    /// and array checks of this walk.
    sizes: MinSizes<'a>,
}

fn error(message: impl Into<String>) -> DecodeError {
    DecodeError(message.into())
}

fn cut_short() -> DecodeError {
    error("the bytes end in the middle of a value")
}

fn not_compact(ty: u32) -> DecodeError {
    error(format!("type {ty} cannot be read in compact form"))
}

impl<'a> Walk<'a> {
    fn new(types: &'a PortableRegistry, input: &'a [u8]) -> Self {
        let allowed = values_allowed(input.len());

        Self {
            types,
            input,
            allowed,
            values_left: allowed,
            empty_values_left: MAX_EMPTY_VALUES,
            sizes: MinSizes::new(types),
        }
    }

    fn take(&mut self, count: usize) -> Result<&[u8], DecodeError> {
        if count > self.input.len() {
            return Err(cut_short());
        }

        let (taken, rest) = self.input.split_at(count);
        self.input = rest;

        Ok(taken)
    }

    fn decode<T: Decode>(&mut self) -> Result<T, DecodeError> {
        T::decode(&mut self.input).map_err(|_| cut_short())
    }

    /// Refuses a field or enum variant name `scale-value` would copy for
    /// every value of the type it names.
    fn named(&self, name: Option<&String>, what: &str) -> Result<(), DecodeError> {
        match name {
            Some(name) if name.len() > MAX_NAME_BYTES => Err(error(format!(
                "a {what} name is {} bytes long, more than the {MAX_NAME_BYTES} allowed",
                name.len()
            ))),
            _ => Ok(()),
        }
    }

    /// Checks that the bytes left can hold `count` items of type `item`, each
    /// taking at least its smallest encoding. An item that can take no bytes
    /// is held to the empty-value budget instead. An empty list or array is
    /// not measured at all: it holds no item, whatever its type.
    fn fits(&mut self, count: u64, item: u32, what: &str) -> Result<(), DecodeError> {
        if count == 0 {
            return Ok(());
        }

        let left = self.input.len();
        let min = self.sizes.of(item, 0);

        if min == 0 {
            if count > self.empty_values_left as u64 {
                return Err(error(format!(
                    "{what} says it holds {count} items that take no bytes, more than the \
                     {MAX_EMPTY_VALUES} values allowed"
                )));
            }

            return Ok(());
        }

        if count > left as u64 / min as u64 {
            return Err(error(format!(
                "{what} says it holds {count} items, but only {left} bytes are left"
            )));
        }

        Ok(())
    }

    /// Counts a value walked, which took bytes when `took_bytes`, against
    /// its budget.
    fn count(&mut self, took_bytes: bool) -> Result<(), DecodeError> {
        let (left, message) = match took_bytes {
            true => (
                &mut self.values_left,
                format!("the bytes would make more than {} values", self.allowed),
            ),
            false => (
                &mut self.empty_values_left,
                format!(
                    "the bytes would make more than {MAX_EMPTY_VALUES} values that take no bytes"
                ),
            ),
        };

        *left = left.checked_sub(1).ok_or_else(|| error(message))?;

        Ok(())
    }

    /// Skips a value of type `id`, `depth` levels deep, in compact form when
    /// `compact`, as `scale-decode` reads it. The value is counted once
    /// walked, when it is known whether it took bytes and whether it is a
    /// structural wrapper. Its parts are counted before it, so a walk that
    /// would make too many values stops at the first one too many.
    fn value(&mut self, id: u32, compact: bool, depth: usize) -> Result<(), DecodeError> {
        if depth > MAX_DEPTH {
            return Err(error(format!(
                "a value is nested more than {MAX_DEPTH} levels deep"
            )));
        }

        let before = self.input.len();
        let structural = self.walk(id, compact, depth)?;
        let took_bytes = self.input.len() < before;

        // A structural wrapper around values that take bytes only adds a node
        // around them: count the values inside, not the wrapper chain.
        if structural && took_bytes {
            Ok(())
        } else {
            self.count(took_bytes)
        }
    }

    /// Whether the value's type is a structural wrapper around other values,
    /// rather than one that carries data itself.
    fn walk(&mut self, id: u32, compact: bool, depth: usize) -> Result<bool, DecodeError> {
        let ty = self
            .types
            .resolve(id)
            .ok_or_else(|| error(format!("the metadata has no type {id}")))?;

        let inner = depth + 1;

        let structural = match &ty.type_def {
            // Only a struct or tuple of one field can be compact: its field
            // is then compact.
            TypeDef::Composite(composite) => {
                if compact && composite.fields.len() != 1 {
                    return Err(not_compact(id));
                }

                for field in &composite.fields {
                    self.named(field.name.as_ref(), "field")?;
                    self.value(field.ty.id, compact, inner)?;
                }

                true
            }
            TypeDef::Tuple(tuple) => {
                if compact && tuple.fields.len() != 1 {
                    return Err(not_compact(id));
                }

                for field in &tuple.fields {
                    self.value(field.id, compact, inner)?;
                }

                true
            }
            TypeDef::Variant(variant) => {
                if compact {
                    return Err(not_compact(id));
                }

                let index = self.take(1)?[0];

                let chosen = variant
                    .variants
                    .iter()
                    .find(|variant| variant.index == index)
                    .ok_or_else(|| error(format!("type {id} has no variant {index}")))?;

                self.named(Some(&chosen.name), "variant")?;

                for field in &chosen.fields {
                    self.named(field.name.as_ref(), "field")?;
                    self.value(field.ty.id, false, inner)?;
                }

                false
            }
            TypeDef::Sequence(sequence) => {
                if compact {
                    return Err(not_compact(id));
                }

                let count = self.decode::<Compact<u64>>()?.0;
                self.fits(count, sequence.type_param.id, "a list")?;

                for _ in 0..count {
                    self.value(sequence.type_param.id, false, inner)?;
                }

                false
            }
            TypeDef::Array(array) => {
                if compact {
                    return Err(not_compact(id));
                }

                self.fits(array.len.into(), array.type_param.id, "an array")?;

                for _ in 0..array.len {
                    self.value(array.type_param.id, false, inner)?;
                }

                true
            }
            TypeDef::Compact(inside) => {
                self.value(inside.type_param.id, true, inner)?;
                true
            }
            TypeDef::Primitive(primitive) => {
                self.primitive(id, primitive, compact)?;
                false
            }
            TypeDef::BitSequence(bits) => {
                if compact {
                    return Err(not_compact(id));
                }

                let store = self.bit_store(bits.bit_store_type.id)?;
                let count = u64::from(self.decode::<Compact<u32>>()?.0);
                let store_bits = store as u64 * 8;

                let bytes = count.div_ceil(store_bits) * store as u64;
                self.take(usize::try_from(bytes).map_err(|_| cut_short())?)?;

                false
            }
        };

        Ok(structural)
    }

    /// The bytes of each item a bit sequence is stored in.
    fn bit_store(&self, id: u32) -> Result<usize, DecodeError> {
        match self.types.resolve(id).map(|ty| &ty.type_def) {
            Some(TypeDef::Primitive(TypeDefPrimitive::U8)) => Ok(1),
            Some(TypeDef::Primitive(TypeDefPrimitive::U16)) => Ok(2),
            Some(TypeDef::Primitive(TypeDefPrimitive::U32)) => Ok(4),
            Some(TypeDef::Primitive(TypeDefPrimitive::U64)) => Ok(8),
            _ => Err(error(format!(
                "a bit sequence is stored in type {id}, which is not u8, u16, u32 or u64"
            ))),
        }
    }

    fn primitive(
        &mut self,
        id: u32,
        primitive: &TypeDefPrimitive,
        compact: bool,
    ) -> Result<(), DecodeError> {
        use TypeDefPrimitive::*;

        if compact {
            return match primitive {
                U8 => self.decode::<Compact<u8>>().map(drop),
                U16 => self.decode::<Compact<u16>>().map(drop),
                U32 => self.decode::<Compact<u32>>().map(drop),
                U64 => self.decode::<Compact<u64>>().map(drop),
                U128 => self.decode::<Compact<u128>>().map(drop),
                _ => Err(not_compact(id)),
            };
        }

        let size = match primitive {
            Bool | U8 | I8 => 1,
            U16 | I16 => 2,
            Char | U32 | I32 => 4,
            U64 | I64 => 8,
            U128 | I128 => 16,
            U256 | I256 => 32,
            Str => {
                let length = self.decode::<Compact<u32>>()?.0;
                usize::try_from(length).map_err(|_| cut_short())?
            }
        };

        self.take(size).map(drop)
    }
}

#[cfg(test)]
mod tests {
    use scale_info::{
        form::PortableForm, Field, Path, PortableRegistryBuilder, Type, TypeDefComposite,
        TypeDefSequence, TypeDefVariant, Variant,
    };

    use super::*;

    /// A type that takes no bytes: a struct with no fields.
    fn unit_type() -> Type<PortableForm> {
        Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Composite(TypeDefComposite { fields: vec![] }),
            docs: vec![],
        }
    }

    fn field(id: u32) -> Field<PortableForm> {
        Field {
            name: None,
            ty: id.into(),
            type_name: None,
            docs: vec![],
        }
    }

    /// Registers a struct holding `count` fields of type `inner`.
    fn composite(types: &mut PortableRegistryBuilder, inner: u32, count: usize) -> u32 {
        types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Composite(TypeDefComposite {
                fields: (0..count).map(|_| field(inner)).collect(),
            }),
            docs: vec![],
        })
    }

    /// Registers a list of `item`.
    fn list(types: &mut PortableRegistryBuilder, item: u32) -> u32 {
        types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Sequence(TypeDefSequence {
                type_param: item.into(),
            }),
            docs: vec![],
        })
    }

    /// Registers an enum whose only variant, index 0, is named `name` and
    /// holds `inner`.
    fn variant(types: &mut PortableRegistryBuilder, name: impl Into<String>, inner: u32) -> u32 {
        types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Variant(TypeDefVariant {
                variants: vec![Variant {
                    name: name.into(),
                    fields: vec![field(inner)],
                    index: 0,
                    docs: vec![],
                }],
            }),
            docs: vec![],
        })
    }

    /// Registers an array of `len` items of type `item`.
    fn array(types: &mut PortableRegistryBuilder, item: u32, len: u32) -> u32 {
        types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Array(scale_info::TypeDefArray {
                len,
                type_param: item.into(),
            }),
            docs: vec![],
        })
    }

    /// A registry and a list of a struct that forks into two fields of the
    /// level below, `levels` times, ending in a struct that takes no bytes.
    fn forking(levels: usize) -> (PortableRegistry, u32) {
        let mut types = PortableRegistryBuilder::new();
        let mut inner = types.register_type(unit_type());

        for _ in 0..levels {
            inner = composite(&mut types, inner, 2);
        }

        let list = list(&mut types, inner);

        (types.finish(), list)
    }

    #[test]
    fn an_empty_list_is_not_measured() {
        // Two fields at each of 42 levels is 2^42 types to measure, which
        // never finishes. An empty list holds none of them.
        let (types, list) = forking(42);

        assert!(check(&types, list, &[0x00]).is_ok());
    }

    #[test]
    fn a_forking_type_is_measured_once_per_type() {
        // One item, which takes no bytes, is refused by the empty-value
        // budget, without measuring every path to it first.
        let (types, list) = forking(42);

        let error = check(&types, list, &[0x04]).unwrap_err().to_string();

        assert!(error.contains("take no bytes"), "{error}");
    }

    #[test]
    fn a_chain_of_types_stops_at_the_depth_limit() {
        // 40_000 levels would overflow the stack when measured.
        let mut types = PortableRegistryBuilder::new();
        let mut inner = types.register_type(unit_type());

        for _ in 0..40_000 {
            inner = composite(&mut types, inner, 1);
        }

        let list = list(&mut types, inner);
        let types = types.finish();

        let error = check(&types, list, &[0x04]).unwrap_err().to_string();

        assert!(error.contains("nested more than"), "{error}");
    }

    #[test]
    fn a_type_that_holds_itself_is_measured_as_one_byte() {
        // A composite whose only field is itself. A recursive type has to go
        // through a variant or a list, each of which takes a byte.
        let mut types = PortableRegistryBuilder::new();
        let id = types.next_type_id();

        assert_eq!(composite(&mut types, id, 1), id);

        let types = types.finish();
        let mut sizes = MinSizes::new(&types);

        assert_eq!(sizes.of(id, 0), 1);
    }

    #[test]
    fn a_field_name_longer_than_allowed_is_refused() {
        let mut types = PortableRegistryBuilder::new();
        let unit = types.register_type(unit_type());
        let named = types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Composite(TypeDefComposite {
                fields: vec![Field {
                    name: Some("n".repeat(MAX_NAME_BYTES + 1)),
                    ty: unit.into(),
                    type_name: None,
                    docs: vec![],
                }],
            }),
            docs: vec![],
        });
        let list = list(&mut types, named);
        let types = types.finish();

        let error = check(&types, list, &[0x04]).unwrap_err().to_string();

        assert!(error.contains("field name"), "{error}");
    }

    #[test]
    fn a_field_name_of_the_longest_allowed_length_is_read() {
        let mut types = PortableRegistryBuilder::new();
        let unit = types.register_type(unit_type());
        let named = types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Composite(TypeDefComposite {
                fields: vec![Field {
                    name: Some("n".repeat(MAX_NAME_BYTES)),
                    ty: unit.into(),
                    type_name: None,
                    docs: vec![],
                }],
            }),
            docs: vec![],
        });
        let list = list(&mut types, named);
        let types = types.finish();

        assert!(check(&types, list, &[0x04]).is_ok());
    }

    #[test]
    fn an_enum_variant_name_longer_than_allowed_is_refused() {
        let mut types = PortableRegistryBuilder::new();
        let unit = types.register_type(unit_type());
        let named = variant(&mut types, "v".repeat(MAX_NAME_BYTES + 1), unit);
        let types = types.finish();

        let error = check(&types, named, &[0x00]).unwrap_err().to_string();

        assert!(error.contains("variant name"), "{error}");
    }

    #[test]
    fn an_enum_variant_name_of_the_longest_allowed_length_is_read() {
        let mut types = PortableRegistryBuilder::new();
        let unit = types.register_type(unit_type());
        let named = variant(&mut types, "v".repeat(MAX_NAME_BYTES), unit);
        let types = types.finish();

        assert!(check(&types, named, &[0x00]).is_ok());
    }

    #[test]
    fn repeated_list_occurrences_reuse_measurement() {
        let (types, list) = forking(42);
        let item = match &types.resolve(list).unwrap().type_def {
            TypeDef::Sequence(sequence) => sequence.type_param.id,
            other => panic!("the forking type is not a list: {other:?}"),
        };

        let mut walk = Walk::new(&types, &[0x04]);
        walk.fits(1, item, "a list").unwrap();

        let measured = walk.sizes.measured.len();
        assert!(measured > 0);
        assert!(walk.sizes.measured.contains_key(&item));

        // A second list occurrence is the same measurement, already cached.
        walk.fits(1, item, "a list").unwrap();
        assert_eq!(walk.sizes.measured.len(), measured);
    }

    #[test]
    fn a_chain_of_newtype_wrappers_around_data_is_not_counted_as_many_values() {
        let mut types = PortableRegistryBuilder::new();
        let byte = types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Primitive(TypeDefPrimitive::U8),
            docs: vec![],
        });
        let mut wrapped = byte;
        for _ in 0..5 {
            wrapped = composite(&mut types, wrapped, 1);
        }
        let array = array(&mut types, wrapped, 10_000);
        let types = types.finish();

        // The old counting saw six values per byte and refused 10 000 bytes
        // against a budget of 31 024 values.
        let bytes = vec![0u8; 10_000];
        assert!(check(&types, array, &bytes).is_ok());
    }

    #[test]
    fn a_chain_of_newtype_wrappers_around_empty_values_is_still_budgeted() {
        let mut types = PortableRegistryBuilder::new();
        let unit = types.register_type(unit_type());
        let mut wrapped = unit;
        for _ in 0..5 {
            wrapped = composite(&mut types, wrapped, 1);
        }
        let array = array(&mut types, wrapped, 1000);
        let types = types.finish();

        let error = check(&types, array, &[]).unwrap_err().to_string();

        assert!(error.contains("take no bytes"), "{error}");
    }

    #[test]
    fn a_struct_of_primitives_is_measured_in_full() {
        let mut types = PortableRegistryBuilder::new();
        let word = types.register_type(Type {
            path: Path::default(),
            type_params: vec![],
            type_def: TypeDef::Primitive(TypeDefPrimitive::U32),
            docs: vec![],
        });
        let inner = composite(&mut types, word, 3);
        let types = types.finish();
        let mut sizes = MinSizes::new(&types);

        assert_eq!(sizes.of(inner, 0), 12);
    }
}
