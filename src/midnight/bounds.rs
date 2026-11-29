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
//! more items than there are bytes left, a value nested deeper than
//! [`MAX_DEPTH`], and more values than [`values_allowed`] gives for the
//! bytes. Once it passes, `scale-value` reads the same structure within the
//! same bounds.

use parity_scale_codec::{Compact, Decode};
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

use super::DecodeError;

/// The deepest a value may nest: each type a value is read through, such as
/// a call, a struct, an enum or a list, is a level. Substrate refuses an
/// extrinsic nested deeper than 256 levels too, though it counts only boxes
/// and lists.
pub const MAX_DEPTH: usize = 256;

/// The most values the pass lets `scale-value` make from `bytes` bytes.
///
/// Most values take at least one byte, so a real extrinsic makes about one
/// value per byte, plus the structs and enums around them. A value that takes
/// no byte, such as an empty struct, can still be repeated by an array, and
/// arrays of arrays of it make billions of values from a few bytes of
/// metadata.
pub fn values_allowed(bytes: usize) -> usize {
    bytes.saturating_mul(8).saturating_add(1024)
}

/// Checks that a value of type `ty`, read from the start of `bytes`, stays
/// within the bounds above. Bytes after the value are not looked at.
pub fn check(types: &PortableRegistry, ty: u32, bytes: &[u8]) -> Result<(), DecodeError> {
    let mut walk = Walk {
        types,
        input: bytes,
        values_left: values_allowed(bytes.len()),
    };

    walk.value(ty, false, 1)
}

struct Walk<'a> {
    types: &'a PortableRegistry,
    input: &'a [u8],
    values_left: usize,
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

impl Walk<'_> {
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

    /// Checks that `count` items, each taking at least one byte, fit in the
    /// bytes left.
    fn fits(&self, count: u64, what: &str) -> Result<(), DecodeError> {
        let left = self.input.len();

        if count > left as u64 {
            return Err(error(format!(
                "{what} says it holds {count} items, but only {left} bytes are left"
            )));
        }

        Ok(())
    }

    /// Skips a value of type `id`, `depth` levels deep, in compact form when
    /// `compact`, as `scale-decode` reads it.
    fn value(&mut self, id: u32, compact: bool, depth: usize) -> Result<(), DecodeError> {
        if depth > MAX_DEPTH {
            return Err(error(format!(
                "a value is nested more than {MAX_DEPTH} levels deep"
            )));
        }

        self.values_left = self.values_left.checked_sub(1).ok_or_else(|| {
            error(format!(
                "the bytes would make more than {} values",
                values_allowed(self.input.len())
            ))
        })?;

        let ty = self
            .types
            .resolve(id)
            .ok_or_else(|| error(format!("the metadata has no type {id}")))?;

        let inner = depth + 1;

        match &ty.type_def {
            // Only a struct or tuple of one field can be compact: its field
            // is then compact.
            TypeDef::Composite(composite) => {
                if compact && composite.fields.len() != 1 {
                    return Err(not_compact(id));
                }

                for field in &composite.fields {
                    self.value(field.ty.id, compact, inner)?;
                }
            }
            TypeDef::Tuple(tuple) => {
                if compact && tuple.fields.len() != 1 {
                    return Err(not_compact(id));
                }

                for field in &tuple.fields {
                    self.value(field.id, compact, inner)?;
                }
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

                for field in &chosen.fields {
                    self.value(field.ty.id, false, inner)?;
                }
            }
            TypeDef::Sequence(sequence) => {
                if compact {
                    return Err(not_compact(id));
                }

                let count = self.decode::<Compact<u64>>()?.0;
                self.fits(count, "a list")?;

                for _ in 0..count {
                    self.value(sequence.type_param.id, false, inner)?;
                }
            }
            TypeDef::Array(array) => {
                if compact {
                    return Err(not_compact(id));
                }

                self.fits(array.len.into(), "an array")?;

                for _ in 0..array.len {
                    self.value(array.type_param.id, false, inner)?;
                }
            }
            TypeDef::Compact(inside) => self.value(inside.type_param.id, true, inner)?,
            TypeDef::Primitive(primitive) => self.primitive(id, primitive, compact)?,
            TypeDef::BitSequence(bits) => {
                if compact {
                    return Err(not_compact(id));
                }

                let store = self.bit_store(bits.bit_store_type.id)?;
                let count = u64::from(self.decode::<Compact<u32>>()?.0);
                let store_bits = store as u64 * 8;

                let bytes = count.div_ceil(store_bits) * store as u64;
                self.take(usize::try_from(bytes).map_err(|_| cut_short())?)?;
            }
        }

        Ok(())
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
