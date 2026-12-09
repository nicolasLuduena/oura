//! A position in a chain

use std::fmt::Debug;

/// A position in a chain: either the start of the chain, or a block named by
/// its number and its id bytes.
///
/// Shared code reads a point's number and id bytes through [`Point::index`]
/// and [`Point::id`], without knowing what they mean. Each chain decides what
/// the number is (a slot on Cardano) and what the id bytes are (usually the
/// block hash).
#[derive(Clone, Eq, PartialEq, Hash)]
pub enum Point {
    /// The start of the chain, before any block.
    Origin,
    /// A specific block: its number, then its id bytes.
    Specific(u64, Vec<u8>),
}

impl Point {
    /// The point's number, or 0 for [`Point::Origin`].
    pub fn index(&self) -> u64 {
        match self {
            Point::Origin => 0,
            Point::Specific(index, _) => *index,
        }
    }

    /// The point's id bytes, or an empty slice for [`Point::Origin`].
    pub fn id(&self) -> &[u8] {
        match self {
            Point::Origin => &[],
            Point::Specific(_, id) => id,
        }
    }
}

impl Debug for Point {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Origin => write!(f, "Origin"),
            Self::Specific(index, id) => write!(f, "({}, {})", index, hex::encode(id)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_has_index_zero_and_no_id() {
        assert_eq!(Point::Origin.index(), 0);
        assert_eq!(Point::Origin.id(), &[] as &[u8]);
    }

    #[test]
    fn specific_point_exposes_its_number_and_id() {
        let point = Point::Specific(42, vec![0xab, 0xcd]);

        assert_eq!(point.index(), 42);
        assert_eq!(point.id(), &[0xab, 0xcd]);
    }

    #[test]
    fn debug_prints_the_id_as_hex() {
        assert_eq!(format!("{:?}", Point::Origin), "Origin");
        assert_eq!(
            format!("{:?}", Point::Specific(42, vec![0xab, 0xcd])),
            "(42, abcd)"
        );
    }
}
