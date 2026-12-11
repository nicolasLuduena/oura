//! The filters a Midnight pipeline can name.

use crate::framework::*;

pub mod parse_block;
pub mod parse_transaction;
pub mod select;
pub mod split_block;

/// What a filter that splits records sends for `event`: for an `apply` or an
/// `undo`, the records `split` makes of its record, at the same point, in the
/// order the block holds them, for an `apply` and for an `undo` alike. Block
/// order is the rule everywhere in Oura, Cardano included, so a sink sees the
/// same order whichever chain it follows. A record `split` does not split it
/// gives back alone. A `reset` goes on as it is.
pub(super) fn split_each<E>(
    event: ChainEvent,
    split: impl FnOnce(&Point, Record) -> Result<Vec<Record>, E>,
) -> Result<Vec<ChainEvent>, E> {
    let (point, record, undo) = match event {
        ChainEvent::Apply(point, record) => (point, record, false),
        ChainEvent::Undo(point, record) => (point, record, true),
        other => return Ok(vec![other]),
    };

    let records = split(&point, record)?;

    Ok(records
        .into_iter()
        .map(|record| match undo {
            false => ChainEvent::Apply(point.clone(), record),
            true => ChainEvent::Undo(point.clone(), record),
        })
        .collect())
}
