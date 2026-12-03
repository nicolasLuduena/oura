//! The filters a Midnight pipeline can name.

use crate::framework::*;

pub mod parse_block;
pub mod parse_transaction;
pub mod select;
pub mod split_block;

/// What a filter that splits one record into several sends for `event`: for
/// an `apply` or an `undo`, the records `split` makes of its record, at the
/// same point, in the order it made them, and last first for an `undo`, so
/// that undoing a record reverses applying it. A record `split` does not
/// split it gives back alone. A `reset` goes on as it is.
pub(super) fn split_each<E>(
    event: ChainEvent,
    split: impl FnOnce(&Point, Record) -> Result<Vec<Record>, E>,
) -> Result<Vec<ChainEvent>, E> {
    split_each_with(event, true, split)
}

/// As [`split_each`], for a filter that splits a whole block into records
/// that are peers: an `undo` keeps them in the order the block holds them,
/// which is block order, as Cardano's split does, so a sink sees the same
/// order whichever chain it follows.
pub(super) fn split_each_in_order<E>(
    event: ChainEvent,
    split: impl FnOnce(&Point, Record) -> Result<Vec<Record>, E>,
) -> Result<Vec<ChainEvent>, E> {
    split_each_with(event, false, split)
}

fn split_each_with<E>(
    event: ChainEvent,
    reverse_on_undo: bool,
    split: impl FnOnce(&Point, Record) -> Result<Vec<Record>, E>,
) -> Result<Vec<ChainEvent>, E> {
    let (point, record, undo) = match event {
        ChainEvent::Apply(point, record) => (point, record, false),
        ChainEvent::Undo(point, record) => (point, record, true),
        other => return Ok(vec![other]),
    };

    let mut records = split(&point, record)?;

    if undo && reverse_on_undo {
        records.reverse();
    }

    Ok(records
        .into_iter()
        .map(|record| match undo {
            false => ChainEvent::Apply(point.clone(), record),
            true => ChainEvent::Undo(point.clone(), record),
        })
        .collect())
}
