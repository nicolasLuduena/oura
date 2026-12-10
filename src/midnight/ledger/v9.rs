//! Ledger 9 transactions, read with the Ledger 9 crates. Their tag is
//! `transaction[v12](signature[v2],proof,pedersen-schnorr[v1])`.
//!
//! What differs from Ledger 8 is what a contract call logs: since Ledger 9,
//! the ledger makes an event of each value a call logs, so [`LOGGED`] reads
//! one, with the ledger's own VM.

use midnight_coin_structure as coin_structure;
use midnight_ledger_v9 as ledger;
use midnight_onchain_runtime as onchain_runtime;
use midnight_serialize::{tagged_deserialize, Tagged};
use midnight_storage as storage;
use midnight_transient_crypto as transient_crypto;
use midnight_zswap as zswap;

use onchain_runtime::cost_model::INITIAL_COST_MODEL;
use onchain_runtime::ops::{LogEventType, Op};
use onchain_runtime::result_mode::ResultModeVerify;
use onchain_runtime::state::{AlignedValueChecked, StateValue};
use onchain_runtime::vm::{run_program, MAX_LOG_SIZE};
use storage::DefaultDB;

use super::events::{EventType, Log, Logged};

/// The signature of a Ledger 9 transaction: Schnorr or ECDSA.
type Signature = ledger::structure::Signature;

/// A value a transcript pushes.
type Pushed = StateValue<DefaultDB, AlignedValueChecked>;

/// The ledger version this module reads.
const LEDGER_VERSION: u32 = 9;

/// What a `log` logs, in this ledger version: see [`logged`].
const LOGGED: Option<fn(&Pushed) -> Log> = Some(logged);

// The same file is the body of `v8` and `v9`, on purpose: see its header.
#[allow(clippy::duplicate_mod)]
#[path = "read.rs"]
mod read;

pub(super) use read::{read, tag};

/// The tag of a system transaction of this ledger version, without
/// `midnight:` in front and the `:` after.
pub(in crate::midnight::ledger) fn system_tag() -> std::borrow::Cow<'static, str> {
    <ledger::structure::SystemTransaction as Tagged>::tag()
}

/// Reads a system transaction of this ledger version, tag included, or says
/// why it cannot.
pub(in crate::midnight::ledger) fn read_system(
    mut bytes: &[u8],
) -> Result<super::SystemTransaction, String> {
    let transaction: ledger::structure::SystemTransaction =
        tagged_deserialize(&mut bytes).map_err(|error| error.to_string())?;

    Ok(super::SystemTransaction {
        ledger_version: LEDGER_VERSION,
        variant: system_variant(&transaction).into(),
    })
}

/// The name of the operation `transaction` performs, in snake case.
fn system_variant(transaction: &ledger::structure::SystemTransaction) -> &'static str {
    use ledger::structure::SystemTransaction::*;

    match transaction {
        OverwriteParameters(_) => "overwrite_parameters",
        DistributeNight(..) => "distribute_night",
        PayBlockRewardsToTreasury { .. } => "pay_block_rewards_to_treasury",
        PayFromTreasuryShielded { .. } => "pay_from_treasury_shielded",
        PayFromTreasuryUnshielded { .. } => "pay_from_treasury_unshielded",
        DistributeReserve { .. } => "distribute_reserve",
        CNightGeneratesDustUpdate { .. } => "c_night_generates_dust_update",
        UnlockToTreasury { .. } => "unlock_to_treasury",
        UnlockToReserve { .. } => "unlock_to_reserve",
        _ => "unknown",
    }
}

/// The event the ledger makes of `value`, logged by a `log`, and the bytes
/// its VM charges for it, as its VM gives them.
///
/// The VM runs two operations, a `push` of the value and a `log`, from an
/// empty stack, with no contract state and no gas limit: nothing of the
/// contract runs. That is bounded: the `push` copies a handle to the value,
/// and the `log` walks the value's storage nodes, each one once, and stops
/// past 512 KiB, then the event's data, and stops past 1 KiB. Neither
/// operation can fail on an empty stack but the `log` of a value over
/// 512 KiB, which the VM refuses, and which the ledger then fails the call
/// for. The VM keeps nothing between runs, and touches nothing shared but
/// the storage that holds the transaction's values, which reading the
/// transaction fills anyway.
fn logged(value: &Pushed) -> Log {
    let program: [Op<ResultModeVerify, DefaultDB>; 2] = [
        Op::Push {
            storage: false,
            value: value.clone(),
        },
        Op::Log,
    ];

    let Ok(results) = run_program(&[], &program, None, &INITIAL_COST_MODEL) else {
        return Log {
            logged: Logged::Nothing,
            size: MAX_LOG_SIZE as usize + 1,
        };
    };

    let logged = match results.events.into_iter().next() {
        None => Logged::Nothing,
        Some(item) => match bytes(&item.data) {
            Some(data) => Logged::Event {
                version: item.version,
                event_type: event_type(item.event_type),
                data,
            },
            None => Logged::NotBytes,
        },
    };

    Log {
        logged,
        size: usize::try_from(results.gas_cost.bytes_written).unwrap_or(usize::MAX),
    }
}

fn event_type(event_type: LogEventType) -> EventType {
    match event_type {
        LogEventType::ShieldedSpend => EventType::ShieldedSpend,
        LogEventType::ShieldedReceive => EventType::ShieldedReceive,
        LogEventType::ShieldedMint => EventType::ShieldedMint,
        LogEventType::ShieldedBurn => EventType::ShieldedBurn,
        LogEventType::UnshieldedSpend => EventType::UnshieldedSpend,
        LogEventType::UnshieldedReceive => EventType::UnshieldedReceive,
        LogEventType::UnshieldedMint => EventType::UnshieldedMint,
        LogEventType::UnshieldedBurn => EventType::UnshieldedBurn,
        LogEventType::Paused => EventType::Paused,
        LogEventType::Unpaused => EventType::Unpaused,
        LogEventType::Misc => EventType::Misc,
    }
}

/// The bytes of `data`, when it is a cell that holds one run of bytes.
fn bytes(data: &StateValue<DefaultDB>) -> Option<Vec<u8>> {
    let StateValue::Cell(cell) = data else {
        return None;
    };

    match cell.value.0.as_slice() {
        [atom] => Some(atom.0.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use midnight_serialize::tagged_serialize;

    #[test]
    fn a_system_transaction_reads_its_operation() {
        let transaction =
            ledger::structure::SystemTransaction::UnlockToTreasury { amount: 1 };
        let mut bytes = vec![];
        tagged_serialize(&transaction, &mut bytes).unwrap();

        let read = read_system(&bytes).unwrap();

        assert_eq!(read.ledger_version, 9);
        assert_eq!(read.variant, "unlock_to_treasury");
    }
}
