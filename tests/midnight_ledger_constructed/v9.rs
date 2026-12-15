//! Constructed Ledger 9 transactions, built with the Ledger 9 crates from
//! the real Ledger 9 preprod transaction, which makes two contract calls and
//! one Dust spend, and moves no coins.

use std::time::Duration;

use midnight_base_crypto::signatures::SigningKey;
use midnight_coin_structure as coin_structure;
use midnight_ledger_v9 as ledger;
use midnight_onchain_runtime as onchain_runtime;
use midnight_storage as storage;
use midnight_transient_crypto as transient_crypto;
use midnight_zswap as zswap;

use ledger::structure::SignatureVerifyingKey;
use midnight_base_crypto::fab::AlignedValue;
use onchain_runtime::ops::{Op, VersionedLogItem};
use onchain_runtime::state::StateValue;
use onchain_runtime::test_utilities::run_program;
use onchain_runtime::vm_value::{ValueStrength, VmValue};
use oura::midnight::ledger::{self as reader, ContractEvent, ContractEvents, EventType, Part};
use storage::arena::Sp;
use storage::DefaultDB;

use crate::common::midnight::preprod_transaction;

/// The signature of a Ledger 9 transaction: Schnorr or ECDSA.
type Signature = ledger::structure::Signature;

/// The ledger version the tests read.
const LEDGER_VERSION: u32 = 9;

/// The segment of the real transaction's intent that makes its two calls.
const SEGMENT: u16 = 59864;

/// How many calls that intent makes.
const CALLS: usize = 2;

/// The entry point the first of them calls.
const ENTRY_POINT: &str = "submitNative";

/// The segment of the real transaction's intent that makes its Dust spend.
const DUST_SEGMENT: u16 = 1;

/// How many items the real transaction holds: its two intents, its two
/// calls and its Dust spend.
const REAL_ITEMS: usize = 5;

/// What the real transaction's one Dust spend offers for the fees.
const REAL_FEE: u128 = 994745061203658;

/// What the reader counts of the `log` operations that gave no event, for a
/// call that logs nothing.
const LOGS_OF_NONE: Option<u32> = Some(0);

/// The real Ledger 9 transaction's bytes.
fn real_bytes() -> Vec<u8> {
    preprod_transaction()
}

/// A key that signs for unshielded coins and Dust registrations.
fn key() -> SignatureVerifyingKey {
    SignatureVerifyingKey::Schnorr(SigningKey::from_bytes(&[1; 32]).unwrap().verifying_key())
}

/// The Ledger 9 bounds restored from the original tests: the guard answers in
/// milliseconds, so 2 s catches an unbounded walk without loosening it.
pub const QUICK: Duration = Duration::from_secs(2);

/// The Ledger 9 bound for the tests that build a large transaction first.
pub const SLOW: Duration = Duration::from_secs(10);

#[path = "shared.rs"]
mod shared;

use shared::*;

#[test]
fn a_small_transaction_that_repeats_one_action_a_million_times_is_refused_quickly() {
    // 4,096 copies of the real first action in each of 256 intents: 1,048,576
    // actions, in a few kilobytes, as the ledger shares what repeats. The
    // Ledger 9 crates check each distinct storage node once, so the reader
    // decodes it, and refuses it from the lengths of its lists, before it
    // walks one.
    let actions = repeated(real_action(), 4096);
    let bytes = standard_bytes(with_intents(SEGMENT, 100..356, |intent| {
        intent.actions = actions.clone()
    }));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(
        refused(&read, TOO_MANY_ITEMS),
        "{:?}",
        read.map(|tx| tx.contract_actions.len())
    );
    assert!(took < QUICK, "took {took:?}");
}

/// A log item as Ledger 9 reads one: an array of a version, the number of
/// an event type, and the event's data.
fn log_item(version: u32, event_type: u8, data: Pushed) -> Pushed {
    StateValue::Array(vec![cell(version), cell(event_type), data].into())
}

/// A Ledger 9 Misc event of version 1 named `name`, whose payload is
/// `payload`.
fn misc(name: &str, payload: &[u8]) -> Pushed {
    let mut data = name.as_bytes().to_vec();
    data.resize(32, 0);
    data.extend(payload);
    log_item(1, 10, cell(data))
}

/// The event that [`misc`] makes of `name` and `payload`, logged by the
/// call at `action`, in `part`: its data is the name, padded to 32 bytes,
/// then the payload, as the ledger keeps it.
fn misc_event(action: u32, part: Part, name: &str, payload: &[u8]) -> ContractEvent {
    let mut data = name.as_bytes().to_vec();
    data.resize(32, 0);
    data.extend(payload);

    ContractEvent {
        action,
        part,
        version: 1,
        event_type: EventType::Misc,
        data,
    }
}

/// The events `tx` read, or none when it read none.
fn events(tx: &reader::Transaction) -> &[ContractEvent] {
    match &tx.contract_events {
        ContractEvents::Read(events) => events.as_slice(),
        other => panic!("expected events that were read, got {other:?}"),
    }
}

#[test]
fn constructed_events_come_in_the_order_the_chain_runs_them() {
    // Two intents, each making two calls that log in both parts. The chain
    // runs the guaranteed parts of every intent first, in segment order,
    // then each intent's fallible part.
    let first = call_running(
        Some([emit(misc("A1", &[1])), emit(misc("A2", &[2]))].concat()),
        Some(emit(misc("A3", &[3]))),
    );
    let second = call_running(Some(emit(misc("B1", &[4]))), Some(emit(misc("B2", &[5]))));

    let tx = read(with_intents(SEGMENT, [9, 4], |intent| {
        intent.actions = vec![first.clone(), second.clone()].into()
    }))
    .unwrap();

    use Part::{Fallible, Guaranteed};
    assert_eq!(
        events(&tx),
        [
            misc_event(0, Guaranteed, "A1", &[1]),
            misc_event(0, Guaranteed, "A2", &[2]),
            misc_event(1, Guaranteed, "B1", &[4]),
            misc_event(2, Guaranteed, "A1", &[1]),
            misc_event(2, Guaranteed, "A2", &[2]),
            misc_event(3, Guaranteed, "B1", &[4]),
            misc_event(0, Fallible, "A3", &[3]),
            misc_event(1, Fallible, "B2", &[5]),
            misc_event(2, Fallible, "A3", &[3]),
            misc_event(3, Fallible, "B2", &[5]),
        ]
    );
    // The calls that logged them, which give their segments.
    let segments: Vec<_> = tx.contract_actions.iter().map(|a| a.segment).collect();
    assert_eq!(segments, [4, 4, 9, 9]);
    assert_eq!(tx.unreadable_logs(), Some(0));
}

#[test]
fn an_event_of_another_type_than_misc_is_given_its_data_as_it_is() {
    // An unshielded spend: no published definition of its layout was
    // found, so its data is given as the ledger keeps it, without its
    // trailing zero bytes, and it has no name.
    let mut data = vec![1u8];
    data.extend([0xaa; 32]);
    data.extend([0x00; 32]);
    data.extend([0xbb; 32]);
    data.extend(&1000u128.to_le_bytes()[..2]);

    let tx = read(with_calls(vec![call_running(
        Some(emit(log_item(1, 4, cell(data.clone())))),
        None,
    )]))
    .unwrap();

    let event = &events(&tx)[0];
    assert_eq!(event.event_type, EventType::UnshieldedSpend);
    assert_eq!(event.version, 1);
    assert_eq!(event.data, data);
    assert_eq!(event.name(), None);
}

#[test]
fn a_logged_value_is_read_as_the_ledger_reads_it() {
    let calls = vec![
        // A value that is not a log item: the ledger makes it a Misc event
        // of version 0, whose data is the whole value.
        cell(vec![7u8, 8]),
        // An array of three whose type is no event type: a Misc event of
        // version 0 whose data is the whole array, not one run of bytes.
        log_item(1, 11, cell(vec![1u8])),
        // A version that does not fit 32 bits: the same.
        StateValue::Array(vec![cell(1u64 << 40), cell(10u8), cell(vec![1u8])].into()),
        // An item whose data is not one run of bytes.
        log_item(1, 8, StateValue::Array(vec![cell(1u8)].into())),
        // An item of a version that is not 1.
        log_item(2, 9, cell(vec![3u8])),
    ]
    .into_iter()
    .map(|value| call_running(Some(emit(value)), None))
    .collect();

    let tx = read(with_calls(calls)).unwrap();

    let read: Vec<_> = events(&tx)
        .iter()
        .map(|event| {
            (
                event.action,
                event.event_type,
                event.version,
                event.data.clone(),
            )
        })
        .collect();
    assert_eq!(
        read,
        [
            (0, EventType::Misc, 0, vec![7, 8]),
            (4, EventType::Unpaused, 2, vec![3]),
        ]
    );

    // An event whose data is not one run of bytes is not given, and is
    // counted on its call.
    let counted: Vec<_> = tx
        .contract_actions
        .iter()
        .map(|a| a.unreadable_logs)
        .collect();
    assert_eq!(counted, [Some(0), Some(1), Some(1), Some(1), Some(0)]);
    assert_eq!(tx.unreadable_logs(), Some(3));
}

#[test]
fn a_logged_value_the_ledger_keeps_no_event_for_gives_none() {
    // Data of more than 1 KiB, and an array of sixteen cells of 64 bytes,
    // which is not a log item and takes more than 1 KiB as the ledger counts
    // it, 32 bytes for each of its storage nodes and their bytes: the ledger
    // keeps no event for either, and nothing is missing.
    let cells: Vec<_> = (0..16u8).map(|byte| cell(vec![byte + 1; 64])).collect();
    let wide = StateValue::Array(cells.into());

    let tx = read(with_calls(vec![
        call_running(Some(emit(log_item(1, 10, cell(vec![1u8; 2000])))), None),
        call_running(Some(emit(wide)), None),
    ]))
    .unwrap();

    assert_eq!(tx.contract_events, ContractEvents::Read(vec![]));
    assert_eq!(tx.unreadable_logs(), Some(0));
}

/// A call to an entry point named `name`, whose transcript logs `value`
/// `logs` times.
fn logging_call_with(name: &[u8], value: Pushed, logs: usize) -> Action {
    let program: Vec<_> = (0..logs).flat_map(|_| emit(value.clone())).collect();

    match call_running(Some(program), None) {
        Action::Call(call) => {
            let mut call = (*call).clone();
            call.entry_point = name.to_vec().into();
            Action::Call(Sp::new(call))
        }
        other => panic!("expected a call, got {other:?}"),
    }
}

/// A call to an entry point named `name`, whose transcript logs one small
/// value `logs` times: a byte, which the ledger takes as a Misc event of
/// version 0.
fn logging_call(name: &[u8], logs: usize) -> Action {
    logging_call_with(name, cell(vec![1u8]), logs)
}

#[test]
fn many_events_of_a_call_name_its_entry_point_through_the_call() {
    // 2,000 events of a call to an entry point named with 1 KiB. An event
    // names its call, which holds the name once.
    let name = vec![b'e'; 1024];

    let (read, took) = timed_read(&standard_bytes(with_calls(vec![logging_call(&name, 2000)])));
    let tx = read.unwrap();

    assert_eq!(events(&tx).len(), 2000);
    assert!(events(&tx)
        .iter()
        .all(|event| event.action == 0 && event.data == [1]));
    let entry_point = tx.contract_actions[0].entry_point.as_deref();
    assert_eq!(entry_point.map(str::as_bytes), Some(&name[..]));
    assert!(took < SLOW, "took {took:?}");
}

#[test]
fn a_long_entry_point_name_logged_many_times_leaves_the_transaction_without_its_events() {
    // A call to an entry point named with 3 MiB, which logs 20,000 times.
    // Each event's record is written with the name: 60 GiB in all.
    let name = vec![b'e'; 3 << 20];
    let bytes = standard_bytes(with_calls(vec![logging_call(&name, 20_000)]));
    assert!(bytes.len() < 4 << 20, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);
    let tx = read.unwrap();

    assert_events_refused(
        &tx,
        "its events name entry points of more than 4194304 bytes",
    );
    let entry_point = tx.contract_actions[0].entry_point.as_deref();
    assert_eq!(entry_point.map(str::as_bytes), Some(&name[..]));
    assert!(took < SLOW, "took {took:?}");
}

#[test]
fn transcripts_past_the_operation_budget_leave_the_transaction_without_its_events() {
    // 257 copies of one call, whose transcript runs 4,096 operations: more
    // than 2^20 in all, in a few kilobytes, as the ledger shares what
    // repeats.
    let program = vec![Op::Noop { n: 0 }; reader::MAX_TRANSCRIPT_OPS / 256];
    let calls = repeated(call_running(Some(program), None), 257);
    let bytes = standard_bytes(with_intent(|intent| intent.actions = calls.clone()));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);
    let tx = read.unwrap();

    assert_events_refused(&tx, "operations, more than the 1048576 Oura reads");
    assert_eq!(tx.contract_actions.len(), 257);
    assert!(took < QUICK, "took {took:?}");
}

#[test]
fn one_event_logged_past_the_byte_budget_leaves_the_transaction_without_its_events() {
    // An event of 900 bytes of data, logged 5,120 times: more than 4 MiB of
    // events, in a few kilobytes of transcript.
    let tx = read_bytes(&logging_many_times(misc("Big", &[0xee; 868]))).unwrap();

    assert_events_refused(&tx, LOGGED_TOO_MUCH);
}

#[test]
fn a_value_the_ledger_keeps_no_event_for_logged_past_the_byte_budget_leaves_no_events() {
    // A value of 2,000 bytes, which the ledger keeps no event for, logged
    // 5,120 times: the VM charges each its size, so more than 4 MiB in all.
    let tx = read_bytes(&logging_many_times(log_item(1, 10, cell(vec![0xee; 2000])))).unwrap();

    assert_events_refused(&tx, LOGGED_TOO_MUCH);
}

#[test]
fn contract_events_at_the_count_cap_are_read_and_one_more_is_malformed() {
    let at = logging_call(b"go", reader::MAX_CONTRACT_EVENTS);
    let tx = read(with_calls(vec![at])).unwrap();
    assert_eq!(events(&tx).len(), reader::MAX_CONTRACT_EVENTS);

    let over = logging_call(b"go", reader::MAX_CONTRACT_EVENTS + 1);
    let read = read(with_calls(vec![over]));

    assert!(
        refused(&read, "contract events"),
        "{:?}",
        read.map(|tx| events(&tx).len())
    );
}

#[test]
fn contract_event_records_past_the_output_cap_are_malformed() {
    // 4,096 calls sharing a 500-byte logged value and a 900-byte entry
    // point name: at the count cap, and below the logged-byte and name
    // budgets, but their estimated serialized records take over the 12 MiB
    // output cap: 4,096 * (512 + 2 * 500 + 2 * 900) > 12 MiB.
    let name = vec![b'e'; 900];
    let value = log_item(1, 10, cell(vec![0xee; 500]));
    let call = logging_call_with(&name, value, reader::MAX_CONTRACT_EVENTS);

    let bytes = standard_bytes(with_calls(vec![call]));
    assert!(
        bytes.len() < reader::MAX_TRANSACTION_SIZE,
        "{} bytes",
        bytes.len()
    );

    let read = read_bytes(&bytes);

    assert!(
        refused(&read, "contract-event records would take more than"),
        "{:?}",
        read.map(|tx| events(&tx).len())
    );
}

/// Asserts that `tx`'s events were not read, for a reason that contains
/// `why`, and that it counts no logs.
fn assert_events_refused(tx: &reader::Transaction, why: &str) {
    assert!(
        matches!(&tx.contract_events, ContractEvents::Refused(reason) if reason.contains(why)),
        "{:?}",
        tx.contract_events
    );
    assert_eq!(tx.contract_events.events(), []);
    assert_eq!(tx.unreadable_logs(), None);
    assert!(tx
        .contract_actions
        .iter()
        .all(|a| a.unreadable_logs.is_none()));
}

/// A transaction of ten calls that each log `value` 512 times. The calls
/// share one transcript, so it takes a few kilobytes.
fn logging_many_times(value: Pushed) -> Vec<u8> {
    let program: Vec<_> = (0..512).flat_map(|_| emit(value.clone())).collect();

    let bytes = standard_bytes(with_calls(vec![call_running(Some(program), None); 10]));
    assert!(bytes.len() < 1 << 20, "{} bytes", bytes.len());

    bytes
}

const LOGGED_TOO_MUCH: &str = "log take more than the 4194304 bytes Oura reads";

/// The bytes of `data`, a value a VM logged, when it is a cell that holds
/// one run of bytes.
fn cell_bytes(data: &StateValue<DefaultDB>) -> Option<Vec<u8>> {
    match data {
        StateValue::Cell(cell) => match cell.value.0.as_slice() {
            [atom] => Some(atom.0.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// What a VM logged, as the version, the type's name and the data.
fn vm_logged(items: &[VersionedLogItem<DefaultDB>]) -> Vec<(u32, String, Option<Vec<u8>>)> {
    items
        .iter()
        .map(|item| {
            (
                item.version,
                format!("{:?}", item.event_type),
                cell_bytes(&item.data),
            )
        })
        .collect()
}

/// What the reader read, in the same terms as [`vm_logged`].
fn read_logged(events: &[ContractEvent]) -> Vec<(u32, String, Option<Vec<u8>>)> {
    events
        .iter()
        .map(|event| {
            (
                event.version,
                format!("{:?}", event.event_type),
                Some(event.data.clone()),
            )
        })
        .collect()
}

#[test]
fn a_logged_value_is_read_as_the_ledger_s_own_vm_logs_it() {
    let wide: Vec<_> = (0..16u8).map(|byte| cell(vec![byte + 1; 64])).collect();
    let values = [
        misc("Named", &[1, 2, 3]),
        log_item(1, 4, cell(vec![1u8; 40])),
        log_item(1, 8, cell(Vec::<u8>::new())),
        cell(vec![7u8, 8]),
        log_item(1, 11, cell(vec![1u8])),
        StateValue::Array(vec![cell(1u64 << 40), cell(10u8), cell(vec![1u8])].into()),
        StateValue::Array(vec![cell(1u32), cell(10u8)].into()),
        log_item(1, 8, StateValue::Array(vec![cell(1u8)].into())),
        log_item(2, 9, cell(vec![3u8])),
        log_item(1, 10, cell(vec![1u8; 2000])),
        StateValue::Array(wide.into()),
    ];

    for value in values {
        // The VM runs the operations that log the value, and logs what the
        // ledger would keep as an event.
        let (_, logged): (_, Vec<VersionedLogItem<DefaultDB>>) =
            run_program(&[], &emit(value.clone())).unwrap();
        let logged = vm_logged(&logged);

        let tx = read(with_calls(vec![call_running(Some(emit(value)), None)])).unwrap();

        // An event whose data is one run of bytes is given; any other is
        // counted.
        let given: Vec<_> = logged
            .iter()
            .filter(|item| item.2.is_some())
            .cloned()
            .collect();
        assert_eq!(read_logged(events(&tx)), given);
        assert_eq!(
            tx.unreadable_logs(),
            Some((logged.len() - given.len()) as u32)
        );
    }
}

#[test]
fn the_real_event_is_what_the_ledger_s_own_vm_logs_running_the_real_transcript() {
    // The real transaction's second call, to `signBidirectional`, runs a
    // transcript that reads no contract state, so the VM runs it alone.
    let call = match real_intent().actions.iter_deref().nth(1).unwrap().clone() {
        Action::Call(call) => call,
        other => panic!("expected a call, got {other:?}"),
    };
    let program = Vec::from(&call.guaranteed_transcript.as_ref().unwrap().program);

    let (_, logged): (_, Vec<VersionedLogItem<DefaultDB>>) = run_program(&[], &program).unwrap();
    let expected = vm_logged(&logged);

    let tx = read_bytes(&real_bytes()).unwrap();

    assert_eq!(expected.len(), 1);
    assert_eq!(read_logged(events(&tx)), expected);
}

/// A cell holding `value`, as a VM's stack holds it.
fn on_stack(value: impl Into<AlignedValue>) -> VmValue<DefaultDB> {
    VmValue::new(
        ValueStrength::Strong,
        StateValue::Cell(Sp::new(value.into())),
    )
}

#[test]
fn an_event_is_read_only_when_the_vm_logs_it_on_every_path() {
    use Op::{Branch, Jmp, Log, Noop};

    let pushed = |name: &str| push(misc(name, &[]));
    let noop = || Noop { n: 0 };

    // Transcripts with `branch` and `jmp` before, around and after a
    // `push` and its `log`, each with the names of the events the reader
    // reads, and how many `log` operations it counts.
    let cases: Vec<(&str, Vec<Operation>, Vec<&str>, u32)> = vec![
        ("no branch", vec![pushed("A"), Log], vec!["A"], 0),
        (
            "a branch that may skip the push and the log",
            vec![Branch { skip: 2 }, pushed("A"), Log],
            vec![],
            1,
        ),
        (
            "a branch that may skip the push only",
            vec![Branch { skip: 1 }, pushed("A"), Log],
            vec![],
            1,
        ),
        (
            "a branch that skips nothing",
            vec![Branch { skip: 0 }, pushed("A"), Log],
            vec!["A"],
            0,
        ),
        (
            "a branch that lands on the push",
            vec![Branch { skip: 1 }, noop(), pushed("A"), Log],
            vec!["A"],
            0,
        ),
        (
            "a branch after the log",
            vec![pushed("A"), Log, Branch { skip: 1 }, noop()],
            vec!["A"],
            0,
        ),
        (
            "a branch between two events",
            vec![pushed("A"), Log, Branch { skip: 2 }, pushed("B"), Log],
            vec!["A"],
            1,
        ),
        (
            "a branch that reaches past the first of two events",
            vec![Branch { skip: 2 }, pushed("A"), Log, pushed("B"), Log],
            vec!["B"],
            1,
        ),
        (
            "a jmp over the first of two events",
            vec![Jmp { skip: 2 }, pushed("A"), Log, pushed("B"), Log],
            vec!["B"],
            1,
        ),
        (
            "two branches, the first reaching further than the second",
            vec![
                Branch { skip: 4 },
                Branch { skip: 1 },
                pushed("A"),
                Log,
                pushed("B"),
                Log,
                pushed("C"),
                Log,
            ],
            vec!["C"],
            2,
        ),
        (
            "two branches, the second reaching further than the first",
            vec![
                Branch { skip: 1 },
                Branch { skip: 2 },
                pushed("A"),
                Log,
                pushed("B"),
                Log,
            ],
            vec!["B"],
            1,
        ),
    ];

    // The reader reads each transcript as the transcript of a call of its
    // own.
    let calls = cases
        .iter()
        .map(|(_, program, ..)| call_running(Some(program.clone()), None))
        .collect();
    let tx = read(with_calls(calls)).unwrap();

    for (at, (case, program, names, counted)) in cases.iter().enumerate() {
        let read: Vec<_> = events(&tx)
            .iter()
            .filter(|event| event.action == at as u32)
            .cloned()
            .collect();

        // Each path through the transcript: each `branch` taken or not. The
        // VM's stack holds each branch's condition, the first on top, over
        // a value a `log` of nothing pushed would log.
        let branches = program
            .iter()
            .filter(|op| matches!(op, Branch { .. }))
            .count();
        let paths: Vec<_> = (0..1u32 << branches)
            .map(|taken| {
                let mut stack = vec![on_stack(vec![0xf1u8])];
                stack.extend(
                    (0..branches)
                        .rev()
                        .map(|branch| on_stack(taken >> branch & 1 == 1)),
                );

                let (_, logged): (_, Vec<VersionedLogItem<DefaultDB>>) =
                    run_program(&stack, program).unwrap_or_else(|error| {
                        panic!("{case}: the VM failed on path {taken:b}: {error:?}")
                    });
                vm_logged(&logged)
            })
            .collect();

        // Every event read is logged on every path, in the same order.
        for (taken, logged) in paths.iter().enumerate() {
            let mut rest = logged.iter();
            for event in read_logged(&read) {
                assert!(
                    rest.any(|item| *item == event),
                    "{case}: {event:?} is not logged on path {taken:b}: {logged:?}"
                );
            }
        }

        // Where the paths log different values, a `log` is counted.
        let count = tx.contract_actions[at].unreadable_logs;
        if paths.iter().any(|logged| *logged != paths[0]) {
            assert!(
                count > Some(0),
                "{case}: the paths differ, and nothing is counted"
            );
        }

        // And what the reader reads of each case.
        let read_names: Vec<_> = read.iter().filter_map(|event| event.name()).collect();
        assert_eq!(&read_names, names, "{case}");
        assert_eq!(count, Some(*counted), "{case}");
    }
}

#[test]
fn a_constructed_event_happened_if_the_part_that_logged_it_took_effect() {
    // Built runtime events, not taken from the chain: the transaction took
    // effect in part, and the coin segment 3 spends is listed as spent, so
    // segment 3, which deploys, took effect. Nothing settles segment 2, which
    // makes the call: its guaranteed event happened, as every guaranteed
    // part did, and its fallible one is not settled.
    let call = call_running(
        Some(emit(misc("Kept", &[1]))),
        Some(emit(misc("Maybe", &[2]))),
    );
    let tx = read(two_fallible_intents(call)).unwrap();

    let outcome = settled(
        &tx,
        &[
            crate::common::midnight::runtime_events::unshielded_tokens(&[([3; 32], 4)]),
            crate::common::midnight::runtime_events::tx_partial_success(tx.hash),
            crate::common::midnight::runtime_events::extrinsic_success(),
        ],
    );

    let names: Vec<_> = events(&tx).iter().map(|event| event.name()).collect();
    assert_eq!(names, [Some("Kept"), Some("Maybe")]);
    assert_eq!(outcome.contract_events, [Some(true), None]);
    assert_eq!(outcome.contract_actions, [None, Some(true)]);
}
