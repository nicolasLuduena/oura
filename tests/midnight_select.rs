//! Midnight's `Select` filter on the records of a real block: block 3379902
//! through `ParseBlock`, `SplitBlock` and `ParseTransaction`.

#![cfg(feature = "midnight")]

mod common;

use common::midnight::{
    metadata, parse_block, point, raw_block, split_block, PREPROD, PREPROD_VERSION,
};
use std::sync::{Arc, Mutex, OnceLock};

use common::run_stage_on;
use oura::filters;
use oura::framework::*;
use serde_json::{json, Value};

/// The contract whose call emits the block's one contract event.
const SIGNER: &str = "798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e";

/// The other contract the block's transaction calls, which emits nothing.
const NATIVE: &str = "68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7";

/// Runs `events` through `filter` and gives what comes out, once it has
/// sent `expected` events.
async fn through(
    filter: filters::Config,
    events: Vec<ChainEvent>,
    expected: usize,
) -> Vec<ChainEvent> {
    run_stage_on(PREPROD, filter, events, Some(expected)).await
}

/// Block 3379902 through `ParseBlock`, `SplitBlock` and `ParseTransaction`:
/// its transaction, then its contract event.
async fn the_block_s_records() -> Vec<ChainEvent> {
    let parsed = through(
        parse_block(),
        vec![
            ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ],
        1,
    )
    .await;
    let raw = through(split_block(), parsed, 1).await;
    let parse_transaction = filters::Config::Midnight(filters::midnight::Config::ParseTransaction(
        Default::default(),
    ));

    let records = through(parse_transaction, raw, 2).await;
    assert_eq!(records.len(), 2, "{records:?}");
    records
}

fn select(settings: Value) -> filters::Config {
    filters::Config::Midnight(filters::midnight::Config::Select(
        serde_json::from_value(settings).unwrap(),
    ))
}

/// What `settings` keep of the block's records, then of a reset, which
/// always passes, once `expected` events have come out. Each event comes
/// out as JSON, with its point.
async fn selected(settings: Value, expected: usize) -> Vec<Value> {
    let mut events = the_block_s_records().await;
    events.push(ChainEvent::Reset(point(3379901)));

    through(select(settings), events, expected)
        .await
        .into_iter()
        .map(|event| match event {
            ChainEvent::Apply(point, record) => json!({
                "apply": point.index(),
                "record": Value::from(record),
            }),
            ChainEvent::Undo(point, record) => json!({
                "undo": point.index(),
                "record": Value::from(record),
            }),
            ChainEvent::Reset(point) => json!({ "reset": point.index() }),
        })
        .collect()
}

/// The keys that tell a transaction record from a contract event record,
/// and the record's hash or the name of its event.
fn summary(event: &Value) -> Value {
    let record = &event["record"];

    match (event.get("reset"), record.get("name")) {
        (Some(height), _) => json!(["reset", height]),
        (None, Some(name)) => json!(["event", record["contract"], name]),
        (None, None) => json!(["transaction", record["hash"]]),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_event_of_one_contract_keeps_only_that_event() {
    let out = selected(
        json!({ "contracts": [SIGNER], "events": ["SignBidirectionalEvent"] }),
        2,
    )
    .await;

    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(out[0]["apply"], 3379902);
    assert_eq!(out[0]["record"]["contract"], SIGNER);
    assert_eq!(out[0]["record"]["event_type"], "misc");
    assert_eq!(out[0]["record"]["name"], "SignBidirectionalEvent");
    assert_eq!(out[0]["record"]["entry_point"], "signBidirectional");
    assert_eq!(out[1], json!({ "reset": 3379901 }));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_contract_keeps_the_transactions_that_act_on_it_and_the_events_it_emits() {
    let hash = json!("48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45");

    // Pasted as a user might: with `0x`, in upper case.
    let signer = format!("0x{}", SIGNER.to_uppercase());
    let out = selected(json!({ "contracts": [signer] }), 3).await;
    assert_eq!(
        out.iter().map(summary).collect::<Vec<_>>(),
        [
            json!(["transaction", hash]),
            json!(["event", SIGNER, "SignBidirectionalEvent"]),
            json!(["reset", 3379901]),
        ]
    );

    // The other contract the transaction calls emits nothing.
    let out = selected(json!({ "contracts": [NATIVE] }), 2).await;
    assert_eq!(
        out.iter().map(summary).collect::<Vec<_>>(),
        [json!(["transaction", hash]), json!(["reset", 3379901])]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kind_keeps_only_records_of_that_kind() {
    let out = selected(json!({ "kinds": ["transaction"] }), 2).await;

    assert_eq!(
        out.iter().map(summary).collect::<Vec<_>>(),
        [
            json!([
                "transaction",
                "48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45"
            ]),
            json!(["reset", 3379901]),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_contract_the_block_does_not_touch_keeps_nothing_but_the_reset() {
    let out = selected(json!({ "contracts": ["00".repeat(32)] }), 1).await;

    assert_eq!(out, [json!({ "reset": 3379901 })]);
}

/// Every line logged at the warning level or above by the stages of this
/// file's tests, once this is first called. Only one test calls it.
fn capture_logs() -> Arc<Mutex<Vec<u8>>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();

    /// Writes each line logged into the shared buffer.
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    LOGS.get_or_init(|| {
        let logs = Arc::<Mutex<Vec<u8>>>::default();
        let shared = logs.clone();

        tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
            .with_ansi(false)
            .with_writer(move || Capture(shared.clone()))
            .try_init()
            .expect("no other test in this file installs a log subscriber");

        logs
    })
    .clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_misplaced_filter_warns_once_with_every_filter_it_needs() {
    let logs = capture_logs();

    // Between SplitBlock and ParseTransaction, a rule that keeps blocks and
    // contract events gets only raw transactions, which ParseTransaction
    // would have made into the events it keeps.
    let parsed = through(
        parse_block(),
        vec![
            ChainEvent::Apply(point(3379901), metadata(PREPROD_VERSION).into()),
            ChainEvent::Apply(point(3379902), raw_block(3379902, PREPROD_VERSION).into()),
        ],
        1,
    )
    .await;
    let raw = through(split_block(), parsed, 1).await;
    let ChainEvent::Apply(at, record) = &raw[0] else {
        panic!("expected a raw transaction, got {raw:?}");
    };

    // The raw transaction three times, then a reset, which passes: once it
    // is out, the filter has judged the three.
    let events = vec![
        ChainEvent::Apply(at.clone(), record.clone()),
        ChainEvent::Undo(at.clone(), record.clone()),
        ChainEvent::Apply(at.clone(), record.clone()),
        ChainEvent::Reset(point(3379901)),
    ];
    let out = through(
        select(json!({ "kinds": ["block", "contract_event"] })),
        events,
        1,
    )
    .await;
    assert!(matches!(out.as_slice(), [ChainEvent::Reset(_)]), "{out:?}");

    let logs = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
    let warnings: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("Select filter"))
        .collect();

    assert_eq!(warnings.len(), 1, "{logs}");
    assert!(warnings[0].contains(" WARN "), "{logs}");
    assert!(
        warnings[0].ends_with(
            "ParseBlock, SplitBlock and ParseTransaction must come before it, in that order"
        ),
        "{logs}"
    );
}
