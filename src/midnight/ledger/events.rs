//! The events Midnight contracts emit, read off their transactions.
//!
//! A node has no stream of contract events, and keeps none. But a Compact
//! contract's `emit` compiles to a `log` operation in the public transcript
//! of the contract call, and the transcript is part of the transaction. The
//! compiler writes the logged value into the transcript right before the
//! `log`, as a `push`, so the value can be read off the transaction without
//! running the contract. A `log` whose value the transcript does not write
//! right before it, because it is computed, or because a `branch` or `jmp`
//! may skip the `push` or the `log`, cannot be read without running the
//! contract against the chain's state. It is counted, not guessed: see
//! [`ContractAction::unreadable_logs`](super::ContractAction::unreadable_logs).
//!
//! What a logged value means is the ledger's, and since Ledger 9 its VM
//! decides it: the reader has the VM run the two operations `push` and
//! `log` on the value the transcript holds, and takes the event the VM
//! logs. That runs nothing of the contract and reads no chain state. A
//! value that is an array of a version, an event type and data is that
//! event, any other value is an event of type [`EventType::Misc`] and
//! version 0 whose data is the whole value, and the VM logs no event whose
//! data takes more than 1 KiB. So an event's data is short. Ledger 8 keeps
//! its logs as untyped values without an event type, so its reader gives no
//! events and no count of logs.
//!
//! The ledger defines how event types are numbered, and nothing about the
//! layout of each type's data, so the data is given as it is. The one thing
//! read from it is the name of a [`EventType::Misc`] event of version 1: see
//! [`ContractEvent::name`].
//!
//! The `MidnightParseTransaction` filter emits a contract-event record for
//! each of these events after its transaction record; on an undo the records
//! come back last first, each event before its transaction. The reader caps
//! how many events a transaction may emit and how large their serialized
//! records may be; a transaction past either cap is malformed.

use super::Part;

/// An event a contract call logged, read off the call's transcript.
///
/// It holds what is its own. The call that logged it, which gives its
/// contract, entry point and segment, is the transaction's contract action
/// at [`action`](ContractEvent::action).
///
/// That the call logged it is not that the chain kept it: a transaction can
/// fail, or apply only in part, and an event of a part that failed did not
/// happen. The block's runtime events say how a transaction fared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractEvent {
    /// The position, among the transaction's
    /// [`contract_actions`](super::Transaction::contract_actions), of the
    /// call that logged it.
    pub action: u32,
    /// The part of the intent whose transcript logged it.
    pub part: Part,
    /// The version of the event's layout, as the contract logged it, or 0
    /// for a value the ledger takes as an event of type
    /// [`EventType::Misc`] whole.
    pub version: u32,
    pub event_type: EventType,
    /// The event's data, as the ledger keeps it: one run of bytes, without
    /// trailing zero bytes, as the ledger keeps every value. Only the
    /// contract knows how it is laid out, so it is given as it is.
    pub data: Vec<u8>,
}

impl ContractEvent {
    /// How long the name of a [`EventType::Misc`] event is: 32 bytes.
    pub const NAME_SIZE: usize = 32;

    /// The name a [`EventType::Misc`] event of version 1 gives itself, as
    /// text: the first 32 bytes of its data, without trailing zero bytes,
    /// when they are text without control characters. `None` for any other
    /// event.
    ///
    /// No published definition of the layout was found. It is taken from the
    /// one event seen on chain, whose data starts with 32 bytes of readable
    /// name, padded with zeros: `SignBidirectionalEvent`.
    pub fn name(&self) -> Option<&str> {
        if self.event_type != EventType::Misc || self.version != 1 {
            return None;
        }

        let name = &self.data[..self.data.len().min(Self::NAME_SIZE)];
        let end = name.iter().rposition(|byte| *byte != 0)? + 1;

        std::str::from_utf8(&name[..end])
            .ok()
            .filter(|text| !text.chars().any(char::is_control))
    }
}

/// The type of a contract event, as the ledger numbers them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    ShieldedSpend,
    ShieldedReceive,
    ShieldedMint,
    ShieldedBurn,
    UnshieldedSpend,
    UnshieldedReceive,
    UnshieldedMint,
    UnshieldedBurn,
    Paused,
    Unpaused,
    /// Any other event: one the contract names itself, with data of its own
    /// layout.
    Misc,
}

impl EventType {
    /// The type's name, in lower case with underscores, such as
    /// `"unshielded_spend"`.
    pub fn name(self) -> &'static str {
        use EventType::*;

        match self {
            ShieldedSpend => "shielded_spend",
            ShieldedReceive => "shielded_receive",
            ShieldedMint => "shielded_mint",
            ShieldedBurn => "shielded_burn",
            UnshieldedSpend => "unshielded_spend",
            UnshieldedReceive => "unshielded_receive",
            UnshieldedMint => "unshielded_mint",
            UnshieldedBurn => "unshielded_burn",
            Paused => "paused",
            Unpaused => "unpaused",
            Misc => "misc",
        }
    }
}

/// What the ledger makes of one `log` whose value the transcript writes
/// right before it.
#[derive(Debug, Clone)]
pub(super) enum Logged {
    /// An event whose data is one run of bytes.
    Event {
        version: u32,
        event_type: EventType,
        data: Vec<u8>,
    },
    /// An event whose data is not one run of bytes, such as an array: the
    /// reader gives no event for it, and counts it.
    NotBytes,
    /// No event: the ledger keeps none for this value, as its data takes
    /// more than 1 KiB, or its VM refuses to log it.
    Nothing,
}

/// What the ledger makes of a logged value, and the bytes its VM charges
/// for logging it.
#[derive(Debug, Clone)]
pub(super) struct Log {
    pub logged: Logged,
    pub size: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(event_type: EventType, version: u32, data: &[u8]) -> ContractEvent {
        ContractEvent {
            action: 0,
            part: Part::Guaranteed,
            version,
            event_type,
            data: data.to_vec(),
        }
    }

    #[test]
    fn a_misc_event_of_version_1_is_named_by_its_first_32_bytes() {
        let mut data = b"Transfer".to_vec();
        data.resize(32, 0);
        data.extend([1, 2]);

        assert_eq!(event(EventType::Misc, 1, &data).name(), Some("Transfer"));
        // The ledger keeps data without its trailing zeros, so a name
        // without a payload is shorter than 32 bytes.
        assert_eq!(event(EventType::Misc, 1, b"Short").name(), Some("Short"));
        // A name of the full 32 bytes runs up to the payload.
        let full = [b'a'; 40];
        assert_eq!(
            event(EventType::Misc, 1, &full).name(),
            Some(&"a".repeat(32)[..])
        );
    }

    #[test]
    fn only_a_misc_event_of_version_1_has_a_name() {
        assert_eq!(event(EventType::Misc, 0, b"Transfer").name(), None);
        assert_eq!(event(EventType::Misc, 2, b"Transfer").name(), None);
        assert_eq!(event(EventType::ShieldedSpend, 1, b"Transfer").name(), None);
    }

    #[test]
    fn a_name_that_is_not_text_is_not_given() {
        let named = |bytes: &[u8]| event(EventType::Misc, 1, bytes).name().map(str::to_string);

        assert_eq!(named(&[0xff, 0xfe]), None);
        assert_eq!(named(b"a\nb"), None);
        assert_eq!(named(b"a\0b"), None);
        assert_eq!(named(b"\x1b[31mred"), None);
        assert_eq!(named(&[]), None);
        assert_eq!(named(&[0; 32]), None);
        assert_eq!(named("Évènement".as_bytes()), Some("Évènement".into()));
    }
}
