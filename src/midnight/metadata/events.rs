//! The runtime events of a block, read with the metadata.
//!
//! A runtime event is a fact the runtime records while it runs a block, such
//! as an extrinsic that went through or a contract that was called. Events
//! are not in the block's bytes: the runtime keeps them in the chain's state
//! for the block, under `System.Events`, as a list of records. Each record
//! says in which phase of the block the event happened, the event, as the
//! runtime's event enum of pallets each wrapping its own enum of events, and
//! the event's topics.

use scale_value::{Composite, Primitive, Value, ValueDef};
use serde_json::{Map, Value as Json};

use super::{pallet_variant, unreadable, Metadata};
use crate::midnight::{DecodeError, Hash};

/// Where in its block an event happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Before the first extrinsic, as the block starts.
    Initialization,
    /// While the block's extrinsic at this index, from 0, was applied.
    ApplyExtrinsic(u32),
    /// After the last extrinsic, as the block ends.
    Finalization,
}

/// A runtime event read with the metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub phase: Phase,
    /// The pallet that recorded the event, such as `Midnight`.
    pub pallet: String,
    /// The event, such as `TxApplied`.
    pub name: String,
    /// The event's fields, written as [`Metadata::extrinsic`] writes a
    /// call's arguments.
    pub fields: Map<String, Json>,
    /// The event's topics, which a runtime can index an event by.
    pub topics: Vec<Hash>,
}

fn malformed(what: &str) -> DecodeError {
    DecodeError(format!("a runtime event record has no {what}"))
}

impl Metadata {
    /// Reads the runtime events of a block: the value of `System.Events` in
    /// the block's state, as the node gives it for `state_getStorage`.
    ///
    /// The events are read all at once. A list of records cannot be read
    /// past one that cannot be read, since nothing marks where the next one
    /// starts, so an error gives no events at all rather than the first few,
    /// which would look like all of them.
    pub fn events(&self, bytes: &[u8]) -> Result<Vec<Event>, DecodeError> {
        let ty = self.events_type.ok_or_else(|| {
            DecodeError("the runtime metadata has no `System.Events` storage entry".into())
        })?;

        let value = self.last_value(bytes, ty, "the runtime events")?;

        let ValueDef::Composite(Composite::Unnamed(records)) = value.value else {
            return Err(DecodeError("the runtime events are not a list".into()));
        };

        records
            .iter()
            .enumerate()
            .map(|(index, record)| {
                self.event(record).map_err(|error| {
                    unreadable(&format!("cannot read runtime event {index}"), error)
                })
            })
            .collect()
    }

    fn event(&self, record: &Value<u32>) -> Result<Event, DecodeError> {
        let ValueDef::Composite(Composite::Named(fields)) = &record.value else {
            return Err(malformed("named fields"));
        };

        let field = |name: &str| {
            fields
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, value)| value)
                .ok_or_else(|| malformed(name))
        };

        let phase = phase(field("phase")?)?;

        let (pallet, name, fields) = pallet_variant(field("event")?)
            .ok_or_else(|| DecodeError("a runtime event is not a pallet's event".into()))?;

        let topics = match &field("topics")?.value {
            ValueDef::Composite(Composite::Unnamed(topics)) => topics
                .iter()
                .map(|topic| {
                    self.byte_string(topic)
                        .and_then(|bytes| Hash::try_from(bytes).ok())
                        .ok_or_else(|| {
                            DecodeError("a runtime event's topic is not a 32-byte hash".into())
                        })
                })
                .collect::<Result<_, _>>()?,
            _ => {
                return Err(DecodeError(
                    "a runtime event's topics are not a list".into(),
                ))
            }
        };

        Ok(Event {
            phase,
            pallet: pallet.to_owned(),
            name: name.to_owned(),
            fields: self.by_name(fields),
            topics,
        })
    }

    /// The bytes of a value that is a list or array of `u8`, or a struct
    /// around one, as a hash is.
    fn byte_string(&self, value: &Value<u32>) -> Option<Vec<u8>> {
        match &value.value {
            ValueDef::Composite(Composite::Unnamed(items)) => self
                .bytes(value.context, items)
                .or_else(|| match items.as_slice() {
                    [only] => self.byte_string(only),
                    _ => None,
                }),
            ValueDef::Composite(Composite::Named(fields)) => match fields.as_slice() {
                [(_, only)] => self.byte_string(only),
                _ => None,
            },
            _ => None,
        }
    }
}

fn phase(value: &Value<u32>) -> Result<Phase, DecodeError> {
    let ValueDef::Variant(phase) = &value.value else {
        return Err(malformed("phase"));
    };

    match (phase.name.as_str(), &phase.values) {
        ("Initialization", _) => Ok(Phase::Initialization),
        ("Finalization", _) => Ok(Phase::Finalization),
        ("ApplyExtrinsic", Composite::Unnamed(values)) => match values.as_slice() {
            [Value {
                value: ValueDef::Primitive(Primitive::U128(index)),
                ..
            }] => u32::try_from(*index)
                .map(Phase::ApplyExtrinsic)
                .map_err(|_| DecodeError(format!("a runtime event names extrinsic {index}"))),
            _ => Err(malformed("extrinsic index")),
        },
        (other, _) => Err(DecodeError(format!(
            "a runtime event happened in phase `{other}`, which Oura does not know"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value as Json};

    use super::super::tests::{on_a_default_stack, preprod_events, preprod_metadata};
    use super::super::*;

    fn read(height: u64) -> Vec<Event> {
        preprod_metadata().events(&preprod_events(height)).unwrap()
    }

    fn names(events: &[Event]) -> Vec<String> {
        events
            .iter()
            .map(|event| format!("{}.{}", event.pallet, event.name))
            .collect()
    }

    #[test]
    fn a_real_block_s_events_read_in_the_order_the_chain_recorded_them() {
        let events = read(3379902);

        // The list's length, 0x1c in compact form, is 7.
        assert_eq!(events.len(), 7);
        assert_eq!(
            names(&events)[3..],
            [
                "Midnight.ContractCall",
                "Midnight.ContractCall",
                "Midnight.TxApplied",
                "System.ExtrinsicSuccess",
            ]
        );
    }

    #[test]
    fn each_event_says_which_extrinsic_it_belongs_to() {
        let phases: Vec<_> = read(3379902).iter().map(|event| event.phase).collect();

        // One event for each of the first three extrinsics, the inherents,
        // then four for the Midnight transaction, extrinsic 3.
        assert_eq!(
            phases,
            [0, 1, 2, 3, 3, 3, 3].map(Phase::ApplyExtrinsic).to_vec()
        );
    }

    #[test]
    fn a_contract_call_carries_its_transaction_and_contract() {
        let events = read(3379902);
        let calls: Vec<_> = events
            .iter()
            .filter(|event| event.name == "ContractCall")
            .collect();

        // An address is in the ledger's tagged form: the tag, then the 32
        // bytes of the address.
        let tagged = |address: &str| {
            json!(format!(
                "{}{address}",
                hex::encode("midnight:contract-address[v2]:")
            ))
        };

        // Each holds one unnamed field, a struct of the details, so the
        // details are field "0".
        for call in &calls {
            assert_eq!(call.fields.len(), 1);
            assert_eq!(
                call.fields["0"]["tx_hash"],
                json!("48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45")
            );
        }

        assert_eq!(
            calls[0].fields["0"]["contract_address"],
            tagged("68fd36c0f59c3850185ffcf631e885a963f1931093b5497c9b01c0134843b7b7")
        );
        assert_eq!(
            calls[1].fields["0"]["contract_address"],
            tagged("798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e")
        );
    }

    #[test]
    fn extrinsic_success_carries_its_dispatch_info_by_name() {
        let events = read(3379901);

        assert_eq!(names(&events)[0], "System.ExtrinsicSuccess");
        assert_eq!(
            json!(events[0].fields),
            json!({
                "dispatch_info": {
                    "weight": { "ref_time": "181440000", "proof_size": "1493" },
                    "class": "Mandatory",
                    "pays_fee": "Yes"
                }
            })
        );
        assert!(events[0].topics.is_empty());
    }

    #[test]
    fn every_fixture_block_s_events_read_as_the_events_it_recorded() {
        let success = "System.ExtrinsicSuccess";
        let inherents = [success; 3];
        let transaction = |calls: usize| {
            let mut names = vec!["Midnight.ContractCall"; calls];
            names.extend(["Midnight.TxApplied", success]);
            names
        };

        // Three inherents in each block, each with its `ExtrinsicSuccess`,
        // then a Midnight transaction in some. The list lengths in compact
        // form, 0x18, 0x0c and 0x1c, are 6, 3 and 7.
        let wanted = [
            (3379899, [&inherents[..], &transaction(1)].concat()),
            (3379900, [&inherents[..], &transaction(1)].concat()),
            (3379901, inherents.to_vec()),
            (3379902, [&inherents[..], &transaction(2)].concat()),
            (3379903, inherents.to_vec()),
        ];

        for (height, names_wanted) in wanted {
            assert_eq!(names(&read(height)), names_wanted, "height {height}");
        }
    }

    #[test]
    fn a_length_past_the_bytes_left_is_an_error_not_an_allocation() {
        // 2^60 - 1 events, in compact form, and nothing after.
        let bytes = hex::decode("13ffffffffffffff0f").unwrap();

        let error = preprod_metadata().events(&bytes).unwrap_err();

        assert_eq!(
            error.to_string(),
            "cannot read the runtime events: a list says it holds 1152921504606846975 items, \
             but only 0 bytes are left"
        );
    }

    #[test]
    fn events_cut_short_are_an_error() {
        let bytes = preprod_events(3379902);

        assert!(preprod_metadata()
            .events(&bytes[..bytes.len() - 3])
            .is_err());
    }

    #[test]
    fn bytes_left_over_after_the_last_event_are_an_error() {
        let mut bytes = preprod_events(3379902);
        bytes.push(0);

        let error = preprod_metadata().events(&bytes).unwrap_err();

        assert!(
            error.to_string().contains("1 bytes are left over"),
            "{error}"
        );
    }

    #[test]
    fn a_block_whose_state_holds_no_events_reads_as_none() {
        // An empty list: what the runtime reads when the state holds none.
        assert_eq!(preprod_metadata().events(&[0x00]).unwrap(), vec![]);
    }

    use parity_scale_codec::Encode;
    use scale_info::{meta_type, PortableRegistry, Registry, TypeInfo};

    /// A value nested in itself, as a call wrapping a call is.
    #[derive(TypeInfo, Encode)]
    #[allow(dead_code)]
    enum Nest {
        Deeper(Box<Nest>),
        Leaf,
    }

    /// Substrate's `frame_system::Phase`.
    #[derive(TypeInfo, Encode)]
    #[allow(dead_code)]
    enum EventPhase {
        ApplyExtrinsic(u32),
        Finalization,
        Initialization,
    }

    /// Events of every shape of fields.
    #[derive(TypeInfo, Encode)]
    #[allow(dead_code)]
    enum NestEvent {
        Nested(Nest),
        Pair(u32, u32),
        List(Vec<u32>),
        Maybe(Option<u32>),
        Nothing,
        Named { a: u32, b: u32 },
    }

    /// A runtime event enum with one pallet, whose event nests.
    #[derive(TypeInfo)]
    #[allow(dead_code)]
    enum RuntimeEvent {
        Nesting(NestEvent),
    }

    /// Substrate's `frame_system::EventRecord`.
    #[derive(TypeInfo)]
    #[allow(dead_code)]
    struct EventRecord {
        phase: EventPhase,
        event: RuntimeEvent,
        topics: Vec<[u8; 32]>,
    }

    /// Hand-made metadata whose `System.Events` is a list of the records
    /// above, or that has no `System.Events` without `with_events`.
    fn nesting_metadata(with_events: bool) -> Metadata {
        let mut registry = Registry::new();
        let events = registry.register_type(&meta_type::<Vec<EventRecord>>()).id;

        Metadata {
            types: PortableRegistry::from(registry),
            events_type: with_events.then_some(events),
            // Only events are read with it.
            call_type: events,
            signature: Signature {
                address: events,
                signature: events,
                extra: events,
            },
        }
    }

    /// One event record whose event nests `levels` times.
    fn nested_event(levels: usize) -> Vec<u8> {
        let mut bytes = vec![0x04];
        bytes.extend(EventPhase::ApplyExtrinsic(0).encode());
        // The pallet, then its event.
        bytes.extend([0x00, 0x00]);
        // `Deeper` each level, then `Leaf`.
        bytes.extend(vec![0x00; levels]);
        bytes.push(0x01);
        // No topics.
        bytes.push(0x00);
        bytes
    }

    #[test]
    fn an_event_nested_too_deep_is_an_error_not_a_stack_overflow() {
        let error = on_a_default_stack(|| nesting_metadata(true).events(&nested_event(100_000)))
            .unwrap_err();

        assert!(error.to_string().contains("256 levels"), "{error}");
    }

    #[test]
    fn an_event_nested_a_few_levels_reads() {
        let events = nesting_metadata(true).events(&nested_event(3)).unwrap();

        assert_eq!(events[0].pallet, "Nesting");
        assert_eq!(events[0].name, "Nested");
        assert_eq!(
            json!(events[0].fields),
            json!({ "0": { "Deeper": { "Deeper": { "Deeper": "Leaf" } } } })
        );
    }

    /// One event record of `event`, of the `Nesting` pallet.
    fn event_of(event: NestEvent) -> Vec<u8> {
        let mut bytes = vec![0x04];
        bytes.extend(EventPhase::ApplyExtrinsic(0).encode());
        // The pallet, then its event.
        bytes.push(0x00);
        bytes.extend(event.encode());
        // No topics.
        bytes.push(0x00);
        bytes
    }

    fn fields_of(event: NestEvent) -> Json {
        let events = nesting_metadata(true).events(&event_of(event)).unwrap();

        json!(events[0].fields)
    }

    #[test]
    fn named_fields_are_an_object_of_them_by_name() {
        assert_eq!(
            fields_of(NestEvent::Named { a: 1, b: 2 }),
            json!({ "a": 1, "b": 2 })
        );
    }

    #[test]
    fn unnamed_fields_are_an_object_of_them_by_place() {
        assert_eq!(fields_of(NestEvent::Pair(1, 2)), json!({ "0": 1, "1": 2 }));
    }

    #[test]
    fn one_unnamed_list_is_not_written_as_several_fields() {
        assert_eq!(
            fields_of(NestEvent::List(vec![1, 2])),
            json!({ "0": [1, 2] })
        );
        assert_ne!(
            fields_of(NestEvent::List(vec![1, 2])),
            fields_of(NestEvent::Pair(1, 2))
        );
    }

    #[test]
    fn an_unnamed_none_is_not_written_as_no_fields() {
        assert_eq!(fields_of(NestEvent::Maybe(None)), json!({ "0": null }));
        assert_eq!(fields_of(NestEvent::Nothing), json!({}));
    }

    #[test]
    fn metadata_without_system_events_reads_no_events_and_says_why() {
        let error = nesting_metadata(false)
            .events(&nested_event(0))
            .unwrap_err();

        assert!(error.to_string().contains("`System.Events`"), "{error}");
    }
}
