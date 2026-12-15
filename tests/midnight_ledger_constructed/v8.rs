//! Constructed Ledger 8 transactions, built with the Ledger 8 crates from
//! the real Ledger 8 preprod transaction, which makes one contract call and
//! one Dust spend, and moves no coins.
//!
//! Besides the tests every version shares, Ledger 8 has its own: the reader
//! counts a Ledger 8 transaction's storage nodes, written out in full, before
//! the Ledger 8 crates decode it.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use midnight_base_crypto::schnorr::{SigningKey, VerifyingKey};
use midnight_coin_structure_v8 as coin_structure;
use midnight_ledger_v8 as ledger;
use midnight_onchain_runtime_v8 as onchain_runtime;
use midnight_serialize::{Deserializable, Serializable};
use midnight_storage_v8 as storage;
use midnight_transient_crypto_v8 as transient_crypto;
use midnight_zswap_v8 as zswap;

use ledger::structure::UtxoOutput;
use onchain_runtime::ops::Op;
use onchain_runtime::state::StateValue;
use oura::midnight::ledger::ContractEvents;
use storage::arena::{Sp, TopoSortedNode, TopoSortedNodes};
use storage::merkle_patricia_trie::Node;
use storage::storable::SizeAnn;
use storage::storage::Array;
use storage::DefaultDB;

use crate::common::midnight::{preprod_ledger_8_transaction, LEDGER_8_TAG};

/// The signature of a Ledger 8 transaction: Schnorr only.
type Signature = midnight_base_crypto::schnorr::Signature;

/// The ledger version the tests read.
const LEDGER_VERSION: u32 = 8;

/// The segment of the real transaction's intent that makes its call.
const SEGMENT: u16 = 38404;

/// How many calls that intent makes.
const CALLS: usize = 1;

/// The entry point it calls.
const ENTRY_POINT: &str = "attest";

/// The segment of the real transaction's intent that makes its Dust spend.
const DUST_SEGMENT: u16 = 42116;

/// How many items the real transaction holds: its two intents, its call
/// and its Dust spend.
const REAL_ITEMS: usize = 4;

/// What the real transaction's one Dust spend offers for the fees.
const REAL_FEE: u128 = 300000000000001;

/// What the reader counts of the `log` operations that gave no event, for a
/// call that logs nothing: nothing, as Ledger 8 logs are not read.
const LOGS_OF_NONE: Option<u32> = None;

/// The real Ledger 8 transaction's bytes.
fn real_bytes() -> Vec<u8> {
    preprod_ledger_8_transaction()
}

/// A key that signs for unshielded coins and Dust registrations. Ledger 8
/// has Schnorr keys only.
fn key() -> VerifyingKey {
    SigningKey::from_bytes(&[1; 32]).unwrap().verifying_key()
}

/// The Ledger 8 bound matching Ledger 9's: the guard walks the node list in
/// milliseconds (measured ~0.7–2.5 ms), so 2 s catches an unbounded walk
/// without loosening the check.
pub const QUICK: Duration = Duration::from_secs(2);

/// The Ledger 8 bound for the hashing test that builds a large transaction
/// first: measured ~0.5 s, matching Ledger 9's 10 s bound.
pub const SLOW: Duration = Duration::from_secs(10);

// The same file is the body of `v8` and `v9`, on purpose: see its header.
#[allow(clippy::duplicate_mod)]
#[path = "shared.rs"]
mod shared;

use shared::*;

/// What the reader says of a Ledger 8 transaction whose storage nodes,
/// written out in full, are more than it counts before it reads.
const TOO_MANY_NODES: &str = "written out in full";

#[test]
fn a_small_transaction_that_repeats_one_action_a_million_times_is_refused_quickly() {
    // 4,096 copies of the real action in each of 256 intents: 1,048,576
    // actions, in a few kilobytes, as the ledger shares what repeats. Written
    // out in full, they are tens of millions of storage nodes, so the reader
    // refuses them before the Ledger 8 crates decode them.
    let actions = repeated(real_action(), 4096);
    let bytes = standard_bytes(with_intents(SEGMENT, 100..356, |intent| {
        intent.actions = actions.clone()
    }));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(refused(&read, TOO_MANY_NODES), "{:?}", read.map(|_| ()));
    assert!(took < QUICK, "took {took:?}");
}

/// Storage nodes, each kept once, by its data and its children, as the
/// ledger keeps them: identical subtrees are one node.
#[derive(Default)]
struct Graph {
    nodes: Vec<(Vec<u8>, Vec<usize>)>,
    ids: HashMap<(Vec<u8>, Vec<usize>), usize>,
}

impl Graph {
    fn node(&mut self, data: Vec<u8>, children: Vec<usize>) -> usize {
        let key = (data, children);
        if let Some(id) = self.ids.get(&key) {
            return *id;
        }
        self.nodes.push(key.clone());
        self.ids.insert(key, self.nodes.len() - 1);
        self.nodes.len() - 1
    }

    /// Adds the nodes of `list`, and gives its root.
    fn add(&mut self, list: &TopoSortedNodes) -> usize {
        let mut ids = vec![];
        for node in &list.nodes {
            let children = node.child_indices.iter().map(|i| ids[*i as usize]);
            ids.push(self.node(node.data.clone(), children.collect()));
        }
        *ids.last().unwrap()
    }

    /// The graph under `at`, with the node `from` replaced by the node `to`
    /// wherever it appears.
    fn replace(&mut self, at: usize, from: usize, to: usize) -> usize {
        if at == from {
            return to;
        }
        let (data, children) = self.nodes[at].clone();
        let children = children
            .into_iter()
            .map(|child| self.replace(child, from, to))
            .collect();
        self.node(data, children)
    }

    /// The graph under `root` as the ledger lists it, in the one order it
    /// accepts: its own topological sort, children first and the root last.
    fn list(&self, root: usize) -> TopoSortedNodes {
        let mut incoming: HashMap<usize, usize> = HashMap::new();
        let mut seen = HashSet::new();
        let mut frontier = vec![root];
        while let Some(node) = frontier.pop() {
            if !seen.insert(node) {
                continue;
            }
            for child in &self.nodes[node].1 {
                *incoming.entry(*child).or_default() += 1;
                frontier.push(*child);
            }
        }

        let mut order: HashMap<usize, usize> = HashMap::new();
        let mut ready = vec![root];
        while let Some(node) = ready.pop() {
            if order.contains_key(&node) {
                continue;
            }
            order.insert(node, order.len());
            for child in &self.nodes[node].1 {
                let count = incoming.get_mut(child).unwrap();
                *count -= 1;
                if *count == 0 {
                    ready.push(*child);
                }
            }
        }

        let last = order.len() - 1;
        let mut nodes = vec![TopoSortedNode::default(); order.len()];
        for (node, at) in &order {
            nodes[last - at] = TopoSortedNode {
                child_indices: self.nodes[*node]
                    .1
                    .iter()
                    .map(|child| (last - order[child]) as u64)
                    .collect(),
                data: self.nodes[*node].0.clone(),
            };
        }
        TopoSortedNodes { nodes }
    }
}

type Trie = Sp<Node<UtxoOutput, DefaultDB, SizeAnn>, DefaultDB>;

/// A tree node, and how many copies it holds.
type Sized = (Trie, u64);

/// The node that holds `value` and the nodes under it: a leaf without any,
/// a branch with them.
fn holding(value: &Sp<UtxoOutput, DefaultDB>, children: [Sized; 16]) -> Sized {
    let under: u64 = children.iter().map(|(_, size)| size).sum();
    let filled = children.iter().filter(|(_, size)| *size > 0).count();
    assert_ne!(filled, 1, "a node with one child is not built here");

    let node = if under == 0 {
        Node::Leaf {
            ann: SizeAnn(1),
            value: value.clone(),
        }
    } else {
        Node::MidBranchLeaf {
            ann: SizeAnn(1 + under),
            value: value.clone(),
            child: Sp::new(Node::Branch {
                ann: SizeAnn(under),
                children: Box::new(children.map(|(child, _)| child)),
            }),
        }
    };

    (Sp::new(node), 1 + under)
}

/// The tree of an array of `count` copies of `item`, built node by node, so
/// that each distinct node is made once: a few dozen nodes for any number of
/// copies. A count that puts a single child under a node, such as 2 or 17,
/// is not built.
///
/// The array keeps the copy at index `i` under the digits of `i` in base 16,
/// without leading zeros. So the copy at 0 sits at the root, and every index
/// with fewer digits than `count` is there. Of the indices with as many
/// digits as `count`, those under a prefix of its digits followed by a
/// smaller digit are all there, and those followed by a larger one none.
fn copies_tree(item: &UtxoOutput, count: u64) -> Trie {
    let value = Sp::new(item.clone());
    let empty = || (Sp::new(Node::Empty), 0);

    let mut digits = vec![];
    let mut rest = count;
    while rest > 0 {
        digits.insert(0, (rest % 16) as usize);
        rest /= 16;
    }
    let length = digits.len();

    // `full[r]`: the copies under a key, and every key that runs on from it
    // for up to r - 1 more digits.
    let mut full: Vec<Sized> = vec![empty()];
    for r in 1..=length {
        let below = full[r - 1].clone();
        full.push(holding(&value, std::array::from_fn(|_| below.clone())));
    }

    // The node at the first `at` digits of `count`, from the deepest up.
    let mut partial: Option<Sized> = None;
    for at in (0..length).rev() {
        let children = std::array::from_fn(|digit| {
            if at == 0 && digit == 0 {
                empty()
            } else if digit < digits[at] {
                full[length - at].clone()
            } else if digit == digits[at] {
                partial.clone().unwrap_or_else(empty)
            } else {
                full[length - at - 1].clone()
            }
        });
        partial = Some(holding(&value, children));
    }

    let (tree, size) = partial.unwrap_or_else(empty);
    assert_eq!(size, count);
    tree
}

/// The root of the tree of `array`, in `graph`: an array's one child.
fn tree_root(graph: &mut Graph, array: &Array<UtxoOutput, DefaultDB>) -> usize {
    let array = graph.add(&Sp::new(array.clone()).serialize_to_node_list());
    let [root] = graph.nodes[array].1[..] else {
        panic!("an array has one child")
    };
    root
}

#[test]
fn the_tree_built_node_by_node_is_the_one_the_ledger_builds() {
    let item = output(1, 1);

    for count in [
        1,
        3,
        15,
        16,
        18,
        255,
        256,
        4096,
        4096 + 16 * 37,
        3 * 256 + 2,
    ] {
        let mut graph = Graph::default();
        let built = graph.add(&copies_tree(&item, count).serialize_to_node_list());
        let pushed = tree_root(&mut graph, &repeated(item.clone(), count as usize));

        assert_eq!(built, pushed, "{count} copies");
    }
}

/// The real transaction, with `count` copies of an output in the place of
/// the outputs of its intent that makes its call, written node by node: the
/// ledger's crates cannot build millions of copies quickly, but its bytes can
/// say so in a few kilobytes.
fn with_copies(count: u64) -> Vec<u8> {
    // The real transaction, with 256 copies of an output.
    let item = output(1, 1);
    let outputs = repeated(item.clone(), 256);
    let real = standard_bytes(with_intent(|intent| {
        intent.guaranteed_unshielded_offer = unshielded(Array::new(), outputs.clone());
    }));

    // The same, with the tree of `count` copies in the place of the tree of
    // 256.
    let list = TopoSortedNodes::deserialize(&mut &real[LEDGER_8_TAG.len()..], 0).unwrap();

    let mut graph = Graph::default();
    let root = graph.add(&list);
    let small = tree_root(&mut graph, &outputs);
    let large = graph.add(&copies_tree(&item, count).serialize_to_node_list());
    let root = graph.replace(root, small, large);

    let mut bytes = LEDGER_8_TAG.as_bytes().to_vec();
    graph.list(root).serialize(&mut bytes).unwrap();
    bytes
}

#[test]
fn a_list_of_2_to_the_60_copies_of_one_coin_is_refused_quickly() {
    let hostile = with_copies(1 << 60);
    assert!(hostile.len() < 16 * 1024, "{} bytes", hostile.len());

    let (read, took) = timed_read(&hostile);

    assert!(refused(&read, TOO_MANY_NODES), "{:?}", read.map(|_| ()));
    assert!(took < QUICK, "took {took:?}");
}

/// The most storage nodes, written out in full, a Ledger 8 transaction may
/// have for the reader to let the Ledger 8 crates decode it: 1 Mi.
const MOST_WRITTEN_OUT: u64 = 1 << 20;

/// How many storage nodes the transaction `bytes` has, written out in full:
/// each node counted once for each place it appears.
fn written_out(bytes: &[u8]) -> u64 {
    let list = TopoSortedNodes::deserialize(&mut &bytes[LEDGER_8_TAG.len()..], 0).unwrap();

    let mut sizes: Vec<u64> = vec![];
    for node in &list.nodes {
        let children: u64 = node.child_indices.iter().map(|i| sizes[*i as usize]).sum();
        sizes.push(1 + children);
    }
    *sizes.last().unwrap()
}

#[test]
fn a_transaction_just_under_the_most_storage_nodes_is_decoded_and_one_just_over_is_not() {
    // The most copies of an output, in one list, a multiple of 16, whose
    // transaction stays within the most nodes. The Ledger 8 crates walk
    // every copy of a list to check it, so one long list costs them the most
    // for its nodes. Each copy is a node at least.
    let (mut within, mut past) = (0, MOST_WRITTEN_OUT / 16);
    while past - within > 1 {
        let sixteens = (within + past) / 2;
        if written_out(&with_copies(16 * sixteens)) <= MOST_WRITTEN_OUT {
            within = sixteens;
        } else {
            past = sixteens;
        }
    }

    let under = with_copies(16 * within);
    let over = with_copies(16 * past);
    assert!(written_out(&under) > MOST_WRITTEN_OUT - 64);
    assert!(written_out(&over) > MOST_WRITTEN_OUT);

    // The Ledger 8 crates decode the one just under, walking every copy, and
    // the reader then refuses it for its hundreds of thousands of outputs.
    let read = read_bytes(&under);
    assert!(refused(&read, TOO_MANY_ITEMS), "{:?}", read.map(|_| ()));

    // The reader refuses the one just over before they decode it.
    let read = read_bytes(&over);
    assert!(refused(&read, TOO_MANY_NODES), "{:?}", read.map(|_| ()));
}

#[test]
fn a_storage_node_with_a_child_that_does_not_come_before_it_is_malformed() {
    let node = |child_indices: Vec<u64>| TopoSortedNode {
        child_indices,
        data: vec![],
    };
    let cases = [
        ("self", vec![node(vec![0])]),
        ("forward", vec![node(vec![]), node(vec![1])]),
        ("out of range", vec![node(vec![]), node(vec![5])]),
    ];

    for (what, nodes) in cases {
        let mut bytes = LEDGER_8_TAG.as_bytes().to_vec();
        TopoSortedNodes { nodes }.serialize(&mut bytes).unwrap();

        let read = read_bytes(&bytes);
        assert!(
            refused(&read, "does not come before it"),
            "{what}: {read:?}"
        );
    }
}

#[test]
fn a_ledger_8_call_that_logs_gives_no_event_and_no_count_of_its_logs() {
    // What a Ledger 9 call logs as an event, in both parts, and a `log` of
    // nothing pushed.
    let item = || {
        let data: Vec<u8> = b"Logged".to_vec();
        StateValue::Array(vec![cell(1u32), cell(10u8), cell(data)].into())
    };

    let tx = read(with_calls(vec![call_running(
        Some(emit(item())),
        Some([emit(item()), vec![Op::Log]].concat()),
    )]))
    .unwrap();

    assert_eq!(tx.contract_events, ContractEvents::Read(vec![]));
    assert_eq!(tx.unreadable_logs(), None);
    assert_eq!(tx.contract_actions[0].unreadable_logs, None);
}

#[test]
fn transcripts_repeated_past_the_operation_budget_are_refused_by_their_storage_nodes() {
    // 257 copies of one call, whose transcript runs 4,096 operations, in a
    // few kilobytes, as the ledger shares what repeats. Ledger 8 logs are
    // not read, so the operations are not counted, but written out in full
    // they are more storage nodes than the reader lets the Ledger 8 crates
    // decode.
    let program = vec![Op::Noop { n: 0 }; 4096];
    let calls = repeated(call_running(Some(program), None), 257);
    let bytes = standard_bytes(with_intent(|intent| intent.actions = calls.clone()));
    assert!(bytes.len() < 64 * 1024, "{} bytes", bytes.len());

    let (read, took) = timed_read(&bytes);

    assert!(refused(&read, TOO_MANY_NODES), "{:?}", read.map(|_| ()));
    assert!(took < QUICK, "took {took:?}");
}
