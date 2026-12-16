# Midnight

Follow a Midnight node from its newest block, read each block, and print it to standard
output.

## Pipeline

```mermaid
flowchart LR
  src[midnight-rpc source] --> parse[MidnightParseBlock filter] --> sink[Stdout sink]
```

- **Network** — `network = "preprod"`: the pipeline follows Midnight preprod.
  Set `network` to the network your node is on: `mainnet`, `preprod`, `preview`, or `custom`
  with `genesis_hash`, the hash of the node's block at height 0, for a local development
  network or one Oura does not know. At start the source checks that the node is on that
  network, by its genesis block, and stops if it is not.
- **Source** — `type = "midnight-rpc"`: connects to the node's JSON-RPC API at `url` and starts at the
  node's current head (`[intersect] type = "Tip"`). The comments in `daemon.toml` show how to
  start at the genesis block (`Origin`) or right after a given block (`Point`). With each
  block it reads the block's runtime events from the node's state.
- **Filter** — `MidnightParseBlock`: reads each raw block with the runtime metadata the source sends
  ahead of it, into the header fields; the extrinsics, each with the pallet and call it names,
  the call's arguments, whether it is signed, and its bytes in hex; and the runtime events the
  block recorded, each with the extrinsic it belongs to. The filter keeps the metadata and does
  not pass it on.
- **Sink** — `Stdout`: prints one JSON event per line. Each point shows the block's `slot`,
  which is its height, and its `hash`; each record holds the parsed block.

Without `MidnightParseBlock`, each record holds the raw block and its runtime events in hex, with its
runtime version, and the metadata reaches the sink too, as a record of its own of about 236 KB
of hex, after each start, runtime upgrade and rollback.

## Transactions

To print each Midnight transaction rather than whole blocks, uncomment the `MidnightSplitBlock` filter
in `daemon.toml`. `MidnightSplitBlock` is Midnight's own filter: it sends each
parsed block's transactions on in place of the block, one event each, in block order, at the
block's point. Each record has the `extrinsic` that carries the transaction, the block's
`block_time`, the transaction's bytes in `hex`, and the runtime events of its extrinsic under
`events`, in which the node reports how the chain applied it. An extrinsic the filter cannot
read, or a transaction call whose argument is not hex-encoded bytes, becomes an unreadable
transaction record (`kind`, `block_time`, `events`, `error`) instead of being dropped.

Keep `RollbackBuffer`, if you use it, before `MidnightParseBlock`, as `daemon.toml` has it: after
`MidnightSplitBlock` it would count only the blocks that hold a transaction. With a cursor, read
[With a cursor](../../docs/v3/filters/midnight_split_block.mdx#with-a-cursor) first.

```mermaid
flowchart LR
  src[midnight-rpc source] --> parse[MidnightParseBlock filter] --> split[MidnightSplitBlock filter] --> sink[Stdout sink]
```

To read each transaction too, uncomment `MidnightParseTransaction` as well. It reads each raw
transaction with the Midnight ledger into a transaction record: its `hash`, the
`contract_actions` it takes (each contract called, deployed or maintained, and a call's
`entry_point`), the `unshielded_inputs` and `unshielded_outputs` it spends and creates, how many
shielded coins it touches (`shielded_offers`), what its `dust_actions` offer towards its fees,
and its `ttl`. It reads Ledger 8 and Ledger 9 transactions, and `ledger_version` says which;
one it cannot read, such as one of another ledger version, goes on with its `hex` and why,
under `error`. From the extrinsic's runtime events, as the node reports them, it says how the
transaction fared, in `status`: `applied`, `partly_applied`, `failed`, or `unknown` with `status_error` when
the events do not settle it. Each contract action, unshielded input and output, and shielded
offer has `applied`: `true` or `false`, or `null` when the events do not settle it. Only `applied` has been seen
on a public network so far; the filter's page says what the other statuses rest on.

After each transaction, `MidnightParseTransaction` sends a contract event record for each event the
transaction's contracts emit, in the order the chain runs them: the `contract`, the
`entry_point`, the `event_type` (such as `misc`) and its `name`, its `data` in hex, and the
`transaction_hash` it belongs to. The node keeps no such events: the filter reads each off the
transaction, where the contract writes the value it emits, without running the contract. A
logged value the transaction does not hold that way is counted in the transaction's
`unreadable_log_count`, not guessed. Contract events as typed records begin with Ledger 9, and
each event's `applied` says whether the part of the transaction that emitted it took effect.

```mermaid
flowchart LR
  src[midnight-rpc source] --> parse[MidnightParseBlock filter] --> split[MidnightSplitBlock filter] --> tx[MidnightParseTransaction filter] --> sink[Stdout sink]
```

## Selection

To keep only what you care about, uncomment `MidnightSelect` as well. `MidnightSelect` is
Midnight's own filter. As `daemon.toml` sets it, it keeps only the
`SignBidirectionalEvent` events of one contract, and drops every other record. Its three lists
are `kinds` (`block`, `transaction`, `contract_event`), `contracts` (addresses in hex, as a
record's `contract` writes them) and `events` (event types such as `misc`, or names such as
`SignBidirectionalEvent`); a record is kept when it matches an entry of each list set. With
`contracts` alone it keeps every transaction that acts on the contract and every event the
contract emits; with `kinds = ["transaction"]` alone, every transaction. It selects by contract
and by event only after `MidnightParseTransaction`: in the wrong place it drops everything, and logs a
warning that says where it belongs.

```mermaid
flowchart LR
  src[midnight-rpc source] --> parse[MidnightParseBlock filter] --> split[MidnightSplitBlock filter] --> tx[MidnightParseTransaction filter] --> select[MidnightSelect filter] --> sink[Stdout sink]
```

A record `MidnightSelect` drops does not move the cursor, so a narrow selection makes the
[With a cursor](../../docs/v3/filters/midnight_split_block.mdx#with-a-cursor) caution apply all
the more.

## Rollbacks

The node can change to another fork. The source then sends a `reset` event to the last block
both forks share, followed by the new fork's blocks. To keep short forks away from the sink,
uncomment the `RollbackBuffer` filter in `daemon.toml`: it holds each block until `min_depth`
more blocks have come after it, so the sink sees each block of the final chain once, a few
blocks later. A fork that takes back up to `min_depth` blocks never reaches the sink; one that
takes back more still reaches it as a `reset`.

## Prerequisites

- A Midnight node with its RPC API on `ws://127.0.0.1:9944`, the default port. Change `url`
  to use another node; `wss://` URLs work too. The source reads each block's runtime events from the
  node's state, so to start more than a few hundred blocks behind the head, the node must still
  have old state: use an archive node. A node that pruned the requested state makes the source
  stop the pipeline at once with the node's error; asking again cannot bring the state back.
- Built with the `midnight` feature, on Linux: the feature is built and tested on Linux only.

## Resume after a restart

Without a cursor, each run starts where `[intersect]` says. To continue after the last block a
run handled, add a file cursor:

```toml
[cursor]
type = "File"
path = "./cursor.json"
```

Once `cursor.json` holds a block, a restart continues right after it and `[intersect]` is not
used.

> [!CAUTION]
> **With `MidnightSplitBlock`, blocks without transactions do not move the cursor.** So only
> blocks that hold a transaction, and resets, move it; a restart can resume far behind the head
> and re-read state that a pruning node may have discarded. See
> [With a cursor](../../docs/v3/filters/midnight_split_block.mdx#with-a-cursor) for the full
> explanation and what to do: use an archive node with a persistent cursor, and remove the cursor
> to start from `[intersect]` again if a restart already fails.

## Run

```sh
cd examples/midnight
oura daemon --config daemon.toml
```

From source:

```sh
cargo run --features midnight --bin oura -- daemon --config daemon.toml
```
