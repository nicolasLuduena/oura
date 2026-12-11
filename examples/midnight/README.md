# Midnight

Follow a Midnight node from its newest block, read each block, and print it to standard
output.

## Pipeline

```mermaid
flowchart LR
  src[JsonRpc source] --> parse[ParseBlock filter] --> sink[Stdout sink]
```

- **Chain** — `name = "midnight"`, `type = "preprod"`: the pipeline follows Midnight preprod.
  Set `type` to the network your node is on: `mainnet`, `preprod`, `preview`, or `custom`
  with `genesis_hash`, the hash of the node's block at height 0, for a local development
  network or one Oura does not know. At start the source checks that the node is on that
  network, by its genesis block, and stops if it is not.
- **Source** — `JsonRpc`: connects to the node's JSON-RPC API at `url` and starts at the
  node's current head (`[intersect] type = "Tip"`). The comments in `daemon.toml` show how to
  start at the genesis block (`Origin`) or right after a given block (`Point`). With each
  block it reads the block's runtime events from the node's state.
- **Filter** — `ParseBlock`: reads each raw block with the runtime metadata the source sends
  ahead of it, into the header fields; the extrinsics, each with the pallet and call it names,
  the call's arguments, whether it is signed, and its bytes in hex; and the runtime events the
  block recorded, each with the extrinsic it belongs to. The filter keeps the metadata and does
  not pass it on.
- **Sink** — `Stdout`: prints one JSON event per line. Each point shows the block's `height`
  and `hash`, and each record holds the parsed block.

Without `ParseBlock`, each record holds the raw block and its runtime events in hex, with its
runtime version, and the metadata reaches the sink too, as a record of its own of about 236 KB
of hex, after each start, runtime upgrade and rollback.

## Transactions

To print each Midnight transaction rather than whole blocks, uncomment the `SplitBlock` filter
in `daemon.toml`. Under `name = "midnight"` that name is Midnight's own filter: it sends each
parsed block's transactions on in place of the block, one event each, in block order, at the
block's point. Each record has the `extrinsic` that carries the transaction, the block's
`block_time`, the transaction's bytes in `hex`, and the runtime events of its extrinsic under
`events`, in which the node reports how the chain applied it.

Keep `RollbackBuffer`, if you use it, before `ParseBlock`, as `daemon.toml` has it: after
`SplitBlock` it would count only the blocks that hold a transaction. With a cursor, read the
caution in [Resume after a restart](#resume-after-a-restart) first.

```mermaid
flowchart LR
  src[JsonRpc source] --> parse[ParseBlock filter] --> split[SplitBlock filter] --> sink[Stdout sink]
```

To read each transaction too, uncomment `ParseTransaction` as well. It reads each raw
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

After each transaction, `ParseTransaction` sends a contract event record for each event the
transaction's contracts emit, in the order the chain runs them: the `contract`, the
`entry_point`, the `event_type` (such as `misc`) and its `name`, its `data` in hex, and the
`transaction_hash` it belongs to. The node keeps no such events: the filter reads each off the
transaction, where the contract writes the value it emits, without running the contract. A
logged value the transaction does not hold that way is counted in the transaction's
`unreadable_log_count`, not guessed. Contract events as typed records begin with Ledger 9, and
each event's `applied` says whether the part of the transaction that emitted it took effect.

```mermaid
flowchart LR
  src[JsonRpc source] --> parse[ParseBlock filter] --> split[SplitBlock filter] --> tx[ParseTransaction filter] --> sink[Stdout sink]
```

## Decrypting shielded outputs

With a wallet's **viewing key** and **shielded address**, `ParseTransaction` can decrypt the
shielded outputs sent to that wallet and say their value and token type. Put them in `.env` next
to the config:

```dotenv
VIEWING_KEY=mn_shield-esk_undeployed1...
SHIELDED_ADDRESS=mn_shield-addr_undeployed1...
```

and point the filter at the file and the two variable names:

```toml
[[filters]]
type = "ParseTransaction"
viewing_keys_env_file = "./.env"
viewing_key_env = "VIEWING_KEY"
shielded_address_env = "SHIELDED_ADDRESS"
```

The process environment takes precedence over `.env`. A viewing key is decrypt-only but still
sensitive: it reveals every shielded output sent to its wallet. Keep `.env` private; it is
already gitignored. Only one key is supported for now. With no key configured, shielded offers
keep their count-only form, exactly as before. Contract-owned outputs and shielded inputs cannot
be decrypted this way.

## Selection

To keep only what you care about, uncomment `Select` as well. Under `name = "midnight"` that
name is Midnight's own filter. As `daemon.toml` sets it, it keeps only the
`SignBidirectionalEvent` events of one contract, and drops every other record. Its three lists
are `kinds` (`block`, `transaction`, `contract_event`), `contracts` (addresses in hex, as a
record's `contract` writes them) and `events` (event types such as `misc`, or names such as
`SignBidirectionalEvent`); a record is kept when it matches an entry of each list set. With
`contracts` alone it keeps every transaction that acts on the contract and every event the
contract emits; with `kinds = ["transaction"]` alone, every transaction. It selects by contract
and by event only after `ParseTransaction`: in the wrong place it drops everything, and logs a
warning that says where it belongs.

```mermaid
flowchart LR
  src[JsonRpc source] --> parse[ParseBlock filter] --> split[SplitBlock filter] --> tx[ParseTransaction filter] --> select[Select filter] --> sink[Stdout sink]
```

A record `Select` drops does not move the cursor, so a narrow selection makes the caution in
[Resume after a restart](#resume-after-a-restart) apply all the more.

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
  have old state: use an archive node.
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
> **With `SplitBlock`, blocks without transactions do not move the cursor.** The cursor saves
> the position of an event only once the sink has handled it. `SplitBlock` sends nothing for a
> block without Midnight transactions, and `ParseBlock` drops the metadata record. So only blocks
> that hold a transaction, and resets, move the cursor. Most Midnight blocks hold none.
>
> After a quiet stretch, a restart resumes after the last block that held a transaction, and
> reads every block since again. For each of those blocks the source reads the runtime events
> from the node's state, and at start it reads the runtime metadata from that state too. A node
> that prunes old state keeps only the state of its recent blocks (a Substrate node keeps the
> last 256 by default), and rejects the requests for older ones. The source asks again as often
> as `[retries]` allows, then stops. Every later restart fails the same way.
>
> So with `SplitBlock` and a file cursor, use an archive node: it keeps the state of every
> block. If a restart already fails this way, point `url` at an archive node, or delete
> `cursor.json` to start from `[intersect]` again. Deleting it skips the blocks since the last
> saved one, unless `[intersect]` starts before them.

## Run

```sh
cd examples/midnight
oura daemon --config daemon.toml
```

From source:

```sh
cargo run --features midnight --bin oura -- daemon --config daemon.toml
```
