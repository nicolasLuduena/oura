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
- Built with the `midnight` feature.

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

## Run

```sh
cd examples/midnight
oura daemon --config daemon.toml
```

From source:

```sh
cargo run --features midnight --bin oura -- daemon --config daemon.toml
```
