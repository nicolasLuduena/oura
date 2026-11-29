# Midnight

Follow a Midnight node from its newest block and print each block to standard output.

## Pipeline

```mermaid
flowchart LR
  src[JsonRpc source] --> sink[Stdout sink]
```

- **Chain** — `name = "midnight"`: the pipeline follows a Midnight chain.
- **Source** — `JsonRpc`: connects to the node's JSON-RPC API at `url` and starts at the
  node's current head (`[intersect] type = "Tip"`).
- **Sink** — `Stdout`: prints one JSON event per line. Each point shows the block's `height`
  and `hash`, and each record holds the raw block in hex.

## Prerequisites

- A Midnight node with its RPC API on `ws://127.0.0.1:9944`, the default port. Change `url`
  to use another node; `wss://` URLs work too.
- Built with the `midnight` feature.

## Run

```sh
cd examples/midnight
oura daemon --config daemon.toml
```

From source:

```sh
cargo run --features midnight --bin oura -- daemon --config daemon.toml
```
