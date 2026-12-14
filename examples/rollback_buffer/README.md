# Rollback buffer

Hold blocks in memory until they are `min_depth` blocks deep so that shallow rollbacks are
resolved before they reach the sink.

## Pipeline

```mermaid
flowchart LR
  src[N2N source] --> f1[RollbackBuffer] --> sink[Stdout sink]
```

- **Source** — `N2N`: mainnet relay, starting from the `Point` in `[intersect]`.
- **Filter** — `RollbackBuffer`: holds each block until 6 newer blocks have arrived, dropping
  any held block a rollback takes off the chain.
- **Sink** — `Stdout`: prints one JSON event per line.

## Run

```sh
cd examples/rollback_buffer
oura daemon --config daemon.toml
```
