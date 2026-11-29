# Midnight fixtures

Real blocks used by `tests/midnight.rs`, where a scripted node serves them to the
`JsonRpc` source.

`preprod_blocks.json` holds five consecutive Midnight preprod blocks, heights 3379899 to
3379903. Each entry has:

| key | what it is |
|---|---|
| `height`, `hash` | the block's position |
| `chain_getBlock` | a preprod node's answer to `chain_getBlock` for that hash |
| `raw` | the block as the chain stores it: the SCALE-encoded header, the number of extrinsics, then each extrinsic |

`raw` was built from `chain_getBlock` outside Oura, with a short Python script. Each
header in it hashes (BLAKE2b-256) to the block's `hash`, and each block's parent hash is
the previous block's hash.
