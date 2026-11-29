# Midnight fixtures

Real Midnight data used by the tests: `tests/midnight.rs`, where a scripted node serves it to
the `JsonRpc` source, `tests/midnight_parse_block.rs` and `tests/record_json.rs`, which read
the blocks with the `ParseBlock` filter, and the unit tests under `src/midnight/`.

All of it is from Midnight preprod. There are no preview or mainnet fixtures yet.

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

`preprod_metadata.hex` holds the runtime metadata of the preprod runtime that built those
blocks, spec version 2001100, in hex after `0x`: a preprod node's answer to
`state_getMetadata`. It is metadata version 14. Each block's header names that runtime version
in its `MNSV` digest log.
