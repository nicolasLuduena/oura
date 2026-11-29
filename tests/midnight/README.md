# Midnight fixtures

Real Midnight data used by the tests: `tests/midnight.rs`, where a scripted node serves it to
the `JsonRpc` source, `tests/midnight_parse_block.rs` and `tests/record_json.rs`, which read
the blocks and their runtime events with the `ParseBlock` filter,
`tests/midnight_split_block.rs`, which splits the parsed blocks into their transactions, and the unit tests under
`src/midnight/`.

All of it is from Midnight preprod. There are no preview or mainnet fixtures yet.

`preprod_blocks.json` holds five consecutive Midnight preprod blocks, heights 3379899 to
3379903. Each entry has:

| key | what it is |
|---|---|
| `height`, `hash` | the block's position |
| `chain_getBlock` | a preprod node's answer to `chain_getBlock` for that hash |
| `raw` | the block as the chain stores it: the SCALE-encoded header, the number of extrinsics, then each extrinsic |
| `events` | the block's runtime events: a preprod node's answer to `state_getStorage` for the `System.Events` key (`0x26aa394eea5630e07c48ae0c9558cef780d41e5e16056765bc8461851072c9d7`) at the block's hash, SCALE bytes in hex after `0x` |

`events` is real data: a preprod node's answers to `state_getStorage` for these blocks. Block
3379902 holds a Midnight transaction, extrinsic 3: its events include two
`Midnight.ContractCall` and a `Midnight.TxApplied` naming the transaction hash
`48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45`. The events of these five
blocks have no topics and are all of the `ApplyExtrinsic` phase; the tests that need topics,
the other phases, or a pallet no Midnight runtime has build their events and metadata by hand.

`raw` was built from `chain_getBlock` outside Oura, with a short Python script. Each
header in it hashes (BLAKE2b-256) to the block's `hash`, and each block's parent hash is
the previous block's hash.

`preprod_metadata.hex` holds the runtime metadata of the preprod runtime that built those
blocks, spec version 2001100, in hex after `0x`: a preprod node's answer to
`state_getMetadata`. It is metadata version 14. Each block's header names that runtime version
in its `MNSV` digest log.
