# Midnight fixtures

Real Midnight data used by the tests: `tests/midnight_source.rs`, where a scripted node serves
it to the `midnight-rpc` source, `tests/midnight_parse_block.rs` and `tests/record_json.rs`,
which read the blocks and their runtime events with the `MidnightParseBlock` filter,
`tests/midnight_split_block.rs`, which splits the parsed blocks into their transactions, and
the unit tests under `src/midnight/`.

All of it is from Midnight preprod. There are no preview or mainnet fixtures yet.

`preprod_transaction_ledger_8.hex` holds a Midnight transaction from preprod, in hex: the
`midnight_tx` argument of a `Midnight.send_mn_transaction` extrinsic. Its tag,
`midnight:transaction[v9](signature[v1],proof,pedersen-schnorr[v1]):`, is Ledger 8's, and its
time to live is 2026-11-09. The block that holds it was not recorded. It calls one contract's
`attest` entry point and makes one Dust spend. Its hash,
`ab764653a595a0c67ada025c9cb89d1759bd111f0a5d717cb0aa69c56beafaf9`, is the SHA-256 of its bytes,
which is how the ledger hashes a transaction. There is no block fixture around it, so
`tests/midnight_ledger.rs`, `tests/midnight_ledger_constructed.rs`,
`tests/midnight_parse_transaction.rs` and `tests/record_json.rs` start from the transaction, at a
stand-in point.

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
`48ed7dc287694fc23c78ab54ecbbb21a6ccc837275ab9395ebbfe1f0aa300a45`.

That transaction is a Ledger 9 one, and it emits one contract event: its second call, to
`signBidirectional` on contract
`798e602d58ca65bae159464f43091bd790b3ef23f10abb49d962bc0efeb00c5e`, logs a Misc event of
version 1 named `SignBidirectionalEvent`. Its transcript is a `push` of the event then a `log`,
and every `log` of the transaction is read. That transcript reads no contract state, so
`tests/midnight_ledger_constructed/v9.rs` runs it with the ledger's own VM, and checks that the
VM logs the event the reader reads. It is the only real contract event in the fixtures, and the
only one that shows a layout: a 32-byte name, then a payload. The other Ledger 9 event types are
given with their data in hex, and tested against events built in
`tests/midnight_ledger_constructed/` only. The Ledger 8 transaction logs nothing. The events of these five
blocks have no topics and are all of the `ApplyExtrinsic` phase; the tests that need topics,
the other phases, or a pallet no Midnight runtime has build their events and metadata by hand.

`raw` was built from `chain_getBlock` outside Oura, with a short Python script. Each
header in it hashes (BLAKE2b-256) to the block's `hash`, and each block's parent hash is
the previous block's hash.

`preprod_metadata.hex` holds the runtime metadata of the preprod runtime that built those
blocks, spec version 2001100, in hex after `0x`: a preprod node's answer to
`state_getMetadata`. It is metadata version 14. Each block's header names that runtime version
in its `MNSV` digest log.
