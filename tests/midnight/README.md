# Midnight fixtures

Real Midnight data used by the unit tests under `src/midnight/`: the block
decoder tests in `src/midnight/block.rs`, the metadata and extrinsic tests in
`src/midnight/metadata.rs`, and the runtime event tests in
`src/midnight/metadata/events.rs`.

Most fixtures come from the preprod, preview and mainnet nodes through
[`midnightntwrk/midnight-indexer`](https://github.com/midnightntwrk/midnight-indexer)
at commit `683736c8b256655dae066defc7408b1e5c2918b0`. The files there record
the network, height, node URL and capture time. Nothing here was queried from
a live node for this repository.

## Block fixtures

`preprod_blocks.json` holds five consecutive Midnight preprod blocks, heights
3379899 to 3379903. Each entry has:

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
The original preprod fixture does not record the endpoint it was fetched from.

`mainnet_blocks.json` holds mainnet blocks from `midnight-indexer`'s
`chain-indexer/tests/fixtures/decode/` files, in the same entry shape. The source fixtures
record `wss://rpc.mainnet.midnight.network` as their node endpoint:

| height | source fixture | runtime spec version | what it adds |
|---|---|---|---|
| 2000046 | `mainnet-1.0.json` | 1000000 | a fully applied Midnight transaction |
| 2800034 | `mainnet-1.0.300.json` | 1000300 | a fully applied Midnight transaction on a later runtime |
| 2738211 | `mainnet-enactment-first-1.0.300.json` | 1000300 | a block after the 1000000 → 1000300 runtime change |

`preview_blocks.json` holds preview blocks from the same directory. The source fixtures record
`wss://rpc.preview.midnight.network` as their node endpoint:

| height | source fixture | runtime spec version | what it adds |
|---|---|---|---|
| 1 | `preview-block-1.json` | 1000000 | preview block with `CNightObservation`, `FederatedAuthorityObservation` and `MidnightSystem` events |
| 197000 | `preview-2.1.json` | 2001100 | a preview block on the 2.1 runtime |
| 1571 | `preview-upgrade-last-1.0.300.json` | 1000300 | the block before a runtime upgrade, with `System.CodeUpdated` and `Initialization`/`Finalization` events |
| 1572 | `preview-upgrade-first-2.1.json` | 2001100 | the first block after that upgrade |

For these two files, `chain_getBlock` is rebuilt in the node's shape from the
fixture's `sourced.header` and `sourced.extrinsics`. Each rebuilt header
encodes to the recorded `sourced.header` bytes, and its BLAKE2b-256 hash equals
the recorded block hash. `raw` is built from that header and those extrinsics.

`devnet_blocks.json` holds devnet entries copied from
`chain-indexer/tests/fixtures/blocks/` (`devnet-0.json` and `devnet-8464.json`).
Those source fixtures have a different shape, so these entries keep it:

| key | what it is |
|---|---|
| `network`, `height`, `hash`, `spec_version` | the block's position and runtime version |
| `extrinsics` | the node's extrinsics, each SCALE-encoded with its compact length prefix in hex |
| `events` | the block's runtime events, or `null` where the source fixture has none |

These source fixtures do not record a node endpoint. Devnet block 0 contains the initial
`MidnightSystem` system transactions (extrinsics 0–2: reserve distribution, Night distribution
and a parameter overwrite) and Midnight user transactions: extrinsic 3 is a dust-registration
transaction with a guaranteed shielded offer, and extrinsic 4 claims rewards. Its source fixture
has no events (`null`). Devnet block 8464 contains an unshielded transfer in extrinsic 3 and its
runtime events, including `Midnight.UnshieldedTokens` and `Midnight.TxApplied`; its Midnight
transaction is Ledger 8 serialized (`midnight:transaction[v9]`).

`raw` for the preprod and mainnet/preview files was built from `chain_getBlock`
outside Oura, with a short Python script. Each header in it hashes
(BLAKE2b-256) to the block's `hash`, and each block's parent hash is the
previous block's hash where the source fixture records the parent.

## Metadata fixtures

`preprod_metadata.hex` holds the runtime metadata of the preprod runtime that
built the preprod blocks, spec version 2001100, in hex after `0x`: a preprod
node's answer to `state_getMetadata`. It is metadata version 14. Each block's
header names that runtime version in its `MNSV` digest log.

The other metadata files are the `.node/<node-version>/metadata.scale` files
from `midnight-indexer`, in hex after `0x`. They are metadata version 16:

| file | node version | runtime spec version |
|---|---|---|
| `metadata_1000000.hex` | 1.0.0 | 1000000 |
| `metadata_1000300.hex` | 1.0.400 | 1000300 |
| `metadata_2001100.hex` | 2.1.101 | 2001100 |

## Coverage gaps

The recorded fixtures available to this repository still do not contain these cases, and no live
node or Blockfrost endpoint was available to search for them. They are not yet collected rather
than confirmed absent from every Midnight network; the tests for them are built by hand:

- a transaction that failed or was only partly applied (all outcomes in these
  fixtures are fully applied);
- runtime events with topics (all events here have no topics);
- version 15 runtime metadata from a real node (the version 15 test builds its
  metadata in code; the real metadata fixtures are versions 14 and 16);
- a contract deployment transaction and a maintenance update;
- the blocks on both sides of the Ledger 8 → 9 fork;
- contract events of types other than `Misc` (the decoder fixtures only cover
  runtime events; the real contract-event fixture belongs with the ledger
  reader tests);
- broader preprod, preview and mainnet histories beyond the blocks above.
