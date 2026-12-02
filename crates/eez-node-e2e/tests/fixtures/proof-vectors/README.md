# End-to-end proof vectors

Ten settlement windows recorded from a local devnet running `main` at
`47395f7c`, with a real Composer and the stateless ECDSA signer.
[`proof_vectors.rs`](../../proof_vectors.rs) proves each window through
`RemoteProver` against a fresh signer and checks the result.

The wire transcripts in
[`eez-control-rpc/conformance`](../../../../eez-control-rpc/conformance) fix the
request frames. They pin the signer's replies on six empty blocks. These vectors
fix the outcome instead. Each client revision may choose its own frames and
session reuse. It must still produce the recorded signature, and it must still
refuse tampered input.

## Contents

- `chain-config.json`: the devnet's L2 genesis, which configures the signer.
- `windows.json`: the rollup ID, attester, verification key and proof system.
  Each window holds hex-encoded `prove.v1` `Begin`, `Block` and `Finalize`
  messages, `live_proof` and `blob_proof`.
  - `w00` is a 12-block cold-start backfill and `w01` has four blocks. `w02`–`w09`
    are consecutive two-block steady windows. Non-terminal blocks carry live L2
    transfers. Each window's anchor is its predecessor's terminal block.
  - `live_proof` is the signature the Composer submitted to L1, and L1 accepted it.
  - `blob_proof` is the signature `main`'s client and signer produce after
    `eez-payload-codec` re-encodes the window's calldata as a blob carrier.

The signer key is the public Anvil test key `ANVIL_ATTESTER_KEY`. Never use it
outside an isolated test deployment.

## Scenarios

| Test | Exercises | Expected |
| --- | --- | --- |
| `fresh_sessions_reproduce_live_proofs` | one new client per window | `live_proof` |
| `one_session_extends_through_every_window` | one session extending window by window | `live_proof` |
| `prevalidated_windows_reproduce_live_proofs` | all, then half, of each window prevalidated first | `live_proof` |
| `rewinds_reproduce_live_proofs` | newest four windows proven newest-first, then forwards again | `live_proof` |
| `blob_carriers_reproduce_recorded_proofs` | blob-carrier settlement | `blob_proof` |
| `tampered_windows_are_refused` | corrupted terminal witness, calldata, anchor root; missing terminal block | `ProverError::Backend`, no signature |

ECDSA signing here is deterministic (RFC 6979), so every comparison is
byte-for-byte.

## Running

```sh
EEZ_TEST_PROOF_SIGNER_BIN=/path/to/eez-proof-signer \
  cargo nextest run --cargo-profile ci-e2e -p eez-node-e2e --test proof_vectors
```

Without `EEZ_TEST_PROOF_SIGNER_BIN`, the test kit builds the signer from
`provers/` against this checkout.

## Coverage limits

The windows carry no cross-chain entries or nonempty Sync blocks. They cover
neither L1 reorg recovery nor the stateful signer. The `blob_proof` values
come from `main` rather than an independent oracle. Do not regenerate expected
values from a candidate's responses. A changed signature needs an explanation
from a protocol change.
