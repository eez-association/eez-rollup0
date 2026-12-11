# End-to-end proof vectors

Settlement windows recorded from live devnets with a real Composer and the
stateless ECDSA signer. [`proof_vectors.rs`](../../proof_vectors.rs) proves each
window through `RemoteProver` against fresh signers and checks the result.

The wire transcripts in
[`eez-control-rpc/conformance`](../../../../eez-control-rpc/conformance) fix the
request frames. They pin the signer's replies on six empty blocks. These vectors
fix the outcome instead. Each client revision may choose its own frames and
session reuse. It must still produce the recorded signature, and it must still
refuse tampered input.

## Contents

Each subdirectory is one recorded chain:

- `chain-config.json`: that devnet's L2 genesis, which configures the signer.
- `windows.json`: the rollup ID, one entry per registered attester (address,
  test key name, vkey, proof system), whether the Composer passed the vkey as
  `ProvingContext::verification_key`, and the windows. Each window holds
  hex-encoded `prove.v1` `Begin` and `Block` messages. Per attester, it also
  holds the `Finalize` that attester was asked to sign, `live_proof` and
  `blob_proof`.
  - `live_proof` is the signature the Composer settled on L1. A recorded window
    is kept only if a committed `postAndVerifyBatch` call on L1 carried the same
    batch and that signature.
  - `blob_proof` is the signature `main`'s client and signer produce after
    `eez-payload-codec` re-encodes the window's calldata as a blob carrier.

The signer keys are the public Anvil test keys `ANVIL_ATTESTER_KEY` and
`ANVIL_KEY_4`. Never use them outside an isolated test deployment.

### Chains

`devnet` was recorded from a local devnet at `47395f7c`. The other chains were
recorded from the named e2e test on `main` at `3eb4c25f`. Windows are named in
block order. The Sync block is each window's terminal block. "DA txs" counts the
user transactions it carries in the calldata DA. "Entries" counts the
`postAndVerifyBatch` execution entries. Every cross-chain window has a posting
context.

| Chain | Recorded from | Window | Sync block |
| --- | --- | --- | --- |
| `devnet` | local devnet | `w00`–`w09` | Empty. `w00` is a 12-block cold-start backfill and `w01` has four blocks. `w02`–`w09` are consecutive two-block windows. Non-terminal blocks carry L2 transfers. |
| `cross-chain-smoke` | `cross_chain::minimal_bidirectional_cross_chain_smoke` | `w00` | Empty; an earlier block holds one L2 tx. |
| | | `w01` | One inbound and one outbound call, 1 DA tx, 3 entries. |
| `value-waves` | `cross_chain::both_directions_return_value_and_wrapper_success_repeated_waves` | `w00` | Two outbound calls and four inbound ones, one of them a value-only deposit. 2 DA txs, 7 entries. |
| | | `w01` | A value-only withdrawal and an outbound call, 2 DA txs, 3 entries. |
| `mixed-direction` | `chained_interstate::mixed_direction_state_chain_in_one_slot` | `w00` | Empty. |
| | | `w01` | An outbound and an inbound call on one state chain, 1 DA tx, 3 entries. |
| `inbound-chain` | `chained_interstate::three_order_dependent_inbound_calls_in_one_bundle` | `w00` | Empty. |
| | | `w01` | Three order-dependent inbound calls, no DA tx, 4 entries. |
| `outbound-chain` | `chained_interstate::same_sender_outbound_chain` | `w00` | Empty; an earlier block holds one L2 tx. |
| | | `w01` | Two outbound calls from one sender, 2 DA txs, 3 entries. |
| `inbound-deposit` | `cross_chain::inbound_value_and_calldata_apply_atomically` | `w00` | Empty; an earlier block holds one L2 tx. |
| | | `w01` | An inbound deposit with calldata, no DA tx, 2 entries. |
| `partial-consumption` | `partial_consumption::inclusion_revert_settles_a_mixed_prefix_and_follower_converges` | `w00` | Empty. |
| | | `w01` | Two inbound calls and one outbound call, 1 DA tx, 4 entries. This is the test's prefix settlement. |
| | | `w02` | Empty. It anchors on the replacement block at `w01`'s height, not on `w01`'s terminal block. |
| `native-system` | `native_system::two_composers_two_keyless_followers` | `w00` | A native deposit (value only), no DA tx, 2 entries. |
| | | `w01` | Empty. |
| | | `w02` | The same range and proof as `w01`, recorded from the second Composer. Its `Block` frames differ from `w01`'s byte for byte. |
| | | `w03` | A native withdrawal (value only), 1 DA tx, 2 entries. |
| `quorum` | `e2e::happy_case_quorum_two_of_two` | `w00`, `w01` | Empty; a 16-block cold start, then four blocks. Two attesters with distinct proof systems and vkeys. |

In each cross-chain window, every entry but the last has its own `newRoot`,
distinct from the terminal block hash. The chains hold 31 windows in about
1.7 MB.

## Scenarios

Every scenario runs on every chain. On `quorum`, it runs once per attester,
against a signer with that attester's parameters.

| Test | Exercises | Expected |
| --- | --- | --- |
| `fresh_sessions_reproduce_live_proofs` | one new client per window | `live_proof` |
| `one_session_extends_through_consecutive_windows` | one session per run of windows that each anchor on the previous terminal block | `live_proof` |
| `prevalidated_windows_reproduce_live_proofs` | all, then half, of each window prevalidated first | `live_proof` |
| `rewinds_reproduce_live_proofs` | each run's newest four windows proven newest-first, then forwards again | `live_proof` |
| `blob_carriers_reproduce_recorded_proofs` | blob-carrier settlement | `blob_proof` |
| `tampered_windows_are_refused` | corrupted terminal witness, calldata, anchor root; missing terminal block | `ProverError::Backend`, no signature |
| `tampered_cross_chain_settlements_are_refused` | corrupted intermediate entry `newRoot`, entry `proxyEntryHash`, L2→L1 call data, DA action call data, posting-context parent hash and timestamp, signature of an outbound user tx in the DA | `ProverError::Backend`, no signature |

Each cross-chain tampering applies to every window that carries the input. The
test fails if no window does. `main`'s client and signer return
`ProverError::Backend` for all of them, never `Actionable` or `Retryable`.

ECDSA signing here is deterministic (RFC 6979), so every comparison is
byte-for-byte.

## Running

```sh
EEZ_TEST_PROOF_SIGNER_BIN=/path/to/eez-proof-signer \
  cargo nextest run --cargo-profile ci-e2e -p eez-node-e2e --test proof_vectors
```

Without `EEZ_TEST_PROOF_SIGNER_BIN`, the test kit builds the signer from
`provers/` against this checkout.

## Recording

A temporary patch, never committed, recorded the windows:

- `RemoteProver::prove` appended each successful request and its proof to
  `$EEZ_RECORD_PROOFS_DIR`, in this frame format.
- The L1 scanner (`Call::decode` in `eez-l1`) appended each committed
  `postAndVerifyBatch` call it read.
- The test kit recorded each signer's parameters and chain config.

A window was kept only when each attester's proof appeared in a committed L1
call for the same batch. The match ignores the proof-system fields, where a
quorum Composer's per-attester requests differ from the posted batch. Each chain keeps its
cross-chain windows and the window before them. Cold-start backfills and
repeated steady windows were dropped.

## Coverage limits

- No e2e scenario posts blobs natively, so blob settlement is covered only by
  re-encoding calldata windows.
- The quorum chain has empty Sync blocks. No e2e scenario combines a quorum
  with cross-chain entries.
- No window carries static entries or failed entries.
- No tampered input yields an actionable failure. An actionable rejection
  needs a valid candidate that fails on execution, and these vectors record
  none.
- The windows cover neither L1 reorg recovery nor the stateful signer.
- `blob_proof` values and refusal classes come from `main` rather than an
  independent oracle.

Do not regenerate expected values from a candidate's responses. A changed
signature needs an explanation from a protocol change.
