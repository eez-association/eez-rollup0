# EEZ proof signer specification

Status: normative current profile

This document specifies the behavior of `eez-proof-signer` for the currently
supported single-rollup profile. It is intentionally narrower than the complete
EEZ protocol.

The protocol source used by this profile is the `eez-core-protocol`
submodule at commit
`143d87e62cade98bfc122d612638dcaaf1c85633`. The stateless backend uses
`AdityaSripal/stateless` branch `aditya/generic-recovered-validation`,
with the exact commit pinned in `Cargo.lock`.

The words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** are normative. Solidity
defines on-chain behavior. This document defines the additional conditions the
signer applies before producing an attestation. If the pinned Solidity ABI or
hash construction changes, the signer, shared Rust mirrors, vectors, and this
document MUST be updated atomically.

## 1. Purpose and supported profile

The signer accepts one Composer-supplied L2 block window, validates every block
with one operator-selected production backend, binds one canonical
`postAndVerifyBatch` payload to the validated execution, recomputes the one
supported public-input hash, and signs that hash. The supported backends are
witness-backed Stateless/Reth execution and node-backed execution over an
L1-derived follower's canonical L2 database.

The only supported execution-entry sequence is:

```text
anchor, outbound*, inbound*
```

where:

- the anchor commits the validated L2 state transition before settlement
  effects;
- each outbound effect represents one L2 transaction's successful L2-to-L1
  calls, each mutable or a top-level static read, settled as one entry;
- each inbound effect represents one successful mutable L1-to-L2 delivery; and
- each L1 static entry represents one successful top-level L1-to-L2 read, which
  changes no L2 state and is no effect.

The profile supports exactly one nonzero rollup ID, one nonzero proof-system
address, and one nonzero proof-system verification key. It does not support
failed static reads, nested calls, explicit call gas, force-revert spans,
historical L1 block selectors, sender binding, or multiple proof systems. Live
batches can bind the intended L1 parent and inclusion time.

The profile carries DA in `callData` or, through streaming `Finalize` only, in
physical blobs, using the stock protocol `Rollup.sol`. Calldata settlement is
the zero-blob case of the same rules (§7, §11, §12).

No failed stage may produce a signature. A successful signature authorizes the
locally recomputed public-input hash only under all rules in this document.

### 1.1 What the signature does not establish

Streaming Finalize has conditional-proof semantics:
the signer proves the transition from the selected execution parent, not that
the parent was already accepted on L1. The L1 contract checks each update's
`currentRoot` against the live rollup root when consuming the entry. Streaming,
subrange selection and cache reuse do not add an L1-history requirement to the
stateless signer. The stateful backend's safe-anchor and fork-choice checks
remain additional backend policy, not a different meaning for the signature.

The signature does **not** establish:

- canonical L2 ancestry, fork choice, finality, or sequencer authorization;
- that the witness-backed pre-state is an operator-trusted chain checkpoint, or
  which execution backend produced the validation evidence;
- current L1 registry state or future on-chain applicability of a state update;
- successful future execution of an L1 target call;
- proof-system registration, threshold configuration, or verification-key
  equality in the deployed rollup manager;
- code identity at the fixed EEZL2 address;
- immediate-versus-queued dispatch, eventual execution, or availability of
  every proved entry;
- the contents of `proofs`;
- a standalone on-chain commitment to the RPC window bounds, block hashes,
  block RLP, witnesses, or transaction checkpoints; or
- caller authentication, transport confidentiality, or replay protection.

Operators MUST supply those guarantees separately where required.

The window data in the previous list is nevertheless security-critical input
to the signer's decision: it is validated and used to authorize the entries
and DA bytes that are committed by the final digest. The distinction is that a
verifier cannot recover or independently inspect that execution evidence from
the signature alone.

### 1.2 Scheduling boundary

`immediateEntryCount` and `immediateStaticEntryCount` are unproven dispatch
parameters in the pinned protocol. They are absent from the public-input hash.

Before signing, this implementation MUST require:

```text
immediateEntryCount == number of leading entries with proxyEntryHash == 0
immediateStaticEntryCount == 0
```

This is an admission policy, not a cryptographic commitment. Changing either
count after signing does not change the signed digest. Verifiers and operators
MUST NOT infer immediate or queued execution from the signature alone.

The pinned contract intentionally lets the poster select the dispatch path for
eligible entries beyond the mandatory complete leading zero-proxy run. A
deployment that requires dispatch integrity MUST add an independent binding or
submission policy.

[`docs/unbound-scheduling-counts-assessment.md`](docs/unbound-scheduling-counts-assessment.md)
records the accepted protocol semantics and the mutation evidence behind this
boundary.

## 2. Authority and data provenance

Values are classified as follows:

| Source | Authority and required treatment |
| --- | --- |
| Operator configuration | Authoritative for execution-chain rules, expected rollup ID, proof-system address and vkey, attester identity, reserved system address, and resource limits. The deployment MUST use the fixed EEZL2 predeploy and reserved native system address. |
| Composer stream | Untrusted, including range, hashes, RLP, witness, settlement calldata, posting context, and session bindings. |
| Validation-backend output | Security-critical derived evidence. It MUST be consumed and checked against the corresponding admitted blocks before settlement uses it. The backend is trusted to derive that evidence by the replay rules in section 6. |
| Pinned EEZ contracts | Authoritative for on-chain ABI layouts, selectors, hashes, and execution behavior. |
| `eez-protocol` mirrors | Shared local implementations used by the signer; they MUST match the pinned contracts and independent vectors. |
| Live L1/L2 network state | The stateless backend does not query it. The stateful backend treats its L1-derived follower's canonical L2 database and chain specification as operator-trusted input, subject to the snapshot checks in section 6.4. |

Names in code and diagnostics SHOULD preserve this distinction. Composer values
SHOULD be described as `claimed`, `declared`, or `submitted`; replay results as
`computed`, `recomputed`, or `validated`; and values that passed a complete
direction-specific gate as `authorized`.

## 3. Startup configuration

### 3.1 Standalone stateless service

Every option is available as a CLI flag with the listed environment fallback.
The CLI value takes precedence.

| CLI flag | Environment variable | Default | Requirement |
| --- | --- | --- | --- |
| `--listen-addr` | `EEZ_PROOF_SIGNER_ADDR` | `127.0.0.1:50061` | Valid socket address. |
| `--chain-config` | `EEZ_CHAIN_CONFIG` | none | Path to a strict Alloy `ChainConfig` or complete `Genesis` document. |
| `--rollup-id` | `EEZ_ROLLUP_ID` | none | Nonzero L1 registry rollup ID. This is not the L2 EIP-155 chain ID. |
| `--vkey` | `EEZ_VKEY` | none | Nonzero 32-byte proof-system vkey. |
| `--signer-key` | `EEZ_PROOF_SIGNER_KEY` | none | Valid secp256k1 attestation private key. |
| `--attester-address` | `EEZ_ATTESTER_ADDRESS` | none | MUST equal the address derived from `--signer-key`. |
| `--l2-system-address` | `EEZ_L2_SYSTEM_ADDRESS` | none | Address embedded in EEZL2; MUST equal reserved native sender `0xfffffffffffffffffffffffffffffffffffffffe`. |
| `--proof-system` | `EEZ_PROOF_SYSTEM` | none | Nonzero expected proof-system contract address. |
| `--max-request-blocks` | `EEZ_PROOF_SIGNER_MAX_REQUEST_BLOCKS` | `512` | Nonzero. |
| `--max-request-bytes` | `EEZ_PROOF_SIGNER_MAX_REQUEST_BYTES` | `536870912` | Nonzero. |
| `--max-request-witness-items` | `EEZ_PROOF_SIGNER_MAX_REQUEST_WITNESS_ITEMS` | `1000000` | Nonzero. |
| `--stream-idle-timeout-secs` | `EEZ_PROOF_SIGNER_STREAM_IDLE_TIMEOUT_SECS` | `120` | Nonzero and representable as an `Instant` deadline. |
| `--request-timeout-secs` | `EEZ_PROOF_SIGNER_REQUEST_TIMEOUT_SECS` | `600` | Nonzero and representable as an `Instant` deadline. |

Private-key syntax errors MUST be reported without echoing the supplied secret.
Debug formatting MUST NOT reveal private keys.

The attestation key MUST NOT derive the deployment-configured `SYSTEM_ADDRESS`;
attestation and system-transaction construction are separate authorities.
System-transaction construction uses no private key.

The chain document MUST contain an explicit `chainId`. Unknown supported-level
and extension fields MUST be rejected rather than silently ignored. A complete
Genesis document supplies its timestamp and genesis fields; a bare
`ChainConfig` uses the implementation's default Genesis values.

### 3.2 Follower-hosted stateful service

The stateful backend runs inside `eez-follower` and is configured only through the
environment. It is enabled when `EEZ_STATEFUL_PROOF_SIGNER_ADDR` is present;
otherwise the node MUST NOT expose the stateful `ProveStream` service. It MUST run
only in follower mode without `EEZ_SEQUENCER_ADDRESS`, so its database view is
derived from L1 rather than a sequencer's unsafe head.

The stateful service uses the running follower's chain specification and L2
EIP-155 chain ID instead of `EEZ_CHAIN_CONFIG`. It uses the common deployment
variables from section 3.1 except that:

- `EEZ_STATEFUL_PROOF_SIGNER_ADDR` supplies the listen address and has no
  default;
- `EEZ_STATEFUL_PROOF_SIGNER_KEY` supplies the attestation private key; and
- `EEZ_PROOF_SIGNER_REQUEST_TIMEOUT_SECS` defaults to `240`, leaving margin
  below Reth's default 300-second MDBX read-transaction limit.

The remaining shared resource-limit and identity defaults are unchanged. The
stateful service MUST apply the same secret-redaction, attester-address,
reserved system-address, and fixed EEZL2-address checks as the stateless service.

The active deployment bindings are:

```text
SYSTEM_ADDRESS = 0xfffffffffffffffffffffffffffffffffffffffe
EEZL2_ADDRESS  = 0x4200000000000000000000000000000000000007
```

The signer verifies that `EEZ_L2_SYSTEM_ADDRESS` equals the reserved constant. It
does not verify deployed code or independently read the EEZL2 immutable;
matching the generated address and constructor configuration remains a
deployment invariant.

## 4. Service and RPC behavior

The service exposes `prove.v1.Prover/ProveStream`, a bidirectional RPC.
The [wire specification](../eez-control-rpc/SPEC.md) defines framing, recovery,
status codes, and optional capabilities. Both execution backends inherit the
same session runtime and settlement pipeline.

`Begin` admits an exact execution anchor. Each `Block` is validated before its
`Validated` acknowledgement. `Finalize` selects a nonempty contiguous range
from that session's checked prefix and supplies the settlement calldata. Only
a successful `Finalize` returns `Proof` and closes the response stream.

Session IDs, request IDs and epochs bind responses and fence superseded work.
The runtime supports Resume, Rewind, Cancel, subrange finalization and bounded
pipelining. Backend caches contain checked evidence, never session authority.

### 4.1 Limits and deadlines

Decoded request messages are limited to `min(max_request_bytes, 256 MiB)`;
response messages are limited to 1024 bytes. Each session accounts for its
submitted block bytes and witness items even on cache hits. Retained sessions,
active streams and backend execution capacity are independently bounded.

Idle timeouts bound stream waits. Per-operation deadlines bound execution and
finalization; the latter includes attestation preparation and settlement.
Cancellation fences publication/signing, while non-interruptible backend work
may finish and publish fully checked cache entries. Stateless workers retain
their execution permit until completion; stateful mutations retain their
reconciliation guard. A failed or superseded operation MUST NOT sign.

## 5. Stream admission

Admission proves framing, binding and quota compliance, not execution validity.
Begin checks the configured rollup ID, exact hash/root widths and backend
anchor policy. Block requires a witness and exact-width hash claims. The
backend binds the claimed identity to RLP and checks the exact parent; the
session appends the checked result only if its epoch and parent are unchanged.
Resubmitting the same validated Sync block with a new witness replaces its
read witness and quota charge. The block hash alone does not identify the
reads in a settlement.

The stateful backend may ignore witness contents, but presence and accounting
rules still apply. Finalize must name a retained range and its exact checked
terminal hash. Unsupported blobs return UNIMPLEMENTED. Live posting context
must contain a nonzero 32-byte parent hash and the validated terminal timestamp,
with zero chain ID and parent number. Invalid context or missing settlement input
is INVALID_ARGUMENT. There is no Composer-supplied
public-input hash in the wire input.

## 6. Execution validation

The operator selects exactly one production backend when the service starts:

- the standalone service uses the pinned in-process Stateless/Reth backend;
  or
- an L1-derived-only follower may host the stateful Reth backend over its local
  canonical database.

For the stateless backend, the operator-configured chain document determines
fork rules and the EIP-155 chain ID. For the stateful backend, the running
follower's chain specification determines them. The Composer cannot override
either backend's execution rules or chain identity.

### 6.1 Decode and identity binding

For every admitted block, the backend MUST:

1. exact-decode the supplied consensus RLP with no trailing bytes;
2. match the decoded number and parent hash to the admitted claims;
3. recompute the block-header hash and match the admitted hash; and
4. recover Ethereum transaction signers using the configured fork rules, including
   the Homestead low-`s` rule when active, and assign the fixed sender to native
   system transactions.

Signer recovery alone is not execution validation.

### 6.2 Local checkpoint plan

Ordinary blocks require regular execution, not transaction-state checkpoints.
If a nonempty block has no native `0x45` transaction targeting `EEZL2_ADDRESS`,
the checkpoint plan is empty, even when this is the terminal block. Otherwise
the locally selected candidate positions are the complete execution-group
endpoints returned by `execution_group_end_positions`:

- a native `loadExecutionTable` transaction and its immediately following
  ordinary user transaction form an outbound group, ending at the user;
- a native `executeIncoming` delivery forms an inbound group, ending at itself;
- ordinary transactions outside a load/user group add no checkpoint.

Group boundaries are derived from transaction envelopes and native call
selectors, regardless of receipt status. Unsupported native destinations or
selectors, a load followed by another native transaction, and a block ending
with an unpaired load MUST be rejected. For example, `[delivery, ordinary]`
selects position `0`, while `[load, user, ordinary]` selects position `1`.

The plan first requests the pre-execution position: the terminal sealed after
its pre-block system calls and before transaction 0, which is the anchor's
candidate. The positions in `C` follow in order. For an empty terminal, that
single checkpoint seals the complete terminal block.

The Composer MUST NOT nominate checkpoint positions. The plan MUST be derived
locally before replay. The backend MUST return exactly the requested positions
in strict order. The backend retains them for streamed Sync candidates, since the eventual selected terminal
is not yet known; Finalize consumes only that terminal's checkpoints.

### 6.3 Stateless replay guarantees

For every block, successful Stateless validation MUST establish against the
supplied witness and configured chain rules:

- consensus/header validity;
- executable witness-backed pre-state;
- transaction execution and receipt results;
- the computed block hash;
- the computed post-state root and its header commitment; and
- at any selected post-transaction position, the state root and the hash of the
  candidate block holding exactly that transaction prefix.

The first block's validated pre-state root MUST equal the session anchor's
state root. Every later block MUST telescope against its checked predecessor's
post-state root. This establishes execution continuity, not canonical ancestry.

The window exposes two settlement endpoints, each a block identity taken from
a header rather than from a backend root:

- `window_pre_block_hash`: parent hash of the first block, which for a
  one-block window is the terminal block's parent; and
- `window_post_block_hash`: computed hash of the terminal block.

### 6.4 Stateful replay guarantees

The stateful backend imports/executes each streamed block through Reth before
acknowledging it.
Begin checks the exact L1-derived safe anchor. Each Block checks its immediate
parent and execution-state continuity, and reuses retained execution/receipts
where available. Sync-candidate checkpoint replay is cached inside the backend.
Import, branch selection and evidence reads share the follower's reconciliation
lock. At Finalize, `prepare_attestation` selects the checked terminal through
forkchoice under that same lock; Reth enforces the current safe/finalized ancestry.
An unavailable or rejected selection cannot produce a proof. Imported execution
remains owned by Reth and may be reused across sessions.

### 6.5 Settlement evidence

From the validated block and receipts, the backend MUST retain:

- one receipt-success flag per transaction;
- one recovered `SYSTEM_ADDRESS` sender flag per transaction;
- every log emitted by `EEZL2_ADDRESS` whose first topic is the current
  `CrossChainCallExecuted` signature, ordered by transaction and log position;
  and
- the decoded event's `crossChainCallHash` and `callGas` when the complete log
  encoding is canonical.

A signature-matched but malformed or noncanonical event MUST remain an
observation without decoded fields. It MUST NOT be silently discarded.

Before publishing a checked block, the shared consuming check MUST bind its
execution hash and verify receipt and sender-flag coverage against the decoded
transaction count, event coordinate bounds/order, and checkpoint bounds/order.
The session owns prefix continuity and range selection. A backend that claims
success with malformed output is an internal failure, not an input rejection.

## 7. Canonical batch and public-input profile

`SettlementInput.abi_calldata` MUST exact-decode as the current
`postAndVerifyBatch(ProofSystemBatchPerVerificationEntries)` ABI with selector
`0xe4a480e4`. Re-encoding the decoded argument MUST reproduce every byte after
the selector. Alternate, partial, or trailing encodings MUST be rejected.

Canonical decoding establishes byte identity only; every decoded claim remains
untrusted until the corresponding gate below succeeds.

The decoded batch MUST satisfy all of these profile rules:

1. `proofSystems` contains exactly the configured proof-system address.
2. `rollupIdsWithProofSystems` contains exactly one item with the expected
   rollup ID and `proofSystemIndexes == [0]`.
3. `expectedRootPerRollup` is empty.
4. Every mutable entry has `destinationRollupId == expected_rollup_id`.
5. Every static entry has `destinationRollupId == expected_rollup_id` and
   satisfies section 11.1.
6. `immediateStaticEntryCount == 0`.
7. `immediateEntryCount` equals the complete leading run of mutable entries
   whose `proxyEntryHash == 0`.
8. `blockNumber == 0` with no L1 context, or `uint64.max` with live parent/time context. Any system transaction requires the live profile.
9. `blobIndices` selects every submitted physical blob in order, so it is empty
   for calldata settlement; `callData` is empty when blobs are submitted.
10. `bindMsgSenderInPublicInput == false`.

`proofs` is not inspected and is absent from the public-input hash. The caller
is responsible for inserting the returned signature into the correct proof
carrier and satisfying the on-chain `proofSystems.length == proofs.length`
requirement.

Live proofs bind `abi.encode(uint256(terminalTimestamp), intendedL1ParentHash)` through `getCustomData(uint64.max)`. The signer takes time from the validated terminal header; Finalize must supply that same time. L1 checks actual inclusion time and parent. The signer does not query L1: these are conditional proofs. Finalize uses `posting_context` with that parent/time and zero chain ID/parent number.

Ordinary-only batches may use the timeless profile because their execution does
not require inclusion in a particular L1 block. This lets ordinary history and
historical catch-up settle later without rejection merely because an intended
inclusion slot was missed. An empty terminal Sync block can also be timeless:
eligibility depends on the actual transactions, not the block's scheduling label.
Timeless settlement still requires a valid proof and matching predecessor/state
chain; it does not bypass replay protection.

Rich Sync blocks containing system transactions MUST use the live profile to
coordinate L1 and L2 execution in the intended context. The shared prover
pipeline enforces this before signing for both backends:
it rejects a terminal system transaction without live context, requires the
context to match the batch selector, and rejects system transactions in
intermediate blocks. A missed live batch cannot be downgraded to timeless mode.

The smart contract enforces the selected parent/time binding when consuming the
proof. It does not independently inspect L2 transactions to decide whether
timeless mode is permissible; that eligibility rule relies on prover validation.
Changing the selector of an existing proof changes its signed public inputs.

The timeless profile assumes the deployed rollup manager returns empty `customData` for
`getCustomData(0)`, as the pinned reference `Rollup` does. The configured vkey
and proof-system address MUST match the deployed manager configuration; the
signer does not query L1 to confirm them.

## 8. State-update chain and effect binding

### 8.1 State-update chain

The batch MUST contain at least one mutable entry. Every entry MUST contain
exactly one `RollupUpdate` and that update's `rollupId` MUST equal the expected
rollup ID.

For entries `E[0..n)` with updates `U[0..n)`, the signer MUST require:

```text
U[0].currentRoot == window_pre_block_hash
U[i].currentRoot == U[i - 1].newRoot       for every i > 0
U[n - 1].newRoot == window_post_block_hash
```

Every committed value is a block hash. Interior values name candidate blocks:
siblings at the terminal height sharing the fixed header fields — parent,
number and timestamp — while the commitments derived from execution are
rebuilt from the transaction prefix each one carries. Exactly one becomes
canonical. The sequence is therefore a commitment chain, not a
parent-child chain.

These checks bind the continuous Composer claim to validated endpoints. The
interior `newRoot` values are additionally bound to execution checkpoints
below.

### 8.2 Terminal-block framing

Every preceding block MUST contain neither:

- a transaction of reserved type `0x7e`;
- a transaction recovered from `SYSTEM_ADDRESS`; nor
- an observed EEZL2 outbound event.

In the terminal block:

- a transaction recovered from `SYSTEM_ADDRESS` MUST target `EEZL2_ADDRESS`;
- every such transaction MUST have a successful receipt; and
- a system-to-EEZL2 transaction beginning with selector `0xc3fb5f3d` is an
  inbound candidate even when the remainder of its calldata is malformed.

The number of entries after the anchor MUST equal the number of locally derived
candidate positions `C`. Claims and candidates are joined in order; skipping,
duplicating, or reordering either side MUST fail.

A candidate is classified from execution as:

```text
inbound  if its ending transaction is recovered from SYSTEM_ADDRESS
outbound otherwise
```

The claimed entry at the same position MUST have the same direction.

### 8.3 Entry classification

Every supported entry MUST have `success == true` and an empty
`expectedL1ToL2Calls` array.

The leading entry is a canonical anchor only if:

- `proxyEntryHash == 0`;
- `l2ToL1Calls` is empty;
- `destinationRollupId` is the expected rollup;
- `returnData` is empty; and
- `rollingHash` equals the L1 entry seed over its sole state update and a zero
  proxy hash.

Every later entry MUST be one of:

- **outbound:** `proxyEntryHash == 0`, at least one `l2ToL1Call`, each with
  `revertNextNCalls == 0` and `gas == 0`; or
- **inbound:** `proxyEntryHash != 0` and `l2ToL1Calls` is empty.

A second anchor or any other shape MUST be rejected.

The anchor's `etherDelta` MUST be zero. Its `newRoot` MUST equal the block hash
of the leading pre-execution checkpoint: the terminal block sealed over no
transactions. Every commitment then names a block at the terminal's height. If
no effects exist, the empty terminal is its own empty prefix.

For every effect at candidate position `C[i]`, the backend checkpoint MUST
target `C[i]`, and the effect's `RollupUpdate.newRoot` MUST equal the hash of
the candidate block that checkpoint sealed over the prefix ending at `C[i]`.

## 9. Inbound authorization

An inbound candidate is authorized only if all rules in this section pass.

### 9.1 Executed L2 transaction

The system transaction MUST have succeeded and its calldata MUST be the exact
canonical encoding of current `executeIncomingCrossChainCall`, selector
`0xc3fb5f3d`.

The decoded call MUST satisfy:

- native transaction value equals the inner call's `value`;
- `_entries` contains exactly one L2 mutable entry;
- `_staticEntries` is empty;
- that entry contains exactly one `incomingCall`;
- entry `success == true`;
- `expectedOutgoingCalls` is empty;
- the inner call's `sourceRollupId == 0`; and
- the inner call has `revertNextNCalls == 0`, `isStatic == false`, and
  `gas == 0`.

The signer MUST recompute the common mutable call hash with source rollup `0`
and target rollup `expected_rollup_id`. The hash MUST be nonzero and equal the
L2 entry's `proxyEntryHash`.

The L2 entry rolling hash MUST be:

```text
L2 seed(proxyEntryHash)
  -> CALL_BEGIN(proxyEntryHash)
  -> CALL_END(true, returnData)
```

### 9.2 Claimed L1 entry

The corresponding batch entry MUST:

- target the expected rollup;
- contain no `l2ToL1Calls` and no `expectedL1ToL2Calls`;
- have `success == true`;
- carry the recomputed nonzero call hash as `proxyEntryHash`;
- carry exactly the L2-observed `returnData`;
- use the L1 seed over its sole update and `proxyEntryHash` as its complete
  `rollingHash`; and
- have `etherDelta == +value`, with `value` representable as a nonnegative
  `int192`.

There MUST be exactly one canonical inbound candidate for every claimed inbound
effect and no unclaimed inbound candidate.

## 10. Outbound authorization

All outbound effects MUST precede all inbound effects.

An outbound candidate transaction MUST be immediately preceded by a
`SYSTEM_ADDRESS` transaction. The load MUST stage at least one entry: one
mutable entry per mutable call and one static entry per static read, whose
`expectedEntryIndex` is the number of mutable calls before it. The
candidate MUST have exactly one matching current six-field
`EEZL2.CrossChainCallExecuted` event per mutable `l2ToL1Call`, in call order. A
static read is served by the view `staticCrossChainCall`, emits no event, and
MUST have none. Every matching EEZL2 event in the terminal receipts MUST be
claimed exactly once; malformed, duplicate, missing, or extra observations MUST
fail.

Each event's `callGas` MUST be zero. The batch entry MUST:

- target the expected rollup;
- contain at least one `l2ToL1Call`;
- use `proxyEntryHash == 0`;
- contain no `expectedL1ToL2Calls`;
- have `success == true`; and
- carry calls with the expected source rollup,
  `revertNextNCalls == 0`, and `gas == 0`.

No call source address may be `SYSTEM_ADDRESS`. A static call MUST carry zero
value.

The batch entry's `returnData` MUST be empty.

For each call, the signer MUST recompute the cross-chain call hash with the
call's `isStatic`, target rollup `0`, and zero `callGas`; for a mutable call it
MUST equal the hash of the event at the call's position. L1 replays a static
read as a `STATICCALL`, so its result is bound only by the rolling hash. The
same zero-`callGas` identities are committed by the entry's L1 rolling hash.
The DA actions supply the return data used to complete that hash, one per call
in call order:

```text
L1 seed(sole update, proxyEntryHash = 0)
  -> for each call i:
       CALL_BEGIN(common zero-callGas call hash of call i)
       CALL_END(true, returnData of DA action i)
```

The update MUST have `etherDelta == -value`, with `value` the sum of the calls'
values, representable as a nonnegative `int192`.

## 11. Data-availability and Sync-block verification

The DA stream MUST have this exact shape:

```text
0x00 || ChainOperation(rollup_id, operations)
     || (Initiate || ((Call | StaticCall) || Return)+ || Finish)*
```

`operations` contains the version-0 columnar block span defined by
[`eez-payload-codec`](../eez-payload-codec/src/lib.rs). Its transaction counts
and bytes MUST recover the exact EIP-2718 transactions being compared. The
stream's rollup ID MUST equal the expected rollup ID.

Calldata settlement carries the stream in `batch.callData`, with no trailing
bytes or fields. Blob settlement appends `CloseBlobStream`, packs 31 bytes per
field element, and zero-pads the final blob. Each physical blob MUST contain
131072 bytes, every field element's high byte MUST be zero, and every byte
after the close marker MUST be zero. Both profiles use the same decoded span
and action checks below.

For every block before the terminal block, the decoded transaction count MUST
equal the exact validated transaction count and every transaction byte string
MUST match in order.

For the terminal block, the DA projection omits:

- the system load immediately preceding each outbound user transaction; and
- each inbound delivery system transaction.

Outbound user transactions remain. Counts and retained transaction bytes MUST
match this projection exactly.

There MUST be one decoded action bracket per effect, in effect order, then one
per static entry (§11.1):

- an outbound bracket holds one sidecar per `l2ToL1Call`, in call order; sidecar
  `i` is the authorized batch entry with `rollupUpdates` cleared, `rollingHash`
  set to zero, only call `i`, and `returnData` supplied by its DA action;
- an inbound bracket holds exactly one sidecar, derived from the executed
  inbound calldata with empty `rollupUpdates`, the recomputed proxy hash, one
  L1-shaped call copied from the L2 `incomingCall`, empty
  `expectedL1ToL2Calls`, the validated L2 rolling hash, the expected
  destination rollup, success flag, and return data.

No missing, extra, reordered, or byte-different sidecar is accepted.

When effects exist, the signer MUST reconstruct the complete terminal Sync
transaction sequence and compare it byte for byte with the validated block.
The reconstruction context is:

```text
type         = 0x45 (unsigned native)
sender       = reserved EEZ_L2_SYSTEM_ADDRESS
target       = EEZL2_ADDRESS
chain id     = operator-configured L2 chain ID
rollup id    = expected_rollup_id
source hash  = SOURCE_ENTRY_V1 over configured chain, intended L1 parent, full group ordinal
```

Each envelope encodes exactly `min(16_777_216, blockGasLimit - precedingCumulativeGasUsed)`.
The cumulative gas comes from validated receipts. Gas price is zero; the RPC
nonce placeholder is zero, the envelope has no nonce, and no account nonce
transition occurs.

The canonical order is:

```text
[outbound load 0, outbound user 0,
 ...,
 outbound load K-1, outbound user K-1,
 inbound delivery 0,
 ...,
 inbound delivery M-1]
```

Group ordinals increase through that order, once per outbound pair or inbound
delivery. Each outbound load carries one table row per `l2ToL1Call` of its
entry, in call order, and zero native value. Inbound deliveries carry their
authorized inbound value. The reconstructed sequence length and every raw
transaction byte MUST equal the validated terminal block.

With no authorized effects, no transactions are omitted and no Sync sequence
is reconstructed.

### 11.1 L1-to-L2 reads

The bracket of static entry `i` MUST hold exactly one `StaticCall` from rollup
`0` to the expected rollup, with zero value, zero gas, and a target other than
`EEZL2_ADDRESS`. The entry rebuilt from it MUST equal the batch entry in full
apart from `expectedRoots`: the recomputed static proxy hash, empty
`l2ToL1Calls`, zero `rollingHash`, the expected destination rollup,
`success == true`, and the action's return data.

`expectedRoots` MUST hold exactly one item, for the expected rollup, whose root
is the block hash of a local checkpoint of the terminal block (§6.2).

As the last gate before signing, the backend MUST replay each read on the state
at that checkpoint and the signer MUST compare the return data with the entry's.
The replay is one call that:

- is sent by `computeCrossChainProxyAddress(sourceAddress, 0)` of
  `EEZL2_ADDRESS`, whether or not that proxy is deployed, which is also
  `tx.origin`;
- runs in static context with 30,000,000 gas, zero value and zero gas price,
  without balance, nonce, sender-code, base-fee or gas-cap checks;
- uses the terminal block's environment; and
- MUST succeed. None of its state is kept.

Replay state from the terminal block's submitted witness MUST be authenticated
against the validated parent state root. Witness headers used for `BLOCKHASH`
MUST form a hash-linked chain ending at the validated parent block hash.
A backend that cannot replay reads MUST reject the batch.

## 12. Public-input recomputation

Let `H = keccak256`. Solidity ABI rules are normative.

For every mutable entry:

```text
entryHash[i] = H(abi.encode(batch.entries[i]))
```

For the supported profile:

```text
staticEntryHashes = [H(abi.encode(entry)) for entry in batch.staticEntries]
blobHashes        = versioned hashes the signer derives from the submitted
                    blobs after DA verification; [] for calldata settlement
customData        = bytes("") for blockNumber == 0
                  = abi.encode(uint256(terminalTimestamp), intendedL1ParentHash)
                    for blockNumber == uint64.max
customDataHash    = H(abi.encode(uint64(expected_rollup_id), customData))
customDataHashes  = dynamic bytes32[] containing only customDataHash
boundSender       = address(0)
```

The shared input is:

```text
shared = H(
    abi.encode(entryHashes)
 || abi.encode(staticEntryHashes)
 || abi.encode(blobHashes)
 || H(batch.callData)
 || abi.encode(customDataHashes)
 || packed_address_20_bytes(boundSender)
)
```

The sole proof-system accumulator is:

```text
acc = H(abi.encode(
    bytes32(0),
    uint64(expected_rollup_id),
    bytes32(configured_vkey)
))
```

The signed digest is:

```text
publicInputsHash = H(shared || acc)
```

where `shared || acc` is the 64-byte packed concatenation.

The computation MUST return exactly one hash. The Composer-supplied hash MUST
not participate.

### 12.1 Fields not bound by the digest

The digest binds the full mutable and static entries and the DA payload as
described above. It does not directly include the following batch carriers:

- `expectedRootPerRollup`;
- `immediateEntryCount` and `immediateStaticEntryCount`;
- proof-system contract addresses;
- proof bytes; and
- the literal `blockNumber`, `blobIndices`, and
  `bindMsgSenderInPublicInput` carriers.

Some of these fields affect derived hash inputs in broader protocol profiles.
This signer pins them to the values in section 7 before hashing. The configured
proof-system address is also checked before signing. Those checks constrain
what the signer accepts, but they do not add the omitted carriers to the
signature preimage.

## 13. Attestation

Only the complete validation-and-settlement pipeline may construct an
attestable hash. A helper that merely decodes a batch or recomputes a profile
hash MUST NOT be able to invoke the production attester.

The signer signs the raw 32-byte `publicInputsHash` using secp256k1 ECDSA:

- no EIP-191 prefix;
- no EIP-712 domain;
- no additional chain, contract, or request domain separator;
- canonical low-`s`; and
- `v` normalized to `27` or `28`.

The signature is exactly 65 bytes:

```text
r[32] || s[32] || v[1]
```

The response contains the locally recomputed 32-byte hash and that signature.
The wire input contains no claimed hash to sign.

## 14. Public failure behavior

The service MUST fail closed. Internal diagnostics may be detailed, but public
messages SHOULD remain stable and must not expose secrets.

| gRPC code | Principal cases |
| --- | --- |
| `InvalidArgument` | Malformed stream structure; invalid widths or bounds; noncanonical/invalid PostBatch calldata; malformed or trailing DA payload. |
| `Unimplemented` | The requested rollup is not served; an optional session capability is unsupported. |
| `FailedPrecondition` | Backend input rejection, including a stateful canonical conflict; unsupported batch profile; state/effect/inbound/outbound/DA semantic rejection. |
| `Unavailable` | The transport or required backend data is temporarily unavailable. The same complete request may succeed after the transient condition clears. |
| `Aborted` | The stateful follower's relevant canonical snapshot changed during validation. |
| `ResourceExhausted` | A decoding, block, byte, or witness-item limit was exceeded; or block-vector storage could not be reserved. |
| `DeadlineExceeded` | Stream idle timeout or operation deadline. |
| `Cancelled` | Cooperative stop after request cancellation. |
| `Internal` | Backend-success output violates its contract; local invariant failure; impossible public-input computation/cardinality; reconstruction failures attributable to already validated internal evidence; signing failure. |

A malformed candidate that could otherwise disappear from consideration MUST
be retained and rejected at its authorization gate.

### 14.1 Actionable failed preconditions

A `FailedPrecondition` response MAY carry one protobuf-encoded `ProveFailure`
in `Rejected.details` when the validated execution identifies one
cross-chain candidate that the Composer can safely remove. The status code,
not the details payload, remains authoritative for retry classification.

`ProveFailure.actionable_failure` has exactly three supported variants:

- `OutboundFailure` identifies the original signed L2 user transaction by its
  zero-based index in the terminal Sync block and its canonical 32-byte
  transaction hash. When the preceding synthetic load transaction reverted,
  the failure still identifies the paired user transaction; rebuilding the
  Sync block regenerates or removes both halves together.
- `InboundFailure` identifies the claimed effect by its zero-based index in
  `PostBatch.entries` and the 32-byte keccak hash of that entry's canonical ABI
  encoding. The original signed L1 transaction is not present in the proof
  request, so the Composer MUST resolve it through the request-local
  entry-to-held-transaction mapping retained during composition.
- `InboundReadFailure` identifies an L1-to-L2 read by its zero-based index in
  `PostBatch.staticEntries` and the 32-byte keccak hash of that static entry's
  canonical ABI encoding. The Composer resolves it as it does an
  `InboundFailure`.

The signer MUST attach an outbound detail only when validated terminal-block
execution safely identifies the original user transaction: a reverted
canonical synthetic load/user pair, or a positioned outbound observation
failure attributable to the user transaction. It MUST attach an inbound detail
only for a positioned inbound delivery transaction that reverted, and an
inbound-read detail only for a read whose replay (§11.1) failed or returned
other data than its entry claims. Structural,
ordering, envelope, claim-only, missing-candidate, extra-observation, DA, and
state-chain failures MUST remain non-actionable even when their diagnostic
contains an index. A mismatch between a claimed entry's call hash and an
execution observation is claim-only in both directions and MUST remain
non-actionable.

Before changing pool state, the Composer MUST verify both fields against the
exact rejected request: index and transaction hash for outbound, or index and
canonical entry hash for inbound and inbound reads. Empty, malformed, unknown, wrong-width, or
mismatched details MUST be handled as an ordinary non-actionable rejection.
The Composer MUST NOT retry an unchanged request after an actionable failure.
It MAY remove the resolved held transaction and its same-sender,
same-direction nonce suffix, then rebuild and submit a smaller batch within the
remaining slot budget. This recovery does not authorize bisection or eviction
for failures that carry no valid typed detail.

The index-and-hash checks bind an actionable detail to the rejected request;
they do not independently prove that the reported execution failure occurred.
The Composer therefore trusts its configured prover not to falsely attribute a
failure. A buggy or compromised prover can cause valid held transactions and
their nonce suffixes to be evicted, requiring users to resubmit. Authenticating
the Composer-prover transport prevents response injection but does not remove
this configured-prover trust.

## 15. Conformance and change control

Changes to the ABI, selectors, call-hash formulas, rolling-hash formulas,
public-input formula, system-transaction bytes, checkpoint semantics, or
supported profile are security-sensitive.

A compatible implementation MUST test at least:

- every stream ordering, identity, and quota boundary;
- strict backend-configuration parsing and secret redaction;
- exact RLP identity/hash binding and backend-output association;
- checkpoint selection, returned positions, and roots;
- canonical PostBatch decoding and every profile pin;
- state-chain endpoints, continuity, effect count/order/kind, and checkpoints;
- inbound outer/inner equality, call hash, rolling hash, value, and canonical
  calldata;
- outbound event provenance, canonical encoding, zero-`callGas` hash, L1
  rolling hash, ordering, source, and value;
- exact DA projection, sidecars, and mixed Sync-block reconstruction;
- actionable outbound/inbound failure attribution, reference validation, and
  non-actionable fallback;
- public-input vectors against the pinned Solidity formula; and
- raw-digest ECDSA recovery, low-`s`, and `v` encoding.

Each enabled execution backend MUST also test its trust boundary. The stateless
backend MUST cover strict chain-document and witness-backed replay behavior. The
stateful backend MUST cover safe-anchor admission, exact-parent binding,
engine import and receipt reuse, checkpoint replay, competing retained branches,
reconciliation deadlines, and L1 reorganization during shared-session use.

The root Kurtosis gate MUST also observe at least one successful signer
attestation and one node-side acceptance of a remote attestation while running
the inbound, outbound, and mixed settlement modes. A wave-only success is not
sufficient end-to-end proof evidence.

The current captured `fresh-chain-inbound-2175` PostBatch uses a legacy selector
and is a rejection regression, not a positive current-protocol fixture. The
captured `nonzero-outbound-630` receipts use the former five-field outbound
event and likewise test rejection by the current six-field decoder. The
`stateless-block-13` and `stateless-checkpoint-2175` fixtures validate execution
and checkpoint behavior only; they do not by themselves establish a positive
current-protocol settlement attestation.

Updating either pinned external revision MUST include:

1. review of its source diff and security invariants;
2. updates to the shared Rust ABI/hash mirrors;
3. independent vectors or contract differential tests;
4. signer unit, integration, clippy, documentation, and end-to-end tests; and
5. an explicit review of this document's attestation and non-claim boundaries.

## Annex A. Current ABI surface

Field order and integer widths are part of the ABI.

```solidity
struct RollupUpdate {
    uint64 rollupId;
    int192 etherDelta;
    bytes32 currentRoot;
    bytes32 newRoot;
}

struct ExpectedRootPerRollup {
    uint64 rollupId;
    bytes32 root;
}

struct L2ToL1Call {
    uint16 revertNextNCalls;
    bool isStatic;
    uint64 gas;
    address sourceAddress;
    uint64 sourceRollupId;
    address targetAddress;
    uint256 value;
    bytes data;
}

struct ExpectedL1ToL2Call {
    bytes32 expectedL1toL2Hash;
    L2ToL1Call[] l2ToL1Calls;
    bytes32 revertedOrStaticRollingHash;
    bool success;
    bytes returnData;
}

struct ExecutionEntry {
    RollupUpdate[] rollupUpdates;
    bytes32 proxyEntryHash;
    L2ToL1Call[] l2ToL1Calls;
    ExpectedL1ToL2Call[] expectedL1ToL2Calls;
    bytes32 rollingHash;
    uint64 destinationRollupId;
    bool success;
    bytes returnData;
}

struct StaticExecutionEntry {
    ExpectedRootPerRollup[] expectedRoots;
    bytes32 proxyEntryHash;
    L2ToL1Call[] l2ToL1Calls;
    bytes32 rollingHash;
    uint64 destinationRollupId;
    bool success;
    bytes returnData;
}

struct RollupIdWithProofSystems {
    uint64 rollupId;
    uint64[] proofSystemIndexes;
}

struct ProofSystemBatchPerVerificationEntries {
    ExpectedRootPerRollup[] expectedRootPerRollup;
    ExecutionEntry[] entries;
    StaticExecutionEntry[] staticEntries;
    uint256 immediateEntryCount;
    uint256 immediateStaticEntryCount;
    address[] proofSystems;
    RollupIdWithProofSystems[] rollupIdsWithProofSystems;
    uint256[] blobIndices;
    bytes callData;
    bytes[] proofs;
    uint64 blockNumber;
    bool bindMsgSenderInPublicInput;
}
```

The L2 inbound envelope uses the separate L2 ABI family:

```solidity
struct CrossChainCall {
    uint16 revertNextNCalls;
    bool isStatic;
    uint64 gas;
    address sourceAddress;
    uint64 sourceRollupId;
    address targetAddress;
    uint256 value;
    bytes data;
}

struct ExpectedOutgoingCrossChainCall {
    bytes32 expectedOutgoingHash;
    CrossChainCall[] incomingCalls;
    bytes32 revertedOrStaticRollingHash;
    bool success;
    bytes returnData;
}

struct L2ExecutionEntry {
    bytes32 proxyEntryHash;
    CrossChainCall[] incomingCalls;
    ExpectedOutgoingCrossChainCall[] expectedOutgoingCalls;
    bytes32 rollingHash;
    bool success;
    bytes returnData;
}

struct L2StaticExecutionEntry {
    uint256 expectedEntryIndex;
    bytes32 proxyEntryHash;
    CrossChainCall[] incomingCalls;
    bytes32 rollingHash;
    bool success;
    bytes returnData;
}

function loadExecutionTable(
    L2ExecutionEntry[] _entries,
    L2StaticExecutionEntry[] _staticEntries
) payable;

function executeIncomingCrossChainCall(
    L2ExecutionEntry[] _entries,
    L2StaticExecutionEntry[] _staticEntries
) payable returns (bytes);

event CrossChainCallExecuted(
    bytes32 indexed crossChainCallHash,
    address indexed proxy,
    address sourceAddress,
    bytes callData,
    uint256 value,
    uint64 callGas
);
```

Current selector locks are:

| Function | Selector |
| --- | --- |
| `postAndVerifyBatch` | `0xe4a480e4` |
| `executeL2Txs` | `0xdc6d11fa` |
| `staticCrossChainCall` | `0x31344ade` |
| `loadExecutionTable` | `0xbf2eebd3` |
| `executeIncomingCrossChainCall` | `0xc3fb5f3d` |

## Annex B. Hash formulas used by the supported profile

Let `H = keccak256`. `abi.encode` below is standard Solidity ABI encoding;
`packed` means the exact byte concatenation shown.

### B.1 Cross-chain call hash

```text
H(abi.encode(
    bool isStatic,
    address sourceAddress,
    uint64 sourceRollupId,
    address targetAddress,
    uint64 targetRollupId,
    uint256 value,
    uint64 callGas,
    bytes data
))
```

All supported L1, inbound, and static paths use `callGas == 0`.

### B.2 Mutable L2 outbound event hash

```text
H(abi.encode(
    false,
    address sourceAddress,
    uint64 sourceRollupId,
    address targetAddress,
    uint64 targetRollupId,
    uint256 value,
    uint64 callGas,
    bytes data
))
```

This is B.1 with `isStatic == false` and the `callGas` observed in the event.
The supported deployment requires `callGas == 0`, so the event hash is also
the identity folded into the corresponding L1 entry rolling hash.

### B.3 Entry rolling hashes

For L1:

```text
states[0]   = bytes32(0)
states[i+1] = H(states[i] || uint64_be(update[i].rollupId)
                          || update[i].currentRoot)
l1_seed     = H(states[n] || proxyEntryHash)
```

For L2:

```text
l2_seed = H(bytes32(0) || proxyEntryHash)
```

Supported event folds are:

```text
CALL_BEGIN(prev, callHash) = H(prev || 0x01 || callHash)
CALL_END(prev, success, returnData)
                           = H(prev || 0x02 || bool_byte(success)
                                    || raw_return_data)
```

`uint64_be` is exactly eight big-endian bytes, and the success flag is exactly
one byte (`0x00` or `0x01`).

## Annex C. Source anchors

The principal sources for this specification are:

- `eez-prover-stateless/src/config.rs` (provers), `src/service.rs`, and
  `src/service/` for configuration, request lifetime, deadlines, and error
  mapping;
- `src/service/sessions.rs` and `../eez-control-rpc/proto/prove.proto` for wire admission;
- `src/validate.rs`, `src/validate/support.rs`, and provers'
  `eez-prover-stateless/src/backend.rs` and
  `eez-prover-stateless/src/backend/chain_config.rs` for replay evidence;
- `../eez-prover-stateful/src/config.rs`,
  `../eez-prover-stateful/src/backend.rs`, and `../eez-follower/src/lib.rs` for the
  follower-hosted stateful profile;
- `src/settlement/` for canonical decoding, profile, state, effect, inbound,
  outbound, DA, and system-transaction gates;
- `src/attest.rs` and `../eez-protocol/src/signer.rs` for attestation;
- `../eez-protocol/src/abi.rs`, `action.rs`, `rolling_hash.rs`,
  `public_inputs.rs`, and `system_tx.rs` for shared protocol mirrors; and
- `../../eez-core-protocol/src/interfaces/IEEZ.sol`, `EEZ.sol`,
  `src/interfaces/IEEZL2.sol`, `src/L2/EEZL2.sol`, and
  `src/rollupContract/Rollup.sol` for pinned protocol behavior; and
- `../../contracts/src/ECDSAProofSystem.sol` for the deployed ECDSA verifier.
