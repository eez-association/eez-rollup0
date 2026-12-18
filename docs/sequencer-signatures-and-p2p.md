# Sequencer signatures and P2P in eez-node

How eez-node implements [`sequencer-p2p-spec.md`](sequencer-p2p-spec.md): its
configuration, how the parts are wired, and the design decisions behind it.
The protocol itself (messages, validation, gossip, discovery, fork choice and
joining) is defined only in the spec.

## Why the signature is not in the header

L1 commits L2 block hashes, so any header bytes become part of the
commitment. Every Sync block claims 1+N candidate hashes
(`eez-composer/src/local/build.rs`), any of which can settle. A signature in
the header would have to be produced for every candidate and shipped in the
DA. No header field can hold it anyway:

- `requests_hash` must equal the empty-requests hash. Our executor emits no
  requests, and reth checks this after execution.
- `extra_data` is capped at 32 bytes in three places: alloy's payload
  conversion, reth consensus and our codec.
- `mix_hash`, `nonce` and `parent_beacon_block_root` are execution inputs or
  forced to zero.

So the signature travels next to the block and signs its hash.

## Configuration

| Variable | Binary | Effect |
|---|---|---|
| `EEZ_SEQUENCER_KEY` | eez-node (composer) | signs heads; unset: the composer logs a WARN and doesn't sign |
| `EEZ_SEQUENCER_ADDRESS` | eez-follower | the authorized signer; turns on the head follower |
| `EEZ_P2P_LISTEN` | both | overlay TCP multiaddr with a fixed port; joins the overlay |
| `EEZ_P2P_PEERS` | both | static overlay peers, comma-separated, each ending in `/p2p/<id>`, IP only |
| `EEZ_SYNC_L1_ONLY` | both | `1` or `true`: derive history from L1 instead of peers |

Startup rules:
- A composer with `EEZ_P2P_LISTEN` and no `EEZ_SEQUENCER_KEY` refuses to
  start.
- On a follower, `EEZ_SEQUENCER_ADDRESS` and `EEZ_P2P_LISTEN` each require the
  other. With neither, the follower follows L1 only.
- The `eez-prover-stateful` executable (in the provers repo) moves the unsafe head
  itself, so it requires a follower without `EEZ_SEQUENCER_ADDRESS`.
- `EEZ_SYNC_L1_ONLY` accepts `1`, `true`, `0`, `false` or empty; anything else
  is a startup error.

`node_cli` (`eez-node-common/src/lib.rs`) adds flags to every L2 node:
- `--debug.startup-sync-state-idle`: makes reth's sync state exact, so boot can
  wait for an idle engine.
- It refuses to start with discovery on and no `--bootnodes`. Otherwise reth
  would dial Ethereum mainnet's bootnodes for a custom chain.

L2 nodes gossip pure L2 transactions to their devp2p peers unless the operator
passes `--disable-tx-gossip`. A transaction is cross-chain when it is sent to a
composer's fronts, the only way into its held pool; a call to a cross-chain
proxy sent to a plain L2 RPC enters as a plain transaction. An L2 pool turns
away a transaction its node's held pool holds or its node has refused.

## Composer

- **One funnel.** The BlockCommitter actor is the only writer of the canonical
  head. Every head change goes through `set_head`
  (`eez-driver/src/block_committer.rs`), which publishes the header on a
  `tokio::sync::watch`. The actor never blocks on readers, and any new
  head-changing path is signed automatically.
- **The signer** (`eez-node/src/head_signer.rs`):
  - reads the watch;
  - loads the block, waiting up to 1 s for it to become readable;
  - signs the head with the next counter and stores the envelope in a second
    watch.

  A head replaced before its block is readable is skipped, and so is every
  intermediate head the signer never read. Some heads also stay unsigned
  until the head changes again: a head whose block stays unreadable for 1 s,
  or whose read or signing fails, is logged and not retried. That falls short
  of the spec's "sign every change".
- **The overlay** publishes from that store. The signer starts only after boot
  ([Boot](#boot)), so a syncing composer never signs stale heads under its new
  epoch.

## Follower

- **The overlay** validates each message and reports the verdict to gossipsub
  before forwarding. Accepted heads reach the follower through a bounded
  channel with `try_send`. When the channel is full, the head is dropped with a
  WARN and not retried. The overlay has already recorded the head, so it
  ignores later copies. The follower catches up on the next newer head.
  Rejects are summarised in one WARN per 5 s dial tick
  (`eez.p2p.message.rejects`).
- **The head follower** (`eez-follower/src/unsafe_head.rs`) runs the spec's
  fork choice:
  - It retries the target every L2 block time and on every accepted head.
  - It fetches missing blocks from devp2p peers through reth's `FetchClient`:
    - headers backward from the hash, then bodies, up to 64 per request;
    - each request is time-boxed to 2 s, because reth queues requests forever
      without peers.
  - It imports under `begin_reconcile`, so imports never interleave with a
    Deriver batch:
    - new blocks through `commit_derived`;
    - a known head through `reorg_to`.
  - It holds while the Deriver's batch index is ahead of safe, so it never
    rewrites heights L1 has settled. The hold is checked both before fetching
    and under the lock.
- **Why descent from safe is checked here:** reth only requires safe to be
  known, so it would canonicalize a head whose ancestry conflicts with safe.

## Boot

Peers mode follows the spec's joining procedure. Code is in
`eez-node-common/src/boot.rs`.

- **Wait for an idle engine.** A node killed mid-backfill restarts with reth
  resuming it, and reth answers SYNCING to every FCU until it finishes. Boot
  sends nothing until reth is idle, and spawns the committer only after:
  a head read earlier is stale.
- **Peers mode (default):**
  1. Read `F` and `H_F`.
  2. If `H_F` is local, seed there.
  3. Otherwise:
     - rewind to the node's own finalized block `f`;
     - repeat `sync_to(H_F)` (FCU head = safe = finalized = `H_F`) every 2 s,
       re-reading `F` each time;
     - after VALID, `adopt_synced` points the committer's mirrors at `H_F`;
     - check that `f`'s parent is still canonical.

     reth backfills with its pipeline when the gap is over 32 blocks, and
     downloads the range otherwise.
  4. Seed the Deriver with one synthetic index record at `F`. Every post at or
     before `F` reads as processed. The record is a floor: an L1 reorg below
     it is fatal, never an L2 rewind.
  5. Reconcile `F` to L1 head from L1.

  Peers mode neither reads nor writes the boot checkpoint.
- **L1-only mode:** seeds as peers mode does where it can, and never syncs
  from peers. The choice is `choose_l1_only_seed` in `eez-deriver`.
  1. If a boot checkpoint names an L1 block, wait up to a minute for L1's head
     to reach it, so an L1 restarting with the node is not read behind the
     node's own history.
  2. Read `F` and `H_F`, before the scan. If L1 knows the rollup neither at
     `F` (or has no `F`) nor at its head while the local chain has history,
     boot retries while L1 reports syncing or its head is below the
     checkpoint's block; otherwise it fails: the rollup id or registry is
     wrong, or the datadir belongs to another deployment or a reset L1.
  3. If `H_F` is local (block 0 when the rollup is not registered at `F`), seed
     there as in peers mode, with safe and finalized at `H_F`.
  4. Else, for a node behind finality, seed at the boot checkpoint once L1 has
     finalized it. Safe moves to its block; finalized stays at reth's own,
     capped below that block, which a later post can still resume. Finalized
     can step back here; the boot raises it to `H_F` after the scan.
  5. Else scan from the deploy block.

  The scan then passes `F`: the local chain must hold `H_F`, and finalized
  rises to it.

  A seed is a floor, as in peers mode. Boot fails with "L1 history incomplete"
  when L1 no longer serves a block it needs.
- **Composers then drop their unsettled tail** (`drop_unsettled_tail`):
  - The composer moves back to L1 safe before the sequencer starts, in the two
    steps of `Deriver::drop_above`: it commits the empty child of L1 safe while
    the tail is canonical, a reth reorg, then unwinds that empty block.
  - The dropped blocks' transactions are logged by hash. The reorg returns
    their pure L2 transactions to the pool, which mines them again, and refuses
    their cross-chain ones: the held pool doesn't survive a restart, so users
    resubmit those. A composer process following an `eez-sequencer` that still
    holds the dropped blocks leaves them by a reorg onto the new chain too, so
    its reth returns their pure L2 transactions to its pool.
  - A postBatch in flight from before the restart may still land. The Deriver
    then replays L1's version.
- **Then the gate opens**, in this order:
  - the Deriver loop, then the stateful prover;
  - followers: the overlay, then the head follower;
  - composers: the overlay, the head signer, then the sequencer;
  - the L1 watcher, from `F`.

## Deployment

- Every node that may need history has devp2p peers: `--trusted-peers` with
  the composer's enode, or `--bootnodes` with discovery on.
- History nodes keep full block history, so not `--minimal`. A network needs
  at least two independent ones; on a small network the composer is often
  the only one.
- The genesis composer, and the stateful prover (its only peer is the
  composer), run with `EEZ_SYNC_L1_ONLY=1`.

## Known limits

- **A resume of `H_F`'s block that lands after `F` stops a booting node**
  (`FinalizedResume` when boot seeds at `H_F`, in either mode; after an L1-only
  scan from a checkpoint or the deploy block, the check that the local chain
  holds `H_F`). An L1-only boot from a checkpoint keeps finalized below the
  checkpoint's block, so a resume of that block at or before `F` does not stop
  it; one after `F` replaces `H_F` itself and does.
  Finalizing `H_F`'s parent instead would close it; that waits on what
  `finalized` must mean for bridges.
- **Blob DA**, when it comes, needs a beacon endpoint for the window.
- **Old history's DA isn't re-checked:** v0 trusts L1 settlements.

## Decisions

**Owner:**
- v0 trusts L1 settlements unconditionally.
- Signatures exist only on the overlay, never in the DA.
- Ordering is by an ephemeral version, not a persisted counter.
- Several composers may sign with one shared key. A follower follows one of
  them, and L1 still decides settled blocks.
- Overlay discovery runs through reth's discv5, and discovery is on.
- Heads come only from gossip, and blocks only from peers; there is no
  sequencer RPC.
- History comes from peers by default. L1-only derivation runs only with
  `EEZ_SYNC_L1_ONLY`, and a node without peers waits.
- Long-range sync uses reth's own sync, triggered by an FCU. Every boot takes
  one path, anchored at L1-finalized.
- A restarted composer drops its unsettled tail. Persisting the held pool is a
  separate effort.
- Sequencer promote and demote are manual, in a later change.
- Other clients run their own followers on the overlay and sync over devp2p.
  They don't sit behind an eez-node.

**Implementation:**
- EIP-712 for the message, so a KMS signer, Solidity or a multisig can work
  with it.
- The 10 s future bound.
- `watch` channels for heads and signed heads, so the committer never blocks.
- Fork-choice candidates must descend from safe, so failover between
  composers follows L1 facts, not timers.
- Anonymous gossipsub, with the sequencer signature as the only
  authentication; Reject without peer penalties until peer scoring lands.
  Anonymous mode doesn't reject `key`, so a data transform (`NoKey`) does,
  before gossipsub marks the message id seen.
- Ethereum consensus's message id, so other clients can reuse their code and
  a re-compressed copy is a duplicate. rust-libp2p computes the id before its
  duplicate check, so every received copy is decompressed for its id, and the
  first one again for validation.
- The reth node key is the overlay identity.
- The unsafe tail uses the follower's own fetcher, not reth's sync. reth
  checks safe only after it canonicalizes a synced head.
- "Wrong chain" means the parent of the node's own finalized block is gone
  after the sync. A replaced block at `H_F`'s height is a normal restart.
