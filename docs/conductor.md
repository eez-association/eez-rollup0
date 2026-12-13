# Trusted sequencer high availability

Set `EEZ_CONDUCTOR_CONFIG=/absolute/path/member.json` on each
`eez-sequencer` replica. This binary alone links OpenRaft. Without that
variable it runs with local production. Both the combined and remote
`eez-composer` roles reject it, including an empty value. Build the node
binaries with `cargo build --locked -p eez-node -p eez-sequencer --bins`.

Run at least three trusted sequencers with separate L2 and conductor databases,
ports and prover access. Use a shared L1, genesis, registry, rollup ID, sequencer
signing key, poster account and timing. Run composers separately and point
`EEZ_SEQUENCER_URL` at an endpoint routing to the ready sequencer. See
[the composer link](composer-sequencer-link.md) for the division of work.
L1 remains authoritative for settlement. A majority of voters must be reachable.

## Configuration

Example for member 1

```json
{
  "id": 1,
  "cluster": "rollup0-production",
  "listen": "10.0.0.11:9546",
  "peers": {
    "1": "http://10.0.0.11:9546",
    "2": "http://10.0.0.12:9546",
    "3": "http://10.0.0.13:9546"
  },
  "storage": "/var/lib/eez/conductor/member-1.redb",
  "token": "replace-with-a-random-shared-secret-of-at-least-32-bytes",
  "bootstrap": true,
  "heartbeat_ms": 300,
  "election_min_ms": 1500,
  "election_max_ms": 3000,
  "rpc_timeout_ms": 2000,
  "health_timeout_ms": 10000
}
```

The heartbeat and election timeouts are sized for members on different continents.
`heartbeat_ms` must exceed the RTT from any leader to its nearest quorum (with five
members, its second-nearest peer): OpenRaft bounds each heartbeat ack by it, and the
quorum reads that gate readiness need those acks. Keep the election
timeout at 5-10x the heartbeat.
`rpc_timeout_ms` also bounds each replicated entry and snapshot transfer; at the 2 s
default a near-cap entry (~15 MiB) fails outright below roughly 60 Mbps, so leave headroom.

Change `id`, `listen`, and `storage` for each member. Keep the peer map identical;
set `bootstrap: false` on members 2 and 3. Bootstrap exactly one member of a new
cluster. Restart with the same member ID and persistent storage; never bootstrap
a replacement cluster over existing replicas or copy one member's database to
another ID. This version supports a fixed membership of at least three;
online membership changes are not exposed. A majority must remain reachable:
six voters require four for quorum and tolerate two failures. Odd memberships
use one fewer replica for the same failure tolerance.

Use private networking, restrict access to trusted members/operators, and protect
the configuration file and database. HTTP bearer authentication is provided;
terminate TLS at a trusted proxy or use an encrypted private network for traffic
between hosts. The listener itself serves HTTP. HTTPS peer URLs support a TLS
proxy. These credentials authorize operational RPCs and are not a Byzantine
security boundary.

The node appends the chain ID, registry, rollup ID, and genesis hash to `cluster`.
The resulting identity is also bound to the database. Peer requests require both
`Authorization: Bearer <token>` and `x-eez-cluster: <effective identity>`.
The identity format is
`<cluster>:<chain ID>:<registry address>:<rollup ID>:<genesis hash>`.

The same authenticated listener serves the following endpoints.

| Endpoint | Behavior |
| --- | --- |
| `GET /ready` | 200 only for an activated leader that can confirm quorum; otherwise 503 |
| `GET /status` | Raft metrics, readiness, and the committed application state |
| `POST /admin/transfer/<member ID>` | Pause this producer and request leadership transfer |

Route compose.v1 to the member passing `/ready`. A standby ends subscriptions,
rejects new ones with a retryable response and discards old tickets and answers.
The client opens a fresh HTTP/2 connection on retry so a TCP proxy can select
the new leader. Use the same backend for the subscription, answers, acknowledgments
and block requests. Transaction admission and the transaction bodies stay with
the composers. Ordinary Reth RPC reads remain available on replicas.

## Commit and takeover behavior

1. A member joins Raft only after its initial engine/L1 catch-up, so a booting
   replica cannot displace a working leader. The candidate confirms quorum,
   restores the optimistic batch ledger and pool refusal windows, imports
   committed payloads and checks L1 ancestry. Activation checks the revision and
   commits a monotonically increasing signed-head epoch.
2. Each production operation captures `(term, member ID)` before starting.
   The block committer first requires engine validation, then commits the complete
   execution payload and header through Raft before canonicalizing the block.
   During a Sync burst the leader may adopt up to 16 ancestors locally before
   the next write carries them together. Local RPC can serve them as `latest`,
   the prover can receive witnesses and remote composers can follow provisional
   parents. Public gossip and L1 submission wait for commitment. A shortened
   burst flushes its last adopted head. Catch-up flushes its Live tail before a
   historical chunk can settle it. After uncertain writes, recovery uses the
   committed branch. A replicated sequencer also withholds a Live tick less
   than half an L2 interval before the armed trigger to leave time for Sync.
   A head update also includes any missing parents adopted locally by the Deriver.
   The state machine checks a contiguous path to the L1-settled L2 base before
   accepting the head or its delivery. This also covers a produced child racing
   the controller's publication of a reorg replacement. The state machine rejects
   commands belonging to another term or member.
3. Sync composition commits the exact signed L1 bundle, fixed target, recovery
   checkpoint, and proposed Sync payload atomically before starting submission.
   The sender waits for the Sync block to commit before sending its bundle.
   A successor imports the committed payload before resuming those same bytes,
   without re-signing or re-proving.
   Completed observer verdicts and removal of their delivery records commit
   together. Work whose proof was still being generated must be retried.
   Failure anywhere after staging but before delivery authorization pauses
   production until the committed checkpoint is restored, including failure to
   resolve an exact target. A fallback block cannot preserve an orphaned batch.
4. The signer checks leadership locally and publishes only the hash already
   committed through Raft. It does not issue a quorum read per head or tick.
   During a local rewind, a remote composer may need the parent before the
   journal catches up. That signature uses the separate `EEZ Composer Head`
   EIP-712 domain. Public followers reject it. The two signatures share a counter
   that survives a same-term pause. A different term advances the epoch.
5. Standbys import committed payloads through the existing block committer.
   They produce no new blocks or signed heads. A health watchdog quarantines a
   stalled producer, disabling its elections and leader heartbeats so the other
   voters can elect a replacement. It keeps voting and importing committed state,
   but cannot accept leadership, including explicit transfers, while quarantined.
   Successful application/L1 reconciliation after a health-timeout cooldown
   restores election eligibility. Production still requires term activation;
   elapsed time alone never clears quarantine.
   `/status` exposes this as `quarantined`. Losing quorum prevents new authorizations.
   Already-authorized bundles may finish delivery after demotion.

Heads are indexed by hash and may move backward or change at the same height.
The L1 Deriver remains authoritative: replay cannot replace an L1-settled block,
and a committed branch whose recorded settlement origin was reorged is discarded
in favor of the local L1-confirmed head. Missing L1 evidence prevents promotion.
Existing optimistic recovery handles the retained transaction obligations.

Raft logs, votes, applied state, and snapshots use redb transactions. An RPC/write
acknowledgment follows durable storage. Snapshots are generated every 128 entries;
finalized payload history is pruned as L1 finality advances. This first version
uses bounded JSON records: proposals and application state are limited to 16 MiB,
and HTTP bodies to 64 MiB. Exceeding the state limit fails closed. These limits
and the full-state checkpoint cost must be sized and load-tested before using
this implementation for a busy chain.

## L1 submission requirement

HA requires a relay that actually enforces exact block/timestamp targets and
bundle semantics. The HA submission path never falls back to the public mempool,
never changes an authorized bundle's target, and only observes an expired target.
If the tip read is slow or fails, it sends anyway and relies on the relay to refuse a passed target.
The embedded `Testing` chain's bundle shim ignores targets and forwards into a
mempool, so HA startup rejects that mode. Local chain-level testing needs a shared
devnet L1 and a target-enforcing builder.

For a 12-second devnet using rbuilder's sample true-value bidder, set
`slot_delta_to_start_bidding_ms = -12000` in the global builder TOML configuration.
Its default eight-second bidding window ignores candidates received earlier,
without revisiting them when the window opens. Catch-up bundles can produce
their candidate as soon as the parent arrives, so the bidding window must cover
the full L1 slot for those bundles to be submitted.

## Validation and current scope

Run coordinator tests with local loopback networking enabled.

```sh
CARGO_INCREMENTAL=0 cargo test --locked -p eez-conductor --lib -- --nocapture
```

These run OpenRaft's storage conformance suite and launch real OS processes with
HTTP peer RPCs and temporary redb databases. They cover leader death, snapshot
installation after log compaction, restart, prepared-data survival, rewinds,
quorum loss, and a suspended former leader resuming after takeover. Test children
are killed/reaped and their temporary databases removed, including on failure.
Driver tests use a mock engine to check validation and authorization order,
bounded burst writes and early termination. A loopback RPC test pins one
connection to a standby and redirects the next to the leader. A signer test
uses three voters and a mock block provider.
HTTP relay tests check that HA never uses the mempool fallback or resubmits an
expired target.

Election settings are not an end-to-end recovery guarantee. Takeover also needs
application replay, L1 reconciliation, prover availability, RPC routing, and time
before the builder's inclusion deadline. No every-L1-block or zero-downtime claim
is established by coordinator tests. Complete L1/devnet failure injection and
load testing are still required before production rollout.

Ordinary Reth mempool transactions are not quorum-persisted on admission by this
integration; their normal gossip/rebroadcast behavior remains. Partial proof jobs
are not migrated. All replicas must retain enough L2 state to replay the unsafe
tail and regenerate witnesses. This is an operational HA layer for trusted
replicas, not decentralized sequencing.

Standbys merge their own L1-driven refusal windows with the committed windows.
Composer sessions, candidate queues and held bodies are outside this log.
Changing leader can reset a composer session. A body already released by its
composer cannot be reconstructed from a ledger entry on the successor.
An admission response gives no quorum durability guarantee.

The database records its storage format (currently `v4`) with the cluster identity,
and a member refuses a database written in another format. All voters must run the
same build; rolling upgrades from earlier draft formats are unsupported.


Format `v4` embeds valid JSON payloads directly and keeps base64 for
other byte strings. Old readers may fail on the embedded representation.
Do not reuse a v3 database. Begin with a coordinated cutover and fresh storage
after outstanding work has settled. Peer requests above 1 KiB use zstd.
The receiver limits inflated bodies to 64 MiB.
