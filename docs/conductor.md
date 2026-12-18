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
`rpc_timeout_ms` also bounds each replicated entry and each snapshot piece; at the
2 s default an entry near the 16 MiB limit (~15 MiB) fails outright below roughly
60 Mbps, so leave headroom.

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
the new leader. Use the same backend for the subscription, answers and block
requests. Transaction admission and the transaction bodies stay with
the composers. Ordinary Reth RPC reads remain available on replicas.

## Commit and takeover behavior

1. A member joins Raft only after its initial engine/L1 catch-up, so a booting
   replica cannot displace a working leader. The candidate confirms quorum,
   restores the optimistic batch ledger and pool refusal windows, imports
   committed payloads and checks L1 ancestry. Activation checks the revision and
   commits the signed-head epoch: the wall clock in milliseconds at the
   cluster's first activation, and the previous epoch plus 1 at every later
   one, so a member whose clock runs ahead cannot push the epoch ahead of the
   others' clocks. A cluster that starts after another sequencer has signed
   heads for the rollup, such as a single sequencer that ran in between, starts
   on empty conductor storage, so that its first activation takes the clock. On
   storage that keeps an older epoch, its epoch stays below the other
   sequencer's, and followers keep that sequencer's last head until L1's safe
   block passes it.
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
   The state machine accepts a head, or a delivery that carries blocks, only
   under the descent rule (see "The log"), and rejects commands belonging to
   another term or member.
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
The L1 Deriver remains authoritative: replay never replaces a block the
member's own L1 view confirms, and a committed branch whose base L1 reorged is
discarded in favor of the local L1-confirmed head (see "Restore" in "The log").
Missing L1 evidence prevents promotion.
Existing optimistic recovery handles the retained transaction obligations.

## The log

The log's **base** is the L1-confirmed L2 block (the highest L2 block L1 has
confirmed, as the leader reads it), together with the latest post that
confirmed it: the L1 block holding the post and its log index there. A post
that resumes a batch confirms the same height again, after the Deriver rebuilt
the block there from what L1 applied, so the base then names that later post
and the rebuilt block. Every head write (a head, or a delivery that carries
blocks) names the base the leader read. The leader reads the L1-confirmed L2
number and that post in one read (`L1CanonicalHead::confirmed`), under the
reconcile lock, then the L2 header at that number; its Deriver indexes a post
only after committing the post's blocks under the same lock, so the header is
the block that post confirmed. Until a post confirms any L2 block, the leader
names the L2 genesis block as the base, at L1 block 0 with a zero hash and log
index 0. A base at L2 block 0 needs
no L1 check: the rollup's registration names the genesis block. A head write
carries the blocks between its base and the head that the log does not hold:
when the base moved down, as after an L1 reorg, they include the blocks the log
deleted.

Applying a head write checks the descent rule (below), stores the write's base
and deletes the stored blocks at or below the base's L2 number, except the
committed head. So the base moves inside the head write. The state machine
does not check that the committed head descends from the new base: a walk that
reaches the committed head ends there. The leader takes its write's base and blocks from
its own canonical chain under the reconcile lock (`Journal::branch`), so a
committed head its walk reaches lies on the same chain as that base.

**The descent rule.** Walking parents from the proposed head, through the
write's own blocks and then the stored ones, must reach the committed head
above the base's height, or the write's base; a walk that arrives at the base's
height on another block fails. A base moves to a lower L2 number only on
another L1 block than the stored base's, which means L1 reorged. Later posts in
the same L1 block can move it forward, and only a later post there, one that
resumed the batch at the base's height, can name another block at that height:
the rule compares the two posts' log indexes. The state machine refuses any other head
write with
"head descends from neither the committed head nor its L1-confirmed base". The
leader runs the same check before it proposes, so it names the refusal
locally, and pauses on it as on any refused write. The rule accepts a fork above the base on
purpose, since every known fork comes from L1 or from the batch ledger: a
failed batch's empty sibling, the Deriver's rebuild after a partial
settlement, and a demotion of the head to the safe block when L1 moved safe
off the head's chain. A leader whose L1 view is behind the stored base cannot
write: it waits, and if that lasts past `health_timeout_ms` the watchdog
quarantines it and another member leads.

**Restore.** On each pass, a standby, and a candidate before it activates,
compares the base with its own L1 view, reading the canonical L1 hash at the
base's L1 block:

| Its own L1 view | What it does |
| --- | --- |
| has no block at the base's L1 height yet, or holds the base's L1 block but has not indexed the post there (its own L1-confirmed block is below the base, or is another block at the base's height confirmed by an earlier post) | waits: its L1 view is behind |
| holds the base's L1 block and has indexed the post there, or holds the base's block as its own L1-confirmed block, whichever post confirmed it | replays the committed blocks above its own L1-confirmed block or the base, whichever is higher (blocks at or below its own L1-confirmed block are its own L1-derived ones); it moves to the committed head when that head descends from its own L1-confirmed block, and otherwise to its own L1-confirmed block |
| holds another L1 block at that height | retreats to its own L1-confirmed block: L1 reorged the base, whether or not its Deriver has reached that height |

A member that cannot read L1 waits, logs why, and cannot activate. A member
that waits because its L1 view is behind logs it at most once every 10 seconds,
and cannot activate either.

**Storage.** Raft logs, votes, applied state, and snapshots use redb
transactions. An RPC/write acknowledgment follows durable storage. Each stored
block is a row of a `blocks` table, keyed by its hash. One small record holds
the session, epoch, revision, committed head, base, checkpoint, deliveries,
last applied log ID and membership. A log entry is applied in one write
transaction: its added rows, its deleted rows and the small record. The state
in memory holds no blocks, and `/status` sends none.

**Snapshots** are taken every 128 entries. A member builds one by streaming the
small record and the rows into a file in its storage directory, and sends it
to a peer in pieces of 4 MiB (`POST /rpc/snapshot-piece`, with the snapshot's
ID, the piece's offset and whether it is the last). Each piece gets its own
`rpc_timeout_ms`. The receiver appends the pieces to a temporary file and, at
the last one, installs the snapshot, replacing all its rows in one
transaction. A member builds no snapshot larger than a peer receives (4 GiB):
while its rows make a larger one, it skips each build the policy starts, every
128 entries, with a WARN (`eez.conductor.snapshot.deferred`), and compacts no
log past its last snapshot, until a post moves the base and its rows are
deleted. Each piece carries the sender's vote: a piece whose vote is below
the receiver's is refused with the receiver's vote, which ends the sender's
leadership. It receives one snapshot at a time: a piece at offset 0 starts a
new transfer and deletes an unfinished one whose vote is not above its own, and
it refuses a piece out of order, a piece of another snapshot, a piece at offset
0 below the unfinished transfer's vote, and a snapshot larger than 4 GiB. A
transfer that gets no piece for three times `rpc_timeout_ms` is deleted at the
next check, which runs every three times `rpc_timeout_ms`: three to six times
`rpc_timeout_ms` after its last piece. A member's snapshot files sit beside
its database: `<storage>.snapshot-<n>`, `<storage>.snapshot-<n>.partial` while
one is written, and `<storage>.receiving`. A restart deletes those its database
did not select, so a member refuses a `storage` file name of one of those
forms, which another member's restart would delete.

| Limit | Value | Notes |
| --- | --- | --- |
| Log entry | 16 MiB (`MAX_ENTRY_BYTES`) | the conductor's only rule on a log entry's size; a larger proposal is refused |
| Snapshot piece | 4 MiB (`SNAPSHOT_PIECE_BYTES`) | each within one `rpc_timeout_ms` |
| Snapshot | 4 GiB (`MAX_SNAPSHOT_BYTES`) | a member builds none larger and keeps its log instead; a larger transfer is refused and its file deleted |
| HTTP body | 64 MiB after inflation | |

**Sizing.** The rows hold every block above the base, so they grow until the
next L1 post confirms them. The log is sized for 15 to 20 minutes between L1
posts. With 2 s L2 blocks that is 450 to 600 blocks above the base, plus up to
300 from one catch-up. An almost empty block encodes to about 2 KB, so the rows
hold about 1.2 MB; at 40 KB per block they hold about 24 MB, six snapshot
pieces. With a write per block, a snapshot comes about every 4 minutes. These
numbers are estimates for load tests to confirm, as is the cost of the whole
recovery checkpoint that every head write carries. Nothing bounds the rows
while no post lands: they grow by about 72 MB per hour at 40 KB per block, and
production never stops for it. Each member logs a WARN once its rows hold more
blocks than one hour of L2 blocks. Past 4 GiB of rows, members keep their log
instead of compacting it (see Snapshots).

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
installation in several pieces after log compaction, restart, prepared-data
survival, rewinds, quorum loss, and a suspended former leader resuming after
takeover. Test children are killed/reaped and their temporary databases
removed, including on failure.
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

The database records its storage format, `v5`, with the cluster identity and
the member ID, and a member refuses a database in any other format. Format
`v5` stores each block as its own row, embeds valid JSON payloads directly and
keeps base64 for other byte strings. All voters run the same build. To move to
another format, start every member on fresh storage after outstanding work has
settled. Peer requests above 1 KiB use zstd.
The receiver limits inflated bodies to 64 MiB.
