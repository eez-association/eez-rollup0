# Trusted sequencer high availability

Set `EEZ_CONDUCTOR_CONFIG=/absolute/path/member.json` on each
`eez-sequencer` replica. This binary alone links OpenRaft. Without that
variable it runs with local production. Both the combined and remote
`eez-composer` roles reject it, including an empty value. Build the node
binaries with `cargo build --locked -p eez-node -p eez-sequencer --bins`.

Run at least three trusted sequencers with separate L2 and conductor databases,
ports and prover access. Use a shared L1, genesis, registry, rollup ID, sequencer
signing key, poster account and timing. Run composers separately and list
every member's compose address in their `EEZ_SEQUENCER_URL`. See
[the composer link](composer-sequencer-link.md) for the division of work.
L1 remains authoritative for settlement. A majority of voters must be reachable.

Each replica is a **member** of the cluster. One member, the **leader**, writes
to the Raft log; the others are **standbys**, which apply the log and never
write to it.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `EEZ_CONDUCTOR_CONFIG` | unset | absolute path of this member's JSON file (below) |
| `EEZ_L1_CHAIN` | `testing` | `devnet` or `chiado` with `EEZ_CONDUCTOR_CONFIG`; any other value, unset included, selects the `testing` chain, and `eez-sequencer` refuses to start, naming the value (see "L1 submission requirement") |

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
| `GET /ready` | 200 only for an activated leader that can confirm quorum; otherwise 503. For operators: composers find the leader themselves |
| `GET /status` | Raft metrics, readiness, and the committed application state |
| `POST /admin/transfer/<member ID>` | Pause this producer and request leadership transfer; a refusal answers 400 with its reason and logs a WARN |

Each composer lists every member's compose address (`EEZ_COMPOSE_LISTEN`) in
its `EEZ_SEQUENCER_URL`, separated by commas. It dials the members directly and
keeps one session, with the leader; no proxy routes compose.v1 through one
address. A standby ends its subscriptions, refuses any further one with
`UNAVAILABLE` ("sequencer on standby") and discards old tickets and answers,
and the composer moves on to the next address (see
[the composer link](composer-sequencer-link.md)). The composer sends its
answers and block requests to the member that welcomed it. With mutual TLS,
each member's certificate names its own host. Transaction admission and the
transaction bodies stay with the composers. Ordinary Reth RPC reads remain
available on replicas.

## Commit and takeover behavior

1. A member joins Raft only after its initial engine/L1 catch-up, so a booting
   replica cannot displace a working leader. The candidate confirms quorum,
   restores the optimistic batch ledger of each rollup and the pool refusal
   windows, imports committed payloads and checks L1 ancestry. The checkpoint
   keys the ledgers by rollup ID, and a candidate refuses a checkpoint whose
   rollups differ from its own. Activation checks the revision and commits the
   signed-head epoch: the wall clock in milliseconds at the cluster's first
   activation, and the previous epoch plus 1 at every later one, so a member
   whose clock runs ahead cannot push the epoch ahead of the others' clocks.
   A cluster that starts after another sequencer has signed heads for the
   rollup, such as a single sequencer that ran in between, starts on empty
   conductor storage, so that its first activation takes the clock. On storage
   that keeps an older epoch, its epoch stays below the other sequencer's, and
   followers keep that sequencer's last head until L1's safe block passes it.
2. Each production operation captures `(term, member ID)` before starting.
   Agreement is on the head block: a block is agreed once a log write names it,
   as the committed head or as one of that head's ancestors. Every member
   returns the same block for the same height, up to the committed head. What
   can still differ, and for how long:
   - Blocks the leader adopted before their write: a run (below). Its own RPC
     serves them as `latest` and its prover receives their witnesses until the
     write lands. A run's cuts bound how many there are. A failed write drops
     them at the member's next control pass (see "Dropped blocks leave as a
     reorg").
   - Blocks L1 moves. Each member follows its own L1 view (see "L1 moves heads
     on every member"), so a member whose L1 view differs from the leader's, or
     lags it, can hold other blocks above its L1-confirmed block until its view
     agrees and the leader has written its head.

   Public gossip and L1 submission wait for commitment.
   The block committer first requires engine validation, then commits the complete
   execution payload and header through Raft before canonicalizing the block.
   Of the blocks the leader produces, only a run's are adopted before their
   write. A **run** is a series of blocks the leader adopts back to back and
   agrees with one write:
   - the Live blocks of a catch-up, which the leader builds itself, asking no
     composer; a sequencer behind the wall clock makes them with past
     timestamps, with and without high availability (see
     [the composer link](composer-sequencer-link.md));
   - a Sync trigger's last Live block, from a ticket, and the Future blocks the
     leader then builds itself, with no ticket.

   The leader adopts each block of a run as it gets it and writes the run when
   it ends. A run is cut at 64 blocks (`MAX_RUN_BLOCKS`) or 8 MiB of encoded
   payload (`MAX_RUN_BYTES`): when the run already holds 64 blocks, or the next
   block would take it past 8 MiB, the run is written as it stands and that
   block starts the next run, so a block larger than 8 MiB is a run of its own.
   The sequencer also builds the Sync block that ends a catch-up, with no
   ticket; that block is never rich. It keeps its own write, after the run's,
   because a historical chunk can settle a run block before that Sync block
   exists.

   A Sync trigger's Live blocks come from tickets. Its run starts at its last
   Live block: the leader adopts that block before its write, builds each
   Future block on the block before it and adopts it, and writes the run after
   the last Future block. An earlier Live block of the trigger, one no Live
   tick built (a tick builds nothing while a batch awaits its verdict), is
   written alone, before the next Live ticket names it as its parent. Only
   once the run's write has committed does the leader issue the Sync ticket or
   build its empty Sync block. With no Future block in the timing, the trigger
   has no run: each of its Live blocks is written alone before it becomes
   canonical, the last one before the Sync ticket. A trigger that ends before
   its Sync block writes the run as it stands, and a failed write drops the
   whole run, its Live block included. Composers see only written blocks: the
   composer that built the Live block adopts it once a signed head names a
   block above it. The Sync ticket's parent is the last Future block: the
   signer signs it as soon as it sees the run's write (item 4), which races the
   ticket's issue; a composer whose ticket comes first waits for that parent,
   and fetches the run's other blocks from the sequencer when the signed head
   arrives. After an L1-driven move on the leader, a Live ticket issued before
   its head write names a parent no signed head names yet. A composer builds
   only on its own head, which follows signed heads, and the head write waits
   for the tick to release the operations lock, so the sequencer builds that
   Live block itself.

   Each write logs `eez.sequencer.journal.written` with its kind (`head`,
   `delivery` or `run`), its blocks, its bytes and `elapsed_ms`. After a failed
   or uncertain write, recovery moves the head back to the committed branch (see
   "Dropped blocks leave as a reorg").

   Live ticks follow the rules of [a ticket's life](composer-sequencer-link.md#a-tickets-life)
   on the leader only. Each block a tick builds, a Live block from a ticket or
   the empty block on a Sync height no trigger built, is written alone before
   it becomes canonical, through the same writes as a trigger's block of its
   kind. A tick builds nothing while a batch with cross-chain txs in the
   replicated ledger awaits its verdict. A member that is not the ready leader
   builds nothing on a tick or a trigger and forgets the latest trigger, so a
   new leader runs no Live tick before its first trigger as leader, which
   builds the blocks missed meanwhile: a catch-up when they pass one slot,
   else the slot's Live blocks.

   A head update also includes any missing parents adopted locally by the Deriver.
   When the blocks a head or delivery write carries below its newest block,
   with that block and a delivery's bundle counted as one more, would pass
   either bound of a run, those blocks are written first, all in one head write
   that keeps the committed checkpoint, and the write carries only its newest
   block. That first write is not cut into runs: only the 16 MiB entry limit
   bounds it.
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
   It checks on each change of its head, on each change of the committed
   state, so a run's write, which moves no local head, is signed as soon as it
   commits, and every 100 ms. It signs only the committed head, and composers
   receive that same signature. Its counter survives a same-term pause. A
   different term advances the epoch.
5. Standbys import committed payloads through the existing block committer.
   They produce no new blocks or signed heads. A standby's head moves only to
   the committed head or to its own L1-confirmed block (see "L1 moves heads on
   every member"); it never stays on a block it built that the log does not
   name.

   Every member runs one control loop. A pass runs whenever the committed
   state, the Raft leadership, the member's activation (a pause ends it), its
   head or its view of L1's confirmations changes; when production releases
   the operations lock after a pass skipped for it; 500 ms after a pass that
   failed; and at least every 5 s. The leader's pass confirms
   quorum before it takes the operations lock and the reconcile lock, trying up
   to three times within one `rpc_timeout_ms`; it pauses only when every try
   fails or Raft says this member does not lead. It then writes its head when
   that head differs from the committed head.

   A health watchdog quarantines a stalled leader, disabling its elections and
   leader heartbeats so the other voters can elect a replacement. The leader's
   slot loop renews it each time it finishes handling a tick, whether the tick
   produced a block or legitimately nothing (the speculative depth cap, an
   off-grid or deferred Sync slot, a head whose child is not yet due, a batch
   awaiting its verdict). Live ticks come from the wall clock, so an L1
   stall alone does not stop them. A tick that hangs holds the operations lock
   and renews nothing; a slot loop that has stopped sends no ticks; in both
   cases the watchdog fires. It is also renewed when Raft elects this member,
   at activation, when a control pass reconciles a quarantined member, and for
   each committed block a restore replays; the control loop renews it nowhere
   else. The watchdog checks on its own timer and takes no lock. A quarantined
   member keeps voting and importing committed state, but cannot accept
   leadership, including explicit transfers, while quarantined.
   Successful application/L1 reconciliation after a health-timeout cooldown
   restores election eligibility. Production still requires term activation;
   elapsed time alone never clears quarantine.
   `/status` exposes this as `quarantined`. Losing quorum prevents new authorizations.
   Already-authorized bundles may finish delivery after demotion.

Heads are indexed by hash and may move backward or change at the same height.

**L1 moves heads on every member.** Each member's Deriver moves that member's
head from its own L1 view, without a log write: a partial settlement replaces
the Sync block with the block L1 named, an L1 reorg retreats to the block L1
still confirms, and at boot a member drops the tail L1 has not settled
(`drop_unsettled_tail`, through `Deriver::drop_above` like every move back
below) before it joins Raft, then replays the committed tail
from the log. L1 wins locally: replay never replaces a block the member's own
L1 view confirms. The leader writes the head it actually has whenever that
head differs from the committed head, so an L1-driven move reaches the log
within one pass of its control loop; the descent rule accepts it, because the
head descends from the base the write names. A standby, and a candidate before
it activates, waits, replays or retreats by the three cases in "The log".
Existing optimistic recovery handles the retained transaction obligations.

**Dropped blocks leave as a reorg.** After a failed or uncertain write the
leader pauses, and its next control pass moves its head back to the committed
head when that head descends from it, before any quorum or L1 read, so a
leader cut off from its peers or from L1 stops serving those blocks at once;
blocks at or below its own L1-confirmed block wait for the restore. Every
move back, on the leader or a standby, to the committed head or to the
member's own L1-confirmed block, takes two steps (`Deriver::drop_above`):
the member first commits the empty child of the target while the blocks it
drops are still canonical, which is a reth reorg, then moves its head back to
the target, which unwinds only that empty block. The reorg returns the dropped
blocks' pure L2 txs to the member's pool and refuses their cross-chain txs, as
for any dropped Sync block (see [the composer link](composer-sequencer-link.md)).
Composers and followers take the same two steps when a signed head moves back
to an ancestor, so the pure L2 txs of blocks they adopted before their write
return to their pools too. A sender's txs beyond reth's 16-per-sender pool
limit are held only by the node whose RPC took them, as every peer refuses the
gossiped copies past that limit, so when that node is a leader whose unwritten
blocks are dropped they wait in its pool until it builds a block again, a peer
reconnects, or the user resubmits. A move back leaves no block of the member's
own on its chain. If the second step fails, the member stays on the empty block until
its next pass retries the move.

**Every early return is logged.** Each step that skips work or gives up logs
why, under an `eez.*` event name:
- the control loop skipping a pass while production holds the operations lock
  (DEBUG), and waiting for the reconcile lock past the health timeout (WARN);
- a standby skipping a slot tick (DEBUG);
- a run that left the chain before its write (INFO);
- the bundle observer stopping because this member's leadership is not current
  or its quorum check failed (`eez.composer.bundle.observer_stopped`), a
  verdict it does not record (`eez.composer.bundle.verdict_not_recorded`), and
  an observer not started for a delivery already observed
  (`eez.composer.bundle.already_observed`), each DEBUG with the batch's
  height and post, the delivery ID and why;
- the signer's head block still unreadable after its grace (WARN);
- a refused `/admin/transfer` and a peer RPC whose body cannot be read (WARN,
  with the reason also in the 400 reply).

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
locally, and pauses on it as on any refused write. When it writes its head
outside production, as after an L1-driven move, it logs the committed hash it
replaces and the hash it writes. The rule accepts a fork above the base on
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
| Run | 64 blocks (`MAX_RUN_BLOCKS`) or 8 MiB of encoded payload (`MAX_RUN_BYTES`) | a run the leader builds is cut at either bound: a block that would pass one starts the next run, so the run's write carries at most 64 blocks and the larger of 8 MiB and one block; half the entry limit leaves room for the checkpoint. The blocks a head or delivery write carries below its newest block, with that block and a delivery's bundle counted as one more, go first in one write when they pass either bound; only the entry limit bounds that write |
| Snapshot piece | 4 MiB (`SNAPSHOT_PIECE_BYTES`) | each within one `rpc_timeout_ms` |
| Snapshot | 4 GiB (`MAX_SNAPSHOT_BYTES`) | a member builds none larger and keeps its log instead; a larger transfer is refused and its file deleted |
| HTTP body | 64 MiB after inflation | |

A member refuses to start when its L2 gas limit and `EEZ_MAX_POSTBATCH_GAS`
allow a Sync delivery whose encoding could exceed the entry limit: one block at
the gas limit and a postBatch at `EEZ_MAX_POSTBATCH_GAS`. The worst case is
zero-byte calldata at EIP-7623's floor of 10 gas per byte, hex-encoded at twice
its size: a 60M gas limit and the default 16 777 216 postBatch gas give
15.4 MB. The check does not cover the bundle's inbound L1 transactions, a blob
post's sidecar or the checkpoint, which no variable bounds.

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
The embedded `testing` chain's bundle shim ignores targets and forwards into a
mempool, so `eez-sequencer` refuses to start with `EEZ_CONDUCTOR_CONFIG` unless
`EEZ_L1_CHAIN` is `devnet` or `chiado`; any other value, unset included,
selects the `testing` chain. The refusal says that high availability needs
`EEZ_L1_CHAIN=devnet` or `chiado` and a relay that enforces targets, and names
the value `EEZ_L1_CHAIN` holds, or says it is unset. Local chain-level testing
needs a shared devnet L1 and a target-enforcing builder.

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
the run cuts, a trigger's run write and early termination. A loopback link test
serves a standby, an unreachable member and the leader, and checks that a
composer reaches the leader without a backoff wait. A signer test uses three
voters and a mock block provider.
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
Changing leader ends every composer session; each composer then tries the
members in turn until the successor welcomes it, and a batch staged before the
change is charged nothing.
An admission response gives no quorum durability guarantee.

The database records its storage format, `v1`, with the cluster identity and
the member ID, and a member refuses a database in any other format. Format
`v1` stores each block as its own row, embeds valid JSON payloads directly and
keeps base64 for other byte strings. All voters run the same build. To move to
another format, start every member on fresh storage after outstanding work has
settled. Peer requests above 1 KiB use zstd.
The receiver limits inflated bodies to 64 MiB.
