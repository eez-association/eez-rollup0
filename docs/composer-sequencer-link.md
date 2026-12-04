# The composer-sequencer link

An eez rollup node can run as two kinds of process: one **sequencer** (`eez-sequencer`) and one
or more **composers** (`eez-composer` with `EEZ_SEQUENCER_URL` set). Composers take users'
transactions (txs) and build blocks; the sequencer asks every connected composer for each block,
takes the best valid answer, commits it and settles it on L1. They talk over `compose.v1`, a gRPC
service the sequencer serves and each composer dials. One sequencer serves up to 8 composers at
once. If no composer gives a block it accepts, the sequencer builds the block itself, so the chain
never waits for a composer.

```text
                          L1 (over RPC): postBatches, L1 reads
                               ^
            +------------------+-------------------+
            | eez-sequencer: reth (L2), tickets,   |
            | choice, commit, signed heads, L1,    |
            | batching, proving, posting, recovery |
            +----+-------------+---------------+---+
     compose.v1  |             |               |   gRPC, plaintext
                 v             v               v
          eez-composer    eez-composer   ... up to 8: reth (L2), embedded L1,
                                                  pools, fronts, block building
```

## The two binaries

- **A composer** owns reth's L2 tx pool, the held pool of cross-chain txs and the fronts that fill
  it, an embedded L1 node for simulation, and the composition and building of each ticket's block.
  It is also a follower: its safe and finalized heads come from L1, and its unsafe head follows
  the heads the sequencer signs and streams to it. It adopts a block it built only once a signed
  head names it.
- **The sequencer** owns the tickets and the choice among answers, the commit, head signing, L1
  watching, batching, proving, posting and the recovery of failed batches, and its own L2 pool for
  the blocks it builds itself.

`eez-sequencer` always runs the sequencer side and serves `compose.v1`. `eez-composer` with
`EEZ_SEQUENCER_URL` set runs as a composer of that sequencer; without it, it runs both sides in
one process with no link (the single-process mode, to which nothing here applies).

## Running them

Each process reads its side's variables of the single-process mode: the rollup, its contracts
and L1 on both; the embedded L1 and the fronts on a composer; posting and proving on the
sequencer. The link adds or changes these:

| Variable | Process | Default | Meaning |
|---|---|---|---|
| `EEZ_SEQUENCER_URL` | composer | unset | `http://host:port` |
| `EEZ_SEQUENCER_ADDRESS` | composer | required | the signer of the heads it follows |
| `EEZ_COMPOSER_NAME` | composer | instance's first 4 bytes, hex | its name in the sequencer's log |
| `EEZ_L1_CHAIN_ID` | composer | required | the L1 chain id its L1 RPC must serve |
| `EEZ_COMPOSE_LISTEN` | sequencer | required | socket address composers subscribe on |
| `EEZ_SEQUENCER_KEY` | sequencer | required | the key that signs the heads |
| `EEZ_TICKET_TIMEOUT_MS` | sequencer | 500 | wait for a Live, Future or plain Sync ticket, ms; below the L2 block time |
| `EEZ_L1_CHAIN` | both | `testing` | `testing`, `devnet` or `chiado` |
| `EEZ_L1_CHAIN_PATH` | both | reth's `dev` chain | L1 genesis JSON for `testing` and `devnet` |
| `EEZ_L2_FEE_RECIPIENT` | both | genesis fee collector, or zero | beneficiary of its own blocks |

- `EEZ_SEQUENCER_ADDRESS` is the address of the sequencer's `EEZ_SEQUENCER_KEY`.
- `EEZ_COMPOSER_NAME` proves nothing; the logs show at most 64 characters of it.
- The sequencer runs no L1 node. It reads the L1 chain spec from `EEZ_L1_CHAIN` and
  `EEZ_L1_CHAIN_PATH` for the blob schedule and the chain id `EEZ_L1_RPC_URL` must serve. A
  composer launches its embedded L1 from the same two variables.
- A composer takes its heads from the link and refuses to start with `EEZ_P2P_LISTEN` or
  `EEZ_P2P_PEERS` set.
- A composer boots like any node: unless `EEZ_SYNC_L1_ONLY=1`, it fetches the L2 history up to
  the block L1 finalized from its devp2p peers, and waits as long as no peer serves it. Run it
  with `EEZ_SYNC_L1_ONLY=1`, or with the sequencer's enode in `--trusted-peers`.
- A composer's `EEZ_L2_RPC_URL` is the upstream of its L2 front and must be the composer's own
  L2 RPC. The front checks only that it serves the L2 chain, so the sequencer's RPC is taken too:
  the front's checks then read the sequencer's state, and what it forwards, a contract creation
  among them, enters the sequencer's pool, which only fallback blocks draw on; such a tx lands
  only in a fallback block.

At subscription the sequencer compares the composer's `compose.v1` version, rollup id, L2 chain
id, genesis hash, EEZ registry, `EEZL2` address, `EEZ_L1_BLOCK_TIME_MS`, `EEZ_L2_BLOCK_TIME_MS`,
a digest of the L2 chain spec (genesis hash and every hardfork with its activation) and the
block-rules version of the binary. Any difference refuses the composer with `FAILED_PRECONDITION`
naming each field and both values; the composer then stops, because no retry can fix it. The
composer checks the welcome in turn, and stops when it names another `compose.v1` version, rollup
id or head signer (`EEZ_SEQUENCER_ADDRESS`) than its own. Only these stop it: a refusal with
`FAILED_PRECONDITION` (this one, or the one for unacknowledged frames below) and such a welcome.
A subscription refused with another code, `INVALID_ARGUMENT` for a request the sequencer cannot
read among them, or a malformed welcome, counts as a lost link, and the composer tries again
(250 ms, doubling to 5 s between tries).

## Sessions and identity

A composer process chooses a **secret** of 32 random bytes when it starts and never logs it;
`Subscribe`, `Submit` and `Acknowledge` carry it. The sequencer knows the process by its
**instance**, the first 16 bytes of the secret's keccak256, so only the holder of the secret can
subscribe, answer or acknowledge as that process. Each process has its own **session**: its
subscription, its outcome and dispose frames (the messages that tell it what became of its blocks
and txs) with their numbering, whether it is behind, and its strike.

- **Reconnect.** The same process subscribing again keeps its session and numbering, gets every
  frame it has not acknowledged again, in order, and its older subscription is ended.
- **A full table.** There are at most 8 sessions. A new process takes the place of the oldest
  disconnected one; when all 8 are connected it is refused with `RESOURCE_EXHAUSTED` and retries.
  A process whose session was dropped gets a new numbering when it comes back, and re-queues
  every tx it holds in flight, uncharged.
- **Unacknowledged frames.** A process that leaves 1,024 frames unacknowledged loses its session
  and frames and is refused (`FAILED_PRECONDITION`) until it restarts; the refusal stops the
  composer. The last 64 refused processes are remembered.
- A restarted process has a new secret, so it gets a new session.

## A ticket's life

A **ticket** asks for one block: the child of a given parent at a given timestamp. A **Live**
ticket asks for a block of the regular L2 cadence (a catch-up block is a Live ticket with a past
timestamp). A **Future** ticket asks for a block between the Sync trigger and the Sync block. A
**Sync** block is the last block of a postBatch's range, one per L1 slot: a **plain Sync** ticket
asks for one without cross-chain effects, a **rich Sync** ticket for one with the cross-chain txs
the composer can settle (next section). The sequencer asks for every block except its empty Sync
blocks, which it builds itself.

**Who gets it.** Every connected composer gets every ticket, right after the signed head of the
ticket's parent. A composer answers once per ticket. `Accepted` means the sequencer received the
answer, not that it chose it.

**How long the sequencer waits.** A Live, Future or plain Sync ticket waits up to
`EEZ_TICKET_TIMEOUT_MS` from when it is issued. A **usable** answer is a block that passes the
checks below, or "nothing to compose". The ticket closes earlier when every composer has
answered, or when every composer that is not **behind** has answered and one answer is usable.
So when every connected composer is behind, or none of those it waits for gave a usable answer,
it waits for the first usable answer from any composer, up to the deadline. A composer that has
not adopted the parent 50 ms before the deadline answers "not ready".

A composer falls behind, on a Live, Future or plain Sync ticket, when:

- the deadline passes with no answer from it, also when the ticket never went out to it because
  the signed head of its parent had not gone out by the deadline (logged as the WARN
  `eez.sequencer.composer.ticket_withheld`);
- the ticket could not be queued for it (its queue of 4 tickets was full, or its subscription had
  ended);
- it answers "not ready" or "failed", or its answer fails the checks.

A composer that is behind still gets every ticket. It catches up when it gives a usable answer
to any ticket before that ticket's deadline, even a ticket that has already closed on the others'
answers. Such an answer is refused `LATE` but counts. A rich Sync ticket never puts a composer
behind.

**The checks.** A block must decode, follow the header rule for the ticket's parent and
timestamp (parent hash, number, timestamp, `mix_hash`, gas limit, parent beacon block root,
withdrawals root, slot number), and carry no system tx. A block that fails a check is refused
`INVALID`, the detail naming the check. The beneficiary and the extra data are the builder's
choice, and the DA payload carries both. Extra data longer than the 32 bytes it can carry is
refused by the sequencer's reth at the import.

**Ranking.** The blocks that pass the checks are ordered: composers with a strike last, then the
most gas used, then the earlier answer.

**Strikes.** A composer gets a strike when its block was at fault before anything reached L1: the
sequencer's reth refused it at import, the prover rejected it, or the sequencer could not build
the postBatch of its rich Sync block. A prover that could not finish gives no strike. The same
block from another composer gets the same verdict and strike, except for a postBatch that could
not be built. An answer the sequencer did not take gets no strike. A strike
ranks that composer's blocks last for the 32 tickets after the one it was given on. It never
excludes them. A restart clears it.

**The import.** The sequencer imports the blocks into its reth in rank order with `newPayload`
and no forkchoice update, so its head stays on the parent. A block reth refuses gets a strike and
the next one is tried; the same block from several composers is imported once. A composer whose
Live, Future or plain Sync block is not taken needs no message: its pool keeps the txs and the
next signed head says what was committed.

**Which block is committed.** For a Live, Future or plain Sync ticket, on its parent and
timestamp: the first composer's block reth accepts; else the sequencer's own block, built from
its L2 pool by reth's payload service; else, when that build fails, the empty block, built from
state alone. So with no composer connected, no answer in time, or only "not ready", "failed" or
refused answers, the sequencer builds the block itself, and logs the WARN
`eez.sequencer.block.fallback` with the reason (an ERROR from the third in a row). A late answer
to that ticket is refused `LATE`; the composer follows the committed block like any other.

## The Sync slot

At a Sync slot where it may post composed content (not, for example, while an earlier batch is
still unresolved on L1), the sequencer sends a rich Sync ticket; at any other it builds the empty
Sync block itself. The ticket names the L1 parent the bundle is built on, the L1 block it targets,
the batch budget and the L1-confirmed L2 height. Its deadline is 200 ms before the slot's
proof-start cutoff: the Sync block's timestamp, minus `EEZ_SUBMISSION_SLACK_MS`, minus
`EEZ_PROOF_TIME_MS`. A composer that holds txs to compose waits until its L1 node has reached
the ticket's L1 parent; it answers with a **rich Sync block**, "nothing to compose", "not ready"
or "failed".

A rich Sync block follows the header rule too, and also:

- its L1 context is the ticket's L1 parent and timestamp;
- its txs form execution groups, and every user tx in it directly follows a table load (a system
  tx that loads the cross-chain execution table);
- its outbound user txs are the block's user txs in order; each inbound L1 tx decodes, its signer
  recovers, and no other inbound tx or block user tx has its hash;
- its list of txs names each tx it carries once, with the hash, sender, direction and nonce of
  its bytes;
- every composition names an inbound tx, and every inbound tx is named by a composition, by hash.
  Nothing checks what an inbound L1 tx calls or that its composition is what it does on L1 (see
  the known gaps below).

The rich blocks are ranked and imported as above: the first always, each further one only before
the ticket's deadline. "Nothing to compose" ranks below every rich block. The first block reth
accepts is proven. When the prover rejects it, its composer gets that outcome and a strike, and
the sequencer imports and proves the next answer it already holds. It never asks a composer again.

The slot ends when a block's postBatch is signed and staged, when the answers run out, or when the
ticket's deadline passes. It ends at once when the prover could not finish (it was unavailable,
ran out of time or aborted) or the postBatch cannot be built, because another block would fail the
same way. A prover that could not finish gives no strike, and its composer hears the outcome as
the batcher gave it, its txs charged as the single-process node charges them. A postBatch that
cannot be built gives the chosen block's composer a strike: if that was not its fault, every
composer would have failed alike, and the strike only ranks its blocks last for the next 32
tickets of every kind. A slot without a staged rich block gets the sequencer's empty Sync block
and a minimal batch. When a composer failed or every rich block was refused, and none said
"nothing to compose", the slot posts nothing and the sequencer asks for a plain Sync block
instead.

What each composer hears about its rich Sync answer, in an outcome frame:

| Its answer | Outcome | Strike | Its txs |
|---|---|---|---|
| chosen and staged | `Staged` (postBatch hash) | no | in flight |
| refused by the sequencer's reth | `BlockRefused` | yes | each charged one attempt |
| prover names a culprit | `Rejected`, culprit | yes | culprit and its later nonces evicted |
| prover rejects, no culprit | `Rejected` | yes | each charged one attempt |
| prover runs out of time or aborts | `ProverFailed`, charge | no | each charged one attempt |
| prover unavailable | `ProverFailed`, no charge | no | re-queued uncharged |
| its postBatch cannot be built | `NotPosted` | yes | re-queued uncharged |
| refused at `Submit` | none | no | re-queued uncharged on the refusal |
| anything else | `NotPosted` | no | re-queued uncharged |

An answer is refused at `Submit` when it fails the checks, arrives after the ticket closed, or is
still being checked when the ticket closes.
"Anything else" is a block that was not chosen or could not be imported for a reason of the
sequencer's own. After a culprit is named, the block's other txs re-queue uncharged for the next
Sync slot. Charged txs re-queue and are evicted at the attempt bound.

The sequencer records which composer built each staged batch. Recovery's later decisions on that
batch's txs (release, re-queue, charge, forget) go in dispose frames to that composer only. A
minimal batch carries no txs and needs none. The record is in memory and ends with the batch's
last disposition. If that composer's session is gone, also when the composer has since come back in
a new session, the frames are dropped with a WARN; so are the outcomes of answers given in a
session that is gone.

## Fee recipients

Each process builds its blocks to its own `EEZ_L2_FEE_RECIPIENT`. The header rule leaves the
beneficiary and the extra data to the builder and the subscription does not compare them. The
sequencer's fallback blocks, empty Sync blocks and empty blocks pay the sequencer's. Every builder
in this repository writes empty extra data. The DA payload records each block's beneficiary and
extra data, and the Deriver rebuilds every block with them. The blob budget sizes a Sync block as
if its beneficiary differs from its parent's and it carries 32 bytes of extra data that differ
from its parent's, so a composer's choices never push a batch over the budget.

## Transactions: fronts and refusals

- **Pure L2 txs are not gossiped**: every eez node runs reth with `--disable-tx-gossip`. A tx
  sent to a composer's RPC lands in a block that composer builds; one sent to the sequencer's
  lands only in a block the sequencer builds itself, when no composer gives one.
- **Cross-chain txs never enter a normal pool.** A composer runs one front per source chain
  (`EEZ_L1_XCHAIN_PORT`, `EEZ_L2_XCHAIN_PORT`). A front forwards `eth_*` reads to the source
  chain's RPC and takes a single `eth_sendRawTransaction`: a tx that passes the front's checks
  goes to the composer's held pool and one that fails them is refused, while a contract
  creation, or bytes that do not decode as a tx, are forwarded like a read. It refuses every
  other submission method, an `eth_sendRawTransaction` inside a JSON-RPC batch, and any method
  outside `eth_*`. A composer's L2 pool turns away every tx its held pool holds.
- **A dropped Sync block's cross-chain txs are refused.** When a node drops Sync blocks it held
  (a failed bundle's rollback, the Deriver's replacements and retreats, the head follower's
  moves), it first refuses their cross-chain user txs: each user tx that directly follows a table
  load. Its L2 pool turns them away, so it does not mine them as plain L2 calls. The
  refusal lasts until the node's head is 64 blocks above the last height it dropped, or until
  the node restarts. A node that never held the block does not refuse them.

## Restarts

- **The sequencer restarts.** It has a new instance, which its welcome names. Each composer
  reconnects (250 ms, doubling to 5 s between tries), sees the new instance, drops the rich Sync
  block awaiting an outcome and returns every tx in flight to its pool, uncharged. Sessions,
  strikes, builder records and the sequencer's refusals start empty.
- **A composer restarts.** It has a new secret, a new session and an empty held pool. While it is
  down the other composers build, or the sequencer when none answers. Frames for batches it
  built stay in its old session until that session is dropped.
- **A composer joins late.** It gets the current signed head and then the newest head each
  time one is signed; a head replaced before it was sent is skipped. It fetches the blocks under
  a head it cannot place with `Blocks` (at most 64 per call). It gets tickets from its first
  subscription. Until it has adopted their parents it answers "not ready" and is behind; its
  first block in time catches it up.

## Limits and known gaps

- **Numbers.** 8 composers at once; 1,024 unacknowledged frames per session; a strike lasts 32
  tickets; 500 ms per Live, Future or plain Sync ticket by default; a rich Sync answer by 200 ms
  before the proof-start cutoff; 16 MiB per message; 64 blocks per `Blocks` reply, and 8 `Blocks`
  reads at once, any further call refused `RESOURCE_EXHAUSTED`. HTTP/2 keepalive pings every 1 s,
  so a dead peer is noticed in about 3 s. The sequencer's logs show at most 64 characters of a
  composer's name and 512 of the reason of its "not ready" or "failed" answer, control characters
  replaced.
- **Clocks.** A composer ignores a signed head whose epoch, the sequencer's start by its wall
  clock, is more than 10 s (`MAX_FUTURE_MS`) ahead of its own wall clock, and logs the WARN
  `eez.composer.sequencer.head_ignored` (`Future`). So a composer's clock must not run more than
  10 s behind the sequencer's: one further behind adopts no head until the sequencer has run for
  the difference less 10 s, and meanwhile answers "not ready" to tickets on the heads it ignored,
  so the sequencer builds those blocks through its fallback.
- **A composer that keeps losing.** Its cross-chain txs are only in its own held pool, so they
  land only in a rich Sync block it builds; each time it loses they re-queue uncharged, and they
  can wait with no bound.
- **A lone composer that is stuck but connected** is waited for until the deadline on every
  ticket, so a catch-up burst behind it costs one timeout per block.
- **A rolled-back cross-chain tx can be replayed as a plain tx.** Once the refusal window has
  passed, or on a node that never held the block or has restarted since, anyone can send the
  signed tx to a node's RPC. A builder that does not hold it mines it as a plain call, which
  reverts and spends the nonce.
- **Over-budget rich blocks are caught by the Batcher, not at the check.** The sequencer cannot
  tell from a rich block alone whether it fits the batch budget. One that does not fit cannot
  have its postBatch built, so the slot ends with a minimal batch and no other answer tried, and
  its composer gets a strike. While other composers answer, it then costs one rich slot per
  strike; a lone composer that keeps doing it costs every rich slot.
- **A composer chooses the L1 txs of its bundle.** The sequencer appends a rich block's inbound
  L1 txs to its bundle after the postBatch. While `EEZ_PARTIAL_CONSUMPTION` is on, the default,
  the relay may drop each of them on revert; with it off, one that reverts fails the whole
  bundle. The sequencer checks only that they decode, are carried once, match the listed hash,
  sender and nonce, and are named by a composition; the sender is matched only against the
  answer's own list, and the proof signer never sees them. So a composer can land any validly
  signed L1 tx it holds right after the postBatch, paired with a composition that has no
  entries, and the batch settles in full. A composition that does not match its tx cannot change
  state: EEZ.sol applies an inbound entry only when a proxy call in that L1 block matches it, so
  the batch settles partially, with no strike. A tx the relay counts as invalid can make it drop
  the bundle.
- **A block handed to the prover too late is charged.** When the sequencer hands a block to the
  prover too late for it to finish, the block's txs are charged an attempt although its composer
  was not at fault, as in the single-process node; the third charged failure evicts them.
- **A batch that fails on L1 gives no strike.** A composer whose blocks pass every check but
  whose batches keep failing on L1 keeps winning rich slots.
- **An outcome frame can be lost.** One the composer cannot decode is skipped, and the candidate
  stays held until the next Sync ticket the composer composes for, which releases its txs uncharged.
  A session evicted while its composer was away drops its frames; the composer releases the
  candidate, and every batch it holds in flight, uncharged when it subscribes again and finds its
  frames numbered afresh. A lost `Staged` does not have the txs composed again while their batch is
  on L1, since no rich Sync ticket goes out while a batch is in flight; those the batch spent are
  evicted as stale when they are next drained.
- **No allowlist of composers.** The link is plaintext, for loopback or a private network: anyone
  who reaches the port can subscribe as a composer. A sequencer bound beyond loopback logs the
  WARN `eez.node.compose_listen.not_loopback`. Sessions, strikes and builder records are in
  memory.
- **`compose.v1` is unstable until it is released.** Its messages may still change without a
  version bump.
