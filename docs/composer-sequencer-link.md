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
     compose.v1  |             |               |   gRPC, plaintext or mutual TLS
                 v             v               v
          eez-composer    eez-composer   ... up to 8: reth (L2), embedded L1,
                                                  pools, fronts, block building
     peered L2 reths gossip pure L2 txs over devp2p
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
one process with no link (the single-process mode, to which only "Held cross-chain txs" below
applies).

## Running them

Each process reads its side's variables of the single-process mode: the rollup, its contracts
and L1 on both; the embedded L1 and the fronts on a composer; posting and proving on the
sequencer. The link adds or changes these:

| Variable | Process | Default | Meaning |
|---|---|---|---|
| `EEZ_SEQUENCER_URL` | composer | unset | `http://host:port`, or `https://host:port` for TLS; for [replicated sequencers](conductor.md), every member's address, separated by commas |
| `EEZ_SEQUENCER_ADDRESS` | composer | required | the signer of the heads it follows |
| `EEZ_COMPOSER_NAME` | composer | instance's first 4 bytes, hex | its name in the sequencer's log |
| `EEZ_L1_CHAIN_ID` | composer | required | the L1 chain id its L1 RPC must serve |
| `EEZ_COMPOSE_LISTEN` | sequencer | required | socket address composers subscribe on |
| `EEZ_SEQUENCER_KEY` | sequencer | required | the key that signs the heads |
| `EEZ_TICKET_TIMEOUT_MS` | sequencer | 500 | wait for a Live, Future or plain Sync ticket, ms; at least 100 and below the L2 block time; at a Sync trigger a ticket may get less, or none |
| `EEZ_COMPOSE_TIME_MS` | sequencer | 0 | least time between a Sync trigger and its proof-start cutoff, ms; less 200 ms, the least time to the compose deadline, in which the trigger makes the blocks before the Sync block and the rich Sync ticket gets the rest (see the limits) |
| `EEZ_L1_CHAIN` | both | `testing` | `testing`, `devnet` or `chiado` |
| `EEZ_L1_CHAIN_PATH` | both | reth's `dev` chain | L1 genesis JSON for `testing` and `devnet` |
| `EEZ_L2_FEE_RECIPIENT` | both | genesis fee collector, or zero | beneficiary of its own blocks |
| `EEZ_COMPOSE_TLS_CERT` | sequencer | unset | PEM: its certificate chain, its own first |
| `EEZ_COMPOSE_TLS_KEY` | sequencer | unset | PEM: the key of that certificate |
| `EEZ_COMPOSE_TLS_CLIENT_CA` | sequencer | unset | PEM: the CA composers' certificates chain to |
| `EEZ_SEQUENCER_TLS_CA` | composer | unset | PEM: the CA the sequencer's certificate chains to |
| `EEZ_SEQUENCER_TLS_CLIENT_CERT` | composer | unset | PEM: its certificate chain, its own first |
| `EEZ_SEQUENCER_TLS_CLIENT_KEY` | composer | unset | PEM: the key of that certificate |

- `EEZ_SEQUENCER_ADDRESS` is the address of the sequencer's `EEZ_SEQUENCER_KEY`.
- `EEZ_COMPOSE_TIME_MS` sets the slot layout of the sequencer, and of the single process
  (`eez-composer` without `EEZ_SEQUENCER_URL`). A composer process and `eez-follower` only check
  at startup that it fits the L1 block with the proof time and slack, not where the Sync trigger
  fires, and the subscription does not compare it.
- `EEZ_COMPOSER_NAME` proves nothing; the logs show at most 64 characters of it.
- The sequencer runs no L1 node. It reads the L1 chain spec from `EEZ_L1_CHAIN` and
  `EEZ_L1_CHAIN_PATH` for the blob schedule and the chain id `EEZ_L1_RPC_URL` must serve. A
  composer launches its embedded L1 from the same two variables.
- A composer takes its heads from the link and refuses to start with `EEZ_P2P_LISTEN` or
  `EEZ_P2P_PEERS` set.
- A composer refuses to start with `EEZ_SEQUENCER_KEY`, `EEZ_L1_POSTER_KEY` or
  `EEZ_COMPOSE_TLS_KEY` set: only the sequencer holds them. An empty value counts as unset.
- The sequencer refuses to start when its Sync trigger leaves under 100 ms to the Sync block's
  compose deadline, 200 ms before the slot's proof-start cutoff, since no rich Sync ticket could
  then go out (see "A composer far from the sequencer" in the limits). The refusal names the
  times and asks for an `EEZ_COMPOSE_TIME_MS` of at least 300 ms, or, when none fits the timing,
  a lower `EEZ_PROOF_TIME_MS` or `EEZ_SUBMISSION_SLACK_MS`. A composer process and the single
  process do not check this.
- A composer boots like any node: unless `EEZ_SYNC_L1_ONLY=1`, it fetches the L2 history up to
  the block L1 finalized from its devp2p peers, and waits as long as no peer serves it. Run it
  with `EEZ_SYNC_L1_ONLY=1`, or with the sequencer's enode in `--trusted-peers`.
- A composer's `EEZ_L2_RPC_URL` is the upstream of its L2 front and must be the composer's own
  L2 RPC. The front checks only that it serves the L2 chain, so the sequencer's RPC is taken too:
  the front's checks then read the sequencer's state, and what it forwards, a contract creation
  among them, enters the sequencer's pool, which only the blocks the sequencer builds itself
  draw on, its fallback and catch-up blocks among them; such a tx lands once gossip carries it
  to a composer or one of those blocks takes it.

At subscription the sequencer compares the composer's `compose.v1` version, rollup id, L2 chain
id, genesis hash, EEZ registry, `EEZL2` address, `EEZ_L1_BLOCK_TIME_MS`, `EEZ_L2_BLOCK_TIME_MS`, a
digest of the L2 chain spec (genesis hash and every hardfork with its activation), the block-rules
version of the binary and the fee collector of the L2 genesis config (`feeCollector`, which
neither the genesis hash nor the digest covers; "none" when the config names none, which is not
the zero address). Any difference refuses the composer with `FAILED_PRECONDITION` naming each
field and both values; the version is compared first, so a composer of another version is refused
for it alone, whatever other fields it sends. The composer then stops, because no retry can fix
it. The composer checks the welcome in turn, and stops when it names another `compose.v1` version,
rollup id or head signer (`EEZ_SEQUENCER_ADDRESS`) than its own. Only these stop it: this refusal
with `FAILED_PRECONDITION` and such a welcome. A subscription refused with another code,
`INVALID_ARGUMENT` for a request the sequencer cannot read among them, or a malformed welcome,
counts as a lost link, and the composer tries again (250 ms, doubling to 5 s between tries; with
several addresses, see below).

`testing/kurtosis/composers-args.yaml` runs one sequencer and two composers over mutual TLS on a
local Kurtosis devnet.

For [replicated sequencers](conductor.md), `EEZ_SEQUENCER_URL` lists every member's address,
separated by commas, and the composer keeps one session, with the leader. It dials the members
directly; no proxy routes the link through one address. A standby refuses a subscription with
`UNAVAILABLE` ("sequencer on standby"). The composer tries the addresses in their order, starting
with the first:

- a try that ends before the welcome (a standby's refusal, a failed connection or any other lost
  link) moves it to the next address at once;
- after a whole round of the list with no welcome, it waits before the next round, 250 ms
  doubling to 5 s;
- when a welcomed subscription ends, it waits 250 ms and starts a round with the next address;
- `FAILED_PRECONDITION` from a member, or a welcome naming another version, rollup id or head
  signer, is logged at ERROR (`eez.composer.sequencer.refused`, naming the member and the
  mismatch) and moves it to the next address like a try that ends before the welcome; it stops
  once a whole round of the list meets such a refusal and no welcome. A standby's `UNAVAILABLE`
  and a lost link neither count as a refusal nor clear one. So during a rolling upgrade that
  changes the `compose.v1` version or the block-rules version, a composer of the old version
  exits once one upgraded member refuses it and no member welcomes it within a round, and the
  operator restarts it on the new version.

With one address this is the retry of a single sequencer. The composer logs the INFO
`eez.composer.sequencer.member_changed` each time it moves to another address, and sends `Submit`
and `Blocks` to the member it follows. A leader that has lost its leadership without knowing it
keeps its composers' sessions until it stands by, at the latest when one of its writes fails or
its watchdog quarantines it. Demotion ends and drops every session, so after a change of leader,
or a reactivation on the same process, each composer subscribes again into a fresh session, and
a batch staged before the demotion is charged nothing.

Replicated sequencers stream only heads their log has committed, with the signature the overlay
carries.

## Sessions and identity

A composer process chooses a **secret** of 32 random bytes when it starts and never logs it;
`Subscribe` and `Submit` carry it. The sequencer knows the process by its **instance**, the first
16 bytes of the secret's keccak256, so only the holder of the secret can subscribe or answer as
that process. The welcome names the sequencer process's own instance, and every answer names it
back, since ticket ids are unique only within one sequencer process. Each process has its own
**session**: its subscription and the two queues its tickets and frames go out on, whether it is
behind on each kind of ticket, its strike, and its **first ticket**, the id of the next ticket
when the session was created. The INFO `eez.sequencer.composer.joined` logs a new session with its
first ticket and `established_from`, the first ticket for which it is established, 32 after it.

Outcome and dispose frames only charge a composer's held txs (see "The Sync slot"). Each is sent
once, when it is issued, and one that cannot be sent then is lost.

- **Reconnect.** The same process subscribing again keeps its session and first ticket, and its
  older subscription is ended. A frame issued while it was away is not sent again.
- **A full table.** There are at most 8 sessions. A new process takes the place of the oldest
  disconnected one; when all 8 are connected it is refused with `RESOURCE_EXHAUSTED` and retries.
  A process whose session was dropped gets a new session when it comes back; its held txs stay
  as they are.
- A restarted process has a new secret, so it gets a new session.

## A ticket's life

A **ticket** asks for one block: the child of a given parent at a given timestamp. A **Live**
ticket asks for a block of the regular L2 cadence. Between triggers, a live tick asks for every
block whose timestamp has arrived, one ticket each, whether or not the L1 block of its slot has.
After each block it returns when another event waits, the next tick or a trigger, and the next
tick builds on; it stops at the speculative depth, and on a Sync height where no empty block can
be built. There is no live tick before the first trigger, whose Sync height gives the ticks the Sync grid. When a block
sits on a Sync height no trigger has built, the sequencer builds the empty block there itself,
without a ticket, so it can end a batch chunk; a trigger's catch-up and fallback blocks can still
carry pool txs on a Sync height. A tick builds nothing while a rich Sync block's postBatch above
the cursor awaits its verdict: L1's answer at its target block (for a partial settlement, the
Deriver's rebuild) or a local failure to send it, never L2 progress. A trigger's own Live and
Future blocks do not wait. When the verdict comes after a tick's instant, the ticks after it
build every block that came due meanwhile. So through a missed L1 slot blocks keep coming on the
clock only when no rich postBatch awaits its verdict. When the missed slot is the one a rich Sync
block's bundle targets, ticks wait until L1's next block shows that slot skipped; the first tick
after the verdict runs the recovery, which replaces the Sync block with an empty one, and the
ticks after the verdict build the overdue blocks, the skipped slot's empty Sync block included,
so the next trigger usually runs a plain slot. L1 block
timestamps must lie on the L2 block grid, as PoS slots do: off it, every steady Sync block is
skipped (`eez.sequencer.sync_slot.off_grid_stalled`) and settlement stops until the speculative
depth cap forces a catch-up. A **Future** ticket asks for a
block between the Sync trigger and the Sync block. A **Sync** block is the last block of a
postBatch's range, at most one per L1 block: a **plain Sync** ticket asks for one without
cross-chain effects, a **rich Sync** ticket for one with the cross-chain txs the composer can
settle (next section). The sequencer asks for every block except its empty Sync blocks, its
catch-up blocks, the blocks a Sync trigger leaves too little time for a ticket (below) and, under
replicated sequencers, a Sync trigger's Future blocks, which the leader builds itself.

**Catch-up blocks.** When closing an L1 slot needs more blocks than one slot holds, as after a
stall or a restart, a Sync trigger makes a **catch-up**: up to 300 Live blocks with past
timestamps, then the Sync block that ends it. The sequencer builds every block of a catch-up
itself, issues no ticket for any of them and waits for no composer, with or without
[replicated sequencers](conductor.md). It builds each Live block from its own L2 pool, or as the
empty block when that build fails. The Sync block is never rich, since a catch-up drains no
cross-chain txs: it is the sequencer's empty Sync block, with a minimal batch, a historical
chunk or no batch, or, when the batcher gives no block (as when its minimal batch fails), a
plain Sync block the sequencer builds from its pool, or empty. It logs one INFO
`eez.sequencer.catchup.built` per catch-up, and none of these blocks counts as a fallback.

**Who gets it.** Every connected composer gets every ticket, right after the signed head of the
ticket's parent. A composer answers at most once per ticket. `Accepted` means the sequencer
received the answer, not that it chose it.

**How a composer serves them.** A composer serves one request at a time: the outcome and dispose
frames in the order they arrive, and of the tickets only the newest. The sequencer has at most
one ticket open, and issuing one closes the one before, so a ticket is superseded once a later
one has arrived. Tickets do not queue: a ticket the composer has not started on is replaced by
the next one to arrive, and a later ticket ends the wait for a ticket's parent, or a rich Sync
ticket's L1 parent; the composer answers neither and logs the INFO
`eez.composer.ticket.superseded`. It starts on the ticket waiting only once it has applied every
outcome and dispose frame that arrived before that ticket, and those that arrived after it while
the composer was building or composing a block. Frames that arrive while it waits for a ticket's
parent or L1 parent are applied after that ticket is answered or superseded. No outcome or dispose
frame is skipped as superseded: only tickets are. It sends each answer without waiting for its
reply and takes the next request at once. The reply is only logged, except that a block refused
for txs the sequencer refuses has the composer refuse those of its txs too (see "Transactions:
gossip, fronts and refusals"). A refused rich Sync answer needs nothing more: its block never
joins the chain, so the next drain finds its txs usable (see "Held cross-chain txs").

**How long the sequencer waits.** A Live, Future or plain Sync ticket waits up to
`EEZ_TICKET_TIMEOUT_MS` from when it is issued, or less at a Sync trigger (below). A rich Sync
ticket waits until the Sync block's compose deadline, 200 ms before the slot's proof-start cutoff
(next section). A **usable** answer is a block that passes the checks below, or "nothing to
compose". The ticket closes earlier when every composer has answered, or when every composer that
is not **behind** has answered and a block has arrived. "Nothing to compose" is a usable answer
for the composer that gives it, which keeps it caught up, but it does not close a ticket that
still waits for nothing else than composers that are behind. So when every connected composer is
behind, or none of those it waits for sent a block, the ticket waits for the first block from any
composer, up to the deadline. That is the cost of closing early only on a block: while a
composer is behind on rich Sync tickets, a slot in which no composer has a block runs to the
compose deadline, unless the composer behind answers first. A composer that has not adopted the
parent 50 ms before the deadline, as it counts it (see the limits), answers "not ready". The INFO
`eez.sequencer.ticket.answered` logs each answer the sequencer took, the time since it asked
(`elapsed_ms`) and whether the ticket ran to its deadline (`ran_to_deadline`) or closed early on
its answers.

**A Sync trigger's time.** At a Sync trigger the sequencer makes the blocks still missing before
the Sync block, then the Sync block, whose composition must end by its **compose deadline**,
200 ms before the slot's proof-start cutoff; the 200 ms are kept to import the chosen block and
re-execute it before proving starts. The time left to the compose deadline is shared among the
blocks still to make before the Sync block, the Sync block counting for two, and each share is
taken from the time then left. A share bounds the wait for composers' answers only: the import
and commit of each block come on top, and leave the blocks after it less. Each of those blocks'
tickets waits at most its share, or the timeout if that is shorter. No ticket of either kind is
issued with under 100 ms: too short to be worth a ticket, as a composer that has yet to adopt the
parent could only answer that it is not ready. A block whose share is under 100 ms gets no
ticket: the sequencer builds it itself, logs the INFO `eez.sequencer.block.built_without_ticket`
and does not count it as a fallback. A rich Sync ticket with under 100 ms left to the compose
deadline is not issued either: the slot logs the WARN `eez.sequencer.composer.unavailable` with
the milliseconds left and gets the sequencer's empty Sync block. A trigger past its cutoff
shortens nothing.

For example, with 12 s L1 blocks, 2 s L2 blocks, `EEZ_PROOF_TIME_MS=2000`,
`EEZ_SUBMISSION_SLACK_MS=1000` and no `EEZ_COMPOSE_TIME_MS`, the trigger fires 1 s before the
cutoff, 800 ms before the compose deadline. With two blocks to make before the Sync block, the
first ticket waits at most 200 ms and the second a third of what is then left. With 500 ms from
the trigger to the cutoff, 300 ms to the compose deadline and three blocks to make, the shares
are 60 ms, then at most 75 ms, then at most 100 ms of what is then left. The first two shares are
under 100 ms, so the sequencer builds those blocks itself; the third gets a ticket only if a full
100 ms is left. The rich Sync ticket keeps what they leave: nearly all of the 300 ms, unless the
third block's ticket waits its 100 ms.

**Pace.** A composer's pace is kept apart for block tickets (Live, Future and plain Sync) and
rich Sync tickets, with the same rules for both. A composer falls behind on one kind when, on a
ticket of that kind:

- the deadline passes with no answer from it, also when the ticket never went out to it because
  the signed head of its parent had not gone out by the deadline (logged as the WARN
  `eez.sequencer.composer.ticket_withheld`);
- the ticket could not be queued for it (its queue of 4 tickets was full, or its subscription had
  ended) while another composer's queue took it;
- it answers "not ready" or "failed", or its answer fails the checks.

A ticket a Sync trigger shortened puts a composer that misses it behind like any other. Falling
behind is logged as the WARN `eez.sequencer.composer.slow`, which names the composer and the kind
of ticket. A composer that is behind still gets every ticket, and a ticket of that kind waits for
it only while no block has arrived. It catches up on a kind when it gives a usable answer,
"nothing to compose" included, to a ticket of that kind before that ticket's deadline, even a
ticket that has already closed early on another composer's block. Such an answer is refused
`LATE` but counts. A ticket a later one superseded gets no answer, so it cannot count: a composer
that is behind catches up with a usable answer in time to a later ticket.

**The checks.** A block must decode, follow the header rule for the ticket's parent and
timestamp (parent hash, number, timestamp, `mix_hash`, gas limit, parent beacon block root,
withdrawals root, slot number), carry no system tx, and carry no tx the sequencer refuses, a
cross-chain user tx of a Sync block it dropped (see "Transactions: gossip, fronts and
refusals"). A block that fails one of the first checks is refused `INVALID`, the detail naming
the check; one that carries refused txs is refused `REFUSED_TXS`, the reply's `refused_txs`
naming each. The beneficiary and the extra data are the builder's choice, and the DA payload
carries both. Extra data longer than the 32 bytes it can carry is refused by the sequencer's reth
at the import.

**Ranking.** The blocks that pass the checks are ordered: composers with a strike last; before
them, **newly joined** composers, those whose session's first ticket is one of the last 32
tickets, or whose session was dropped after they answered; then the most gas used, as the composer
claims it; then the earlier answer. So an established composer's block ranks before a newly joined
one's, and both before a struck one's, whatever their gas. A lone composer, or composers that all
joined together, rank by gas alone. Being newly joined is not a strike: a new session has none,
and no strike is logged for it.

**Strikes.** A composer gets a strike when its block was at fault: the sequencer's reth refused it
at import, the prover rejected it, the sequencer could not build the postBatch of its rich Sync
block (as when the block reached the prover after the proof-start cutoff), or its staged batch
then failed on L1 or was not included. A prover that could not finish gives no strike; no answer
from the prover because the transport failed during a proof counts as the prover unavailable. The
same block from another composer gets the same verdict and strike when its answer is tried, except
for a postBatch that could not be built; a copy that a Live, Future or plain Sync ticket leaves
untried when its deadline passes is refused for time and gets neither. An answer the sequencer did
not take gets no strike. A batch that fails on L1 or is not included strikes its builder when
recovery charges or excludes one of its txs (see the Sync slot), once per batch, from the latest
ticket issued, and not when the session the composer answered in is gone. A strike ranks that
composer's blocks last for the 32 tickets after the one it was given on. It never excludes them.
A restart clears it.

**The import.** The sequencer imports the blocks into its reth in rank order with `newPayload` and
no forkchoice update, so its head stays on the parent: the first always, each further one only
before the ticket's deadline, the same instant that bounds the collection of its answers. A block
reth refuses gets a strike and the next one is tried; the same block from several composers is
imported once. The Live, Future or plain Sync blocks left when the deadline has passed are not
imported and get no strike: each is refused for time, the sequencer logs the INFO
`eez.sequencer.ticket.out_of_time` with how many were left, and builds the block itself (below). A
composer whose Live, Future or plain Sync block is not taken needs no message: its pool keeps the
txs and the next signed head says what was committed.

**Which block is committed.** For a Live, Future or plain Sync ticket, on its parent and
timestamp: the first composer's block reth accepts; else the sequencer's own block, built from
its L2 pool by reth's payload service; else, when that build fails, the empty block, built from
state alone. So with no composer connected, no answer in time, only "not ready", "failed" or
refused answers, or only blocks reth refused or left unimported at the deadline, the sequencer
builds the block itself, and logs the WARN `eez.sequencer.block.fallback` with the reason and the
number of fallbacks in a row. A late answer to that ticket is refused `LATE`; the composer follows
the committed block like any other. That number counts the fallbacks in a row among the blocks
the sequencer asks composers for (Live, Future and plain Sync): a composer's block of those kinds
resets it, a rich Sync block does not, and a block built without a ticket, a catch-up block
among them, neither counts nor resets it. From as many fallbacks in a row as an L1 slot has
blocks, the event is logged at ERROR, once a composer has joined this sequencer process and
counting from the first fallback after that join: the blocks a starting sequencer builds while its composers connect are WARNs
that do not count toward it, and so are all the fallbacks of a sequencer no composer ever joins.
So a composer slower than a trigger's share that serves the other blocks it is asked for costs
WARNs, not ERRORs (but see the limits for a layout with one Live block per slot).

## The Sync slot

At a Sync slot where it may post composed content (not, for example, while an earlier batch is
still unresolved on L1), the sequencer sends a rich Sync ticket; at any other it builds the empty
Sync block itself. The ticket names the L1 parent the bundle is built on, the L1 block it targets,
the batch budget and the L1-confirmed L2 height. Its deadline is the Sync block's compose
deadline, 200 ms before the slot's proof-start cutoff, which is the Sync block's timestamp, minus
`EEZ_SUBMISSION_SLACK_MS`, minus `EEZ_PROOF_TIME_MS`. A composer that holds a tx, inbound or
outbound, not built into a block that stands and not waiting for its nonce (see "Held cross-chain
txs") waits until its L1 node has reached the ticket's L1 parent, since a rich Sync block of
either kind of tx is composed against it; it answers with a **rich Sync block**,
"nothing to compose", "not ready" or "failed". The ticket waits for the composers that are not
behind on rich Sync tickets. One that gave no usable answer in time to an earlier rich Sync ticket
is waited for only while no rich Sync block has arrived, and is waited for again after its next
usable answer in time to one. Another composer's "nothing to compose" keeps that composer caught
up but does not close a ticket that waits for nothing else than composers that are behind: it
stays open for their blocks, up to its deadline.

A rich Sync block follows the header rule too, and also:

- its L1 context is the ticket's L1 parent and timestamp;
- its txs form execution groups, and every user tx in it directly follows a table load (a system
  tx that loads the cross-chain execution table);
- its outbound user txs are the block's user txs in order; each inbound L1 tx decodes, its signer
  recovers, it names no chain id or the L1's, the one `EEZ_L1_RPC_URL` serves, and no other
  inbound tx or block user tx has its hash;
- its list of txs names each tx it carries once, with the hash, sender, direction and nonce of
  its bytes;
- the compositions name the inbound L1 txs by hash, one each and in their order: the batch chains
  the inbound entries in the compositions' order, the bundle carries the inbound L1 txs in
  theirs, and EEZ.sol applies an inbound entry only when the proxy call that matches it comes
  next. Nothing checks what an inbound L1 tx calls, that its composition is what it does on L1,
  or its gas (see the known gaps below).

The rich blocks are ranked by the same key and imported as above: the first always, each further
one only before the ticket's deadline. "Nothing to compose" ranks below every rich block. The
first block reth accepts is proven. When the prover rejects it, its composer gets that outcome and
a strike, and the sequencer imports and proves the next answer it already holds. It never asks a
composer again.

The slot ends when a block's postBatch is signed and staged, when the answers run out, or when the
ticket's deadline passes. It ends at once when the prover could not finish (it was unavailable,
gave no answer because the transport failed during the proof, ran out of time or aborted) or the
postBatch cannot be built, because another block would fail the same way. A prover that could not
finish gives no strike, and its composer hears the outcome as the batcher gave it, its txs
charged as the single-process node charges them. A postBatch that cannot be built gives the
chosen block's composer a strike: if that was not its fault, every
composer would have failed alike, and the strike only ranks its blocks last for the next 32
tickets of every kind. A block that reaches the prover after the proof-start cutoff, too slow to
import and prepare in the 200 ms after the compose deadline, is such a postBatch: no proof
starts, and its txs are not charged. A slot without a staged rich block gets the sequencer's
empty Sync block and a minimal batch, except after such a cutoff miss: the minimal batch is for
the same L1 block and misses the same cutoff, so the slot posts no batch of its own. The batcher
tries a bounded historical chunk instead, a batch with no compositions and no pinned L1 block, so
no cutoff, that ends at an earlier empty Sync block above the height L1 has confirmed; there is
none while L1 has confirmed the last slot's Sync block, and it then logs the ERROR
`eez.composer.emission.prefix_fallback_failed`. It logs the ERROR
`eez.composer.phase1.prepare_failed`, and the sequencer commits its empty Sync block. When a
composer failed or every rich block was refused, and none said "nothing to compose", the slot
posts nothing and the sequencer asks for a plain Sync block instead.

What each composer hears about its rich Sync answer, and what that charges its txs:

| Its answer | Outcome frame | Strike | Charge on its txs |
|---|---|---|---|
| chosen and staged | none | no | none |
| refused by the sequencer's reth | `BlockRefused` | yes | one attempt each |
| prover names a culprit | `Rejected`, culprit | yes | culprit and its later nonces evicted; none on the others |
| prover rejects, no culprit | `Rejected` | yes | one attempt each |
| prover runs out of time or aborts | `ProverFailed`, charge | no | one attempt each |
| prover unavailable, or no answer from the prover because the transport failed | `ProverFailed`, no charge | no | none |
| its postBatch cannot be built (a local failure building the proof inputs included), or it reached the prover after the proof-start cutoff | none | yes | none |
| refused at `Submit` | none | no | none |
| anything else | none | no | none |

An answer is refused at `Submit` when it fails the checks, arrives after the ticket closed, or is
still being checked when the ticket closes.
"Anything else" is a block that was not chosen or could not be imported for a reason of the
sequencer's own. The frame decides only the charge. A block that does not join the chain holds
none of its txs back, so in every row but the first the next drain finds them usable unless their
nonces have passed (see "Held cross-chain txs"). A charged tx counts the attempt and is evicted,
with its later nonces, at the attempt bound.

The sequencer records, in memory, which composer built each staged batch, until the batch
resolves. When recovery charges one of that batch's txs an attempt (L1 ran none or only part of
the batch, or the sequencer's reth refused its Sync block at the commit) or an exclusion (an
accepted bundle that missed its target), it sends a dispose frame to that composer only; the
composer keeps the count and evicts the tx at the bound, as the single-process node does. Such a
charge also strikes that composer, once per batch (see "Strikes"). A minimal batch carries no txs
and needs none. Recovery sends nothing else: whether a batch's txs settled, were spent or came
back, the composer reads from the chains.

An outcome frame names the block it is about, and a dispose frame the Sync block of each batch
it charges. A dispose frame names each tx by hash, and so does a culprit; any other outcome
charges the txs the composer built into its block. The composer applies a charge to a held tx
built into no block or into the block the charge names, and skips one built into a different
block. The block a charge names never stays on the sequencer's chain as built: it was refused,
rejected or not proven, or its batch failed and its empty sibling replaced it, or L1 settled
part of it and the Deriver's block replaced it. So the composer applies the charge, and evicts at
the bound, also while that block still stands on its own chain because it has not yet adopted
the sequencer's head that replaced it. Each frame is sent once, when it is issued, on a queue of
its session's own, apart from the session's tickets: up to 16 frames, which the session's writer
sends at once, also while a ticket waits for the head of its parent. So a frame never holds up
or displaces a ticket, and one issued before a ticket goes out before it. One for a session that
is disconnected, or whose queue is full, is dropped with the DEBUG
`eez.sequencer.composer.frame_dropped`; one for a session that is gone, also when the composer
has since come back in a new session, is dropped with the same event at WARN, and so are the
outcomes of answers given in a session that is gone. A lost frame costs its txs one uncharged
attempt and changes nothing else.

## Fee recipients

Each process builds its blocks to its own `EEZ_L2_FEE_RECIPIENT`. The header rule leaves the
beneficiary and the extra data to the builder and the subscription does not compare them. It does
compare the fee collector of the L2 genesis config, which execution credits the base fees to: a
composer with another one would build blocks whose state root the sequencer's reth refuses. The
sequencer's fallback and catch-up blocks, empty Sync blocks and empty blocks pay the sequencer's.
Every builder in this repository writes empty extra data. The DA payload records each block's beneficiary and
extra data, and the Deriver rebuilds every block with them. The blob budget sizes a Sync block as
if its beneficiary differs from its parent's and it carries 32 bytes of extra data that differ
from its parent's, so a composer's choices never push a batch over the budget.

## Transactions: gossip, fronts and refusals

- **Pure L2 txs are gossiped** between L2 nodes over devp2p, when the operator peers them. A tx
  sent to any node can reach every composer and the sequencer; whoever builds the block that
  includes it gets its tip. `--disable-tx-gossip` is the operator's choice, never forced.
- **Peer both ways** with reth's own flags: name every other L2 node in each node's
  `--trusted-peers`, or use discovery with `--bootnodes`. reth backs off at least 30 s before it
  dials again a peer it could not reach, so a node that starts or restarts before its peer would
  otherwise stay unpeered that long. Every eez node binary refuses to start with discovery on and
  no `--bootnodes`, because reth would then dial Ethereum mainnet's bootnodes.
- **Cross-chain txs never enter a normal pool.** A composer runs one front per source chain
  (`EEZ_L1_XCHAIN_PORT`, `EEZ_L2_XCHAIN_PORT`). A front forwards `eth_*` reads to the source
  chain's RPC and takes a single `eth_sendRawTransaction`: a tx that passes the front's checks
  goes to the composer's held pool and one that fails them is refused, while a contract
  creation, or bytes that do not decode as a tx, are forwarded like a read. It refuses every
  other submission method, an `eth_sendRawTransaction` inside a JSON-RPC batch, and any method
  outside `eth_*`. A composer's L2 pool turns away every tx its held pool holds.
- **A dropped block's pure L2 txs return to the pool.** When a reorg drops blocks, that is when
  other blocks take their place (a failed bundle's rollback, the Deriver's replacements, the head
  follower's moves), every node's L2 pool takes back each of their txs the new blocks did not
  mine, as a local tx: reth's per-sender limit (`--txpool.max-account-slots`, 16) does not apply
  to it unless the operator passes `--txpool.nolocals`. Native system txs and the refused
  cross-chain txs (next entry) stay out; any other tx the pool turns away is logged with the
  WARN `eez.node.pool.readd_failed`. A node that falls behind on canonical-state notifications
  skips the ones it missed and logs the WARN `eez.node.pool.readd_lagged`; a reorg among them
  returns only the txs reth re-adds itself, within the per-sender limit. A rewind with nothing
  in the dropped blocks' place returns no tx.
- **A dropped Sync block's cross-chain txs are refused.** When a node drops Sync blocks it held
  (a failed bundle's rollback, the Deriver's replacements and retreats, the head follower's
  moves), it first refuses their cross-chain user txs: each user tx that directly follows a table
  load. Its L2 pool turns them away, so it neither mines nor gossips them as plain L2 calls. The
  refusal lasts until the node's head is 64 blocks above the last height it dropped, or until
  the node restarts. A node that never held the block does not refuse them, except a composer
  whose block the sequencer refuses for them (next entry).
- **The sequencer refuses a block that carries a tx it refuses.** A Live, Future or plain Sync
  block runs every tx as a plain L2 call, so one that carries a tx the sequencer refuses is
  refused at `Submit` with `REFUSED_TXS`, the reply naming each such tx. This holds for every
  composer, also one that never held the dropped block, as after its restart or when it joined
  later, and took the tx by RPC or gossip. The composer then refuses the txs of its block that
  the reply names, until its head is 64 blocks above its head at the reply, drops them from its
  L2 pool, so it gossips them no further, and logs the WARN `eez.composer.txs.refused`; a hash
  the reply names that its block does not carry is left alone, with the WARN
  `eez.composer.txs.refused_not_carried`. The refusal applies when the reply is handled: a block
  already being built, or one built from a copy of the tx that arrived again, by RPC or gossip,
  between the pool validator's check and the refusal, can still carry it; the sequencer refuses
  that block too, and the composer refuses the tx once more. The refusal gives no strike. A rich
  Sync block can carry the same tx, following a table load: that is its cross-chain retry, which
  is not refused.

## Held cross-chain txs

A composer keeps the cross-chain txs its fronts take in one held pool, in the order it took
them; a tx keeps its place until it leaves the pool. With each tx it keeps the body, the attempt
and exclusion counts and, once it builds the tx into a rich Sync block, that block's number and
hash. A **drain**, for a rich Sync ticket, takes the usable txs in the held pool's order and
leaves the rest where they are. The chains the composer follows, its L2 chain and its embedded
L1, decide whether a drain takes a tx and whether the sweep drops it. A message from the
sequencer can only charge a tx or name it as the prover's culprit: a charge at the bound, or the
naming, evicts the tx with its later nonces (see below). The single process keeps its held txs by
the same rules; its own recovery charges them.

At a drain the composer looks at each held tx against the ticket's L2 parent and pinned L1
parent:

1. While the block the composer built the tx into stands on the chain of the ticket's L2 parent,
   the tx is **not usable**, unless it is an inbound tx that only reads the L2: it has no entry in
   the block, which then stands whether or not the tx landed, so step 2 decides. A block whose canonical hash cannot be read counts as standing for
   that drain, with the WARN `eez.composer.drain.block_unread`.
2. Otherwise the composer reads the sender's nonce on the tx's source chain at the ticket's
   parent: the pinned L1 parent for an inbound tx, the L2 parent for an outbound one. Once the
   read succeeds it forgets the tx's block. When that nonce is not past the tx's, the tx is
   **usable**, with the INFO `eez.composer.held.returned` when it had a block. When it is, the tx
   **waits**, its body kept, since an L1 reorg or a dropped L2 block can turn the nonce back; the
   INFO `eez.composer.held.waiting` marks the drain that first finds it waiting.
3. When the read fails, the drain skips that sender's txs, which keep their block, with the WARN
   `eez.composer.cc_compose.source_nonce_check_failed`.

A drain takes each sender's usable txs in nonce order. A usable tx above a lower nonce of the same
sender and direction that is not past and that the drain does not take (its block stands, the
drain is full, or that tx changed during the drain) cannot run without it, and stays held as it
is for a later drain.

A drain runs only while some held tx, a waiting one included, only reads or is built into no block
that stands on the chain of the ticket's L2 parent: otherwise nothing is usable, and the composer answers
"nothing to compose" without pinning the L1 parent. A composer whose L2 chain does not hold the
ticket's parent when the drain starts answers "not ready", with the WARN
`eez.composer.drain.parent_not_canonical`; one that cannot read its canonical block at the
parent's height answers "failed", with the WARN `eez.composer.drain.parent_unread`, and one that
cannot open the state of either parent answers "failed", with the WARN
`eez.composer.drain.state_unavailable`. The single process, whose Batcher reads the answer, posts
no batch on "failed": it logs the ERROR `eez.composer.cc_compose.failed` and commits the Sync
block without one, and the next batch covers that slot's blocks. One whose L1 node does
not hold the L1 parent as its best block when the drain starts answers "nothing to compose", with
the WARN `eez.composer.l1_parent.unavailable`, and one that cannot read its L1 node there answers
"failed", with the same WARN. A tx that waits for its nonce does not make a
composer wait for the L1 parent; every drain that runs classifies it again.

When the composer starts, and then on each move of the L2 finalized head or the embedded L1's, a
**sweep** drops each held tx, inbound or outbound, that has run for good:

- **by its nonce**, when the sender's nonce at the finalized block of the tx's source chain is
  past it;
- **by its block**, when the block the composer built it into stands on its L2 chain at or below
  the L2 finalized block, also when the sender's nonce never passes it (see "A final block can
  carry a tx whose nonce never passes" in the limits). A tx that only reads is dropped by its
  nonce alone.

It logs the DEBUG `eez.composer.held.dropped` for each tx it drops, by its nonce or its block,
and the INFO `eez.composer.held.swept` with the txs it dropped in each direction, how many of
them were built into a final block (`in_final_block_dropped`), and the number still held. The
`testing` L1 finalizes the block 63 below its head (reth's dev miner); `devnet` and `chiado` the
block their consensus client finalizes. A source chain that reports no finalized block drops none
of its txs by their nonce until it reports one, and while the L2 reports none no tx is dropped by
its block; the composer logs the WARN `eez.composer.held.no_finalized_block` when that starts and
the INFO `eez.composer.held.finalized_block_reported` when it ends. A sweep that cannot read a
chain's finalized block or its state drops none of that chain's txs by their nonce, with the WARN
`eez.composer.held.finalized_state_unread`, and when that chain is the L2 it drops no tx by its
block either. One that cannot read a sender's nonce drops none of that sender's txs by their
nonce, with the WARN `eez.composer.cc_compose.source_nonce_check_failed`, and one that cannot
read the canonical L2 block at a tx's height does not drop that tx by its block, with the WARN
`eez.composer.held.canonical_read_failed`.

Charges come from the sequencer's frames (see "The Sync slot"): a tx is evicted, with its later
nonces, at 3 attempts or 24 exclusions, also while the charged block stands on the composer's
chain; a later nonce built into another block is spared while that block stands or its canonical
block cannot be read, with the WARN `eez.composer.held.eviction_spared`, and so is the tx itself,
with all its later nonces, when it is built into such a block. An eviction names the tx
it evicts: once a replacement has taken that tx's nonce, it evicts nothing. A charge skips a tx built into another block than the one it
names, with the INFO `eez.composer.recovery.charge_skipped`, and a charge naming txs the composer
does not hold logs the WARN `eez.composer.recovery.unknown_txs`. A front takes
a same-nonce replacement of a held tx only while that tx is in no block, or in one another block
has replaced at its height; while that height is above the composer's head, or its canonical block
cannot be read, the replacement is refused. The composer's L2 pool turns away every tx in the
held pool, usable or waiting.

| Case | What becomes of the held tx |
|---|---|
| block not chosen | another block is at that height: usable at the next drain |
| batch settled | its block stands: not usable; dropped once that block is final or its nonce is past it at the finalized block |
| batch settled, a tx that only reads did not land | its nonce is not past it: usable again, though its block stands |
| batch failed | the empty sibling replaces its block: usable again |
| partial settlement | the Deriver's block replaces it: the txs L1 spent wait, the others are usable |
| reverted tx | its nonce is past it: it waits, and is dropped at finality |
| L1 reorg of a confirmed batch | its block leaves the chain. Outbound: usable again. Inbound: usable again while its L1 nonce has not passed, else it waits and is dropped at finality (see "An L1 reorg can lose an inbound tx" in the limits) |
| sequencer restart | nothing to do: the blocks of the lost tail have left the chain |
| two composers hold one tx | the copy of the composer whose block lost waits, and is usable again if a reorg turns the nonce back |

## Restarts

- **The sequencer restarts.** It has a new instance, which its welcome names. Each composer
  reconnects (250 ms, doubling to 5 s between tries), sees the new instance and names it in its
  answers. It needs nothing else: the composer follows the new chain, which the blocks of the
  lost tail have left, so at the next drain their txs are usable or wait by their nonces (see
  "Held cross-chain txs"). Frames the old process had not sent are lost. Sessions, strikes,
  builder records and the sequencer's refusals start empty, so every session is newly joined for
  the first 32 tickets.
- **A composer restarts.** It has a new secret, a new session and an empty held pool. While it is
  down the other composers build, or the sequencer when none answers. Its new session is newly
  joined: for its first 32 tickets its blocks rank behind those of established composers. Frames
  for batches it built go to its old session and are dropped.
- **A composer joins late.** It gets the current signed head and then the newest head each
  time one is signed; a head replaced before it was sent is skipped. It fetches the blocks under
  a head it cannot place with `Blocks` (at most 64 per call). It gets tickets from its first
  subscription. Until it has adopted their parents it answers "not ready" and is behind; its
  first usable answer in time to each kind of ticket catches it up on that kind. It is newly
  joined for its first 32 tickets.

## Mutual TLS

The link runs in plaintext or with mutual TLS. Plaintext is for loopback or a private network:
anyone who reaches the port can subscribe as a composer. With mutual TLS only the holders of a
certificate that chains to `EEZ_COMPOSE_TLS_CLIENT_CA` are served, and the port still belongs on
a private network: nothing caps the handshakes in progress (see "Pending TLS handshakes are not
capped" in the limits).

- Each side's three TLS variables are set together, or none of them for plaintext. An empty value
  counts as unset; a partial set is a startup error naming the missing variables. On the
  composer, an `https` address in `EEZ_SEQUENCER_URL` needs the three, and the three need every
  address to be `https`; one TLS configuration serves all of them.
- The files are read and checked at startup: a file that cannot be read, holds no certificate or
  no key, or a key that is not its certificate's, is a startup error naming the file.
- Each side logs at INFO which the link is (`eez.node.compose_listen.bound` on the sequencer,
  `eez.node.sequencer_link` on the composer, with `link = "mutual TLS"` or `"plaintext"`). Key
  material and file contents are never logged. A plaintext sequencer bound beyond loopback logs
  the WARN `eez.node.compose_listen.not_loopback`.
- Each sequencer's certificate names the host of its address in `EEZ_SEQUENCER_URL` (a DNS name
  or an IPv4 address; an `https` address whose host is an IPv6 literal, such as
  `https://[::1]:50051`, is refused at startup) and chains to `EEZ_SEQUENCER_TLS_CA`; with
  replicated sequencers, each member's certificate names its own host. A composer's chains to
  `EEZ_COMPOSE_TLS_CLIENT_CA`; anyone holding one may be a composer. A certificate that lists
  extended key usages must include `serverAuth` (the sequencer) or `clientAuth` (a composer).
  Both use rustls, TLS 1.2 or 1.3, the sequencer with the ring provider.

A composer without a certificate, with one from another CA or an expired one, and a sequencer
certificate that does not name its address's host, are all refused at the handshake:

- The composer logs WARN `eez.composer.sequencer.disconnected` with the error and the errors
  under it, rustls's reason among them, and tries again with its usual backoff, so a fixed
  certificate on either side is picked up without a restart of the other.
- The sequencer drops the connection and logs it only at DEBUG
  (`eez.sequencer.composer.handshake_failed`). A peer that sends no handshake within 5 s is
  dropped the same way.
- A plaintext composer against a TLS sequencer gets an HTTP/2 error and logs the same WARN on
  every try.
- A TLS failure never stops the composer; a subscription refused with `FAILED_PRECONDITION`, or a
  welcome naming another version, rollup id or head signer, does, once a whole round of the list
  meets one and no welcome.

## Limits and known gaps

- **Numbers.** 8 composers at once; a strike lasts 32 tickets; a new session ranks behind
  established ones for its first 32 tickets; 500 ms per Live, Future or plain Sync ticket by
  default, at a Sync trigger at most its share of the time to the compose deadline, the Sync block
  counting for two shares; `EEZ_TICKET_TIMEOUT_MS` at least 100 ms; at least 100 ms per ticket of
  either kind, a block given less getting none and a rich Sync ticket with less left not being
  issued; a rich Sync answer by the compose deadline, 200 ms before the proof-start cutoff; 4
  tickets and 16 outcome and dispose frames queued per session; 16 MiB per message; 64 blocks per
  `Blocks` reply, and 8 `Blocks` reads at once, any further call refused `RESOURCE_EXHAUSTED`.
  HTTP/2 keepalive pings every 1 s,
  so a dead peer is noticed in about 3 s. The sequencer's logs show at most 64 characters of a
  composer's name and 512 of the reason of its "not ready" or "failed" answer, control characters
  replaced.
- **Clocks.** A composer ignores a signed head whose epoch is more than 10 s (`MAX_FUTURE_MS`)
  ahead of its own wall clock, and logs the WARN `eez.composer.sequencer.head_ignored`
  (`Future`). A single sequencer's epoch is its start, by its wall clock, in milliseconds.
  [Replicated sequencers](conductor.md) take the wall clock of the member that activates first,
  then the previous epoch plus 1 at each later activation, so their epoch stays at that first
  activation, whatever the members' clocks say. So a composer's clock must not run more than 10 s
  behind the clock that set the epoch: one further behind adopts no head until the sequencer, or
  the replicated sequencers since their first activation, have run for the difference less 10 s,
  and meanwhile answers "not ready" to tickets on the heads it ignored, so the sequencer builds
  those blocks through its fallback.
- **A composer that keeps losing.** Its pure L2 txs still land through gossip in other blocks.
  Its cross-chain txs are only in its own held pool, so they land only in a rich Sync block it
  builds; each time it loses they are usable again at its next drain, uncharged, and they can wait
  with no bound.
- **A restarted or new composer wins no block for about 32 tickets** while an established
  composer answers with a block, whatever gas its own blocks use. Gossip carries the pure L2 txs
  sent to it to the other composers, whose blocks take them and earn their tips; those sent only
  to it wait that long when it is unpeered or the operator runs it with `--disable-tx-gossip`.
- **A new session ranks behind established ones only while an established composer answers with a
  block.** When none does (in the first 32 tickets after a sequencer restart, after a lone
  composer restarts, or while the established composers are struck, behind or not ready), sessions
  with fresh instance ids that claim a high gas use are imported first: the first always, further
  ones until the ticket's deadline, up to 7 on a ticket. When the deadline passes first, the
  honest block is not imported and the sequencer builds the block itself.
- **The time bound can cost a good block.** The rank trusts an established session's claimed gas
  until the import. A session that stays connected for 32 tickets, claims the most gas, answers
  just before the deadline and sends a block reth refuses has its block imported first; the import
  ends past the deadline, so the other answers are refused for time and the sequencer builds the
  block itself. The session then has a strike for 32 tickets, after which it can do it again: one
  block ticket in 33 per such session, about 7 in 33 with 7 sessions. The txs are not lost: they
  stay in their composers' pools and, with gossip on and the nodes peered, in the sequencer's,
  whose fallback block takes them.
- **The first import is not bounded.** The first block of a ticket is imported even after the
  deadline, so one block's execution can take the sequencer past it.
- **A lone composer that is stuck but connected** is waited for until the deadline on every
  ticket. A catch-up does not wait for it: the sequencer builds catch-up blocks itself.
- **Shared pools give the block to the fastest composer.** Gossip gives every composer the same
  pure L2 txs, so their blocks use the same gas and, among composers of the same standing (both
  established or both newly joined, neither struck), the earlier answer wins. Tips follow answer
  speed, not which node the user sent the tx to.
- **A composer far from the sequencer.** A Sync trigger fires
  `(future + 1) × L2 block time − EEZ_PROOF_TIME_MS − EEZ_SUBMISSION_SLACK_MS` before the slot's
  proof-start cutoff, where `future`, the number of Future blocks per slot, is
  `ceil((EEZ_PROOF_TIME_MS + EEZ_SUBMISSION_SLACK_MS + EEZ_COMPOSE_TIME_MS) / L2 block time) − 1`.
  That time is at least `EEZ_COMPOSE_TIME_MS` and less than one L2 block time more. Without
  `EEZ_COMPOSE_TIME_MS` it is less than one L2 block time and `EEZ_SUBMISSION_SLACK_MS` moves it;
  when `EEZ_PROOF_TIME_MS` plus `EEZ_SUBMISSION_SLACK_MS` is a whole multiple of the L2 block time
  it would be zero: the trigger would fire at the cutoff and every Sync slot would be deferred as
  late, posting no batch of its own, so the single process refuses that timing at startup and the
  sequencer refuses it by its own floor (below). The single process's refusal asks for an
  `EEZ_COMPOSE_TIME_MS` of at least 1 ms, or another proof time or slack, when a compose time of
  1 ms fits the timing; when `EEZ_PROOF_TIME_MS` plus `EEZ_SUBMISSION_SLACK_MS` already equals the
  L1 block time less one L2 block time, none fits, and it asks for a lower proof time or slack. No
  other time fails that check, however short. A composer process and a follower fire no Sync
  trigger and start with that timing. The single process defers a Sync slot
  as late (the WARN `eez.sequencer.sync_slot.deferred_late`: an empty Sync block, the pool held)
  when the proof-start cutoff has passed by the time its trigger has made the blocks before the
  Sync block; with 1 ms from the trigger to the cutoff, that is every slot where the trigger's
  delay and those blocks take more than 1 ms. The sequencer has its own floor: a rich Sync answer
  is due by the compose deadline, 200 ms before the cutoff, and a rich Sync ticket is not issued
  with under 100 ms left to it, so the sequencer refuses to start with a trigger that fires less
  than 300 ms before the cutoff, and asks for an `EEZ_COMPOSE_TIME_MS` of at least 300 ms, which
  clears it, or, when none fits the timing, a lower proof time or slack. With 5 s L1 and 1 s L2
  blocks, a 2500 ms proof time, 1300 ms of slack and no compose time fire the trigger 200 ms
  before the cutoff and are refused, with no room for a compose time; a 1800 ms proof time with
  the same slack, the timing of the Chiado files, fires it 900 ms before. The sequencer logs the trigger's time and what it leaves to the compose
  deadline at startup (`eez.node.timing`), and WARNs when that is under `EEZ_TICKET_TIMEOUT_MS` +
  100 ms (`eez.node.timing.ticket_timeout_over_compose_window`; next entry). The blocks the
  trigger makes before the Sync block share the time to the compose deadline, the Sync block
  counting for two; a block whose share is under 100 ms gets no ticket, and the rich Sync ticket
  gets what those blocks leave, if that is 100 ms or more. A composer whose round trip is longer
  than a trigger's share loses that trigger's block tickets and is logged as behind at most once
  per slot; one whose round trip and composition take longer than the time the rich Sync ticket
  gets loses the rich Sync block too. Its late answers to the block tickets do not hold up the
  rich Sync ticket: it does not wait for their replies, and does not serve a block ticket whose
  build has not begun when the rich one arrives; a build already running finishes and is
  answered first.
  A composer counts a ticket's time from the ticket's arrival, so its deadline falls about one
  one-way delay after the sequencer's, more when the ticket waited in the stream. Its "not ready",
  sent 50 ms before its own deadline, reaches the sequencer in time only when the round trip is
  under 50 ms; otherwise it arrives after the deadline, and a ticket still waiting for that
  composer runs to its deadline instead of closing on the answer. Either way the composer is
  behind on that kind of ticket until it answers one in time. A rich Sync block it finishes within
  the last round trip of the ticket's time, as it counts it, arrives late: it is refused `LATE`,
  and its txs, charged nothing, are usable at the next drain.
  `EEZ_COMPOSE_TIME_MS` is the least time from the trigger to the cutoff; less the 200 ms margin,
  it is the least time to the compose deadline. The trigger makes the blocks before the Sync
  block in that time, so a far composer's rich Sync ticket gets what is left of it once they are
  made. It comes at a cost: each L2 block time of it adds one
  Future block per slot, so after a trigger a pure L2 tx can wait one L2 block time longer for a
  block, and a cross-chain tx must reach a composer's held pool one L2 block time earlier before
  its L1 slot.
- **A block ticket that runs into the Sync trigger.** A live tick's ticket waits up to
  `EEZ_TICKET_TIMEOUT_MS` like any other. When it is still waiting at the trigger's instant, the
  trigger starts that much later: its shares shrink, and its blocks left under 100 ms are built
  by the sequencer. Live ticks fall on the L2 block grid, the last one before a trigger a whole L2
  block time ahead of it, so a tick's ticket runs into the trigger only when the sequencer takes
  the tick up late or the tick's tickets, with the import and commit of their blocks, take longer
  than an L2 block time. A tick asks for no further ticket once another event waits, so the
  trigger waits for one ticket at most. Take such a ticket, issued just before the trigger, that
  waits its whole timeout.
  With a trigger-to-cutoff time of `EEZ_TICKET_TIMEOUT_MS` + 200 ms + 100 ms, that
  tick leaves the trigger about 100 ms before the compose deadline, less the import and commit of
  the tick's own block, so at that bound the rich Sync ticket can still be missed; with more, the
  trigger has as much more, shared between its own blocks and the rich Sync ticket. Below the
  bound, a slow composer can take the rich Sync ticket's time in the slots where a tick's ticket
  runs into the trigger. With 1 s from the trigger to the cutoff and the 500 ms default, such a tick
  leaves the trigger about 300 ms to the compose deadline, less the import and commit of its block.
  The sequencer WARNs at startup when its timing is below that bound
  (`eez.node.timing.ticket_timeout_over_compose_window`).
- **A lone composer slower than a trigger's share.** In every layout the trigger makes the slot's
  last Live block, whose timestamp is the trigger's instant and gets no live tick, and the Future
  blocks, each within its share of the time to the compose deadline; with a small compose window
  a share is under 100 ms and the sequencer builds that block itself. A lone composer slower than
  the trigger's share but inside `EEZ_TICKET_TIMEOUT_MS` has those blocks fall back at every slot.
  In a layout with one Live block per slot they are every block it is asked for, so the fallbacks
  are logged at ERROR from the second slot on, although it still builds every rich Sync block.
- **A rolled-back cross-chain tx can be replayed as a plain tx.** Within the sequencer's 64-block
  refusal window, the sequencer refuses any composer's Live, Future or plain Sync block that
  carries it, also from a composer that never held the dropped block, and that composer refuses it
  in turn.
  Once the window has passed, or after the sequencer restarts, whose refusals start empty, anyone
  can send the signed tx to a node's RPC, and a composer that does not hold it mines it as a plain
  call, which reverts and spends the nonce. So can a single-process node that never held the block
  or has restarted since. With pure L2 tx gossip on, the node that takes it relays it, and so
  does each peer that never refused it. The composer that holds the tx never mines it so: its L2
  pool turns the tx away until the sweep drops it (see "Held cross-chain txs").
- **Over-budget rich blocks are caught by the Batcher, not at the check.** The sequencer cannot
  tell from a rich block alone whether it fits the batch budget. One that does not fit cannot
  have its postBatch built, so the slot ends with a minimal batch and no other answer tried, and
  its composer gets a strike. While other composers answer, it then costs one rich slot per
  strike; a lone composer that keeps doing it costs every rich slot.
- **A composer chooses the L1 txs of its bundle.** The sequencer appends a rich block's inbound
  L1 txs to its bundle after the postBatch. While `EEZ_PARTIAL_CONSUMPTION` is on, the default,
  the relay may drop each of them on revert; with it off, one that reverts fails the whole
  bundle. The sequencer checks that they decode, name no chain or the L1's, are carried once,
  match the listed hash, sender and nonce, and are named by the compositions, one each and in
  their order; the sender is matched only against the answer's own list, and the proof signer
  never sees them. It does not check what a tx calls, that its composition is what it does on L1,
  or the gas the answer says its outbound target calls take, which only feeds the postBatch's gas
  check: these need L1 execution, and the sequencer runs no L1 node. Nor does it check a tx's gas
  limit against the L1's per-tx cap (EIP-7825). A bundle any of these makes fail strikes the
  composer (see below). So a composer can land any validly signed L1 tx it holds right after
  the postBatch, paired with a composition that has no entries, and the batch settles in full. A
  composition that does not match its tx cannot change state: EEZ.sol applies an inbound entry
  only when a proxy call in that L1 block matches it, so the batch settles partially, and
  recovery's charge of the tx where L1 stopped strikes the composer. A tx the relay counts as
  invalid can make it drop the bundle, and the exclusion that follows strikes the composer too.
- **A block handed to the prover too late is not charged.** A block the sequencer has not
  imported and prepared by the proof-start cutoff gets no proof, and neither does the minimal
  batch for the same L1 block, so the slot posts no batch of its own (see the Sync slot). The
  block's txs are charged nothing, and its composer gets the strike of a postBatch that cannot be
  built, so a block too slow to import and prepare does not win the next slots. The
  single-process node does not charge such a block either. A proof that runs out of time once
  started is still charged.
- **Nothing bounds a block that cannot be prepared in time.** A block the sequencer cannot import
  and prepare in the 200 ms between the compose deadline and the proof-start cutoff has its txs
  retried uncharged at every Sync slot, never evicted, like the two entries below. With remote
  composers its builder is struck, so other composers' blocks go first. A lone composer and the
  single process have no such relief: they drain the same txs again at every slot, and every rich
  slot is lost until the block prepares in time or the operator steps in. Charging the miss, as a
  proof that runs out of time is charged, would evict the txs at the third such slot.
- **A tx that makes the prover die is never evicted.** A prover process that dies during a proof
  gives no answer, and the failed transport counts as the prover unavailable, which charges
  nothing. So a tx whose batch makes the prover process die is charged nothing and is retried at
  every Sync slot, never evicted, and the rich Sync block of the composer that holds it fails each
  time it is chosen, ending that slot without another block tried. The single-process node
  charges a prover failure the same way, so there too such a tx is retried uncharged at every
  Sync slot and never evicted.
- **A tx whose block makes local witness building fail is never evicted.** A local failure
  building the proof inputs counts as a postBatch that cannot be built: the txs are charged
  nothing, so a tx whose block fails witness building every time is retried at every Sync slot
  and never evicted.
- **A prover stream closed with no final status counts as a rejection.** A stream that ends
  before its response counts as the prover unavailable, and so does a status the client's
  transport made up from a transport error (a lost connection, an HTTP/2 reset or GOAWAY with an
  error code, a cancelled request), whatever its code. A status with no transport error under it
  counts by its code, also one the client made up: a stream cut inside a message is `INTERNAL`,
  one closed with no final status, as when a shutdown or a proxy closes it cleanly, is `UNKNOWN`,
  and a proxy's HTTP error status gives the code it maps to. An `INTERNAL` or `UNKNOWN` counts as
  the prover's rejection: the chosen block's composer gets a strike and its txs are charged.
- **A batch that fails on L1 strikes its builder only afterwards.** A composer whose blocks pass
  every check but whose batch then fails on L1 or is not included is struck once recovery
  charges or excludes one of the batch's txs. While another composer answers with a rich Sync
  block, such a composer then wins about one rich slot per 32 tickets. An honest composer is
  struck too when its batch fails for a reason not its own: the L1 block was built without the
  relay's bundle; a rival post or an L1 reorg moved the root the batch builds on; L1 state moved
  before the bundle's place in its block; a user tx reverted by itself; the poster's nonce,
  balance or fee caps kept the postBatch out; or its proof failed to verify. With every composer
  struck, the rank is as it was before the strikes. Recovery charges no tx, so no one is struck,
  when the relay did not accept the bundle, the target L1 block's timestamp is not the pinned
  one, the pinned slot was skipped, the bundle went out late, or it was never sent or was
  withheld, unless the sequencer's reth refused its Sync block at the commit, which charges each
  of its txs an attempt. A strike never excludes a composer: the operator can shut one out only
  by replacing `EEZ_COMPOSE_TLS_CLIENT_CA` with a new CA, reissuing the other composers'
  certificates under it and restarting the sequencer and those composers.
- **A charge can be lost.** Outcome and dispose frames are sent once. One the composer cannot
  decode is skipped; one for a session that is disconnected, whose queue is full or that is gone
  is dropped; one the sequencer had not sent when it stopped is lost. Each lost charge gives its
  txs one attempt more than the bound, and a lost culprit eviction gives the culprit one more
  Sync slot. Nothing else depends on a frame: which txs a drain takes, and which the sweep drops,
  the composer reads from the chains.
- **A replacement can lose to its original.** A front takes a replacement while the held tx is in
  no block, also while a drain is building with it. The block then carries the original, and the
  replacement, once a drain finds its nonce passed, waits and is dropped at finality; if the block
  leaves the chain, the replacement is usable. A prover culprit naming the replaced original is not
  held, so the block's other txs are charged as for a rejection without a culprit.
- **A partial settlement's charge can miss its culprit.** When recovery cannot read a sender's
  nonce for a partially settled batch, it tries again at the next slot. If a drain built the
  culprit into another rich Sync block meanwhile, the charge names the old block and is skipped,
  so that attempt goes uncharged.
- **The held pool has no size cap.** A tx stays in the held pool until the sweep drops it or a
  charge evicts it. A tx whose block stands stays, body kept, until L1 finalizes the batch that
  carries that block, unless its nonce is final first. A tx whose nonce has passed waits, body
  kept, until its source chain finalizes past it: an inbound tx until L1 finalizes the block that
  spent its nonce, an outbound tx until L1 finalizes the batch that carries its L2 block. A
  source chain that reports no finalized block keeps the body of each of its txs not built into a
  final block.
- **A final block can carry a tx whose nonce never passes.** When the relay has no
  `eth_sendBundle` (JSON-RPC `-32601`), only the postBatch goes out, through the mempool, and the
  bundle's user L1 txs are never sent, so another caller's identical L1 call can consume an
  inbound tx's entry and the batch settles in full. The sender's nonce then never passes the held
  tx, and the sweep drops it once its block is final.
- **An L1 reorg can lose an inbound tx.** A reorg that orphans the L1 block of a confirmed batch
  returns that block's txs to the L1 node's pool, and the node can mine the batch's inbound user
  L1 txs again on their own, without their postBatch. Each then reverts, since its entry is not on
  L1, and spends its sender's nonce. The composer finds that nonce passed: the held tx waits, is
  dropped at finality, and its cross-chain call never lands; the user signs and sends it again.
  An outbound tx is not lost this way: its L2 block leaves the chain, and the tx is usable again.
- **After a lone sequencer restarts, two bundles can target the same L1 block.** A bundle sent
  but not yet landed when the sequencer restarts belongs to the tail the restart drops, so the
  composer finds its txs usable again, and their next batch's bundle can target the same L1 block
  as the first. L1 decides: the poster's nonce, the root check and each user's nonce let only one
  of them apply, and nothing is applied twice.
- **No allowlist of composers** beyond the TLS CA, no certificate revocation, and replacing a
  certificate or key takes a restart of that process. Sessions, strikes and builder records are
  in memory.
- **TLS variables set on the wrong process are not read.** A sequencer reads only
  `EEZ_COMPOSE_TLS_*`, a composer process only `EEZ_SEQUENCER_TLS_*`, and the single process
  neither, so a sequencer given the composer's names runs in plaintext. The startup lines
  `eez.node.compose_listen.bound` and `eez.node.sequencer_link` say which the link is.
- **Pending TLS handshakes are not capped.** The sequencer holds each accepted connection up to
  5 s for its TLS handshake, with no cap on how many, so the compose port belongs on a private
  network.
- **`compose.v1` is unstable until it is released.** Its messages may still change without a
  version bump.
