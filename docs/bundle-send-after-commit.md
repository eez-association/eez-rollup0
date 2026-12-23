# Bundle send after commit

A Sync block's `[postBatch, user tx…]` bundle goes to the relay only after the block commits on
L2, and L1 alone decides what happened to it.

## Order

1. The composer builds the rich Sync block, signs the postBatch, records the batch in the
   optimistic ledger and spawns the bundle observer. It logs `eez.composer.bundle.staged`. The
   observer waits.
2. The Sequencer commits the block (`commit_one_prebuilt`). On success it releases the bundle
   (`SyncSlotBlock.release`, a `BundleRelease`); a block reth rejects is released as rejected.
3. The observer sends the bundle, logs `eez.composer.bundle.dispatched` and watches L1.

A minimal postBatch takes the same steps and logs `eez.composer.phase1.bundle.staged` and
`eez.composer.phase1.bundle.dispatched`.

If the commit fails, or another block commits at that height, the
bundle is never sent: it logs `eez.composer.bundle.withheld`, never `dispatched`. So is an `Exact`
bundle whose block commits after its target L1 slot started (`timestamp·1000`). One that commits after `timestamp·1000 − submission slack`, the node's own margin, is still sent, and its failure charges nothing (`eez.composer.bundle.sent_late`). A
withheld bundle's txs are charged nothing, unless reth rejected the block as invalid
(`BundleRelease::rejected`), which charges each an attempt. The txs stay held: once their block
is off the chain, the next drain finds them usable (see "Held cross-chain txs"
in `composer-sequencer-link.md`). No bundle is sent
before its block commits, though the block can still be replaced after the bundle is sent.

Historical chunks have no block to wait for and send at once. Their one event is
`eez.composer.emission.historical_chunk`.

## Outcome

`Submitter::send_bundle` returns a `SentBundle { reply, outcome }`. It returns an error only when
nothing was sent.

- `reply` is the relay's answer: `Accepted`, `Rejected`, `Unanswered` (no usable answer arrived,
  including a relay 408, 429 or 5xx, so the relay may have taken the bundle) or `Unsupported` (the
  relay has no `eth_sendBundle`).
- `outcome` is what L1 shows: the post landed (`Included`), landed but its settlement could not be
  read (`IncludedUnread`), or the target passed without it (`Dropped`, with a `DropReason`).

Once L1's head has passed the target, only a readable target block without the post proves the
drop. A target block that stays unreadable ends the wait too: when it is still unreadable and the
post has no receipt 30 s (`TARGET_WAIT_BUDGET`) after the head first passed the target, the
observer returns `Dropped` with `DropReason::TargetUnreadable` and logs it at ERROR.

`bundle_verdict` maps the sent bundle to a verdict from `outcome` alone:

| L1 shows | Verdict |
|---|---|
| post landed, final state is the claimed endpoint | settled |
| post landed, some entries applied | settled partially |
| post landed, nothing applied | failed |
| post landed, settlement unread | unresolved: the batch stays pending until the cursor decides; failed without a charge if an L1 reorg drops the post first or it reverts |
| target passed without the post | failed |
| target passed, target block unreadable for 30 s, no receipt | failed, never charged |

The relay's answer only affects the charge. A sent bundle's failed batch is charged only if the
relay reply was `Accepted`, the node did not send it late, the pinned slot was not skipped, the
target block could be read and its timestamp matches the pin. A `Rejected` or `Unanswered` reply
says nothing about the txs, so it is never charged. If the post did land in a target block that
could not be read, recovery, which checks the cursor before it rolls a failed batch back, leaves the
block in place when the cursor has reached the Sync block by then
(`eez.composer.recovery.stale_verdict`); otherwise it replaces the block, and the Deriver restores
what L1 settled once it reads the post.

L1 then picks which budget the charge uses:

| L1 shows | Charge (`AttemptCharge`) | Budget |
|---|---|---|
| post landed, nothing applied | `Settlement` (`TxDisposition::Charge`) | `attempts`, up to `MAX_BUNDLE_ATTEMPTS` (3) |
| target passed without the post | `Excluded` (`TxDisposition::Exclude`) | `exclusions`, up to `MAX_EXCLUSIONS` (24) |

A tx that reaches either limit is evicted with its nonce suffix. An accepted bundle that a builder
left out uses up an exclusion, not one of the three attempts.

When the relay has no `eth_sendBundle`, only the postBatch goes through `eth_sendRawTransaction`, the user txs are never sent, and the reply is `Unsupported`, so a failed batch is not charged; a partial settlement still charges its first unconsumed tx.

## Cost

The send starts later by the time the commit takes. Both `dispatched` events carry
`commit_wait_ms`.

## Tests

- `relay_reply_lost_bundle_still_settles` (`eez-node-e2e`, `cross_chain`): the builder stub takes
  the bundle and drops the reply (`ack-lost`); the batch still settles.
- `bundle_verdict_selects_the_retry_budget`, `empty_settlement_checks_the_pin_before_charging` and
  `withheld_bundle_is_never_sent` (`eez-composer`).
- `post_bundle_classifies_every_reply` and `observe_returns_the_reason_for_each_drop_path`
  (`eez-l1`), the latter with a target block that stays unreadable.
- `valid_cross_chain_tx_survives_repeated_builder_exclusions` (`eez-node-e2e`, `cross_chain`): an
  accepted bundle that keeps being excluded uses up exclusions, not attempts, and the tx still settles.
- `stale_parent_withholds_the_bundle` (`eez-driver`).
