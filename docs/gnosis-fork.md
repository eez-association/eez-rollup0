# Gnosis Chain EEZ fork

A chain can be configured to continue from a Gnosis Chain block: the fork block.
Its children are EEZ-era blocks. They follow the Rollup0 rules with the
transition rules below, from the draft GIP "Gnosis Chain EEZ fork: activation
and transition rules".

The genesis block is the fork block. This client does not execute Gnosis-era
blocks, and it neither chooses the fork block nor registers it on L1. A chain
without the configuration below is unchanged.

## Configuration

The genesis `config` object carries the fork's parameters:

```json
{
  "config": {
    "gnosisFork": {
      "forkTimestamp": 1800000155,
      "exitsPerBlock": 16,
      "blsClaimContract": "0x...",
      "depositContract": "0x0b98057ea310f4d31f2a452b414647007d1645d9",
      "randaoDomain": "0x..."
    }
  }
}
```

| Key | GIP constant | Rule |
|---|---|---|
| `forkTimestamp` | `FORK_TIMESTAMP` | Must be second 35 of a minute, and later than the genesis timestamp. |
| `exitsPerBlock` | `EXITS_PER_BLOCK` | At least 1. |
| `blsClaimContract` | `BLS_CLAIM_CONTRACT_ADDRESS` | |
| `depositContract` | | The deposit contract, which pays the exits. |
| `randaoDomain` | `RANDAO_DOMAIN` | 32 bytes. |

Every key is required and an unknown key is refused. All composers, sequencers
and followers must use the same configuration.

A node of such a chain also needs the frozen beacon state: the SSZ-serialized
post-state of the beacon block that carries the fork block. `EEZ_GNOSIS_BEACON_STATE`
names the file. The node refuses to start without it. Only the Fulu `BeaconState`
of the Gnosis preset is supported. A beacon node serves the state at
`/eth/v2/debug/beacon/states/{state_id}` with `Accept: application/octet-stream`.

## Rules

**First block.** The first EEZ-era block has timestamp `forkTimestamp`, whatever
the fork block's timestamp. It is a Sync block. Every later block is one L2 block
time after its parent. The block is never moved to a later position: the anchored
chain data carries no timestamps, so a follower could not tell which position it
took.

**`prevRandao`.** For an EEZ-era block,
`prevRandao = keccak256(randaoDomain ‖ l1Randao ‖ parent.prevRandao)`.
`l1Randao` is the value the Rollup0 rule gives the block, which is zero until
the client reads it from L1.

**Wind-down.** Each EEZ-era block exits the next `exitsPerBlock` validators of
the frozen beacon state, in registry order. An entry is exited when its balance is
not zero and its withdrawal credentials start with `0x00`, `0x01` or `0x02`; other
entries are skipped. An exit pays the validator's whole balance, sets it to zero,
and lowers the validator's exit and withdrawable epochs to the frozen state's
epoch when they are later. Pending deposits, withdrawals and consolidations are
not processed.

At the end of the block, the exits are paid by system calls from
`0xfffffffffffffffffffffffffffffffffffffffe`:

1. `executeSystemWithdrawals(4, amounts, addresses)` on the deposit contract, as
   for a beacon chain withdrawal. The amounts are the beacon balances in Gwei. A
   validator with `0x01` or `0x02` credentials is credited at the address in its
   credentials, one with `0x00` credentials at the claim contract.
2. If the block exits validators with `0x00` credentials, one call to the claim
   contract with a 96-byte record for each: validator index, withdrawal
   credentials, and the amount in the token's base unit, each a 32-byte word.

A block is invalid if either call fails. The block's `withdrawals` list stays
empty.

**Beacon state root.** At the start of each EEZ-era block, after the EIP-2935
call, the beacon state root with the exits of all earlier blocks applied is
written to the EIP-4788 contract in place of a parent beacon block root. The first
EEZ-era block writes the frozen state's root. The root stops changing once the
registry is exhausted. The header's `parentBeaconBlockRoot` stays zero.

## Checking a beacon state

The wind-down of a real state can be computed, and the state's root checked,
with:

```bash
EEZ_GNOSIS_BEACON_STATE=state.ssz \
EEZ_GNOSIS_BEACON_STATE_ROOT=0x... \
cargo test -p eez-gnosis-fork -- --ignored --nocapture mainnet
```

`EEZ_GNOSIS_BEACON_STATE_ROOT` is the `state_root` of the beacon block the state
is the post-state of.
