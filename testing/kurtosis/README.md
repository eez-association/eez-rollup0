# Kurtosis local devnet

This package runs a disposable local EEZ network for development and testing.
It deploys the protocol contracts, generates a deployment-bound L2 genesis, and
starts the node, proof signer, private PoS L1, and MEV builder stack.

The included configuration contains deterministic private-network keys. Never
use these keys on a public network or fund them with real assets.

## Quick start

Run every command from the repository root.

### 1. Prepare the host

The local network requires:

- A Linux host with [Docker](https://docs.docker.com/engine/install/) running and
  enough free space to build three images.
- The [Kurtosis CLI](https://docs.kurtosis.com/install/).
- [Foundry](https://getfoundry.sh/introduction/installation/) v1.7.1 (`cast` and
  `forge`).
- Bash, Git, GNU `timeout`, `jq`, `curl`, and `openssl`.
- The `eez-core-protocol` submodule at the commit pinned by this checkout.
- Network access to pull container images and the pinned Ethereum package.

Initialize the submodule and start the Kurtosis engine:

```bash
git submodule update --init --recursive eez-core-protocol
kurtosis engine start
```

Optional preflight checks:

```bash
docker info
kurtosis version
forge --version
cast --version
jq --version
```

### 2. Start the network

Keep these variables exported in every shell used to operate or test the
network:

```bash
export KURTOSIS_ENCLAVE=eez-dev
export KURTOSIS_ARGS_FILE="$PWD/testing/kurtosis/ci-args.yaml"

bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

All lifecycle and workload scripts fall back to the enclave name `eez-ci` when
`KURTOSIS_ENCLAVE` is unset. Always export the intended name in a new shell,
especially before running the destructive `stop.sh` command.

`start.sh` does not request privileged package execution by default. Set
`KURTOSIS_PRIVILEGED=1` only when using a custom topology that requires it.

The first start builds the node, proof-signer, and deployment images and pulls
the Ethereum client images. It can take several minutes. The command returns
after Kurtosis has deployed the contracts and started the network services. It
leaves the enclave running.

CI may set `EEZ_PREBUILT_BIN_DIR` to a directory containing prebuilt
`eez-composer`, `eez-sequencer`, `eez-follower`, `eez-proof-signer`,
`eez-prover-stateful`, and `eez-genesis-state-root` and
`eez-genesis-block-hash` binaries. In that mode
`start.sh` builds thin runtime images from those binaries instead of compiling
Rust inside Docker.

### 3. Check the deployment

```bash
kurtosis enclave inspect "$KURTOSIS_ENCLAVE"
bash testing/kurtosis/scripts/verify-eezl2-deployment.sh
```

The verification checks the live EEZL2 system address, rollup ID,
`USE_GAS_LEFT` setting, runtime code hash, genesis state root, and genesis block
hash against the generated deployment bindings. Only the block hash is the L1
rollup commitment; the state root check validates the rendered genesis alloc.

### 4. Connect to the RPC endpoints

`start.sh` prints an endpoint summary after starting the network. To print it
again and export the URLs into the current shell, source the port helper:

```bash
source testing/kurtosis/ports.sh
```

The summary has this shape:

```text
EEZ Kurtosis devnet endpoints (enclave: eez-dev)
  Canonical L1 RPC:      http://127.0.0.1:<port>
  L2 RPC:                http://127.0.0.1:<port>
  L1 cross-chain front:  http://127.0.0.1:<port>
  L2 cross-chain front:  http://127.0.0.1:<port>
  Proof signer gRPC:     127.0.0.1:<port>
  L1 explorer:           http://127.0.0.1:<port>
  L2 explorer:           http://127.0.0.1:<port>
  L1 explorer API:       http://127.0.0.1:<port>
  L2 explorer API:       http://127.0.0.1:<port>
```

The sourced helper exports:

```text
EEZ_DEVNET_L1_RPC
EEZ_DEVNET_L2_RPC
EEZ_DEVNET_L1_FRONT
EEZ_DEVNET_L2_FRONT
EEZ_DEVNET_PROOF_SIGNER_GRPC
EEZ_DEVNET_L1_EXPLORER
EEZ_DEVNET_L2_EXPLORER
EEZ_DEVNET_L1_EXPLORER_API
EEZ_DEVNET_L2_EXPLORER_API
```

The HTTP URLs can be reused with `cast`, `curl`, or an application under
development:

```bash
cast chain-id --rpc-url "$EEZ_DEVNET_L1_RPC"
cast block-number --rpc-url "$EEZ_DEVNET_L2_RPC"
```

`EEZ_DEVNET_L1_FRONT` accepts inbound L1-to-L2 raw transactions, and
`EEZ_DEVNET_L2_FRONT` accepts outbound L2-to-L1 raw transactions. Ordinary L2
transactions go to `EEZ_DEVNET_L2_RPC`.

The explorer variables are exported only when `enable_explorers` is enabled in
the selected arguments file.

### 5. Stop the network

```bash
bash testing/kurtosis/stop.sh
```

This force-removes the enclave named by `KURTOSIS_ENCLAVE`, including its
ephemeral chain state. Download any required artifacts or logs before stopping
it.

## What the package deploys

The local topology contains:

- A canonical private PoS L1 with one reth/Lighthouse participant.
- An rbuilder, relay, MEV-Boost, and proposer path for atomic bundle inclusion.
- A deployment task that deploys the L1 contracts, derives the configured L2
  system address, renders the EEZL2 runtime and L2 genesis, and registers
  the resulting genesis block hash.
- An `eez-node` running the L2, composer, cross-chain RPC fronts, and an
  embedded L1 execution client.
- An `eez-follower` Lighthouse beacon node that follows the canonical L1 and
  drives the embedded execution client through the Engine API.
- With `eez.composers` above 0, an `eez-sequencer` and that many `eez-composer`
  processes, each with its own Lighthouse, instead of the two above (see
  [Sequencer and composers](#sequencer-and-composers)).
- An `eez-proof-signer` that validates L2 windows and returns attestations to
  the node.
- Optional L1 and L2 Blockscout instances, each with its own backend, contract
  verifier, and ephemeral PostgreSQL database. They are enabled in the included
  local profile.

The topology deliberately omits dedicated load-generation, reorg, metrics, and
distributed-tracing services. The included shell workloads generate their own
test traffic.

## Operate the network

### Inspect services

Show the service state and published ports:

```bash
kurtosis enclave inspect "$KURTOSIS_ENCLAVE"
```

Follow the main service logs:

```bash
kurtosis service logs -f "$KURTOSIS_ENCLAVE" eez-node
kurtosis service logs -f "$KURTOSIS_ENCLAVE" eez-proof-signer
```

Other useful services are:

```text
eez-follower
el-1-reth-lighthouse
el-2-reth-builder-lighthouse
mev-relay-api
l1-blockscout-frontend
l2-blockscout-frontend
```

Replace the service name in the log command to inspect one of them. Use `-a`
instead of `-f` to print the available log history without following it.

### Query the chains

After resolving `EEZ_DEVNET_L1_RPC` and `EEZ_DEVNET_L2_RPC` as shown above:

```bash
cast block-number --rpc-url "$EEZ_DEVNET_L1_RPC"
cast block latest --rpc-url "$EEZ_DEVNET_L1_RPC"
cast block-number --rpc-url "$EEZ_DEVNET_L2_RPC"
cast block safe --rpc-url "$EEZ_DEVNET_L2_RPC"
```

### Browse blocks, transactions, and internal calls

The included local profile starts one Blockscout explorer per chain. After
sourcing the endpoint helper, open:

```bash
echo "$EEZ_DEVNET_L1_EXPLORER"
echo "$EEZ_DEVNET_L2_EXPLORER"
```

The L1 explorer indexes the canonical L1, and the L2 explorer indexes the EEZ
L2. Internal calls are available from a transaction's internal-transactions
view after Blockscout indexes its execution trace.

To run without the explorers, set this in the selected arguments file:

```yaml
eez:
  enable_explorers: false
```

When explorers are disabled, `ports.sh` omits their URLs and does not export the
explorer variables.

### Verify contract sources in Blockscout

The deployment artifact preserves the Foundry broadcasts created inside the
Kurtosis deployment task. Download it and submit those exact deployments to the
L1 Blockscout verifier:

```bash
source testing/kurtosis/ports.sh

EEZ_DEVNET_VERIFY_DIR="$(mktemp -d)"
kurtosis files download \
  "$KURTOSIS_ENCLAVE" eez-deployments "$EEZ_DEVNET_VERIFY_DIR"

EEZ_BLOCKSCOUT_URL="$EEZ_DEVNET_L1_EXPLORER_API" \
EEZ_L1_RPC_URL="$EEZ_DEVNET_L1_RPC" \
EEZ_BROADCAST_DIR="$EEZ_DEVNET_VERIFY_DIR/foundry-broadcast" \
  bash scripts/verify-blockscout.sh
```

Then verify the genesis-installed `EEZL2` contract in the L2 explorer:

```bash
EEZ_BLOCKSCOUT_URL="$EEZ_DEVNET_L2_EXPLORER_API" \
EEZ_L2_RPC_URL="$EEZ_DEVNET_L2_RPC" \
EEZ_DEPLOYMENTS_FILE="$EEZ_DEVNET_VERIFY_DIR/deployments.env" \
EEZ_PROTOCOL_DIR="$PWD/eez-core-protocol" \
  bash testing/kurtosis/scripts/verify-eezl2-blockscout.sh
```

The L1 helper submits each saved `CREATE`/`CREATE2` deployment. The L2 helper
uses Standard JSON because the genesis predeploy has no creation transaction.
Both print their result without modifying either chain. If an explorer is still
indexing, wait briefly and run the corresponding command again.

### Use a funded development account

The following public Hardhat account has 1,000,000 test ETH in both the
canonical L1 configuration and the L2 genesis:

```text
Private key: 0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a
Address:     0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC
```

Export it and confirm its balances:

```bash
export EEZ_DEVNET_TEST_KEY=0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a
export EEZ_DEVNET_TEST_ACCOUNT="$(
  cast wallet address --private-key "$EEZ_DEVNET_TEST_KEY"
)"

cast balance "$EEZ_DEVNET_TEST_ACCOUNT" --ether \
  --rpc-url "$EEZ_DEVNET_L1_RPC"
cast balance "$EEZ_DEVNET_TEST_ACCOUNT" --ether \
  --rpc-url "$EEZ_DEVNET_L2_RPC"
```

For example, submit an ordinary L2 transfer:

```bash
cast send 0x1111111111111111111111111111111111111111 \
  --value 1wei \
  --private-key "$EEZ_DEVNET_TEST_KEY" \
  --rpc-url "$EEZ_DEVNET_L2_RPC"
```

This account is public and insecure. Use it only on this disposable local
network. The workload harness also uses it for L2 setup and filler
transactions, so avoid sending manual transactions from it while a workload is
running.

### Download deployment artifacts

The `eez-deployments` Kurtosis artifact contains:

- `deployments.env`, with public contract addresses and deployment bindings.
- `l2-genesis.json`, used to start the L2.
- `l2-genesis.profile.json`, with the generated runtime hash and genesis root.
- `foundry-broadcast`, with the L1 creation metadata used for Blockscout source
  verification.

Download it into a new temporary directory:

```bash
EEZ_DEVNET_DEPLOYMENTS_DIR="$(mktemp -d)"
kurtosis files download \
  "$KURTOSIS_ENCLAVE" eez-deployments "$EEZ_DEVNET_DEPLOYMENTS_DIR"
ls -la "$EEZ_DEVNET_DEPLOYMENTS_DIR"
```

Load the public deployment values into the current shell when needed:

```bash
set -a
source "$EEZ_DEVNET_DEPLOYMENTS_DIR/deployments.env"
set +a
```

`deployments.env` does not contain the L2 system private key. The deterministic
private keys used by this local profile remain in `ci-args.yaml`.

### Capture diagnostics

Before removing a network, save its service specifications and logs to a new
directory:

```bash
mkdir -p "$PWD/artifacts"
export EEZ_DEVNET_DUMP_DIR="$PWD/artifacts/kurtosis-dev-dump"
kurtosis enclave dump "$KURTOSIS_ENCLAVE" "$EEZ_DEVNET_DUMP_DIR"
```

Choose a different `EEZ_DEVNET_DUMP_DIR` if that destination already exists.

### Reset or rebuild the network

Protocol deployment and genesis generation happen when the enclave is created.
To redeploy after changing the node, contracts, genesis generation, or package
configuration, remove the current enclave and start it again:

```bash
bash testing/kurtosis/stop.sh
bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

Stopping is destructive. Use a different `KURTOSIS_ENCLAVE` value if the old
network must remain available.

## Generate test traffic

The workload scripts discover the enclave ports and deployment artifact
automatically. They also read the deterministic L1 poster key (never the proof
signer key) as their funding account from `KURTOSIS_ARGS_FILE`, so that variable
must point to the arguments file used to start the network.

### Run one cross-chain workload

```bash
EEZ_WAVE_MODE=mixed EEZ_WAVE_COUNT=1 \
  bash testing/kurtosis/scripts/cross-chain-wave.sh
```

Available modes are:

| Mode | Workload |
| --- | --- |
| `inbound` | L1-to-L2 calls, including a deposit and direct/wrapped contract calls. |
| `outbound` | L2-to-L1 calls, including a withdrawal and direct/wrapped contract calls. |
| `mixed` | Inbound and outbound calls exercised in one workload. |
| `mixed-pure` | Mixed traffic plus ordinary L2 mempool transactions between waves. |

Each workload verifies transaction inclusion, cross-chain state convergence,
`postBatch` settlement on L1, L1/L2 block-hash commitment agreement, L2 safe-head progress,
and correlation between the proof signer's result and the node's accepted
attestation.

Individual workload logs are written under `datadir/smoke-logs`. Override their
locations with `EEZ_NODE_LOG` and `EEZ_PROOF_SIGNER_LOG`.

Useful workload controls include:

- `EEZ_WAVE_COUNT`: number of waves; the script default is three.
- `EEZ_WAVE_GAP_SECS`: delay between waves; the default is 20 seconds.
- `EEZ_FILLER_PER_GAP`: pure L2 transactions between `mixed-pure` waves; the
  default is two.
- `EEZ_RECEIPT_WAIT_SECS`: transaction inclusion timeout; the default is 300
  seconds.
- `EEZ_EFFECTS_WAIT_SECS`: destination-state convergence timeout after source
  receipts land; the default is 120 seconds.
- `EEZ_BLOCK_HASH_WAIT_SECS`: block-hash commitment convergence timeout; the
  default is 30 seconds. `EEZ_STATE_ROOT_WAIT_SECS` remains a compatibility
  alias for older invocations.

### Run the state-chaining regression

```bash
bash testing/kurtosis/scripts/verify-state-chaining.sh
```

The regression covers source-state, destination-state, and mixed-operation
chaining in each direction. It requires each group of three transactions to
share one Sync block and asserts every ordered return: repeated destination
calls return `changed = true, false, false`, source-derived calls send
`1, 2, 3`, and the mixed sequence proves that fixed and source-derived calls
see one another's intermediate state. An isolated inbound scenario makes two
identical proxy calls from one source transaction, verifies the ordered
`changed = true, false` results, and confirms its `postBatch` and user
transaction landed in the same builder-produced L1 block. The suite also
places a deployed non-proxy between two valid inbound calls and verifies that
only the poison transaction is evicted while both ordered survivors settle. A
final mixed-direction drain verifies that an outbound source transaction and
inbound delivery share the canonical L2 Sync block. Every scenario also
verifies bundle settlement, proof-signer acceptance, and L1/L2 block-hash
commitment convergence.

### Run service fault recovery

```bash
export EEZ_CI_RESULT_DIR="$PWD/artifacts/kurtosis-dev"
bash testing/kurtosis/scripts/verify-fault-recovery.sh
```

This stops the real proof signer with an inbound transaction pending and
proves that the transaction neither settles nor changes destination state
without an attestation. After restarting the signer, it requires that pending
transaction to settle. It separately stops the MEV relay and bundle builder,
requires canonical L1 to remain live without premature settlement, and checks
that each pending transaction recovers after its service returns. A relay
outage can exhaust the composer's bundle attempts, so that transaction is
resubmitted unchanged once the relay is back. Finally, it restarts `eez-node`,
verifies that the exact pre-restart safe block hash remains canonical, and
requires a fresh cross-chain transaction plus L1/L2 block-hash commitment
convergence. Cleanup restarts any service left stopped by a failed scenario.

### Run ingress nonce-gap admission

```bash
export EEZ_CI_RESULT_DIR="$PWD/artifacts/kurtosis-dev"
bash testing/kurtosis/scripts/verify-ingress-admission.sh
```

This submits nonce `N+1` to the live L1 cross-chain front before `N`, requires
an `invalid nonce` rejection with no destination mutation and no source-nonce
consumption, then settles the contiguous pair and checks L1/L2 block-hash
commitment convergence.

### Reference bridge round-trip

The shared wave suite also runs `scripts/verify-bridge-round-trip.sh` after the
existing direct-proxy and state-chaining checks. It deposits ETH through the
reference L1 bridge and waits for safe derivation before withdrawing the same
amount through the L2 bridge. Receipt fees are accounted for separately from
principal. The check requires the rollup's L1 escrow to increase by the deposit
and return to its baseline after withdrawal.

An independent `eez-follower` in the candidate node image derives only from L1,
with its own datadir and no sequencer RPC. At each leg it must reach the same
safe block and reproduce the sender's L2 balance. The check writes
`checks/bridge-round-trip.json` and captures `checks/bridge-follower.log` before
removing the follower container. It uses Linux Docker host networking and does
not require an additional Kurtosis service or image build.


### Run all included workloads

The suite requires an output directory:

```bash
export EEZ_CI_RESULT_DIR="$PWD/artifacts/kurtosis-dev"
export EEZ_NODE_IMAGE="${EEZ_NODE_IMAGE:-eez-node:ci}"
mkdir -p "$EEZ_CI_RESULT_DIR"

bash testing/kurtosis/scripts/verify-cross-chain-waves.sh
```

Despite the variable's historical `CI` name, this command operates on the
already-running local enclave and leaves it running. It executes one `inbound`,
`outbound`, and `mixed` wave, followed by three `mixed-pure` waves and the
inbound/outbound state-chaining regression. Per-mode output is stored under
`$EEZ_CI_RESULT_DIR/checks`. Override the stress count with
`EEZ_MIXED_PURE_WAVE_COUNT`.

## Customize the network

### Arguments file

`ci-args.yaml` is the included local profile. To modify it without changing the
committed file, copy it and use the copy for both startup and testing:

```bash
export KURTOSIS_ARGS_FILE=/tmp/eez-dev-args.yaml
cp testing/kurtosis/ci-args.yaml "$KURTOSIS_ARGS_FILE"

# Edit $KURTOSIS_ARGS_FILE, then start the network with it.
bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

The `ethereum_package` section configures the canonical L1 participant, chain,
slot time, prefunded accounts, and MEV stack. The `eez` section configures:

- Node, proof-signer, deployment, and follower images.
- Poster, proof-signer, and L2 system test keys.
- L1 and L2 block timing, proof time, and submission slack.
- Maximum speculative depth and proposer fee recipient.
- L1/L2 explorers and their images.

Keep the private-network keys distinct, and never reuse them outside a
disposable local environment.

### Build or reuse images

`start.sh` reads the three service image tags from the selected arguments
file and builds them by default. The default release profile is optimized for a
faster development build.

Set `EEZ_OPTIMIZED_BUILD=1` to build the production `maxperf` binaries:

```bash
EEZ_OPTIMIZED_BUILD=1 \
  bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

To reuse images that already exist locally, put their tags in the arguments
file and skip the corresponding builds:

```bash
EEZ_SKIP_NODE_BUILD=1 \
EEZ_SKIP_PROOF_SIGNER_BUILD=1 \
EEZ_SKIP_DEPLOY_BUILD=1 \
  bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

The deployment image is built from the selected node image because it copies
the `eez-genesis-state-root` and `eez-genesis-block-hash` utilities from that
image. If the node changes, rebuild the deployment image as well.

Set `EEZ_PRUNE_BUILD_CACHE=1` to run
`docker builder prune --all --force` after building the images. This deletes
the entire host's unused BuildKit cache, not only cache entries created by this
repository, so enable it deliberately.

### Run multiple local networks

Each network needs a unique enclave name:

```bash
export KURTOSIS_ENCLAVE=eez-dev-2
bash testing/kurtosis/start.sh "$KURTOSIS_ARGS_FILE"
```

Kurtosis assigns different host ports automatically. Remember that
`stop.sh` removes whichever enclave is currently selected by
`KURTOSIS_ENCLAVE`.

## Troubleshooting

- **The submodule is missing or stale:** run
  `git submodule update --init --recursive eez-core-protocol`.
- **The enclave name already exists:** inspect it before deciding whether to
  reuse a different name or remove it with `stop.sh`.
- **A service is not ready:** run `kurtosis enclave inspect` and inspect the
  node, proof-signer, builder, relay, or follower logs.
- **Ports cannot be resolved:** ensure the current shell has the same
  `KURTOSIS_ENCLAVE` value used by `start.sh`. If it is unset, the scripts
  silently target their `eez-ci` fallback.
- **A workload cannot resolve its funding key:** ensure `KURTOSIS_ARGS_FILE`
  points to the arguments file used to start the enclave.
- **EEZL2 deployment verification fails:** inspect `eez-node` and the downloaded
  `deployments.env` before resetting the network.
- **L2 source verification says EEZL2 is not a contract:** recreate the devnet;
  an explorer started by an older package did not import the L2 genesis.
- **Docker runs out of space:** inspect Docker disk usage and remove unused
  resources deliberately before rebuilding. `EEZ_PRUNE_BUILD_CACHE=1` removes
  all unused BuildKit cache from the host after the image builds.

## Developer-facing files

- `main.star` and `kurtosis.yml`: network definition and package manifest.
- `blockscout.star`: prefix-aware L1 and L2 Blockscout service definitions.
- `ci-args.yaml`: default local topology, image selections, timing, and test
  keys.
- `l2-genesis-profile.json`: reproducible public inputs and hashes for the
  committed test genesis; it contains no private key.
- `Dockerfile.deploy`: deployment image containing Foundry, contracts, scripts,
  and the genesis validation utilities copied from the selected node image.
- `Dockerfile.prebuilt`: CI runtime images that copy prebuilt node and
  proof-signer binaries from the shared `e2e-build` artifact.
- `start.sh` and `stop.sh`: local network lifecycle.
- `ports.sh`: endpoint discovery, summary, and shell exports.
- `scripts/verify-eezl2-deployment.sh`: live EEZL2 deployment verification.
- `scripts/verify-eezl2-blockscout.sh`: L2 Blockscout source verification for
  the genesis-installed EEZL2 contract.
- `scripts/cross-chain-wave.sh`: individual cross-chain workload modes.
- `scripts/verify-cross-chain-waves.sh`: complete workload suite.
- `scripts/verify-state-chaining.sh`: ordered same-Sync-block state-chaining regression.
- `scripts/verify-fault-recovery.sh`: proof-signer outage, node restart, and exact safe-prefix replay.
- `scripts/verify-ingress-admission.sh`: live L1 front nonce-gap rejection and contiguous recovery.
- `scripts/verify-bridge-round-trip.sh`: reference ETH bridge round-trip and independent follower checks.
- `composers.star`, `composers-args.yaml`, `run-composers.sh` and
  `scripts/verify-composers.sh`: the sequencer-and-composers topology, its
  profile, its driver and its checks (below).
- `sequencers-args.yaml`, `run-sequencers.sh`, `scripts/ha-status.sh`,
  `scripts/ha-fault.sh` and `scripts/verify-sequencer-group.sh` (with
  `scripts/ha-lib.sh`): a Raft group of sequencers, its profile, driver,
  status, fault injection and checks (below).

### Reorging L1

`scripts/l1-reorg.sh` runs an L1-only devnet (`l1-reorg-args.yaml`, enclave
`eez-l1-reorg`) and injects reorgs into it. Participant 1 (`el-1`/`cl-1`) is
the observed side, with 1/3 of the validators and the MEV builder. Participants
2 and 3 are a hidden side holding 2/3. For each reorg, the script uses iptables
to cut the hidden side off. Each side then builds its own fork. When the network
is reconnected, the observed side switches to the heavier hidden fork. Point the
system under test at the observed EL (`el-1`).

`up` removes any existing enclave with the configured name and starts a fresh devnet.

```bash
bash testing/kurtosis/scripts/l1-reorg.sh up
REORG_DEPTH_MIN=1 REORG_DEPTH_MAX=3 \
REORG_INTERVAL_MIN=5 REORG_INTERVAL_MAX=15 \
  bash testing/kurtosis/scripts/l1-reorg.sh run
```

Each reorg replaces `R_DEPTH = random(REORG_DEPTH_MIN, REORG_DEPTH_MAX)`
observed blocks, with both bounds inclusive. A reorg starts every `R` observed
blocks, where `REORG_INTERVAL_MIN < R < REORG_INTERVAL_MAX`. Set `REORG_COUNT`
to stop after a fixed number of reorgs. The observed side gets only 1/3 of the
slots, so a depth-`D` reorg takes about `3D` slots to build. If a run is
interrupted, clear the partition with `l1-reorg.sh heal`. The partition needs Docker to grant
`NET_ADMIN`, which works on Linux and in Docker Desktop on macOS.

### Blob settlement E2E

`bash testing/kurtosis/run-blob-ci.sh` runs the blob lane in its own enclave
(`eez-blob-ci`) with `blob-args.yaml`: Gnosis blob limits (target 1, max 2) and
a Lighthouse supernode. It runs the shared wave, ingress, and fault-recovery
suites, then checks that every `BatchPosted` settlement is a successful type-3
blob transaction. A peerless `eez-l2-follower` must then derive the composer's
safe block hash from L1 alone, which pins the decoded blocks, state root, and
ancestry. Logs land in `artifacts/kurtosis-blob-e2e`.

### Sequencer and composers

The `eez.composers` argument selects the L2 topology. At `0`, the default, the
package starts the single-process `eez-node` and its `eez-follower` Lighthouse.
From `1` to `8` it starts instead one `eez-sequencer` and that many
`eez-composer` processes that follow it over `compose.v1`
([the composer-sequencer link](../../docs/composer-sequencer-link.md)); such an
args file must also set `eez.sequencer_key` and `eez.compose_time_ms`.
`composers-args.yaml` is `blob-args.yaml` with `composers: 2`, a
`sequencer_key`, `compose_time_ms: 1000`, and the node, proof-signer and deploy
images tagged `composers` instead of `blob-ci`:

```bash
export KURTOSIS_ENCLAVE=eez-composers
bash testing/kurtosis/run-composers.sh
```

| Service | Runs | Ports |
| --- | --- | --- |
| `eez-sequencer` | `eez-sequencer`: tickets, the choice among the composers' blocks, the commit, signed heads, batching, proving, posting and recovery. It runs no L1 node: it reads `el-1` and sends bundles to the rbuilder. | `l2-rpc`, `compose` (50051) |
| `eez-composer-<n>` | `eez-composer` with `EEZ_SEQUENCER_URL`: its embedded L1, its pools and fronts, and the blocks the sequencer asks it for, paid to `0x000…c00<n>`. | `l1-engine`, `l2-rpc`, `l1-xchain`, `l2-xchain` |
| `eez-composer-<n>-lighthouse` | The Lighthouse that drives that composer's embedded L1, configured as `eez-follower` is. | `http` |

The proof signer and, on the blob profile, the peerless `eez-l2-follower` are
the same as in the single-process topology. The sequencer and the composers
boot with `EEZ_SYNC_L1_ONLY=1`, and the sequencer pays its own blocks to the
fee collector in `deployments.env`. The L2 Blockscout, when enabled, reads the
sequencer.

**Identities and keys.** Before the deployment, a task in the deploy image
writes a files artifact for the sequencer and for each composer,
`<service>-identity`, mounted at `/identity`: its devp2p key, the enodes of the
others for `--trusted-peers`, a TLS certificate and key under a CA made for the
enclave (the sequencer's names `eez-sequencer`; the CA key never leaves the
task) and, on a composer, the sequencer's address. The poster key and
`eez.sequencer_key` reach only `eez-sequencer` and the deploy and identity
tasks; a composer refuses to start with either. The proof-signer key reaches
only the proof signer and the deploy task. `kurtosis run` prints the args
file's keys in its plan output, as it does the poster key, and anyone with
access to the Kurtosis engine can download the identity artifacts, so use only
disposable devnet keys.

**Timing.** With `compose_time_ms: 1000` the sequencer's Sync trigger fires
2500 ms before the proof-start cutoff, which leaves 2300 ms to the Sync block's
compose deadline, and each slot has 2 Live and 3 Future blocks (the link doc
gives the arithmetic). In a single-process args file `compose_time_ms` sets
that node's layout the same way.

**Endpoints.** `ports.sh` exports the L2 RPC and both fronts of
`eez-composer-${EEZ_DEVNET_COMPOSER:-1}` as `EEZ_DEVNET_L2_RPC`,
`EEZ_DEVNET_L1_FRONT` and `EEZ_DEVNET_L2_FRONT`, and the sequencer's RPC, the
canonical head, as `EEZ_DEVNET_SEQUENCER_RPC`. The workload scripts send
cross-chain transactions through the selected composer's fronts, read its RPC,
and take the sequencer's and that composer's logs as the node log.

**The driver.** `run-composers.sh` starts the enclave as `start.sh` does and
waits until every composer has joined. It checks the deployment against the
sequencer, runs the shared wave suite and ingress admission through composer 1
and a `mixed-pure` wave with reverting calls through each other composer, then
`scripts/verify-composers.sh` (its header lists its checks), the blob-carrier
check and the L1-derived follower against the sequencer. `EEZ_KEEP_ENCLAVE=1`
leaves the enclave running. `verify-fault-recovery.sh` restarts `eez-node` and
runs only on the single process. No CI job runs this topology.

### A group of sequencers

`eez.sequencers` (default `1`, the one `eez-sequencer` above) of 3 to 5 starts
that many members of one Raft group ([high availability](../../docs/conductor.md)),
`eez-sequencer-1` to `eez-sequencer-<n>`, on the blob profile only. The members
start together and share the sequencer key, the poster key and the proof
signer. Each has its own L2 datadir, conductor database (`/data/conductor`),
compose listener, TLS certificate naming its host and conductor config
(`/identity/conductor.json`: member 1 bootstraps, every member gets the same
peer map and a token made by the identity task). Its conductor listener is port
`conductor` (9546) and its p2p overlay port 9600. Each composer lists every
member in `EEZ_SEQUENCER_URL`. Beside the L1-only `eez-l2-follower`,
`eez-l2-overlay-follower` takes the group's signed heads from the overlay and
their blocks from its devp2p peers. `sequencers-args.yaml` is `composers-args.yaml` with
three members and three composers:

```bash
export KURTOSIS_ENCLAVE=eez-sequencers
EEZ_KEEP_ENCLAVE=1 bash testing/kurtosis/run-sequencers.sh
bash testing/kurtosis/scripts/ha-status.sh
bash testing/kurtosis/scripts/ha-fault.sh kill 1        # SIGKILL member 1; ha-fault.sh start 1 restarts it
bash testing/kurtosis/scripts/ha-fault.sh transfer 2    # the leader hands leadership to member 2
bash testing/kurtosis/scripts/ha-fault.sh delay 70      # 70 ms Raft round trip between all members
bash testing/kurtosis/scripts/ha-fault.sh clear         # undo every fault
bash testing/kurtosis/scripts/verify-sequencer-group.sh
```

`run-sequencers.sh` starts the enclave as `start.sh` does, waits for a ready
leader that every composer has joined, runs a `mixed-pure` wave with reverting
calls through each composer, then `verify-sequencer-group.sh` and the
blob-carrier check. `ha-status.sh` prints one line per member from its
`/status` (leader or standby, term, epoch, committed head, own head, ready,
quarantined) and the heads of the composers and followers. `ha-fault.sh`
without arguments lists its faults: kill, stop, start, pause, resume, transfer,
cutting one member's Raft traffic, isolating it, cutting it from the L1 RPC and
beacon nodes, a Raft delay between all members (half the round trip on each
side, with jitter and loss) or from one member, and `clear`. The network
faults run `iptables` and `tc netem` in the member's network namespace from a
`nicolaka/netshoot:v0.13` container with `NET_ADMIN`, matching the members'
addresses and the conductor port, so L1 and compose traffic keep their path; a
restart of the member drops them. `verify-sequencer-group.sh` (its header lists
its checks) compares the block hashes of every member, composer and follower,
the L1-only follower's safe block with the rollup's commitment on L1, the
standbys' heads with the committed head, and the members' logs. The scripts
reach the containers at their enclave addresses, which a Linux Docker host
routes to.
