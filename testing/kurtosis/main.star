# Kurtosis local network: canonical L1, builder stack, and eez-node, or an
# eez-sequencer (or a Raft group of eez.sequencers) with eez.composers
# composers (composers.star).

ethereum_package = import_module(
    "github.com/ethpandaops/ethereum-package/main.star@199620b24ac979c676010c5a68b2893c2bce4f1f"
)
blockscout = import_module("./blockscout.star")
composers_star = import_module("./composers.star")

# Pair A fixed ports inside the enclave.
EMBEDDED_L1_RPC_PORT = 18545
EMBEDDED_L1_ENGINE_PORT = 18551
L2_RPC_PORT = 18688
L2_ENGINE_PORT = 18684
L2_P2P_PORT = 30640
L1_XCHAIN_PORT = 18999
L2_XCHAIN_PORT = 18998
BUILDER_FLASHBOTS_RPC_PORT = 8645
PROOF_SIGNER_GRPC_PORT = 50061
STATEFUL_L2_RPC_PORT = 19688
STATEFUL_L2_ENGINE_PORT = 19684
STATEFUL_L2_P2P_PORT = 31640
L2_CHAIN_ID = "6290"
ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"


def run(plan, args):
    eth_args = args["ethereum_package"]
    eez = args.get("eez", {})
    enable_explorers = eez.get("enable_explorers", False)
    prover_backend = eez.get("prover_backend", "stateless")
    if prover_backend not in ["stateless", "stateful"]:
        fail("eez.prover_backend must be 'stateless' or 'stateful'")

    settlement_profile = eez.get("settlement_profile", "calldata")
    if settlement_profile not in ["calldata", "blob"]:
        fail("eez.settlement_profile must be 'calldata' or 'blob'")
    if settlement_profile == "blob" and prover_backend != "stateless":
        fail("the blob E2E lane requires the stateless proof signer")

    poster_key = eez.get("poster_key", "")
    proof_signer_key = eez.get("proof_signer_key", "")
    recovery_address = eez.get("recovery_address", "")
    if (
        poster_key in ["", "0xCHANGE_ME"]
        or proof_signer_key in ["", "0xCHANGE_ME"]
        or recovery_address in ["", "0xCHANGE_ME", ZERO_ADDRESS]
    ):
        fail(
            "set eez.poster_key, eez.proof_signer_key, and eez.recovery_address in the args file"
        )
    # Either topology: the single process takes its layout from it too.
    if "compose_time_ms" in eez and (
        type(eez["compose_time_ms"]) != "int" or eez["compose_time_ms"] <= 0
    ):
        fail("eez.compose_time_ms must be a positive integer of milliseconds")
    composers = composers_star.count_from_args(eez)
    sequencers = composers_star.sequencers_from_args(eez, composers)
    group = len(sequencers) > 1
    if group and settlement_profile != "blob":
        # Its checks compare the members with the blob profile's eez-l2-follower.
        fail("eez.sequencers above 1 needs eez.settlement_profile: blob")

    # Pair B: canonical L1, validators, and MEV stack.
    eth = ethereum_package.run(plan, eth_args)

    participants = eth.all_participants
    l1_el = participants[0].el_context

    # Find the rbuilder participant.
    builder_el = None
    for p in participants:
        if "builder" in p.el_context.service_name:
            builder_el = p.el_context
            break

    builder_rpc = eez.get("builder_rpc_url", "")
    if builder_rpc == "":
        if builder_el == None:
            fail(
                "no rbuilder participant found (service name containing 'builder'); "
                + "set eez.builder_rpc_url explicitly"
            )
        builder_rpc = "http://{}:{}".format(
            builder_el.dns_name, BUILDER_FLASHBOTS_RPC_PORT
        )

    chain_id = str(eth_args.get("network_params", {}).get("network_id", "7331"))
    l2_chain_id = L2_CHAIN_ID

    # Pair A engine API JWT.
    jwt = plan.run_sh(
        description="mint engine-API JWT (embedded reth <-> follower)",
        image="alpine:3.20",
        run="mkdir -p /jwt && tr -dc 'a-f0-9' < /dev/urandom | head -c 64 > /jwt/jwtsecret",
        store=[StoreSpec(src="/jwt/jwtsecret", name="eez-jwt")],
    )

    identity = {}
    if composers > 0:
        identity = composers_star.identities(
            plan, eez, sequencers, composers, L2_P2P_PORT
        )

    # Deploy protocol contracts and emit /out/deployments.env + /out/l2-genesis.json.
    deploy = plan.run_sh(
        description="deploy EEZ contracts + generate L2 genesis on the shared L1",
        image=eez.get("deploy_image", "eez-deploy:dev"),
        env_vars={
            "EEZ_L1_RPC_URL": l1_el.rpc_http_url,
            "EEZ_L1_POSTER_KEY": poster_key,
            "EEZ_PROOF_SIGNER_KEY": proof_signer_key,
            "EEZ_L2_RECOVERY_ADDRESS": recovery_address,
            "EEZ_DEPLOYMENTS_FILE": "/out/deployments.env",
            "EEZ_GENESIS_OUT": "/out/l2-genesis.json",
        },
        run="mkdir -p /out && bash /repo/scripts/deploy.sh && cp -R /repo/contracts/broadcast /out/foundry-broadcast",
        store=[StoreSpec(src="/out", name="eez-deployments")],
        wait="900s",
    )

    signer_cmd = " ".join(
        [
            "set -eu;",
            "test -f /out/deployments.env;",
            "set -a; . /out/deployments.env; set +a;",
            "exec eez-proof-signer",
            "--listen-addr=0.0.0.0:{}".format(PROOF_SIGNER_GRPC_PORT),
            "--chain-config=/out/l2-genesis.json",
        ]
    )

    prover_service = "eez-proof-signer"
    if prover_backend == "stateless":
        plan.add_service(
            name=prover_service,
            config=ServiceConfig(
                image=eez.get("proof_signer_image", "eez-proof-signer:dev"),
                ports={
                    "grpc": PortSpec(
                        number=PROOF_SIGNER_GRPC_PORT,
                        transport_protocol="TCP",
                        wait="2m",
                    ),
                },
                files={
                    "/out": deploy.files_artifacts[0],
                },
                env_vars={
                    "EEZ_PROOF_SIGNER_KEY": proof_signer_key,
                    "RUST_LOG": eez.get("proof_signer_rust_log", "info"),
                },
                entrypoint=["/bin/sh", "-c"],
                cmd=[signer_cmd],
            ),
        )
    else:
        prover_service = "eez-stateful-prover"
        stateful_cmd = " ".join(
            [
                "set -eu;",
                "test -f /out/deployments.env;",
                "set -a; . /out/deployments.env; set +a;",
                "exec eez-prover-stateful node",
                "--chain=/out/l2-genesis.json",
                "--datadir=$EEZ_L2_DATADIR",
                "--log.stdout.format=json",
                "--log.file.max-files=0",
                "--http --http.addr=0.0.0.0 --http.port=$EEZ_L2_HTTP_PORT --http.api=eth,net,web3,debug,trace",
                "--authrpc.addr=127.0.0.1 --authrpc.port=$EEZ_L2_AUTH_PORT",
                "--port=$EEZ_L2_P2P_PORT --discovery.port=$EEZ_L2_P2P_PORT",
                "--discovery.v5.port=$((EEZ_L2_P2P_PORT+1))",
                "--ipcdisable --disable-discovery",
            ]
        )
        plan.add_service(
            name=prover_service,
            config=ServiceConfig(
                image=eez.get("stateful_prover_image", "eez-prover-stateful:dev"),
                ports={
                    "grpc": PortSpec(
                        number=PROOF_SIGNER_GRPC_PORT,
                        transport_protocol="TCP",
                        wait="2m",
                    ),
                    "l2-rpc": PortSpec(
                        number=STATEFUL_L2_RPC_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                },
                files={
                    "/out": deploy.files_artifacts[0],
                },
                env_vars={
                    "EEZ_L1_RPC_URL": l1_el.rpc_http_url,
                    "EEZ_L1_CHAIN_ID": chain_id,
                    "EEZ_L1_BLOCK_TIME_MS": str(eez.get("l1_block_time_ms", 12000)),
                    "EEZ_L2_BLOCK_TIME_MS": str(eez.get("l2_block_time_ms", 2000)),
                    "EEZ_PROOF_TIME_MS": str(eez.get("proof_time_ms", 5000)),
                    "EEZ_SUBMISSION_SLACK_MS": str(eez.get("submission_slack_ms", 2500)),
                    "EEZ_L2_DATADIR": "/data/l2",
                    # Verifies from L1; it starts before the composer, its only possible peer.
                    "EEZ_SYNC_L1_ONLY": "1",
                    "EEZ_L2_HTTP_PORT": str(STATEFUL_L2_RPC_PORT),
                    "EEZ_L2_RPC_URL": "http://127.0.0.1:{}".format(STATEFUL_L2_RPC_PORT),
                    "EEZ_L2_AUTH_PORT": str(STATEFUL_L2_ENGINE_PORT),
                    "EEZ_L2_P2P_PORT": str(STATEFUL_L2_P2P_PORT),
                    "EEZ_STATEFUL_PROOF_SIGNER_ADDR": "0.0.0.0:{}".format(PROOF_SIGNER_GRPC_PORT),
                    "EEZ_STATEFUL_PROOF_SIGNER_KEY": proof_signer_key,
                    "EEZL2_ADDRESS": "0x4200000000000000000000000000000000000007",
                    "RUST_LOG": eez.get("proof_signer_rust_log", "info"),
                },
                entrypoint=["/bin/sh", "-c"],
                cmd=[stateful_cmd],
            ),
        )

    # An L2 node's environment in three parts; the single process eez-node
    # takes all three.
    shared_env = {
        "EEZ_L1_CHAIN": "devnet",
        "EEZ_L1_CHAIN_PATH": "/genesis/genesis.json",
        "EEZ_L1_CHAIN_ID": chain_id,
        "EEZ_L1_BLOCK_TIME_MS": str(eez.get("l1_block_time_ms", 12000)),
        "EEZ_L2_BLOCK_TIME_MS": str(eez.get("l2_block_time_ms", 2000)),
        "EEZ_PROOF_TIME_MS": str(eez.get("proof_time_ms", 5000)),
        "EEZ_SUBMISSION_SLACK_MS": str(eez.get("submission_slack_ms", 2500)),
        "EEZ_L2_DATADIR": "/data/l2",
        "EEZ_L2_HTTP_PORT": str(L2_RPC_PORT),
        "EEZ_L2_AUTH_PORT": str(L2_ENGINE_PORT),
        "EEZ_L2_P2P_PORT": str(L2_P2P_PORT),
        "EEZL2_ADDRESS": "0x4200000000000000000000000000000000000007",
        "EEZ_SYNC_L1_ONLY": "1",  # the genesis composer has no peers to sync from
    }
    # The composer side: the embedded L1 and the cross-chain fronts.
    composer_side_env = {
        "EEZ_L1_JWT_SECRET": "/jwt/jwtsecret",
        "EEZ_L1_HTTP_PORT": str(EMBEDDED_L1_RPC_PORT),
        "EEZ_L1_AUTH_PORT": str(EMBEDDED_L1_ENGINE_PORT),
        "EEZ_L1_RPC_URL": "http://127.0.0.1:{}".format(EMBEDDED_L1_RPC_PORT),
        "EEZ_L1_TRUSTED_PEERS": l1_el.enode,
        "EEZ_L2_RPC_URL": "http://127.0.0.1:{}".format(L2_RPC_PORT),
        "EEZ_L1_XCHAIN_PORT": str(L1_XCHAIN_PORT),
        "EEZ_L2_XCHAIN_PORT": str(L2_XCHAIN_PORT),
    }
    # The sequencer side: posting and proving.
    sequencer_side_env = {
        "EEZ_L1_TARGET_RPC_URL": l1_el.rpc_http_url,
        "EEZ_L1_BUILDER_RPC_URL": builder_rpc,
        "EEZ_MAX_SPECULATIVE_DEPTH": str(eez.get("max_speculative_depth", 0)),
        "EEZ_MAX_USER_TXS_PER_BUNDLE": str(eez.get("max_user_txs_per_bundle", 3)),
        "EEZ_L1_POSTER_KEY": poster_key,
        "EEZ_PROVER_URL": "http://{}:{}".format(prover_service, PROOF_SIGNER_GRPC_PORT),
        "EEZ_WITNESS_DB_PATH": "/data/witnesses",
    }
    if "compose_time_ms" in eez:
        sequencer_side_env["EEZ_COMPOSE_TIME_MS"] = str(eez["compose_time_ms"])

    if settlement_profile == "blob":
        shared_env["EEZ_SETTLEMENT_PROFILE"] = "blob"
        shared_env["EEZ_L1_BEACON_URL"] = participants[0].cl_context.beacon_http_url
        sequencer_side_env["EEZ_L1_MAX_FEE_PER_BLOB_GAS"] = str(
            eez.get("max_fee_per_blob_gas", 1000000000)
        )

        # Peerless L2 verifier: every block must be rebuilt from canonical L1 data.
        follower_env = {k: shared_env[k] for k in [
            "EEZ_L1_CHAIN_ID", "EEZ_L1_BEACON_URL", "EEZ_L1_BLOCK_TIME_MS",
            "EEZ_L2_BLOCK_TIME_MS", "EEZ_PROOF_TIME_MS", "EEZ_SUBMISSION_SLACK_MS",
            "EEZ_L2_DATADIR", "EEZ_L2_HTTP_PORT", "EEZ_L2_AUTH_PORT", "EEZ_L2_P2P_PORT",
            "EEZL2_ADDRESS", "EEZ_SYNC_L1_ONLY",
        ]}
        follower_env["EEZ_L1_RPC_URL"] = l1_el.rpc_http_url
        plan.add_service(
            name="eez-l2-follower",
            config=ServiceConfig(
                image=eez.get("eez_node_image", "eez-node:dev"),
                ports={
                    "l2-rpc": PortSpec(
                        number=L2_RPC_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                },
                files={"/out": deploy.files_artifacts[0]},
                env_vars=follower_env,
                entrypoint=["/bin/sh", "-c"],
                cmd=[
                    l2_node_cmd(
                        "eez-follower",
                        flags="--max-outbound-peers=0 --max-inbound-peers=0",
                    )
                ],
            ),
        )

    node_image = eez.get("eez_node_image", "eez-node:dev")
    if composers > 0:
        l2_service = sequencers[0]
        # The sequencer side alone, on the canonical L1: no embedded L1. A
        # group's members start together, since none leads before a majority
        # has joined.
        sequencer_ports = {
            "l2-rpc": PortSpec(
                number=L2_RPC_PORT,
                transport_protocol="TCP",
                application_protocol="http",
                wait=composers_star.PORT_WAIT,
            ),
            "compose": PortSpec(
                number=composers_star.COMPOSE_PORT,
                transport_protocol="TCP",
                wait=composers_star.PORT_WAIT,
            ),
        }
        if group:
            sequencer_ports["conductor"] = PortSpec(
                number=composers_star.CONDUCTOR_PORT,
                transport_protocol="TCP",
                application_protocol="http",
                wait=None,
            )
        plan.add_services(
            configs={
                name: ServiceConfig(
                    image=node_image,
                    ports=sequencer_ports,
                    files={
                        "/out": deploy.files_artifacts[0],
                        "/genesis": "el_cl_genesis_data",
                        "/identity": identity[name],
                    },
                    env_vars=merged(
                        shared_env,
                        sequencer_side_env,
                        composers_star.sequencer_env(eez, group),
                        {"EEZ_L1_RPC_URL": l1_el.rpc_http_url},
                    ),
                    entrypoint=["/bin/sh", "-c"],
                    cmd=[
                        l2_node_cmd(
                            "eez-sequencer",
                            composers_star.sequencer_setup(group),
                            composers_star.PEER_FLAGS,
                        )
                    ],
                )
                for name in sequencers
            }
        )
        for n in range(1, composers + 1):
            name = composers_star.composer_service(n)
            ports = {}
            for port, number in [
                ("l1-engine", EMBEDDED_L1_ENGINE_PORT),
                ("l2-rpc", L2_RPC_PORT),
                ("l1-xchain", L1_XCHAIN_PORT),
                ("l2-xchain", L2_XCHAIN_PORT),
            ]:
                ports[port] = PortSpec(
                    number=number,
                    transport_protocol="TCP",
                    wait=composers_star.PORT_WAIT,
                )
            plan.add_service(
                name=name,
                config=ServiceConfig(
                    image=node_image,
                    ports=ports,
                    files={
                        "/out": deploy.files_artifacts[0],
                        "/genesis": "el_cl_genesis_data",
                        "/jwt": jwt.files_artifacts[0],
                        "/identity": identity[name],
                    },
                    env_vars=merged(
                        shared_env,
                        composer_side_env,
                        composers_star.composer_env(n, sequencers),
                    ),
                    entrypoint=["/bin/sh", "-c"],
                    cmd=[
                        l2_node_cmd(
                            "eez-composer",
                            composers_star.composer_setup(n),
                            composers_star.PEER_FLAGS,
                        )
                    ],
                ),
            )
            plan.add_service(
                name=name + "-lighthouse",
                config=lighthouse_config(
                    eez, jwt.files_artifacts[0], participants, name
                ),
            )
        if group:
            # Follows the group's signed heads from the overlay and fetches
            # their blocks from its devp2p peers.
            plan.add_service(
                name=composers_star.OVERLAY_FOLLOWER,
                config=ServiceConfig(
                    image=node_image,
                    ports={
                        "l2-rpc": PortSpec(
                            number=L2_RPC_PORT,
                            transport_protocol="TCP",
                            application_protocol="http",
                        ),
                    },
                    files={
                        "/out": deploy.files_artifacts[0],
                        "/identity": identity[composers_star.OVERLAY_FOLLOWER],
                    },
                    env_vars=merged(
                        follower_env,
                        {
                            "EEZ_P2P_LISTEN": "/ip4/0.0.0.0/tcp/{}".format(
                                composers_star.OVERLAY_PORT
                            )
                        },
                    ),
                    entrypoint=["/bin/sh", "-c"],
                    cmd=[
                        l2_node_cmd(
                            "eez-follower",
                            composers_star.overlay_follower_setup(),
                            composers_star.PEER_FLAGS,
                        )
                    ],
                ),
            )
    else:
        l2_service = "eez-node"
        # Follower beacon drives eez-node's embedded reth over the engine API.
        plan.add_service(
            name="eez-node",
            config=ServiceConfig(
                image=node_image,
                ports={
                    "l1-engine": PortSpec(
                        number=EMBEDDED_L1_ENGINE_PORT, transport_protocol="TCP"
                    ),
                    "l2-rpc": PortSpec(
                        number=L2_RPC_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                    "l1-xchain": PortSpec(
                        number=L1_XCHAIN_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                    "l2-xchain": PortSpec(
                        number=L2_XCHAIN_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                },
                files={
                    "/out": deploy.files_artifacts[0],
                    "/genesis": "el_cl_genesis_data",
                    "/jwt": jwt.files_artifacts[0],
                },
                env_vars=merged(shared_env, composer_side_env, sequencer_side_env),
                entrypoint=["/bin/sh", "-c"],
                cmd=[l2_node_cmd("eez-composer")],
            ),
        )

        plan.add_service(
            name="eez-follower",
            config=lighthouse_config(
                eez, jwt.files_artifacts[0], participants, "eez-node"
            ),
        )

    if enable_explorers:
        explorer_params = {
            "postgres_image": eez.get("blockscout_postgres_image", "postgres:alpine"),
            "backend_image": eez.get(
                "blockscout_image", "ghcr.io/blockscout/blockscout:latest"
            ),
            "verifier_image": eez.get(
                "blockscout_verifier_image",
                "ghcr.io/blockscout/smart-contract-verifier:latest",
            ),
            "frontend_image": eez.get(
                "blockscout_frontend_image", "ghcr.io/blockscout/frontend:latest"
            ),
        }
        blockscout.launch(
            plan=plan,
            prefix="l1",
            network_name="EEZ L1",
            chain_id=chain_id,
            rpc_url=l1_el.rpc_http_url,
            params=explorer_params,
        )
        l2_explorer_params = dict(explorer_params)
        # EEZL2 is a genesis predeploy, so Blockscout must import the L2 alloc
        # to classify it as a contract before accepting source verification.
        # The Geth adapter understands alloc-based genesis files and uses the
        # debug namespace exposed by the L2 Reth node for internal calls.
        l2_explorer_params["json_rpc_variant"] = "geth"
        l2_explorer_params["chain_spec_artifact"] = deploy.files_artifacts[0]
        l2_explorer_params["chain_spec_path"] = "/chain-spec/l2-genesis.json"
        blockscout.launch(
            plan=plan,
            prefix="l2",
            network_name="EEZ L2",
            chain_id=l2_chain_id,
            rpc_url="http://{}:{}/".format(l2_service, L2_RPC_PORT),
            params=l2_explorer_params,
        )

    plan.print(
        "EEZ local network ready, L1 chain_id={}, L2 chain_id={}".format(
            chain_id, l2_chain_id
        )
    )


def merged(*dicts):
    out = {}
    for d in dicts:
        out.update(d)
    return out


def l2_node_cmd(binary, setup="", flags=""):
    """The shell command of an L2 node service: sources the deployment, runs
    `setup` (shell statements), then execs `binary node` with the common reth
    flags and `flags`."""
    parts = [
        "set -eu;",
        "test -f /out/deployments.env;",
        "set -a; . /out/deployments.env; set +a;",
    ]
    if setup:
        parts.append(setup)
    parts += [
        "exec {} node".format(binary),
        "--chain=/out/l2-genesis.json",
        "--datadir=$EEZ_L2_DATADIR",
        "--log.stdout.format=json",
        "--log.file.max-files=0",
        "--http --http.addr=0.0.0.0 --http.port=$EEZ_L2_HTTP_PORT --http.api=eth,net,web3,debug,trace",
        "--authrpc.addr=127.0.0.1 --authrpc.port=$EEZ_L2_AUTH_PORT",
        "--port=$EEZ_L2_P2P_PORT --discovery.port=$EEZ_L2_P2P_PORT",
        "--discovery.v5.port=$((EEZ_L2_P2P_PORT+1))",
        "--ipcdisable --disable-discovery",
    ]
    if flags:
        parts.append(flags)
    return " ".join(parts)


def lighthouse_config(eez, jwt_artifact, participants, execution_host):
    """A Lighthouse that follows the canonical L1, peered with every enclave
    beacon node for stable block gossip, and drives the embedded L1 of
    `execution_host` over the engine API."""
    return ServiceConfig(
        image=eez.get("follower_image", "sigp/lighthouse:v8.1.2"),
        private_ip_address_placeholder="FOLLOWER_IP",
        ports={
            "http": PortSpec(
                number=5252, transport_protocol="TCP", application_protocol="http"
            ),
        },
        files={
            "/testnet": "el_cl_genesis_data",
            "/jwt": jwt_artifact,
        },
        entrypoint=["lighthouse"],
        cmd=[
            "beacon_node",
            "--testnet-dir=/testnet",
            "--datadir=/data",
            "--execution-endpoint=http://{}:{}".format(
                execution_host, EMBEDDED_L1_ENGINE_PORT
            ),
            "--jwt-secrets=/jwt/jwtsecret",
            "--boot-nodes=" + ",".join([p.cl_context.enr for p in participants]),
            "--libp2p-addresses="
            + ",".join([p.cl_context.multiaddr for p in participants]),
            "--trusted-peers=" + ",".join([p.cl_context.peer_id for p in participants]),
            "--enable-private-discovery",
            "--disable-packet-filter",
            "--disable-enr-auto-update",
            "--enr-address=FOLLOWER_IP",
            "--enr-udp-port=9000",
            "--enr-tcp-port=9000",
            "--subscribe-all-subnets",
            "--listen-address=0.0.0.0",
            "--port=9000",
            "--http",
            "--http-address=0.0.0.0",
            "--http-port=5252",
            "--suggested-fee-recipient="
            + eez.get("fee_recipient", "0x0000000000000000000000000000000000000000"),
        ],
    )
