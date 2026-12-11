# The sequencer-and-composers topology (eez.composers > 0): one eez-sequencer
# and that many eez-composer processes that build its blocks over compose.v1
# with mutual TLS (docs/composer-sequencer-link.md). Each of them names every
# other one in --trusted-peers; a node dials the ones started before it, whose
# names already resolve, so every pair is peered and gossips pure L2 txs.

SEQUENCER = "eez-sequencer"
COMPOSE_PORT = 50051
MAX_COMPOSERS = 8

# An L2 node opens its ports once reth has launched, a composer after its
# embedded L1, which takes longer with debug binaries.
PORT_WAIT = "5m"

SEQUENCER_TLS_ENV = {
    "EEZ_COMPOSE_TLS_CERT": "/identity/tls/cert.pem",
    "EEZ_COMPOSE_TLS_KEY": "/identity/tls/key.pem",
    "EEZ_COMPOSE_TLS_CLIENT_CA": "/identity/tls/ca.pem",
}
COMPOSER_TLS_ENV = {
    "EEZ_SEQUENCER_TLS_CA": "/identity/tls/ca.pem",
    "EEZ_SEQUENCER_TLS_CLIENT_CERT": "/identity/tls/cert.pem",
    "EEZ_SEQUENCER_TLS_CLIENT_KEY": "/identity/tls/key.pem",
}

# Every node's own devp2p key and the others' enodes.
PEER_SETUP = "TRUSTED_PEERS=$(cat /identity/trusted-peers);"
PEER_FLAGS = "--p2p-secret-key=/identity/p2p.key --trusted-peers=$TRUSTED_PEERS"


def count_from_args(eez):
    """`eez.composers`: 0 for the single process, else the number of composers,
    which needs `eez.sequencer_key` and `eez.compose_time_ms` (main.star checks
    the value of a set `eez.compose_time_ms` in either topology)."""
    count = eez.get("composers", 0)
    if type(count) != "int" or count < 0 or count > MAX_COMPOSERS:
        fail("eez.composers must be an integer from 0 to {}".format(MAX_COMPOSERS))
    if count > 0:
        if eez.get("sequencer_key", "") in ["", "0xCHANGE_ME"]:
            fail("eez.composers needs eez.sequencer_key, the key that signs the heads")
        if "compose_time_ms" not in eez:
            fail(
                "eez.composers needs eez.compose_time_ms, the composers' time per Sync slot, as a positive integer of milliseconds"
            )
    return count


def composer_service(n):
    return "eez-composer-{}".format(n)


def sequencer_env(eez):
    env = {
        "EEZ_SEQUENCER_KEY": eez["sequencer_key"],
        "EEZ_COMPOSE_LISTEN": "0.0.0.0:{}".format(COMPOSE_PORT),
    }
    env.update(SEQUENCER_TLS_ENV)
    return env


def composer_env(n):
    env = {
        "EEZ_SEQUENCER_URL": "https://{}:{}".format(SEQUENCER, COMPOSE_PORT),
        "EEZ_COMPOSER_NAME": "composer-{}".format(n),
    }
    env.update(COMPOSER_TLS_ENV)
    return env


def composer_setup(n):
    """Shell statements run after deployments.env is sourced, whose fee
    recipient is the sequencer's: composer n's blocks pay 0x000...c00n."""
    return " ".join(
        [
            "EEZ_SEQUENCER_ADDRESS=$(cat /identity/sequencer-address);",
            "export EEZ_SEQUENCER_ADDRESS EEZ_L2_FEE_RECIPIENT=0x{}c00{};".format(
                "0" * 36, n
            ),
            PEER_SETUP,
        ]
    )


def identities(plan, eez, count, p2p_port):
    """One files artifact for the sequencer and for each composer,
    `<service>-identity`: its devp2p key, the others' enodes (on `p2p_port`),
    its TLS files under a CA made here (the CA key stays in this task) and, on
    a composer, the sequencer's address."""
    services = [SEQUENCER] + [composer_service(n) for n in range(1, count + 1)]
    run = "\n".join(
        [
            "set -eu",
            "umask 077",
            "mkdir -p /ca",
            "for s in {}; do".format(" ".join(services)),
            "  mkdir -p /identity/$s/tls",
            "  openssl rand -hex 32 | tr -d '\\n' > /identity/$s/p2p.key",
            '  pub=$(cast wallet public-key --private-key "0x$(cat /identity/$s/p2p.key)")',
            '  echo "enode://${{pub#0x}}@$s:{}" >> /ca/enodes'.format(p2p_port),
            "done",
            "for s in {}; do".format(" ".join(services)),
            "  grep -v \"@$s:\" /ca/enodes | paste -sd, - | tr -d '\\n' > /identity/$s/trusted-peers",
            "done",
            'key() { openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out "$1"; }',
            "key /ca/ca.key",
            "openssl req -x509 -new -key /ca/ca.key -sha256 -days 3650 -subj '/CN=eez kurtosis compose.v1 CA'"
            + " -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -out /ca/ca.pem",
            "leaf() {",
            "  d=/identity/$1/tls",
            '  key "$d/key.pem"',
            '  openssl req -new -key "$d/key.pem" -subj "/CN=$1" -out "/ca/$1.csr"',
            '  { echo "basicConstraints=critical,CA:FALSE"; echo "keyUsage=critical,digitalSignature"; echo "extendedKeyUsage=$2";',
            '    if [ -n "${3:-}" ]; then echo "subjectAltName=$3"; fi; } > "/ca/$1.ext"',
            '  openssl x509 -req -in "/ca/$1.csr" -CA /ca/ca.pem -CAkey /ca/ca.key -CAcreateserial -days 825 -sha256'
            + ' -extfile "/ca/$1.ext" -out "$d/cert.pem"',
            '  cp /ca/ca.pem "$d/ca.pem"',
            "}",
            "leaf {} serverAuth DNS:{}".format(SEQUENCER, SEQUENCER),
            'address=$(cast wallet address --private-key "$EEZ_SEQUENCER_KEY")',
            "for s in {}; do".format(" ".join(services[1:])),
            "  leaf $s clientAuth",
            "  printf '%s' \"$address\" > /identity/$s/sequencer-address",
            "done",
            "openssl verify -CAfile /ca/ca.pem /identity/*/tls/cert.pem",
        ]
    )
    task = plan.run_sh(
        description="mint the sequencer's and the composers' devp2p keys, peer lists and compose.v1 TLS files",
        image=eez.get("deploy_image", "eez-deploy:dev"),
        env_vars={"EEZ_SEQUENCER_KEY": eez["sequencer_key"]},
        run=run,
        store=[StoreSpec(src="/identity/" + s, name=s + "-identity") for s in services],
    )
    return {s: task.files_artifacts[i] for i, s in enumerate(services)}
