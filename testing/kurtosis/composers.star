# The sequencer-and-composers topology (eez.composers > 0): one eez-sequencer,
# or with eez.sequencers of 3 to 5 that many as one Raft group
# (docs/conductor.md), and that many eez-composer processes that build its
# blocks over compose.v1 with mutual TLS (docs/composer-sequencer-link.md).
# Each of them names every other one in --trusted-peers; a node dials the ones
# started before it, whose names already resolve, so every pair is peered and
# gossips pure L2 txs.

SEQUENCER = "eez-sequencer"
COMPOSE_PORT = 50051
MAX_COMPOSERS = 8
MAX_SEQUENCERS = 5
# A group member's conductor listener (Raft RPCs, /status, /ready,
# /admin/transfer) and p2p overlay port.
CONDUCTOR_PORT = 9546
OVERLAY_PORT = 9600
# The follower that takes the group's signed heads from the overlay.
OVERLAY_FOLLOWER = "eez-l2-overlay-follower"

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


def sequencers_from_args(eez, composers):
    """The sequencer services: `eez.sequencers` of 1, the default, is the one
    `eez-sequencer`; 3 to 5 are `eez-sequencer-<n>`, one Raft group, which
    needs composers."""
    count = eez.get("sequencers", 1)
    if type(count) != "int" or not (
        count == 1 or (count >= 3 and count <= MAX_SEQUENCERS)
    ):
        fail(
            "eez.sequencers must be 1, or 3 to {} for a Raft group".format(
                MAX_SEQUENCERS
            )
        )
    if count > 1 and composers == 0:
        fail(
            "eez.sequencers above 1 needs eez.composers: a group serves remote composers"
        )
    if count == 1:
        return [SEQUENCER]
    return ["{}-{}".format(SEQUENCER, n) for n in range(1, count + 1)]


def composer_service(n):
    return "eez-composer-{}".format(n)


def sequencer_env(eez, group):
    env = {
        "EEZ_SEQUENCER_KEY": eez["sequencer_key"],
        "EEZ_COMPOSE_LISTEN": "0.0.0.0:{}".format(COMPOSE_PORT),
    }
    env.update(SEQUENCER_TLS_ENV)
    if group:
        env["EEZ_CONDUCTOR_CONFIG"] = "/identity/conductor.json"
        env["EEZ_P2P_LISTEN"] = "/ip4/0.0.0.0/tcp/{}".format(OVERLAY_PORT)
    return env


def sequencer_setup(group):
    """A group member's conductor database lives beside its L2 datadir."""
    if group:
        return "mkdir -p /data/conductor; " + PEER_SETUP
    return PEER_SETUP


def composer_env(n, sequencers):
    env = {
        "EEZ_SEQUENCER_URL": ",".join(
            ["https://{}:{}".format(s, COMPOSE_PORT) for s in sequencers]
        ),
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


def overlay_follower_setup():
    """Shell statements of the overlay follower: the group's address and each
    member's overlay address, by the IP its name resolves to now."""
    return " ".join(
        [
            "EEZ_SEQUENCER_ADDRESS=$(cat /identity/sequencer-address);",
            "EEZ_P2P_PEERS=$(while read -r s id; do",
            "printf '/ip4/%s/tcp/{}/p2p/%s\\n' \"$(getent hosts $s | cut -d' ' -f1)\" \"$id\";".format(
                OVERLAY_PORT
            ),
            "done < /identity/overlay-peers | paste -sd, -);",
            "export EEZ_SEQUENCER_ADDRESS EEZ_P2P_PEERS;",
            PEER_SETUP,
        ]
    )


# The libp2p peer ID of a secp256k1 key from its uncompressed public key: the
# identity multihash of the protobuf of the compressed key, in base58.
PEER_ID_PY = """import sys
p = bytes.fromhex(sys.argv[1].removeprefix("0x"))
m = bytes([0, 37, 8, 2, 18, 33, 2 + (p[63] & 1)]) + p[:32]
a = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
n, s = int.from_bytes(m, "big"), ""
while n:
    n, r = divmod(n, 58)
    s = a[r] + s
print("1" + s)"""

# Each group member's conductor config: member 1 bootstraps, every member
# shares the peer map and a token made here.
CONDUCTOR_PY = """import json, os, sys
members = sys.argv[2:]
peers = {str(i + 1): "http://%s:%s" % (m, sys.argv[1]) for i, m in enumerate(members)}
token = os.urandom(32).hex()
for i, m in enumerate(members):
    config = {"id": i + 1, "cluster": "eez-kurtosis", "listen": "0.0.0.0:" + sys.argv[1],
              "peers": peers, "storage": "/data/conductor/member.redb", "token": token,
              "bootstrap": i == 0}
    with open("/identity/%s/conductor.json" % m, "w") as f:
        json.dump(config, f, indent=2)"""


def identities(plan, eez, sequencers, count, p2p_port):
    """One files artifact for each sequencer, each composer and, with a
    group, the overlay follower, `<service>-identity`: its devp2p key, the
    others' enodes (on `p2p_port`), its TLS files under a CA made here (the CA
    key stays in this task), on a composer and the overlay follower the
    sequencer's address, on a group member its conductor config and on the
    overlay follower each member's libp2p peer ID."""
    group = len(sequencers) > 1
    composers = [composer_service(n) for n in range(1, count + 1)]
    services = sequencers + composers + ([OVERLAY_FOLLOWER] if group else [])
    run = "\n".join(
        [
            "set -eu",
            "umask 077",
            "mkdir -p /ca",
            "cat > /ca/peer_id.py <<'EOF'",
            PEER_ID_PY,
            "EOF",
            "cat > /ca/conductor.py <<'EOF'",
            CONDUCTOR_PY,
            "EOF",
            "for s in {}; do".format(" ".join(services)),
            "  mkdir -p /identity/$s/tls",
            "  openssl rand -hex 32 | tr -d '\\n' > /identity/$s/p2p.key",
            '  pub=$(cast wallet public-key --private-key "0x$(cat /identity/$s/p2p.key)")',
            '  echo "enode://${{pub#0x}}@$s:{}" >> /ca/enodes'.format(p2p_port),
            '  echo "$s $(python3 /ca/peer_id.py "$pub")" >> /ca/overlay-peers',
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
            "for s in {}; do leaf $s serverAuth DNS:$s; done".format(
                " ".join(sequencers)
            ),
            'address=$(cast wallet address --private-key "$EEZ_SEQUENCER_KEY")',
            "for s in {}; do".format(" ".join(composers)),
            "  leaf $s clientAuth",
            "  printf '%s' \"$address\" > /identity/$s/sequencer-address",
            "done",
            "openssl verify -CAfile /ca/ca.pem /identity/*/tls/cert.pem",
        ]
        + (
            [
                "python3 /ca/conductor.py {} {}".format(
                    CONDUCTOR_PORT, " ".join(sequencers)
                ),
                "printf '%s' \"$address\" > /identity/{}/sequencer-address".format(
                    OVERLAY_FOLLOWER
                ),
                "grep -E '^({}) ' /ca/overlay-peers > /identity/{}/overlay-peers".format(
                    "|".join(sequencers), OVERLAY_FOLLOWER
                ),
            ]
            if group
            else []
        )
    )
    task = plan.run_sh(
        description="mint the sequencers' and the composers' devp2p keys, peer lists, compose.v1 TLS files and conductor configs",
        image=eez.get("deploy_image", "eez-deploy:dev"),
        env_vars={"EEZ_SEQUENCER_KEY": eez["sequencer_key"]},
        run=run,
        store=[StoreSpec(src="/identity/" + s, name=s + "-identity") for s in services],
    )
    return {s: task.files_artifacts[i] for i, s in enumerate(services)}
