"""Run both Rust clients against independent real signers for one live chain."""

import asyncio
import csv
import os
import re
import socket
import sys
from contextlib import asynccontextmanager
from pathlib import Path
import grpc
from proxy import Relay, candidate_pairs

root, run, out, old_bin, new_bin = map(Path, sys.argv[1:6])
attester = (run / "attester").read_text()
key = re.search(
    r'ANVIL_ATTESTER_KEY: &str =\s*"([^"]+)',
    (root / "crates/eez-testkit/src/lib.rs").read_text(),
)[1]
variants = {
    "baseline": (old_bin / "eez-proof-signer", old_bin / "bench_window"),
    "early": (new_bin / "eez-proof-signer", new_bin / "examples/bench_window"),
}
out.mkdir(parents=True, exist_ok=True)


@asynccontextmanager
async def signer(name):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{s.getsockname()[1]}"
    env = dict(os.environ, EEZ_PROOF_SIGNER_KEY=key, RUST_LOG="info", NO_COLOR="1")
    with (out / f"{name}-signer.log").open("a") as log:
        proc = await asyncio.create_subprocess_exec(
            str(variants[name][0]),
            "--listen-addr",
            addr,
            "--chain-config",
            (run / "genesis.path").read_text(),
            "--rollup-id",
            "1",
            "--vkey",
            "0x" + attester[2:].zfill(64),
            "--attester-address",
            attester,
            "--proof-system",
            (run / "proof-system").read_text(),
            "--l2-system-address",
            "0xfffffffffffffffffffffffffffffffffffffffe",
            cwd=out,
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            async with grpc.aio.insecure_channel(addr, options=[("grpc.max_reconnect_backoff_ms", 500)]) as c:
                await asyncio.wait_for(c.channel_ready(), 30)
            yield "http://" + addr
        finally:
            if proc.returncode is None:
                proc.terminate()
            await proc.wait()


async def trials(name, url, scenario, pair, n, label, w):
    proc = await asyncio.create_subprocess_exec(
        str(variants[name][1]),
        url,
        attester,
        str(run / str(pair[0])),
        str(run / str(pair[1])),
        "cold" if scenario == "cold-backfill" else scenario,
        str(n),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    output, err = await proc.communicate()
    if proc.returncode:
        raise RuntimeError(f"{name}/{scenario}/{label}: {err.decode()}")
    lines = output.decode().splitlines()
    assert len(lines) == n
    for line in lines:
        us, sig = line.split(",")
        w.writerow([name, label, scenario, *pair, int(us), sig])


async def main():
    from contextlib import AsyncExitStack

    # Cases are chosen from seen proof ranges rather than fixed startup heights.
    rows = list(csv.reader((run / "windows.csv").read_text().splitlines()))
    (short, long), fork_pair = candidate_pairs(run)
    backfill = int(max(rows, key=lambda r: int(r[2]) - int(r[1]))[0])
    assert int(rows[backfill][2]) - int(rows[backfill][1]) + 1 > 8
    scenarios = {
        "cold": (short, long),
        "cold-backfill": (backfill, backfill),
        "resume": (short, long),
        "rewind": fork_pair,
        "warm": (short, long),
    }
    with (out / "samples.csv").open("w", buffering=1) as f:
        w = csv.writer(f)
        w.writerow(
            [
                "variant",
                "link",
                "scenario",
                "prime_case",
                "target_case",
                "us",
                "verified_signature",
            ]
        )
        async with AsyncExitStack() as stack:
            endpoints = {
                n: await stack.enter_async_context(signer(n)) for n in variants
            }
            for delay in (0, 20):
                # Zero runs use direct native gRPC. With delay, independent timed
                # queues pipeline frames in each direction without per-frame sleeps.
                urls = dict(endpoints)
                for name in variants:
                    if delay:
                        dest = out / f"{name}-rtt{delay}"
                        dest.mkdir(exist_ok=True)
                        relay = Relay(lambda n=name: endpoints[n], dest, delay)
                        await relay.server.start()
                        stack.push_async_callback(relay.close)
                        urls[name] = relay.url
                for scenario, pair in scenarios.items():
                    for name in variants:
                        await trials(name, urls[name], scenario, pair, 1, "warmup", w)
                    # Alternate AB/BA order to distribute scheduling variation.
                    for i in range(12):
                        for name in (
                            list(variants) if i % 2 == 0 else list(reversed(variants))
                        ):
                            await trials(
                                name, urls[name], scenario, pair, 3, f"rtt{delay}", w
                            )
                    print(f"finished {scenario} rtt{delay}", flush=True)
        # First proof from a new signer process starts with an empty execution cache.
        for i in range(12):
            for name in list(variants) if i % 2 == 0 else list(reversed(variants)):
                async with signer(name) as url:
                    await trials(
                        name, url, "cold", scenarios["cold"], 1, "cold-backend", w
                    )


asyncio.run(main())
