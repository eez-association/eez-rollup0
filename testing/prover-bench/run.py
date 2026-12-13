#!/usr/bin/env python3
"""Compare matched Rust clients and signers on identical fresh and extended windows."""

import argparse
import asyncio
import contextlib
import csv
import importlib.util
import json
import math
import os
from pathlib import Path
import signal
import socket
import statistics
import sys
import tempfile
import time

import grpc

OPTIONS = (
    ("grpc.max_receive_message_length", 256 << 20),
    ("grpc.max_send_message_length", 256 << 20),
)
METHOD = "/prove.v1.Prover/ProveStream"
# Public development keys 1, 2 and 3. Only used by loopback benchmark signers.
SIGNERS = [
    "7e5f4552091a69125d5dfcb7b8c2659029395bdf",
    "2b5ad5c4795c026514f8317c7a215e218dccd6cf",
    "6813eb9362372eef6200f3b1dbc3f819671cba69",
]


async def delayed(source, seconds):
    # Unbounded, so every frame in flight sees the same delay. A bounded queue
    # would release a large window in waves, one per half round trip.
    queue = asyncio.Queue()

    async def read():
        try:
            async for frame in source:
                await queue.put((time.monotonic() + seconds, frame))
        except Exception as exc:
            await queue.put((0, exc))
        await queue.put((0, None))

    task = asyncio.create_task(read())
    try:
        while True:
            due, frame = await queue.get()
            if frame is None:
                return
            if isinstance(frame, Exception):
                raise frame
            await asyncio.sleep(max(0, due - time.monotonic()))
            yield frame
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@contextlib.asynccontextmanager
async def tcp_relay(endpoint, rtt, connect):
    """Delay every byte by half the RTT in each direction.

    Unlike the gRPC relay below, this keeps one HTTP/2 connection end to end, so
    the signer's flow-control windows apply across the delayed link. With
    `connect`, data reaches the signer no earlier than one RTT after the client
    connects, as if the TCP handshake crossed the link.
    """
    host, port = endpoint[7:].rsplit(":", 1)
    half = rtt / 2000

    async def pump(reader, writer, not_before):
        queue = asyncio.Queue()

        async def read():
            try:
                while True:
                    data = await reader.read(1 << 16)
                    if not data:
                        break
                    due = max(time.monotonic(), not_before) + half
                    await queue.put((due, data))
            except OSError:
                pass
            finally:
                await queue.put((0, b""))

        task = asyncio.create_task(read())
        try:
            while True:
                due, data = await queue.get()
                if not data:
                    break
                await asyncio.sleep(max(0, due - time.monotonic()))
                writer.write(data)
                await writer.drain()
            if writer.can_write_eof():
                writer.write_eof()
        except OSError:
            pass
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def handle(client_reader, client_writer):
        accepted = time.monotonic()
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                host, int(port)
            )
        except OSError:
            client_writer.close()
            return
        writers = (client_writer, upstream_writer)
        for writer in writers:
            writer.get_extra_info("socket").setsockopt(
                socket.IPPROTO_TCP, socket.TCP_NODELAY, 1
            )
        await asyncio.gather(
            pump(client_reader, upstream_writer, accepted + rtt / 1000 * connect),
            pump(upstream_reader, client_writer, 0),
        )
        for writer in writers:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    finally:
        server.close()


@contextlib.asynccontextmanager
async def relay(endpoint, rtt, wire=None, observed=None, connect=False):
    if not rtt:
        yield endpoint
        return
    if not wire:
        # Timing runs need no frame inspection.
        async with tcp_relay(endpoint, rtt, connect) as url:
            yield url
        return
    if not endpoint.startswith("http://"):
        raise ValueError("the optional delay relay requires a plaintext HTTP endpoint")

    async def forward(requests, context):
        async with grpc.aio.insecure_channel(endpoint[7:], options=OPTIONS) as channel:
            rewind = None
            early_work = False
            accepted_binding = None

            async def outbound():
                nonlocal rewind, early_work
                async for frame in requests:
                    if wire:
                        msg = wire.ClientFrame.FromString(frame)
                        kind = msg.WhichOneof("kind")
                        if kind == "rewind":
                            rewind = (msg.request_id, msg.session_id, msg.epoch)
                            early_work = False
                        elif (
                            rewind is not None
                            and kind in {"block", "finalize"}
                            and not msg.session_id
                            and msg.epoch == 0
                        ):
                            early_work = True
                    yield frame

            upstream = channel.stream_stream(METHOD)(delayed(outbound(), rtt / 2000))
            try:
                async for reply in delayed(upstream, rtt / 2000):
                    if wire:
                        msg = wire.ServerFrame.FromString(reply)
                        kind = msg.WhichOneof("kind")
                        if rewind is not None and msg.request_id == rewind[0]:
                            if (
                                kind == "ready"
                                and early_work
                                and msg.session_id == rewind[1]
                                and msg.epoch not in (0, rewind[2])
                            ):
                                accepted_binding = (msg.session_id, msg.epoch)
                            else:
                                accepted_binding = None
                            rewind = None
                        if kind == "proof" and accepted_binding == (
                            msg.session_id,
                            msg.epoch,
                        ):
                            observed.add(accepted_binding)
                    yield reply
            except grpc.aio.AioRpcError as exc:
                await context.abort(exc.code(), exc.details())
            finally:
                upstream.cancel()

    server = grpc.aio.server(options=OPTIONS)
    server.add_generic_rpc_handlers(
        (
            grpc.method_handlers_generic_handler(
                "prove.v1.Prover",
                {"ProveStream": grpc.stream_stream_rpc_method_handler(forward)},
            ),
        )
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await server.stop(0)


async def stop(child):
    if child.returncode is None:
        try:
            child.terminate()
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(child.wait(), 5)
        except asyncio.TimeoutError:
            child.kill()
            await child.wait()


@contextlib.asynccontextmanager
async def local_member(arm, genesis, index, logdir):
    address = "0x" + SIGNERS[index]
    vkey = "0x" + SIGNERS[index].zfill(64)
    system = f"0x{index + 100:040x}"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        listen = "127.0.0.1:" + str(sock.getsockname()[1])
    with (logdir / f"signer-{index}.log").open("w+") as log:
        child = await asyncio.create_subprocess_exec(
            str(arm / "eez-proof-signer"),
            "--listen-addr",
            listen,
            "--chain-config",
            str(genesis),
            "--rollup-id",
            "1",
            "--attester-address",
            address,
            "--proof-system",
            system,
            "--vkey",
            vkey,
            "--l2-system-address",
            "0xfffffffffffffffffffffffffffffffffffffffe",
            env=dict(os.environ, EEZ_PROOF_SIGNER_KEY=f"{index + 1:064x}"),
            stdout=log,
            stderr=log,
        )
        try:
            async with grpc.aio.insecure_channel(listen) as channel:
                await asyncio.wait_for(channel.channel_ready(), 20)
            yield ["http://" + listen, address, system, vkey]
        except BaseException:
            if child.returncode:
                log.seek(0)
                print(log.read()[-2000:], file=sys.stderr)
            raise
        finally:
            await stop(child)


async def trial(arm, fixture, args, members):
    env = dict(os.environ)
    env.pop("BENCH_CHECK_REWIND", None)
    if args.check_rewind:
        env["BENCH_CHECK_REWIND"] = "1"
    child = await asyncio.create_subprocess_exec(
        str(arm / "quorum_bench"),
        str(fixture),
        str(args.batch),
        str(args.extension),
        str(args.threshold),
        *members,
        env=env,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        output, _ = await asyncio.wait_for(child.communicate(), args.timeout)
        if child.returncode:
            raise RuntimeError(f"{arm.name} client exited {child.returncode}")
        rows = [json.loads(line) for line in output.splitlines()]
        if [row["scenario"] for row in rows] != (
            ["fresh", "extension", "rewind"]
            if args.check_rewind
            else ["fresh", "extension"]
        ):
            raise ValueError("incomplete trial")
        return rows
    finally:
        await stop(child)


async def run(args):
    arms = [p.resolve(strict=True) for p in args.arm]
    if len({p.name for p in arms}) != len(arms):
        raise ValueError("each arm needs a distinct output directory name")
    if args.member and len(arms) != 1:
        raise ValueError("use one matched client build per external deployment")
    if args.fixture and not args.member:
        raise ValueError("provide --member endpoints configured for the captured chain")
    if args.member and not args.fixture:
        raise ValueError("--member requires --fixture")
    expected = {}
    times = {}
    with tempfile.TemporaryDirectory(prefix="prover-quorum-") as temp:
        root = Path(temp)
        genesis = root / "chain.json"
        genesis.write_text(
            json.dumps(
                dict(
                    chainId=1,
                    homesteadBlock=0,
                    eip150Block=0,
                    eip155Block=0,
                    eip158Block=0,
                    byzantiumBlock=0,
                    constantinopleBlock=0,
                    petersburgBlock=0,
                    istanbulBlock=0,
                    berlinBlock=0,
                    londonBlock=0,
                    mergeNetsplitBlock=0,
                    terminalTotalDifficulty=0,
                    terminalTotalDifficultyPassed=True,
                    shanghaiTime=0,
                    cancunTime=0,
                )
            )
        )
        wire = None
        if args.check_rewind:
            from grpc_tools import protoc

            proto = arms[0] / "prove.proto"
            if protoc.main(
                ["protoc", f"-I{proto.parent}", f"--python_out={root}", str(proto)]
            ):
                raise ValueError(
                    "could not compile the selected client's stream schema"
                )
            spec = importlib.util.spec_from_file_location(
                "prove_pb2", root / "prove_pb2.py"
            )
            wire = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(wire)
        async with contextlib.AsyncExitStack() as stack:
            participants = {}
            traces = {}
            for arm in arms:
                dst = root / arm.name
                dst.mkdir()
                raw = [value.split(",") for value in args.member]
                if not raw:
                    for idx in range(args.members):
                        raw.append(
                            await stack.enter_async_context(
                                local_member(arm, genesis, idx, dst)
                            )
                        )
                participants[arm] = []
                traces[arm] = []
                for url, signer, system, vkey in raw:
                    observed = set()
                    traces[arm].append(observed)
                    endpoint = await stack.enter_async_context(
                        relay(url, args.rtt_ms, wire, observed, args.connect_rtt)
                    )
                    participants[arm].append(",".join((endpoint, signer, system, vkey)))
            with args.output.open("x", newline="") as out:
                writer = csv.writer(out)
                writer.writerow(
                    [
                        "arm",
                        "rollup_revision",
                        "provers_revision",
                        "trial",
                        "scenario",
                        "blocks",
                        "members",
                        "threshold",
                        "added_rtt_ms",
                        "quorum_us",
                        "all_us",
                        "verified_proofs",
                    ]
                )
                revisions = {
                    arm: [
                        (arm / name).read_text().strip()
                        for name in ("rollup-revision", "provers-revision")
                    ]
                    for arm in arms
                }
                for trial_id in range(args.trials + 1):
                    for arm in arms if trial_id % 2 == 0 else reversed(arms):
                        for trace in traces[arm]:
                            trace.clear()
                        rows = await trial(
                            arm,
                            args.fixture or arm / "postbatch.hex",
                            args,
                            participants[arm],
                        )
                        if args.check_rewind and not all(traces[arm]):
                            raise ValueError(
                                "at least one member did not receive early work after Rewind"
                            )
                        for row in rows:
                            case = row["scenario"]
                            # The local signers are deterministic. For external signers the Rust
                            # client verifies each signature against that member's expected digest.
                            if not args.member and len(row["proofs"]) != args.members:
                                raise ValueError("a local signer failed to verify")
                            if (
                                not args.member
                                and expected.setdefault(case, row["proofs"])
                                != row["proofs"]
                            ):
                                raise ValueError(
                                    f"proof mismatch for {case} on {arm.name}"
                                )
                            if trial_id:
                                times.setdefault((arm.name, case), []).append(
                                    row["quorum_us"] / 1000
                                )
                                writer.writerow(
                                    [
                                        arm.name,
                                        *revisions[arm],
                                        trial_id,
                                        case,
                                        row["blocks"],
                                        len(participants[arm]),
                                        args.threshold,
                                        args.rtt_ms,
                                        row["quorum_us"],
                                        row["all_us"],
                                        json.dumps(
                                            row["proofs"], separators=(",", ":")
                                        ),
                                    ]
                                )
                        out.flush()
    for (name, case), samples in times.items():
        p95 = sorted(samples)[math.ceil(0.95 * len(samples)) - 1]
        print(
            f"{name:12} {case:10} n={len(samples)} median={statistics.median(samples):.2f} ms p95={p95:.2f} ms"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--arm",
        action="append",
        required=True,
        type=Path,
        help="build.sh output (repeat to compare)",
    )
    parser.add_argument("--batch", type=int, default=150)
    parser.add_argument("--extension", type=int, default=5)
    parser.add_argument(
        "--members", type=int, choices=(1, 2, 3), default=3, help="local signer count"
    )
    parser.add_argument("--threshold", type=int, default=2)
    parser.add_argument("--rtt-ms", type=float, default=20)
    parser.add_argument("--trials", type=int, default=12)
    parser.add_argument(
        "--connect-rtt",
        action="store_true",
        help="also charge one RTT for each new TCP connection to a signer",
    )
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--output", required=True, type=Path, help="new CSV file")
    parser.add_argument(
        "--check-rewind",
        action="store_true",
        help="also verify early work on an attached fork at every local signer (requires grpcio-tools)",
    )
    parser.add_argument(
        "--fixture", type=Path, help="recorded batch/ and extension/ directories"
    )
    parser.add_argument(
        "--member",
        action="append",
        default=[],
        help="external URL,SIGNER,SYSTEM,VKEY (repeat)",
    )
    args = parser.parse_args()
    if (
        min(args.batch, args.extension, args.trials) < 1
        or args.timeout <= 0
        or not math.isfinite(args.rtt_ms)
        or args.rtt_ms < 0
    ):
        parser.error(
            "window sizes, trials and timeout must be positive and RTT finite and nonnegative"
        )
    if not 1 <= args.threshold <= (len(args.member) or args.members):
        parser.error("threshold exceeds member count or is zero")
    if args.check_rewind and (args.fixture or not args.rtt_ms or len(args.arm) != 1):
        parser.error("--check-rewind requires one local arm and a positive added RTT")
    if args.connect_rtt and (args.check_rewind or not args.rtt_ms):
        parser.error("--connect-rtt requires a positive added RTT and no --check-rewind")

    async def entry():
        task = asyncio.current_task()
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, task.cancel)
        await run(args)

    asyncio.run(entry())


if __name__ == "__main__":
    main()
