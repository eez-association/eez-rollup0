"""Transparent application-frame relay. The two directions drain independently."""

import asyncio
import itertools
import json
import time
from pathlib import Path
import grpc
import prove_pb2 as wire

METHOD = "/prove.v1.Prover/ProveStream"
OPTIONS = [(f"grpc.max_{op}_message_length", 128 << 20) for op in ("send", "receive")]


class Relay:
    def __init__(self, upstream, out, delay_ms=0, capture=False):
        self.upstream = upstream
        self.out = Path(out)
        self.delay = delay_ms / 2000
        self.capture = capture
        self.streams = itertools.count()
        self.blocks, self.roots, self.cases = {}, {}, []
        self.log = (self.out / "frames.jsonl").open("w", buffering=1)
        self.server = grpc.aio.server(options=OPTIONS)
        handler = grpc.stream_stream_rpc_method_handler(self.exchange)
        self.server.add_generic_rpc_handlers(
            [
                grpc.method_handlers_generic_handler(
                    "prove.v1.Prover", {"ProveStream": handler}
                )
            ]
        )
        self.port = self.server.add_insecure_port("127.0.0.1:0")

    def save(self, final, proof):
        h = final.terminal_hash
        if any(c[3] == proof.public_inputs_hash for c in self.cases):
            return
        branch = {}
        for n in reversed(range(final.from_block, final.to_block + 1)):
            b = self.blocks[h]
            assert b.data.number == n
            branch[n] = b.SerializeToString()
            h = b.data.parent_hash
        start = wire.Begin(
            rollup_id=1,
            anchor_hash=h,
            anchor_number=final.from_block - 1,
            anchor_state_root=self.roots[h],
        )
        path = self.out / str(len(self.cases))
        path.mkdir()
        for n, payload in branch.items():
            (path / f"{n}.pb").write_bytes(payload)
        (path / "begin.pb").write_bytes(start.SerializeToString())
        (path / "finalize.pb").write_bytes(final.SerializeToString())
        (path / "proof.bin").write_bytes(proof.proof)
        self.cases.append((path, start, final, proof.public_inputs_hash))
        with (self.out / "windows.csv").open("a") as f:
            print(
                path.name,
                final.from_block,
                final.to_block,
                h.hex(),
                final.terminal_hash.hex(),
                proof.public_inputs_hash.hex(),
                sum(map(len, branch.values())),
                sep=",",
                file=f,
            )

    async def exchange(self, incoming, context):
        n = next(self.streams)
        final = {}

        async def schedule(source, client):
            q = asyncio.Queue(32)

            async def read():
                try:
                    async for data in source:
                        now = time.monotonic()
                        msg = (
                            wire.ClientFrame if client else wire.ServerFrame
                        ).FromString(data)
                        kind = msg.WhichOneof("kind")
                        label = kind
                        if kind == "resume" and msg.resume.WhichOneof("target"):
                            label += "." + msg.resume.WhichOneof("target")
                        if self.capture:
                            if kind == "begin":
                                op = msg.begin
                                self.roots[op.anchor_hash] = op.anchor_state_root
                            if kind == "block":
                                self.blocks[msg.block.data.hash] = msg.block
                            if kind == "validated":
                                self.roots[msg.validated.hash] = (
                                    msg.validated.post_state_root
                                )
                            if kind == "finalize":
                                final[msg.request_id] = msg.finalize
                            if kind == "proof":
                                self.save(final.pop(msg.request_id), msg.proof)
                        print(
                            json.dumps(
                                [
                                    n,
                                    round(now * 1e6),
                                    "C" if client else "S",
                                    label,
                                    msg.request_id,
                                    len(data),
                                ]
                            ),
                            file=self.log,
                        )
                        await q.put((now + self.delay, data))
                except Exception as e:
                    await q.put((0, e))
                finally:
                    await q.put((0, None))

            task = asyncio.create_task(read())
            try:
                while True:
                    when, data = await q.get()
                    if data is None:
                        break
                    if isinstance(data, Exception):
                        raise data
                    if when > time.monotonic():
                        await asyncio.sleep(when - time.monotonic())
                    yield data
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        url = self.upstream().strip().removeprefix("http://")
        async with grpc.aio.insecure_channel(url, options=OPTIONS) as chan:
            try:
                async for data in schedule(
                    chan.stream_stream(METHOD)(schedule(incoming, True)), False
                ):
                    yield data
            except grpc.aio.AioRpcError as e:
                await context.abort(e.code(), e.details())

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"

    async def close(self):
        await self.server.stop(0)
        self.log.close()


def candidate_pairs(run):
    """Select a straight extension and a longer fork sharing its settlement anchor."""
    import csv

    windows = list(csv.reader((run / "windows.csv").read_text().splitlines()))
    straight, forks = [], []
    for a in windows:
        for b in windows:
            if (a[1], a[3]) != (b[1], b[3]) or int(b[2]) <= int(a[2]):
                continue
            at = int(a[2])
            terminal = wire.Block.FromString(
                (run / b[0] / f"{at}.pb").read_bytes()
            ).data.hash.hex()
            pairs = straight if a[4] == terminal else forks
            pairs.append((int(b[2]) - int(b[1]), int(a[0]), int(b[0])))
    if not straight or not forks:
        return None
    return min(straight)[1:], min(forks)[1:]
