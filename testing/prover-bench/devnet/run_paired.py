"""Generate anchored/extended windows on one devnet, run paired trials, restore and stop it."""

import asyncio
import os
import sys
from pathlib import Path
from proxy import candidate_pairs


async def wait_for(condition, live, deadline):
    async def wait():
        while not condition():
            if live.returncode is not None:
                raise RuntimeError(f"devnet exited {live.returncode}")
            await asyncio.sleep(0.25)

    await asyncio.wait_for(wait(), deadline)


async def main():
    root, run, out, old_bin, new_bin, test = map(Path, sys.argv[1:])
    run.mkdir(parents=True, exist_ok=True)
    here = Path(__file__).resolve().parent
    env = dict(os.environ, BENCH_POSTINGS="0")
    with (run / "controller.log").open("w") as log:
        live = await asyncio.create_subprocess_exec(
            sys.executable,
            str(here / "live.py"),
            str(root),
            str(run),
            env.get("BENCH_CAPTURE_COMPOSER", str(new_bin / "eez-composer")),
            env.get("BENCH_CAPTURE_SIGNER", str(new_bin / "eez-proof-signer")),
            str(test),
            env=env,
            stdout=log,
            stderr=log,
        )
        try:

            def posts():
                p = run / "devnet.log"
                return p.read_text() if p.exists() else ""

            await wait_for(lambda: "count=10\n" in posts(), live, 175)
            (run / "exercise-rewind").touch()
            await wait_for(lambda: (run / "drop-start").exists(), live, 12)
            windows = run / "windows.csv"
            await wait_for(lambda: windows.exists() and candidate_pairs(run), live, 120)
            (run / "forward").touch()
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(here / "paired.py"),
                str(root),
                str(run),
                str(out),
                str(old_bin),
                str(new_bin),
            )
            if await proc.wait():
                raise RuntimeError("paired driver failed")
        finally:
            (run / "forward").touch()
            (run / "done").touch()
            if await live.wait():
                raise RuntimeError("devnet did not exit cleanly")


asyncio.run(main())
