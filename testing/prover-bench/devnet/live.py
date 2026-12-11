import asyncio
import os
import sys
from pathlib import Path
from proxy import Relay


async def main():
    root, run, composer, signer, test = map(Path, sys.argv[1:6])
    run.mkdir(parents=True, exist_ok=True)
    relay = Relay(
        lambda: (run / "upstream").read_text(),
        run,
        delay_ms=float(os.getenv("BENCH_RTT_MS", "0")),
        capture=True,
    )
    await relay.server.start()
    env = dict(
        os.environ,
        BENCH_DIR=str(run),
        BENCH_PROXY=relay.url,
        EEZ_TEST_LOG_DIR=str(run / "logs"),
        EEZ_TEST_PROOF_SIGNER_BIN=str(signer),
        EEZ_TEST_LOG="info",
        CARGO_INCREMENTAL="0",
    )
    env["CARGO_BIN_EXE_eez-composer"] = str(composer)
    # Scope every child-owned tempdir to this run for cleanup verification.
    (run / "tmp").mkdir(exist_ok=True)
    env["TMPDIR"] = str(run / "tmp")
    with (run / "devnet.log").open("w") as log:
        proc = await asyncio.create_subprocess_exec(
            str(test),
            "--exact",
            "run_live",
            "--nocapture",
            cwd=root,
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            target = int(os.getenv("BENCH_POSTINGS", "0"))
            while target and proc.returncode is None and not (run / "done").exists():
                await asyncio.sleep(0.3)
                if f"count={target}\n" in (run / "devnet.log").read_text():
                    (run / "done").touch()
            code = await proc.wait()
            if code:
                raise RuntimeError(f"devnet exited {code}")
        finally:
            (run / "done").touch()
            if proc.returncode is None:
                await proc.wait()
            await relay.close()


asyncio.run(main())
