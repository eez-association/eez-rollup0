"""Extract timing observations and the small set of actual frames used in the report."""

import csv
import gzip
import json
import math
import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from statistics import median
import sys

import prove_pb2 as wire


def percentile95(xs):
    return sorted(xs)[math.ceil(len(xs) * 0.95) - 1]


def write_csv(path, columns, rows):
    with path.open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(columns)
        w.writerows(rows)


def postings(run, limit, evidence):
    log = (run / "devnet.log").read_text()
    posts = [
        (int(m[2]), int(m[1]))
        for m in re.finditer(r"batch-posted elapsed_ms=(\d+) count=(\d+)", log)
    ][:limit]
    assert len(posts) == limit and "test result: ok" in log
    raw = [
        s
        for s in log.splitlines()
        if s.startswith(("batch-posted", "complete batches", "test result"))
    ]
    (evidence / (run.name + "-l1.log")).write_text("\n".join(raw) + "\n")
    logs = sorted((run / "logs").glob("eez-node-early-window-benchmark*"))
    assert len(logs) == 1
    slots = []
    events = []
    signed = 0
    current = None
    for line in logs[0].read_text().splitlines():
        if not line.startswith("{"):
            continue
        v = json.loads(line)
        f = v["fields"]
        e = f.get("event_name")
        t = datetime.fromisoformat(v["timestamp"].replace("Z", "+00:00")).timestamp()
        if e == "eez.composer.sync_slot.invoked":
            current = (t, line)
        elif e == "eez.prover_client.attested":
            signed += 1
            if signed > limit:
                break
            assert current
            if signed > 2 and f["to"] - f["from"] == 1:
                slots.append(
                    [
                        signed,
                        f["from"],
                        f["to"],
                        f["hash"],
                        (t - current[0]) * 1000,
                        None,
                    ]
                )
                events.extend([current[1], line])
        elif (
            e == "eez.composer.phase1.bundle.dispatched"
            and slots
            and slots[-1][2] == f["sync_height"]
            and slots[-1][-1] is None
        ):
            slots[-1][-1] = (t - current[0]) * 1000
            events.append(line)
    with gzip.open(evidence / (run.name + "-composer.jsonl.gz"), "wt") as f:
        f.write("\n".join(events) + "\n")
    streams = defaultdict(list)
    completed = []
    for line in (run / "frames.jsonl").read_text().splitlines():
        stream, t, direction, kind, request, size = json.loads(line)
        frames = streams[stream]
        start = frames[0][0] if frames else t
        frames.append(
            (start, round((t - start) / 1000, 3), direction, kind, request, size)
        )
        if kind == "proof":
            completed.append(stream)
            if len(completed) == limit:
                break
    assert len(completed) == limit
    with gzip.open(evidence / (run.name + "-proof-frames.jsonl.gz"), "wt") as f:
        for ordinal, *_ in slots:
            stream = completed[ordinal - 1]
            f.write(json.dumps([ordinal, [row[1:] for row in streams[stream]]]) + "\n")
    intervals = [b[1] - a[1] for a, b in zip(posts, posts[1:])]
    return slots, intervals


def packet_examples(source, out):
    chosen = {}
    for name in ["baseline", "early"]:
        streams = defaultdict(list)
        for row in (source / f"{name}-rtt20" / "frames.jsonl").read_text().splitlines():
            n, t, d, k, i, size = json.loads(row)
            streams[n].append((t, d, k, i, size))
        for rows in streams.values():
            labels = [r[2] for r in rows]
            first = labels[0]
            before_ready = labels[: labels.index("ready")] if "ready" in labels else []
            key = (
                name,
                first,
                "rewind" in labels,
                labels.count("block"),
                before_ready.count("block"),
            )
            if key in chosen or "proof" not in labels:
                continue
            chosen[key] = [
                [round((t - rows[0][0]) / 1000, 3), direction, kind, id_, size]
                for t, direction, kind, id_, size in rows
            ]
    (out / "frame-examples.json").write_text(
        json.dumps(
            [
                {
                    "variant": key[0],
                    "opener": key[1],
                    "separate_rewind": key[2],
                    "block_count": key[3],
                    "blocks_before_ready": key[4],
                    "frames": v,
                }
                for key, v in chosen.items()
            ],
            indent=2,
        )
        + "\n"
    )


def main():
    scratch, out = map(Path, sys.argv[1:])
    out.mkdir(exist_ok=True)
    pairs = scratch / "quiet-paired"
    run = scratch / "quiet-live"
    raw = (pairs / "samples.csv").read_bytes()
    (out / "samples.csv.gz").write_bytes(gzip.compress(raw, mtime=0))
    groups = defaultdict(list)
    cases = set()
    for r in csv.DictReader(raw.decode().splitlines()):
        cases.update([r["prime_case"], r["target_case"]])
        if r["link"] != "warmup":
            groups[r["link"], r["scenario"], r["variant"]].append(int(r["us"]) / 1000)
    stats = []
    for (link, scen, v), a in groups.items():
        if v != "baseline":
            continue
        b = groups[link, scen, "early"]
        assert len(a) == len(b)
        stats.append(
            [
                link,
                scen,
                len(a),
                median(a),
                median(b),
                percentile95(a),
                percentile95(b),
                median(a) / median(b),
            ]
        )
    write_csv(
        out / "proof-latency.csv",
        [
            "link",
            "scenario",
            "n_each",
            "baseline_median_ms",
            "early_median_ms",
            "baseline_p95_ms",
            "early_p95_ms",
            "speedup",
        ],
        stats,
    )
    all_windows = list(csv.reader((run / "windows.csv").read_text().splitlines()))
    selected = []
    for i in sorted(cases, key=int):
        folder = run / i
        ws = [
            wire.Block.FromString(p.read_bytes()).data
            for p in sorted(folder.glob("[0-9]*.pb"), key=lambda p: int(p.stem))
        ]
        selected.append(
            dict(
                zip(
                    [
                        "case",
                        "from",
                        "to",
                        "anchor",
                        "terminal",
                        "public_inputs_hash",
                        "encoded_block_bytes",
                    ],
                    all_windows[int(i)],
                ),
                block_hashes=[w.hash.hex() for w in ws],
                signature=(folder / "proof.bin").read_bytes().hex(),
            )
        )
    (out / "verified-windows.json").write_text(json.dumps(selected, indent=2) + "\n")
    packet_examples(pairs, out)
    rows = []
    summary = []
    for name, mode, link, limit in [
        ("quiet-baseline", "baseline", 0, 10),
        ("quiet-live", "early", 0, 10),
        ("quiet-baseline20", "baseline", 20, 14),
        ("quiet-early20", "early", 20, 14),
    ]:
        slots, intervals = postings(scratch / name, limit, out)
        rows.extend([[mode, link, *s] for s in slots])
        summary.append(
            [
                mode,
                link,
                len(slots),
                median(s[4] for s in slots),
                median(s[5] for s in slots),
                median(intervals),
                min(intervals),
                max(intervals),
            ]
        )
    write_csv(
        out / "live-slots.csv",
        [
            "variant",
            "injected_rtt_ms",
            "ordinal",
            "from",
            "to",
            "inputs_hash",
            "slot_to_verified_ms",
            "slot_to_dispatch_ms",
        ],
        rows,
    )
    write_csv(
        out / "posting-summary.csv",
        [
            "variant",
            "injected_rtt_ms",
            "steady_slots",
            "slot_to_verified_median_ms",
            "slot_to_dispatch_median_ms",
            "l1_interval_median_ms",
            "l1_interval_min_ms",
            "l1_interval_max_ms",
        ],
        summary,
    )


if __name__ == "__main__":
    main()
