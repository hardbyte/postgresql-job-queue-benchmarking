#!/usr/bin/env python3
"""Summarise scripts/awa_profile.sh output.

    python3 scripts/awa_profile_report.py report OUT   # writes OUT/profile.md
    perf script | python3 scripts/awa_profile_report.py fold

For each cell, in its clean phase and in its idle phase if it has one: the
statements that used most database time, what the busy connections were doing, the tables read by sequential
scan, and the functions that used most CPU in awa-bench.
"""

from __future__ import annotations

import collections
import csv
import json
import re
import sys
from datetime import datetime
from pathlib import Path

TOP = 20

SETTLE_S = 60.0


def tsv(path: Path) -> list[list[str]]:
    if not path.exists():
        return []
    return [line.split("\t") for line in path.read_text(errors="replace").splitlines() if "\t" in line]


def windows(cell: Path) -> dict[str, tuple[float, float, float | None]]:
    """Each measured phase: its start and end in epoch seconds and its median jobs/s."""
    index = cell / "run" / "ab_index.tsv"
    rows = list(csv.DictReader(index.open(), delimiter="\t")) if index.exists() else []
    raw = Path(rows[-1]["run_dir"], "raw.csv") if rows else None
    if raw is None or not raw.exists():
        return {"whole run": (0.0, float("inf"), None)}
    try:
        phases = json.loads(raw.with_name("summary.json").read_text())["systems"]["awa"]["phases"]
    except (OSError, ValueError, KeyError):
        phases = {}
    times = collections.defaultdict(list)
    for r in csv.DictReader(raw.open()):
        if r["phase_label"].startswith(("clean", "idle")):
            times[r["phase_label"]].append(datetime.fromisoformat(r["sampled_at"].replace("Z", "+00:00")).timestamp())
    # The last jobs and the prunes that follow them run on into the idle phase.
    settle = {p: SETTLE_S if p.startswith("idle") and max(t) - min(t) > 2 * SETTLE_S else 0.0 for p, t in times.items()}
    return {p: (min(t) + settle[p], max(t), phases.get(p, {}).get("median_throughput_per_s")) for p, t in times.items()}


def deltas(rows: list[list[str]], start: float, end: float, key: int, numeric: slice) -> dict[str, tuple[list[float], list[str]]]:
    """Growth of cumulative counters between the first and last samples in the window.

    The samples hold only the costliest statements, so one can enter the list
    part-way through with calls made long before. It is counted from when it
    first appears."""
    ticks = sorted({float(r[0]) for r in rows if start <= float(r[0]) <= end})
    if len(ticks) < 2:
        return {}
    first: dict[str, list[str]] = {}
    for r in rows:
        if start <= float(r[0]) <= end:
            first.setdefault(r[key], r)
    last = {r[key]: r for r in rows if abs(float(r[0]) - ticks[-1]) < 1}
    seconds = ticks[-1] - ticks[0]
    out = {}
    for k, row in last.items():
        before = [float(x or 0) for x in first.get(k, row)[numeric]]
        out[k] = ([(float(a or 0) - b) / seconds for a, b in zip(row[numeric], before)], row)
    return out


def report(root: Path) -> str:
    out = ["# awa profile", ""]
    for cell in sorted(p for p in root.iterdir() if (p / "statements.tsv").exists()):
        out += [f"## {cell.name}", ""]
        for phase, (start, end, rate) in windows(cell).items():
            out += [f"### {phase}: " + (f"{rate:,.0f} jobs/s" if rate is not None else "rate unknown"), ""]
            stats: dict[tuple[bool, str], list[float]] = {}
            for values, row in deltas(tsv(cell / "statements.tsv"), start, end, 1, slice(2, 10)).values():
                # One statement per ring slot is one statement here.
                key = (row[10] == "t", re.sub(r"_\d+\b", "_N", row[11]))
                stats[key] = [a + b for a, b in zip(stats.get(key, [0.0] * 8), values)]
            total = sum(v[1] for (top, _), v in stats.items() if top) or 1.0
            out += [f"#### Statements ({total / 1000:.2f} s of database time per second)", "",
                    "Statements marked ↳ run inside a function, so their time is also part of the statement that called it.", "",
                    "| share | ms/s | calls/s | mean ms | planning ms | rows/call | buffers/call | WAL B/call | statement |", "|---|---|---|---|---|---|---|---|---|"]
            for (top, query), (calls, ms, rows, hit, read, _dirty, wal, plan) in sorted(stats.items(), key=lambda t: -t[1][1] - t[1][7])[:TOP]:
                n = calls or 1e-9
                text = ("" if top else "↳ ") + "`" + query.replace("|", "\\|")[:220] + "`"
                out.append(f"| {ms / total:.0%} | {ms:,.1f} | {calls:,.1f} | {ms / n:.2f} | {plan / n:.2f} | {rows / n:,.1f} | {(hit + read) / n:,.0f} | {wal / n:,.0f} | {text} |")
            activity = [r for r in tsv(cell / "activity.tsv") if len(r) >= 7 and start <= float(r[0]) <= end]
            ticks = len({r[0] for r in activity}) or 1
            waits = collections.Counter((r[2], r[3], r[4]) for r in activity)
            out += ["", f"#### Busy connections (average {len(activity) / ticks:.1f} at a time)", "", "| average connections | wait | state |", "|---|---|---|"]
            out += [f"| {n / ticks:.2f} | {a}:{b} | {s} |" for (a, b, s), n in waits.most_common(TOP)]
            locks = collections.Counter((r[2] + ":" + r[3], r[6][:160]) for r in activity if r[2] in ("Lock", "LWLock"))
            if locks:
                out += ["", "Statements waiting on locks:", "", "| average connections | wait | statement |", "|---|---|---|"]
                out += [f"| {n / ticks:.2f} | {w} | `{q.replace('|', chr(92) + '|')}` |" for (w, q), n in locks.most_common(12)]
            tables = deltas(tsv(cell / "tables.tsv"), start, end, 1, slice(2, 14))
            out += ["", "#### Tables read by sequential scan", "", "| table | scans/s | rows read/s | index scans/s |", "|---|---|---|---|"]
            out += [f"| {k} | {v[0]:,.1f} | {v[1]:,.0f} | {v[2]:,.1f} |" for k, (v, _) in sorted(tables.items(), key=lambda t: -t[1][0][1])[:12] if v[0] > 0]
        perf = cell / "perf.txt"
        out += ["", "### CPU in awa-bench", ""]
        if perf.exists() and perf.stat().st_size:
            lines = [line.rstrip() for line in perf.read_text(errors="replace").splitlines() if line.strip() and not line.startswith("#")]
            out += ["```", *(line[:180] for line in lines[:40]), "```"]
        else:
            log = cell / "perf.log"
            out.append((log.read_text(errors="replace").strip().splitlines() or ["not recorded"])[-1] if log.exists() else "not recorded")
        out.append("")
    return "\n".join(out) + "\n"


def fold(stream) -> str:
    """perf script output to folded stacks (root first, counts last)."""
    stacks: collections.Counter[str] = collections.Counter()
    frames: list[str] = []
    for line in [*stream, "\n"]:
        if not line.strip():
            if frames:
                stacks[";".join(reversed(frames))] += 1
            frames = []
        elif line[0] in "\t " and (m := re.match(r"\s+[0-9a-f]+\s+(.+?)(?:\+0x[0-9a-f]+)?\s+\(.*\)$", line)):
            frames.append(m.group(1).replace(";", ":"))
    return "".join(f"{s} {n}\n" for s, n in stacks.most_common())


if __name__ == "__main__":
    if sys.argv[1:] == ["fold"]:
        sys.stdout.write(fold(sys.stdin))
    elif len(sys.argv) == 3 and sys.argv[1] == "report":
        text = report(Path(sys.argv[2]))
        Path(sys.argv[2], "profile.md").write_text(text)
        print(text)
    else:
        sys.exit(__doc__)
