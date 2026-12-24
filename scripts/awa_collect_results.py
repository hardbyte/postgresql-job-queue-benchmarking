#!/usr/bin/env python3
"""Gather an awa campaign into one small, shareable archive.

    python3 scripts/awa_collect_results.py CAMPAIGN_DIR

CAMPAIGN_DIR holds any number of release A/B (ab_index.tsv), release soak
(run_index.tsv) and persona soak (report.md) result directories. Writes
CAMPAIGN_DIR/results.md (every cell with its exit code, the A/B reports, soak
failures and persona verdicts) and CAMPAIGN_DIR.tar.gz with results.md, the
indexes, reports and each run's summary.json. Raw CSVs and logs stay out.
Home directory, host and user names are removed from the text collected.
"""

import csv
import getpass
import io
import json
import re
import socket
import sys
import tarfile
from pathlib import Path


def scrub(text: str) -> str:
    text = re.sub(re.escape(str(Path.home())) + r"(?=/|\b)", "~", text)
    for name, label in ((socket.gethostname(), "HOST"), (getpass.getuser(), "USER")):
        if len(name) > 2 and name != "root":
            text = re.sub(rf"\b{re.escape(name)}\b", label, text)
    return text


def main() -> int:
    root = Path(sys.argv[1]).resolve()
    files: dict[str, str] = {}
    out = ["# awa campaign results", ""]
    notes = root / "notes.md"
    if notes.exists():
        out += [notes.read_text().strip(), ""]

    indexes = sorted([*root.rglob("ab_index.tsv"), *root.rglob("run_index.tsv")])
    for index in indexes:
        name = index.parent.relative_to(root).as_posix()
        out += [f"## {name}", "", "| run | exit | started | ended | commit ms p50 before / after |", "|---|---|---|---|---|"]
        files[f"{name}/{index.name}"] = index.read_text()
        for row in csv.DictReader(index.open(), delimiter="\t"):
            label = "-".join(row[k] for k in ("arm", "round", "cell", "cell_id") if row.get(k))
            run_dir = Path(row["run_dir"])
            if not run_dir.is_absolute():
                checkout = index.parent / "checkout.txt"
                base = Path(checkout.read_text().strip()) if checkout.exists() else Path.cwd()
                run_dir = base / run_dir
            summary = run_dir / "summary.json"
            probe = "no summary.json"
            if row["run_dir"] and summary.is_file():
                files[f"{name}/{label}.summary.json"] = summary.read_text()
                systems = json.loads(files[f"{name}/{label}.summary.json"]).get("systems") or {}
                commit = ((systems.get("awa") or {}).get("run") or {}).get("commit_probe") or {}
                p50 = [(commit.get(k) or {}).get("commit_p50_ms") for k in ("before", "after")]
                probe = " / ".join("–" if v is None else f"{v:.2f}" for v in p50)
            out.append(f"| {label} | {row['exit_code']} | {row['started_at']} | {row['ended_at']} | {probe} |")
        out.append("")
        for extra in ("report.md", "failures.tsv"):
            path = index.parent / extra
            if path.exists():
                out += [f"### {extra}", "", path.read_text().strip(), ""]
        log = index.parent / "run.log"
        if log.exists():
            accounting = [line for line in log.read_text().splitlines() if "ACCOUNTING" in line]
            out += [f"- {line}" for line in accounting] + [""]

    for extra in sorted([*root.rglob("profile.md"), *root.rglob("noise.json"), *root.rglob("perf.folded"), *root.rglob("perf.txt")]):
        files[extra.relative_to(root).as_posix()] = extra.read_text(errors="replace")

    seen = {index.parent for index in indexes}
    for report in sorted(root.rglob("report.md")):
        if report.parent in seen:
            continue
        name = report.parent.relative_to(root).as_posix()
        files[f"{name}/report.md"] = report.read_text()
        # The full report is in the archive; the violations matter most here.
        text = report.read_text()
        start = text.find("## Violations")
        out += [f"## {name}", "", text[start if start >= 0 else 0 :].strip()[:12000], ""]

    files["results.md"] = "\n".join(out) + "\n"
    archive = root.with_name(root.name + ".tar.gz")
    with tarfile.open(archive, "w:gz") as tar:
        for name, text in sorted(files.items()):
            data = scrub(text).encode()
            info = tarfile.TarInfo(f"{root.name}/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    (root / "results.md").write_text(scrub(files["results.md"]))
    print(f"{root / 'results.md'}\n{archive} ({archive.stat().st_size / 1024:.0f} KiB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
