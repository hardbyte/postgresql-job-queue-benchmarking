import csv
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def run_report(tmp_path: Path, base: list[float], cand: list[float], *args: str) -> tuple[int, str]:
    """A sat_w64-only A/B whose rounds had these jobs/s."""
    with (tmp_path / "ab_index.tsv").open("w") as f:
        out = csv.writer(f, delimiter="\t")
        out.writerow(["arm", "round", "cell", "run_dir", "exit_code", "started_at", "ended_at", "awa_rev"])
        for arm, rates in (("base", base), ("cand", cand)):
            for i, rate in enumerate(rates, 1):
                run = tmp_path / f"{arm}-{i}"
                run.mkdir()
                metrics = {"median_throughput_per_s": rate, "median_claim_p99_ms": 100.0}
                (run / "summary.json").write_text(json.dumps({"systems": {"awa": {"phases": {"clean": metrics}}}}))
                out.writerow([arm, i, "sat_w64", run, 0, "", "", arm * 10])
    done = subprocess.run(
        [sys.executable, ROOT / "scripts/awa_release_report.py", tmp_path, "--baseline", "base", *args],
        capture_output=True, text=True,
    )
    assert done.stderr == ""
    return done.returncode, done.stdout


@pytest.mark.parametrize(
    ("base", "cand", "code", "expected"),
    [
        ([1000, 1010, 990, 1000], [900, 905, 895, 900], 1, "- FAIL: sat_w64 clean: throughput 900"),
        ([1000, 1200, 850, 1100], [900, 1100, 800, 1000], 3, "- UNCERTAIN, run more rounds: sat_w64 clean: throughput"),
        ([1000, 1200, 850, 1100], [1000, 1200, 850, 1100], 0, "too noisy to rule out"),
        ([1000, 1010, 990, 1000], [1200, 1210, 1190, 1200], 0, "Changes larger than noise"),
        ([1000, 1010, 990, 1000], [1000, 1010, 990, 1000], 0, "- PASS: every cell within the release bounds.\n"),
        ([1000], [900], 1, "noise unknown"),
    ],
)
def test_verdict_allows_for_noise(tmp_path, base, cand, code, expected):
    assert run_report(tmp_path, base, cand)[0] == code
    assert expected in (tmp_path / "report.md").read_text()


def test_noise_from_an_earlier_run_judges_a_single_round(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    noise = tmp_path / "noise.json"
    run_report(first, [1000, 1200, 850, 1100], [1000, 1200, 850, 1100], "--write-noise", str(noise))
    code, text = run_report(second, [1000], [900], "--noise", str(noise))
    assert code == 3 and "UNCERTAIN" in text


def test_idle_rates_leave_out_the_first_minute(tmp_path):
    sys.path.insert(0, str(ROOT / "scripts"))
    from awa_release_report import phase_metrics

    (tmp_path / "summary.json").write_text(json.dumps({"systems": {"awa": {"phases": {"idle_1": {"pg_wal_bytes_per_s": 9000.0}}}}}))
    with (tmp_path / "raw.csv").open("w") as f:
        out = csv.writer(f)
        out.writerow(["elapsed_s", "phase_label", "metric", "value"])
        for t in range(0, 185, 5):
            # 1 MB of leftover work in the first 20 s, then 300 B/s.
            out.writerow([1000 + t, "idle_1", "pg_wal_bytes", min(t, 20) * 50_000 + 300 * t])
    assert phase_metrics(str(tmp_path), "idle_1")["pg_wal_bytes_per_s"] == pytest.approx(300)


def test_profile_counts_a_late_statement_from_when_it_appears():
    sys.path.insert(0, str(ROOT / "scripts"))
    from awa_profile_report import deltas

    rows = [["0", "a", "10"], ["15", "a", "25"], ["15", "late", "1000"], ["30", "a", "40"], ["30", "late", "1015"]]
    grown = deltas(rows, 0, 30, 1, slice(2, 3))
    assert grown["a"][0] == [1.0]
    assert grown["late"][0] == [0.5]


def test_noise_ignores_swings_of_idle_wal_near_zero():
    sys.path.insert(0, str(ROOT / "scripts"))
    from awa_release_report import add_noise, margin

    noise = {}
    add_noise(noise, "idle/idle_1/pg_wal_bytes_per_s", [5.0, 900.0])
    assert margin(noise, "idle/idle_1/pg_wal_bytes_per_s", (2, 2)) == 0.0
    add_noise(noise, "idle/idle_1/pg_wal_bytes_per_s", [2000.0, 4000.0])
    assert margin(noise, "idle/idle_1/pg_wal_bytes_per_s", (2, 2)) > 0.5
