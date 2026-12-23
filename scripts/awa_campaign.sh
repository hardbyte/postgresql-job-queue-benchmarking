#!/usr/bin/env bash
# Benchmark and stress one awa revision against a baseline, one stage at a
# time on this host, and collect the results.
#
#   BASE=<sha> CAND=<sha> bash scripts/awa_campaign.sh [stage ...]
#
# Stages (default: all, in this order):
#   ab       release A/B, baseline v candidate, 2 rounds, with idle30 (~4.5 h)
#   stress   release soak cells on the candidate, including a rolling upgrade
#            from the baseline (~3 h)
#   persona  the awa repository's mixed-workload soak on PostgreSQL 18, an
#            hour on each revision (~2.5 h with builds)
#   routes   A/B of the candidate with claim routing off and on (~1.7 h);
#            needs awa schema v066
#   collect  results.md and an archive (seconds; also runs after the others)
#
# BASE and CAND are full awa commits. WORK (default ../awa-campaign) holds
# worktrees and builds; OUT (default $WORK/results) holds results. SMOKE=1
# shortens every stage (and stress to two cells) to check a setup, into $WORK/results-smoke. A stage
# resumes where it stopped: finished cells are skipped.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
: "${BASE:?set BASE to a full awa commit}" "${CAND:?set CAND to a full awa commit}"
WORK="${WORK:-$(dirname "$ROOT")/awa-campaign}"
SMOKE="${SMOKE:-0}"
if [[ "$SMOKE" == 1 ]]; then OUT="${OUT:-$WORK/results-smoke}"; else OUT="${OUT:-$WORK/results}"; fi
mkdir -p "$WORK" "$OUT"
WORK="$(cd "$WORK" && pwd)"; OUT="$(cd "$OUT" && pwd)"
# Each revision keeps its own build directory.
unset CARGO_TARGET_DIR
export ARM_ROOT="$WORK/arms" SMOKE
rounds=2; [[ "$SMOKE" == 1 ]] && rounds=1
failed=()

say() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*" | tee -a "$OUT/campaign.log"; }

stage_ab() {
  ROUNDS=$rounds IDLE_MEMORY=1 ARMS="base=$BASE cand=$CAND" RESULTS_ROOT="$OUT/ab" \
    bash scripts/run_awa_release_ab.sh || return 1
  python3 scripts/awa_release_report.py "$OUT/ab" --baseline base > /dev/null
  [[ -s "$OUT/ab/report.md" ]]
}

stage_stress() {
  local old="$ARM_ROOT/base/awa-bench/target/release/awa-bench"
  [[ -x "$old" && -d "$ARM_ROOT/cand" ]] || { say "stress needs the builds from stage ab"; return 1; }
  local cells=(retry_small_pool retry_high brownout idle200_resume callback_1000
    isolation_producers rolling_upgrade pinned_lane_release)
  [[ "$SMOKE" == 1 ]] && cells=(retry_high rolling_upgrade)
  ( cd "$ARM_ROOT/cand" && SOAK_SHORT="$SMOKE" BENCH_PG_PORT=15570 MIXED_OLD_BINARY="$old" \
      RESULTS_ROOT="$OUT/stress" bash scripts/run_awa_release_soak.sh "${cells[@]}" )
}

stage_persona() {
  local name rev dir seconds=3600 rc=0
  [[ "$SMOKE" == 1 ]] && seconds=60
  [[ -d "$WORK/awa" ]] || git clone -q https://github.com/hardbyte/awa "$WORK/awa" || return 1
  git -C "$WORK/awa" fetch -q --tags origin
  for name in cand base; do
    rev="$CAND"; [[ "$name" == base ]] && rev="$BASE"
    dir="$WORK/awa-$name"
    [[ -f "$OUT/persona-$name/pg18/report.md" ]] && { say "SKIP persona $name"; continue; }
    if [[ -d "$dir" ]]; then git -C "$dir" checkout -q --detach "$rev" || return 1
    else git -C "$WORK/awa" worktree add -q --detach "$dir" "$rev" || return 1; fi
    # Exits non-zero when the soak finds violations, as every release so far has.
    ( cd "$dir" && AWA_SOAK_SECONDS=$seconds AWA_SOAK_SEED=20261223 \
        SOAK_RESULTS_DIR="$OUT/persona-$name" scripts/persona-soak.sh pg18 )
    say "persona $name exit $?"
    [[ -f "$OUT/persona-$name/pg18/report.md" ]] || { say "persona $name wrote no report"; rc=1; }
  done
  return $rc
}

stage_routes() {
  ROUNDS=$rounds ARMS="off=$CAND on=$CAND" ARM_ENV_on="AWA_CLAIM_ROUTES=1" RESULTS_ROOT="$OUT/routes" \
    bash scripts/run_awa_release_ab.sh sat_w64 sat_tuned_k4 ref800 fanout_q200 || return 1
  python3 scripts/awa_release_report.py "$OUT/routes" --baseline off > /dev/null
  [[ -s "$OUT/routes/report.md" ]]
}

stage_collect() { python3 scripts/awa_collect_results.py "$OUT"; }

stages=("$@")
[[ ${#stages[@]} -eq 0 ]] && stages=(ab stress persona routes)
for stage in "${stages[@]}"; do
  case "$stage" in ab|stress|persona|routes|collect) ;; *) echo "unknown stage: $stage" >&2; exit 2 ;; esac
done
say "harness $(git rev-parse HEAD) base $BASE cand $CAND smoke $SMOKE stages ${stages[*]}"
for stage in "${stages[@]}"; do
  [[ "$stage" == collect ]] && continue
  say "==== $stage ===="
  "stage_$stage" || { say "stage $stage reported a failure"; failed+=("$stage"); }
done
stage_collect
if [[ ${#failed[@]} -gt 0 ]]; then say "stages with failures: ${failed[*]}"; exit 1; fi
say "campaign complete"
