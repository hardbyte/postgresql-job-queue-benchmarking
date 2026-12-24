#!/usr/bin/env bash
# Benchmark and stress one awa revision against a baseline, one stage at a
# time on this host, and collect the results.
#
#   BASE=<sha> CAND=<sha> bash scripts/awa_campaign.sh [stage ...]
#
# Stages, each usable on its own (default: all, in this order):
#   ab            release A/B, baseline v candidate, 2 rounds (~2.5 h)
#   memory        the same A/B with 30 minutes idle, sampling backend memory
#                 (~2.25 h)
#   stress        the candidate under retry storms, callbacks, backend kills,
#                 a Postgres restart, isolation-level producers and a rolling
#                 upgrade from the baseline (~2 h)
#   backlog       the candidate through a long idle at 200 queues and with
#                 200,000 jobs pinning the queue ring (~2 h)
#   persona-cand  the awa repository's mixed-workload soak on PostgreSQL 18,
#   persona-base  an hour on one revision (~1.25 h each with the build)
#   routes        A/B of the candidate with claim routing off and on
#                 (~1.75 h); needs awa schema v066
#   check         the release speed check: the A/B's loaded cells over four
#                 rounds and its idle cell over two, judged against limits
#                 that allow for this host's measured noise (~4 h)
#   profile       the candidate's statements, waits and CPU stacks under load
#                 (~40 min; scripts/awa_profile.sh)
#   collect       results.md and an archive (also runs after the others)
#
# check and profile run only when named. stress and backlog use the builds that ab makes. Postgres data for every
# stage but the persona soaks is under $WORK/arms/<arm>/.pgdata, so put WORK
# on the disk to measure.
#
# BASE and CAND are full awa commits. WORK (default ../awa-campaign) holds
# worktrees and builds; OUT (default $WORK/results) holds results. SMOKE=1
# shortens every stage (stress and backlog to one cell) to check a setup, into $WORK/results-smoke. A stage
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
  ROUNDS=$rounds ARMS="base=$BASE cand=$CAND" RESULTS_ROOT="$OUT/ab" \
    bash scripts/run_awa_release_ab.sh || return 1
  python3 scripts/awa_release_report.py "$OUT/ab" --baseline base > /dev/null
  [[ -s "$OUT/ab/report.md" ]]
}

stage_check() {
  export ARMS="base=$BASE cand=$CAND" RESULTS_ROOT="$OUT/check"
  local loaded=4; [[ "$SMOKE" == 1 ]] && loaded=2
  ROUNDS=$rounds bash scripts/run_awa_release_ab.sh || return 1
  ROUNDS=$loaded bash scripts/run_awa_release_ab.sh sat_w64 sat_tuned_k4 ref800 fanout_q200 || return 1
  unset ARMS RESULTS_ROOT
  python3 scripts/awa_release_report.py "$OUT/check" --baseline base --write-noise "$OUT/check/noise.json" \
    ${NOISE:+--noise "$NOISE"} > /dev/null
  # A failed or uncertain bound fails the stage, so a release script can stop on it.
  local verdict=$?
  [[ -s "$OUT/check/report.md" ]] && return "$verdict"
  return 1
}

stage_profile() {
  local cells=(sat_tuned_k4 sat_w64 ref800 fanout_q200)
  [[ "$SMOKE" == 1 ]] && cells=(sat_tuned_k4)
  REV="$CAND" OUT="$OUT/profile" ARM_ROOT="$WORK/profile-arms" bash scripts/awa_profile.sh "${cells[@]}"
}

stage_memory() {
  ROUNDS=$rounds ARMS="base=$BASE cand=$CAND" RESULTS_ROOT="$OUT/memory" \
    bash scripts/run_awa_release_ab.sh idle30 || return 1
  python3 scripts/awa_release_report.py "$OUT/memory" --baseline base > /dev/null
  [[ -s "$OUT/memory/report.md" ]]
}

# soak_cells <results name> <cell...>: release soak cells on the candidate.
soak_cells() {
  local name="$1" old="$ARM_ROOT/base/awa-bench/target/release/awa-bench"; shift
  [[ -x "$old" && -d "$ARM_ROOT/cand" ]] || { say "$name needs the builds from stage ab"; return 1; }
  ( cd "$ARM_ROOT/cand" && unset BENCH_PG_DATA_DIR && SOAK_SHORT="$SMOKE" BENCH_PG_PORT=15570 \
      MIXED_OLD_BINARY="$old" RESULTS_ROOT="$OUT/$name" bash scripts/run_awa_release_soak.sh "$@" )
}

stage_stress() {
  local cells=(retry_small_pool retry_high brownout callback_1000 isolation_producers rolling_upgrade)
  [[ "$SMOKE" == 1 ]] && cells=(rolling_upgrade)
  soak_cells stress "${cells[@]}"
}

stage_backlog() {
  local cells=(idle200_resume pinned_lane_release)
  [[ "$SMOKE" == 1 ]] && cells=(idle200_resume)
  soak_cells backlog "${cells[@]}"
}

# persona <name> <revision>
persona() {
  local name="$1" rev="$2" dir="$WORK/awa-$1" seconds=3600
  [[ "$SMOKE" == 1 ]] && seconds=60
  [[ -f "$OUT/persona-$name/pg18/report.md" ]] && { say "SKIP persona-$name"; return 0; }
  [[ -d "$WORK/awa" ]] || git clone -q https://github.com/hardbyte/awa "$WORK/awa" || return 1
  git -C "$WORK/awa" fetch -q --tags origin
  if [[ -d "$dir" ]]; then git -C "$dir" checkout -q --detach "$rev" || return 1
  else git -C "$WORK/awa" worktree add -q --detach "$dir" "$rev" || return 1; fi
  # Exits non-zero when the soak finds violations, as every release so far has.
  ( cd "$dir" && AWA_SOAK_SECONDS=$seconds AWA_SOAK_SEED=20261223 \
      SOAK_RESULTS_DIR="$OUT/persona-$name" scripts/persona-soak.sh pg18 )
  say "persona-$name exit $?"
  [[ -f "$OUT/persona-$name/pg18/report.md" ]] || { say "persona-$name wrote no report"; return 1; }
}

stage_persona-cand() { persona cand "$CAND"; }
stage_persona-base() { persona base "$BASE"; }

stage_routes() {
  ROUNDS=$rounds ARMS="off=$CAND on=$CAND" ARM_ENV_on="AWA_CLAIM_ROUTES=1" RESULTS_ROOT="$OUT/routes" \
    bash scripts/run_awa_release_ab.sh sat_w64 sat_tuned_k4 ref800 fanout_q200 || return 1
  python3 scripts/awa_release_report.py "$OUT/routes" --baseline off > /dev/null
  [[ -s "$OUT/routes/report.md" ]]
}

stage_collect() { python3 scripts/awa_collect_results.py "$OUT"; }

stages=("$@")
[[ ${#stages[@]} -eq 0 ]] && stages=(ab memory stress backlog persona-cand persona-base routes)
for stage in "${stages[@]}"; do
  case "$stage" in ab|check|profile|memory|stress|backlog|persona-cand|persona-base|routes|collect) ;; *) echo "unknown stage: $stage" >&2; exit 2 ;; esac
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
