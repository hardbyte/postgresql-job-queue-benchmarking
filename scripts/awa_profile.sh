#!/usr/bin/env bash
# Profile one awa revision under load.
#
#   REV=<full awa sha> OUT=<dir> bash scripts/awa_profile.sh [cell ...]
#
# Runs release A/B cells (default: sat_tuned_k4 sat_w64 ref800 fanout_q200)
# once each on an awa-bench built with line tables and frame pointers, and
# saves for each cell, under $OUT/<cell>/:
#   statements.tsv   pg_stat_statements with planning time, cumulative, every
#                    15 s
#   activity.tsv     what every busy awa connection is doing or waiting for,
#                    sampled four times a second
#   tables.tsv       pg_stat_user_tables and pg_statio, every 15 s
#   perf.txt, perf.folded   on-CPU stacks of the awa-bench process for 30 s
#                    of the clean phase (only when `perf` may record)
# scripts/awa_profile_report.py summarises them into $OUT/profile.md. The
# build flags and samplers cost some speed, so don't compare its throughput
# with an A/B run.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
: "${REV:?set REV to a full awa commit}" "${OUT:?set OUT to a results directory}"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
export ARM_ROOT="${ARM_ROOT:-$(dirname "$ROOT")/awa-profile-arms}" BENCH_PG_STAT_STATEMENTS=1 BENCH_PG_PORT="${BENCH_PG_PORT:-15561}"
export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only RUSTFLAGS="-C force-frame-pointers=yes ${RUSTFLAGS:-}"
cells=("$@"); [[ ${#cells[@]} -eq 0 ]] && cells=(sat_tuned_k4 sat_w64 ref800 fanout_q200)
failed=0

STATEMENTS="SELECT extract(epoch FROM clock_timestamp())::numeric(14,3), queryid, calls, total_exec_time::numeric(14,1), rows,
  shared_blks_hit, shared_blks_read, shared_blks_dirtied, wal_bytes, total_plan_time::numeric(14,1), toplevel, left(regexp_replace(query, '\s+', ' ', 'g'), 300)
  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'awa_bench')
  ORDER BY total_exec_time + total_plan_time DESC LIMIT 200"
ACTIVITY="SELECT extract(epoch FROM clock_timestamp())::numeric(14,3), pid, coalesce(wait_event_type, 'CPU'), coalesce(wait_event, 'CPU'),
  state, coalesce(query_id, 0), left(regexp_replace(query, '\s+', ' ', 'g'), 200)
  FROM pg_stat_activity WHERE datname = 'awa_bench' AND backend_type = 'client backend' AND state <> 'idle'
  AND pid <> pg_backend_pid() AND application_name NOT LIKE 'bench-harness%'"
TABLES="SELECT extract(epoch FROM clock_timestamp())::numeric(14,3), s.schemaname || '.' || s.relname, seq_scan, seq_tup_read, idx_scan, idx_tup_fetch,
  n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd, n_live_tup, n_dead_tup, heap_blks_hit, idx_blks_hit
  FROM pg_stat_user_tables s JOIN pg_statio_user_tables io USING (relid)
  WHERE coalesce(seq_scan, 0) + coalesce(idx_scan, 0) + n_tup_ins > 0"

container() { docker ps --filter "publish=$BENCH_PG_PORT" --format '{{.Names}}' | head -1; }
query() { docker exec "$1" psql -U bench -d awa_bench -X -q -At -F $'\t' -c "$2" 2>/dev/null; }

# Samples until $stop exists. One psql session with \watch keeps the fast
# sampler from starting four processes a second.
sample() {
  local dir="$1" stop="$2" c="" pid perf_at n=0
  until [[ -n "$c" ]] && query "$c" "SELECT 1 FROM pg_stat_statements LIMIT 1" | grep -q 1; do
    [[ -e "$stop" ]] && return; sleep 1; c=$(container)
  done
  query "$c" "ALTER SYSTEM SET pg_stat_statements.track_planning = on"
  query "$c" "SELECT pg_reload_conf()" > /dev/null
  printf "SET compute_query_id = on;\n%s \\\\watch 0.25\n" "$ACTIVITY" |
    docker exec -i "$c" psql -U bench -d awa_bench -X -q -At -F $'\t' > "$dir/activity.tsv" 2> "$dir/activity.err" &
  while [[ ! -e "$stop" ]]; do
    query "$c" "$STATEMENTS" >> "$dir/statements.tsv"
    query "$c" "$TABLES" >> "$dir/tables.tsv"
    n=$((n + 1))
    # 90 s in: every cell's clean phase has started and lasts at least 60 s more.
    if [[ $n -eq 6 ]]; then
      pid=$(pgrep -f "$ARM_ROOT/prof/awa-bench/target/release/awa-bench" | head -1)
      if command -v perf > /dev/null && [[ -n "$pid" ]] &&
         perf record -q -F 199 --call-graph fp -p "$pid" -o "$dir/perf.data" -- sleep 30 > "$dir/perf.log" 2>&1; then
        perf report -i "$dir/perf.data" --no-children --stdio -g none --percent-limit 0.3 > "$dir/perf.txt" 2>> "$dir/perf.log"
        perf script -i "$dir/perf.data" 2>> "$dir/perf.log" | python3 "$ROOT/scripts/awa_profile_report.py" fold | head -c 60000 > "$dir/perf.folded"
        rm -f "$dir/perf.data"
      else
        echo "no CPU profile: perf missing, not allowed, or no awa-bench process" >> "$dir/perf.log"
      fi
    fi
    sleep 15
  done
}

for cell in "${cells[@]}"; do
  dir="$OUT/$cell"; stop="$dir/.stop"
  [[ -f "$dir/done" ]] && continue
  rm -rf "$dir"; mkdir -p "$dir"
  sample "$dir" "$stop" & sampler=$!
  ARMS="prof=$REV" ROUNDS=1 RESULTS_ROOT="$dir/run" bash scripts/run_awa_release_ab.sh "$cell" || failed=1
  touch "$stop"; wait "$sampler"
  rm -f "$stop"
  if [[ -s "$dir/statements.tsv" && -s "$dir/activity.tsv" ]]; then touch "$dir/done"; else echo "no samples for $cell" >&2; failed=1; fi
done
python3 scripts/awa_profile_report.py report "$OUT" > /dev/null || failed=1
exit "$failed"
