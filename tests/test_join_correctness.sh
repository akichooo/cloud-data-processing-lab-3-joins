#!/bin/bash
# End-to-end correctness across the 4 query variants × 2 join strategies.
# For each (query, strategy) combination:
#   * runs coordinator + 2 peer-mode workers against filelist_test.csv,
#   * extracts the ranked top-K from the coordinator log,
#   * checks the result is non-empty, descending by value, has a positive
#     top-1 value, and matches the cardinality bound for the query.
#
# Exercises all 6 student TODOs:
#   * broadcast runs hit TODOs 1 (assign_log_partitions), 2 (assign_join_shards
#     is unused but called), 3 (merge_global_topk), 6 (broadcast_join_pass).
#   * shuffle runs additionally hit TODOs 4 (partition_phase) and 5
#     (join_and_aggregate_shard). With any TODO unimplemented in its path,
#     the script fails on the empty-output guard.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
METADATA="${METADATA:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/taxi_zone_lookup.csv}"
# Right-side filelists for Q3/Q4 (corridor-day queries). Override via env
# vars when running locally; defaults assume the standard hosting URL or
# /mnt/taxi/{green,yellow}_csv on CloudLab.
GREEN_FILELIST="${GREEN_FILELIST:-}"
YELLOW_FILELIST="${YELLOW_FILELIST:-}"
BASE_PORT="${BASE_PORT:-8500}"
SHARDS="${SHARDS:-8}"
TOP_K=25

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi
case "$METADATA" in
    file://*|http://*|https://*) ;;  # URL — coordinator/workers fetch directly
    *) if [[ ! -f "$METADATA" ]]; then
           echo "Error: metadata file not found at $METADATA" >&2
           exit 1
       fi ;;
esac

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

# Extract "<agg_key>|<value>" lines from a coordinator log.
extract_ranked() {
    # The coordinator prints "<rank>. <agg_key>  —  <value>[ ($X.YY)]"
    # `|| true` so an empty coord log (TODOs unimplemented → coord exits 1
    # before printing the ranked block) doesn't trip `set -e + pipefail`.
    { grep -E "^[0-9]+\." "$1" || true; } \
        | sed -E 's/^[0-9]+\. (.*)  —  ([0-9]+).*/\1|\2/'
}

run_query() {
    local query=$1
    local outdir=$2
    local port=$3
    local upper_bound=$4   # max plausible row count in the answer (cardinality)
    local right=$5         # right-side path: zone CSV (Q1/Q2) or right filelist (Q3/Q4)
    local strategy=$6      # broadcast | shuffle
    mkdir -p "$outdir"
    local sd1="$outdir/sh1" sd2="$outdir/sh2"
    mkdir -p "$sd1" "$sd2"
    local pp1=$((port + 1000)) pp2=$((port + 1001))

    echo ">>> Query: $query ($strategy)"
    "$COORDINATOR" --port "$port" --workers 2 --shards "$SHARDS" --top-k "$TOP_K" \
        --query "$query" --filelist "$FILELIST" --right "$right" \
        --join-strategy "$strategy" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    "$WORKER" --host localhost --port "$port" --id worker-1 \
        --shuffle-mode peer --shuffle-dir "$sd1" \
        --peer-host localhost --peer-port "$pp1" \
        --join-strategy "$strategy" \
        > "$outdir/w1.log" 2>&1 &
    "$WORKER" --host localhost --port "$port" --id worker-2 \
        --shuffle-mode peer --shuffle-dir "$sd2" \
        --peer-host localhost --peer-port "$pp2" \
        --join-strategy "$strategy" \
        > "$outdir/w2.log" 2>&1 &

    if ! wait "$coord"; then
        echo "FAIL [$query]: coordinator exited non-zero"
        cat "$outdir/coord.log"
        exit 1
    fi

    extract_ranked "$outdir/coord.log" > "$outdir/ranked.txt"
    local lines
    lines=$(wc -l < "$outdir/ranked.txt")
    if (( lines == 0 )); then
        echo "FAIL [$query]: no ranked output (TODO unimplemented?)"
        cat "$outdir/coord.log"
        exit 1
    fi
    if (( lines > upper_bound )); then
        echo "FAIL [$query]: got $lines rows, but query has at most $upper_bound distinct values"
        cat "$outdir/ranked.txt"
        exit 1
    fi

    # Descending by value.
    local prev=""
    local rank=0
    while IFS='|' read -r key val; do
        rank=$((rank + 1))
        if [[ -n "$prev" ]] && (( val > prev )); then
            echo "FAIL [$query]: rank $rank value $val > previous $prev"
            cat "$outdir/ranked.txt"
            exit 1
        fi
        prev=$val
    done < "$outdir/ranked.txt"

    local top1
    top1=$(head -1 "$outdir/ranked.txt")
    local top1_val=${top1##*|}
    if (( top1_val <= 0 )); then
        echo "FAIL [$query]: top-1 value is $top1_val"
        exit 1
    fi
    echo "    PASS [$query]: $lines rows, top-1 = $top1"
}

# Cardinality upper bounds (per-query). Q1/Q2 join HVFHS against the
# 265-row Taxi Zone Lookup; Q3/Q4 join HVFHS against the green/yellow
# corridor-day aggregates so the cardinality is "however many distinct
# (PU,DO,day) buckets exist in the input slice" — bounded by TOP_K.
# Run each query under BOTH strategies. Each call uses a unique port range
# so workers don't collide.
port=$BASE_PORT
for strategy in broadcast shuffle; do
    run_query top_pu_borough_trips "$TMPDIR/q1_$strategy" "$port"   8 "$METADATA" "$strategy"; port=$((port + 4))
    run_query top_do_zone_fare     "$TMPDIR/q2_$strategy" "$port" 280 "$METADATA" "$strategy"; port=$((port + 4))

    if [[ -n "$GREEN_FILELIST" ]]; then
        run_query top_corridor_days_vs_green  "$TMPDIR/q3_$strategy" "$port" "$TOP_K" "$GREEN_FILELIST" "$strategy"
        port=$((port + 4))
    else
        echo "    SKIP [top_corridor_days_vs_green/$strategy]: GREEN_FILELIST env var not set"
    fi
    if [[ -n "$YELLOW_FILELIST" ]]; then
        run_query top_corridor_days_vs_yellow "$TMPDIR/q4_$strategy" "$port" "$TOP_K" "$YELLOW_FILELIST" "$strategy"
        port=$((port + 4))
    else
        echo "    SKIP [top_corridor_days_vs_yellow/$strategy]: YELLOW_FILELIST env var not set"
    fi
done

echo ""
echo "Join-correctness test passed."
