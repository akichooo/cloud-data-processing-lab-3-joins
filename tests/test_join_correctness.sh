#!/bin/bash
# End-to-end correctness across the 4 query variants. For each query:
#   * runs coordinator + 2 local-mode workers against filelist_test.csv,
#   * extracts the ranked top-K from the coordinator log,
#   * checks the result is non-empty, descending by value, has a positive
#     top-1 value, and matches the cardinality bound for the query (e.g.
#     borough queries return at most 7 rows).
#
# This test exercises all 6 student TODOs: assign_log_partitions,
# assign_join_shards, merge_global_topk on the coordinator side, plus the
# load_zone_table / partition_phase / join_and_aggregate_shard chain on the
# worker side. With any TODO unimplemented the script fails on the empty-
# output guard.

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
    grep -E "^[0-9]+\." "$1" \
        | sed -E 's/^[0-9]+\. (.*)  —  ([0-9]+).*/\1|\2/'
}

run_query() {
    local query=$1
    local outdir=$2
    local port=$3
    local upper_bound=$4   # max plausible row count in the answer (cardinality)
    local right=$5         # right-side path: zone CSV (Q1/Q2) or right filelist (Q3/Q4)
    mkdir -p "$outdir"
    local shuffle="$outdir/shuffle"
    mkdir -p "$shuffle"

    echo ">>> Query: $query"
    "$COORDINATOR" --port "$port" --workers 2 --shards "$SHARDS" --top-k "$TOP_K" \
        --query "$query" --filelist "$FILELIST" --right "$right" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    "$WORKER" --host localhost --port "$port" --id worker-1 \
        --shuffle-mode local --shuffle-dir "$shuffle" \
        --join-strategy broadcast \
        > "$outdir/w1.log" 2>&1 &
    "$WORKER" --host localhost --port "$port" --id worker-2 \
        --shuffle-mode local --shuffle-dir "$shuffle" \
        --join-strategy broadcast \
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
run_query top_pu_borough_trips    "$TMPDIR/q1"    $((BASE_PORT + 0))   8 "$METADATA"
run_query top_do_zone_fare        "$TMPDIR/q2"    $((BASE_PORT + 1)) 280 "$METADATA"
run_query top_service_zone_night  "$TMPDIR/qsn"   $((BASE_PORT + 2))   6 "$METADATA"
run_query top_borough_pairs       "$TMPDIR/qbp"   $((BASE_PORT + 3))  60 "$METADATA"

# Q3/Q4 require a right-side filelist URL. Skip if the env var isn't set
# (e.g., during a CI smoke run that doesn't have green/yellow CSV staged).
if [[ -n "$GREEN_FILELIST" ]]; then
    run_query top_corridor_days_vs_green   "$TMPDIR/q3" $((BASE_PORT + 4)) "$TOP_K" "$GREEN_FILELIST"
else
    echo "    SKIP [top_corridor_days_vs_green]: GREEN_FILELIST env var not set"
fi
if [[ -n "$YELLOW_FILELIST" ]]; then
    run_query top_corridor_days_vs_yellow  "$TMPDIR/q4" $((BASE_PORT + 5)) "$TOP_K" "$YELLOW_FILELIST"
else
    echo "    SKIP [top_corridor_days_vs_yellow]: YELLOW_FILELIST env var not set"
fi

echo ""
echo "Join-correctness test passed."
