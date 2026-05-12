#!/bin/bash
# Broadcast and shuffle join strategies must produce the same top-K.
# The wire path is different — broadcast ships the right side from the
# coordinator to every worker via BROADCAST_TABLE and skips the right-
# side partition phase; shuffle hash-partitions the right side alongside
# the left-side log data — but the answer is identical because the join
# is on the same key either way.
#
# Catches strategy bugs in partition_phase, broadcast_join_pass, and
# join_and_aggregate_shard.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
# Right-side path. For Q1/Q2 (zone-lookup queries) this is the CSV path.
# For Q3/Q4 (corridor-day queries) override to a filelist URL pointing at
# green_csv/ or yellow_csv/, e.g.
#   METADATA=file:///mnt/taxi/green_csv/filelist_full.csv \
#   QUERY=top_corridor_days_vs_green \
#       ./tests/test_broadcast_vs_shuffle.sh
METADATA="${METADATA:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/taxi_zone_lookup.csv}"
QUERY="${QUERY:-top_pu_borough_trips}"
BASE_PORT="${BASE_PORT:-8900}"
NUM_WORKERS=2
NUM_SHARDS=8
TOP_K=25

# Skip the file-existence check when METADATA is a URL (Q3/Q4 mode).
is_url=0
case "$METADATA" in
    file://*|http://*|https://*) is_url=1 ;;
esac

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi
if [[ "$is_url" == "0" && ! -f "$METADATA" ]]; then
    echo "Error: metadata file not found at $METADATA" >&2
    exit 1
fi

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

extract_ranked() {
    # `|| true` so an empty coord log (TODOs unimplemented → coord exits 1
    # before printing the ranked block) doesn't trip `set -e + pipefail`.
    # The downstream empty-output guard reports the failure cleanly.
    { grep -E "^[0-9]+\." "$1" || true; } \
        | sed -E 's/^[0-9]+\. (.*)  —  ([0-9]+).*/\1|\2/'
}

run_with_strategy() {
    local mode=$1
    local outdir=$2
    local port=$3
    mkdir -p "$outdir"
    local shuffle="$outdir/shuffle"
    mkdir -p "$shuffle"

    "$COORDINATOR" --port "$port" --workers $NUM_WORKERS \
        --shards $NUM_SHARDS --top-k $TOP_K \
        --query "$QUERY" --filelist "$FILELIST" --right "$METADATA" \
        --join-strategy "$mode" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    # Peer-mode shuffle; unique --peer-port per worker, offset from $port.
    for ((i=1; i<=NUM_WORKERS; i++)); do
        local sd="$outdir/sh$i"
        mkdir -p "$sd"
        "$WORKER" --host localhost --port "$port" --id "worker-$i" \
            --shuffle-mode peer --shuffle-dir "$sd" \
            --peer-host localhost --peer-port $((port + 1000 + i)) \
            --join-strategy "$mode" \
            > "$outdir/w$i.log" 2>&1 &
    done

    # Don't let `set -e` short-circuit on a non-zero coord exit — we want
    # the empty-output guard below to print the "TODO unimplemented?"
    # diagnostic instead of aborting silently.
    wait "$coord" || true
    extract_ranked "$outdir/coord.log" > "$outdir/ranked.txt"
}

echo ">>> Run A: --join-strategy broadcast"
run_with_strategy broadcast "$TMPDIR/bcast" $((BASE_PORT + 0))

echo ">>> Run B: --join-strategy shuffle"
run_with_strategy shuffle   "$TMPDIR/shuf"  $((BASE_PORT + 1))

bcast_lines=$(wc -l < "$TMPDIR/bcast/ranked.txt")
shuf_lines=$(wc -l  < "$TMPDIR/shuf/ranked.txt")
if (( bcast_lines == 0 || shuf_lines == 0 )); then
    echo "FAIL: empty ranked output (broadcast=$bcast_lines, shuffle=$shuf_lines)"
    echo ""
    echo "broadcast coord.log:"
    cat "$TMPDIR/bcast/coord.log"
    echo ""
    echo "shuffle coord.log:"
    cat "$TMPDIR/shuf/coord.log"
    exit 1
fi

if ! diff -u "$TMPDIR/bcast/ranked.txt" "$TMPDIR/shuf/ranked.txt" > "$TMPDIR/diff.txt"; then
    echo "FAIL: broadcast top-$TOP_K differs from shuffle top-$TOP_K"
    echo ""
    echo "Diff:"
    cat "$TMPDIR/diff.txt"
    echo ""
    echo "broadcast coord.log:"
    cat "$TMPDIR/bcast/coord.log"
    echo ""
    echo "shuffle coord.log:"
    cat "$TMPDIR/shuf/coord.log"
    exit 1
fi

echo "PASS: broadcast and shuffle metadata modes produced the same $bcast_lines-entry top-K"
echo ""
echo "Broadcast-vs-shuffle test passed."
