#!/bin/bash
# Shard consistency: top-K must not depend on --shards or --workers.
# Run the same query at two different (workers, shards) configurations
# and require byte-identical output.
#
# Targets the post-shuffle re-aggregation TODO in particular: with
# different shard counts, the same Borough/Zone/category will be split
# across different shards. If merge_global_topk doesn't sum across
# shards correctly, this test catches it.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
METADATA="${METADATA:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/taxi_zone_lookup.csv}"
QUERY="${QUERY:-top_pu_borough_trips}"
BASE_PORT="${BASE_PORT:-8600}"
TOP_K=25

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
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

run_pipeline() {
    local workers=$1
    local shards=$2
    local outdir=$3
    local port=$4
    mkdir -p "$outdir"
    local shuffle="$outdir/shuffle"
    mkdir -p "$shuffle"

    # Use shuffle strategy so the shard-count variable actually matters
    # to how data flows; peer mode so we exercise the deliverable's
    # shared-nothing shuffle backend.
    "$COORDINATOR" --port "$port" --workers "$workers" \
        --shards "$shards" --top-k "$TOP_K" \
        --query "$QUERY" --filelist "$FILELIST" --right "$METADATA" \
        --join-strategy shuffle \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    for ((i=1; i<=workers; i++)); do
        local sd="$outdir/sh$i"
        mkdir -p "$sd"
        "$WORKER" --host localhost --port "$port" --id "worker-$i" \
            --shuffle-mode peer --shuffle-dir "$sd" \
            --peer-host localhost --peer-port $((port + 1000 + i)) \
            --join-strategy shuffle \
            > "$outdir/w$i.log" 2>&1 &
    done

    # Don't let `set -e` short-circuit on a non-zero coord exit — we want
    # the empty-output guard below to print the "TODO unimplemented?"
    # diagnostic instead of aborting silently.
    wait "$coord" || true
    extract_ranked "$outdir/coord.log" > "$outdir/ranked.txt"
}

echo ">>> Run A: 2 workers, 8 shards"
run_pipeline 2 8 "$TMPDIR/a" $((BASE_PORT + 0))

echo ">>> Run B: 4 workers, 32 shards"
run_pipeline 4 32 "$TMPDIR/b" $((BASE_PORT + 1))

a_lines=$(wc -l < "$TMPDIR/a/ranked.txt")
b_lines=$(wc -l < "$TMPDIR/b/ranked.txt")
if (( a_lines == 0 || b_lines == 0 )); then
    echo "FAIL: empty ranked output (a=$a_lines, b=$b_lines) — TODO unimplemented?"
    echo ""
    echo "Run A coord.log:"
    cat "$TMPDIR/a/coord.log"
    exit 1
fi

if ! diff -u "$TMPDIR/a/ranked.txt" "$TMPDIR/b/ranked.txt" > "$TMPDIR/diff.txt"; then
    echo "FAIL: top-$TOP_K differs between (2w, 8s) and (4w, 32s) runs"
    echo ""
    echo "Diff:"
    cat "$TMPDIR/diff.txt"
    echo ""
    echo "Run A coord.log:"
    cat "$TMPDIR/a/coord.log"
    echo ""
    echo "Run B coord.log:"
    cat "$TMPDIR/b/coord.log"
    exit 1
fi

echo "PASS: both runs produced the same $a_lines-entry top-K for query '$QUERY'"
echo ""
echo "Shard-consistency test passed."
