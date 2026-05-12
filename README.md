# Lab 3: Distributed Hash Join

> **The lab's central question.** Given a join query and a cluster
> shape, do you **broadcast the small side** or **shuffle both sides**?

You will implement both algorithms, **shuffle hash join**
(`--join-strategy shuffle`) and **broadcast hash join**
(`--join-strategy broadcast`), on top of the same coordinator/worker
skeleton you used in Lab 2. 

Then you'll measure them, derive a cost
model, and write a heuristic that picks between them.

The 4 query variants below give you a parameter space to validate
your heuristic against.

## The 5 queries

The queries span a deliberate **size gradient** on the join's right side: from a 16 KB reference table, through a medium-size trip table up to a multi-GB trip table.

Left side is the usual HVFHS trip logs, where you can also vary the size: `filelist_tiny.csv` (4 partitions, ~40 MB), `filelist.csv` (~406 partitions, ~4 GB), `filelist_large.csv` (~1500, ~15 GB), `filelist_full.csv` (~4294, ~40 GB).

| # | Query                                | Right-side relation           | Right size (full) | Right-side columns |
|---|--------------------------------------|-------------------------------|------------------:|--------------------|
| 0 | Top PU boroughs by *median* HVFHS pickup fare¹ | `taxi_zone_lookup.csv` (265 rows) | ~16 KB | `LocationID, Borough, Zone, service_zone` |
| 1 | Top PU boroughs by HVFHS pickup count | `taxi_zone_lookup.csv` (265 rows)        | ~16 KB  | `LocationID, Borough, Zone, service_zone` |
| 2 | Top DO zones by HVFHS dropoff fare    | `taxi_zone_lookup.csv` (265 rows)        | ~16 KB  | `LocationID, Borough, Zone, service_zone` |
| 3 | Top `(PU, DO, MM-DD)` buckets by HVFHS trip count, **filtered to buckets where green cabs also operated** | `green_csv/` (20 partitions, 6 yrs)      | ~200 MB | `pickup_datetime, PULocationID, DOLocationID` (fare/distance present but unused) |
| 4 | Top `(PU, DO, MM-DD)` buckets by HVFHS trip count, **filtered to buckets where yellow cabs also operated** | `yellow_csv/` (803 partitions, 6 yrs)    | ~7.9 GB | `pickup_datetime, PULocationID, DOLocationID` (fare/distance present but unused) |

¹ Q0 (`--query top_pu_borough_by_median_fare`) is provided fully implemented — you don't write code for it. Run it under both strategies on `filelist_large.csv` and explain the result in your writeup (median is holistic — no combiner — so shuffle ships raw fares). Use `filelist_large` only; the no-combiner shuffle aborts past 30 M entries/worker.

Q1, Q2 join on `LocationID` (the right side is a 265-row reference
table). Q3, Q4 are big-on-medium / big-on-big joins on the composite
key `(PULocationID, DOLocationID, MM-DD)` — **MM-DD is *month-day
only, year dropped*** (`pickup_datetime` substring at offsets 5..10).
A trip on 2024-01-04 and a trip on 2026-01-04 fall into the same
bucket. This way any HVFHS slice joins with any right-side slice on
calendar day-of-year.

The join is an **inner join**: the right side defines which
`(PU, DO, MM-DD)` buckets count, and the output value is the HVFHS
trip count per bucket. The right-side row count itself doesn't go
into the output — only its *presence* gates the bucket, but optionally, you can include it.

> **Optional extension.** If you also want to emit the right-side count
> alongside the HVFHS count (so the output is e.g. `JFK→Outside @ 01-04:
> hvfhs=2975, yellow=47`), you'll need to widen `JoinResultMsg::top_k`
> in `common/protocol.h` to carry two values per bucket instead of one,
> and update `serialize` / `deserialize` accordingly. 

For Q4 you can also scale the right
side via `yellow_csv/filelist_{small,medium,large}.csv`
(70 / 300 / 803 partitions ≈ 700 MB / 3 GB / 7.9 GB)
to *see* the crossover move as you grow the data. 

## What's new vs. Lab 2

Lab 3 has **two relations** participating in the join, each with its
own size profile, and the algorithm choice depends on those sizes:

- **Q1, Q2** — right side is the 265-row Taxi Zone Lookup. Join key
  is `LocationID`; agg key is `Borough` / `Zone`. Shuffle key ≠ agg
  key, so the coordinator re-aggregates after the shuffle.
- **Q3, Q4** — right side is the partitioned trip log of yellow or
  green cabs. Join key is the composite `(PULocationID, DOLocationID,
  MM-DD)`. Shuffle key = agg key — no re-aggregation needed at
  the coordinator, the per-shard top-K already covers a disjoint slice.


## Algorithm

**Shuffle hash join** — both sides are hash-partitioned on the join key.

1. *Partition*: each worker hashes its assigned left-side rows by the
   join key into per-shard maps and writes them to its **local**
   `left/` directory. Right side goes to `right/` the same way (for
   Q3/Q4; Q1/Q2 ship sentinel routing markers since every worker
   already has the 265-row ZoneTable in memory).
2. *Exchange*: each worker is assigned a subset of shards. For each
   of its shards, it pulls the partials written by **every other
   worker** for that shard via TCP from each peer's exchange server
   (shared-nothing). After exchange the worker holds all `(left,
   right)` partials for its shards.
3. *Build + probe*: per shard, merge the gathered left partials,
   build a hash table on the gathered right partials, probe, aggregate
   by the agg key, take per-shard top-K.
4. *Merge*: coordinator re-aggregates per agg key across shards
   (Q1/Q2) or just sorts (Q3/Q4 — agg key equals shuffle key), then
   global top-K.

**Broadcast hash join** — two steps:

1. *Broadcast*: one ships the full right-side table over TCP to every worker via the
   `BROADCAST_TABLE` message.
2. *Map-side join*: each worker streams its left-side slice, probes
   against the in-memory right table, and accumulates a per-worker
   agg map.

The shuffle key is `LocationID` for Q1/Q2 and `"PU,DO,MM-DD"` for Q3/Q4
(year dropped so any HVFHS slice joins with any right-side slice on
calendar day-of-year).

## What you implement

| # | Where | What |
|---|-------|------|
| 1 | `coordinator.cpp::assign_log_partitions` | Split left-side URLs across workers |
| 2 | `coordinator.cpp::assign_join_shards` | Split shard IDs `[0, R)` across workers |
| 3 | `coordinator.cpp::merge_global_topk` | Sum per agg key across worker / shard partials, then take global top-K |
| 4 | `worker.cpp::partition_phase` | Shuffle pipeline phase 1 — read left, hash-partition by join key, write per-shard maps. If shuffle, also partition the right side. |
| 5 | `worker.cpp::join_and_aggregate_shard` | Shuffle pipeline phase 2 — BUILD right-side hash table for this shard, PROBE with merged left-side counts, aggregate by agg key, top-K. |
| 6 | `worker.cpp::broadcast_join_pass` | Broadcast pipeline — single pass over this worker's left slice, probe in-memory right, accumulate per-worker agg map. |

## Data

**Left side (HVFHS trip logs)** — same dataset as Labs 1–2.

- CloudLab `/mnt/taxi/`: `filelist_tiny.csv` (4 part), `filelist.csv` (406),
  `filelist_large.csv` (1500), `filelist_full.csv` (4294).

**Right side** — depends on the query:

| Query | Right relation | Source |
|---|---|---|
| Q1, Q2 | `taxi_zone_lookup.csv` (265 rows, 16 KB) | repo `data/`, also baked into `/mnt/taxi/` on CloudLab |
| Q3 | `green_csv/` (20 partitions, 200 MB) | `/mnt/taxi/green_csv/filelist_full.csv` |
| Q4 | `yellow_csv/` (803 partitions, 7.9 GB) | `/mnt/taxi/yellow_csv/filelist_full.csv` |

Pass `--right <path-or-url>` to the coordinator. The yellow/green right
sides also have `filelist_{tiny,small,medium,large,full}.csv` for the
size-gradient experiments. The instructor prepared the yellow/green
CSV partitions from raw NYC TLC parquet (you don't need to redo that).

## Building & Running

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

Deps: `build-essential cmake libcurl4-openssl-dev`.

### Q1, broadcast, 2 workers (peer mode)

```bash
ZONES=data/taxi_zone_lookup.csv      # or https://db.in.tum.de/teaching/ss26/cbdp-lab/data/taxi_zone_lookup.csv
HVFHS=https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv

./build/coordinator --port 8080 --workers 2 --shards 8 --top-k 25 \
    --query top_pu_borough_trips --join-strategy broadcast \
    --filelist "$HVFHS" --right "$ZONES" &

./build/worker --host localhost --port 8080 --id worker-1 \
    --shuffle-mode peer --shuffle-dir /tmp/shuffle-1 \
    --peer-host localhost --peer-port 9091 \
    --join-strategy broadcast &

./build/worker --host localhost --port 8080 --id worker-2 \
    --shuffle-mode peer --shuffle-dir /tmp/shuffle-2 \
    --peer-host localhost --peer-port 9092 \
    --join-strategy broadcast
```

The right-side table is held by the coordinator and broadcast to
each worker over TCP — `--right` is a coordinator-only flag. The
workers still take `--peer-host` / `--peer-port` in broadcast mode
because the same worker binary runs both strategies; the peer
exchange server is brought up unconditionally even though
broadcast doesn't shuffle. The two ports must still be unique per
worker on the same host.

For Q3/Q4 swap `--query` and the coordinator's `--right` (a
*filelist URL*, not a single file). For shuffle swap
`--join-strategy shuffle` on every
process. The deliverables ask for `--shuffle-mode peer` (shared
nothing); `--shuffle-mode local` is supported for compatibility with
the Lab 2 storage abstraction but not what we measure.

## Tests

```bash
ctest --test-dir build --output-on-failure   # unit tests
./tests/test_join_correctness.sh             # all 4 queries pass
./tests/test_shard_consistency.sh            # output stable across (R, W) configs
./tests/test_broadcast_vs_shuffle.sh         # broadcast vs shuffle agree
```

## Deliverables

1. **Implementation.** All 6 TODOs filled. Both join strategies
   (`broadcast`, `shuffle`) produce identical top-K on all 4 queries.
   Use `--shuffle-mode peer` (shared nothing). CI green.

2. **Cost model.** Derive expected runtime for each strategy in terms
   of *N* (left size), *M* (right size), *P* (workers), *B* (per-worker
   network bandwidth). Two formulas; identify the crossover.

3. **Empirical validation.** Run both strategies on each of the 4
   queries (4 workers, R=64). Report 8 wall times; plot the per-phase
   breakdown for at least two. Discuss where measurement diverges from
   the model.

4. **Heuristic rule.** A one-paragraph rule taking (*N*, *M*, *P*, *B*)
   to *broadcast* or *shuffle*. Apply to each query and check.

5. **Report (1–2 pages).** Cost model + heuristic + findings.

## Submission

Individual assignment. Fork this repository to your personal GitLab
namespace and submit:

- **Code**: all 6 TODOs filled, CI green.
- **Report**: `report.md` / `.txt` / `.pdf` at the repo root.
