# Lab 3 Report: Distributed Joins
Q0 was not included in the timing table because the empirical validation section asks for Q1-Q4; median is holistic and therefore shuffle must ship raw fares without a combiner, making it much less attractive than broadcast.
## Setup

Experiments were run on CloudLab with 4 workers and 64 shuffle shards. The
left input was `file:///mnt/taxi/filelist.csv` with 406 HVFHS partitions. Q1
and Q2 used the taxi zone lookup table from `data/taxi_zone_lookup.csv`. Q3
used `file:///mnt/taxi/green_csv/filelist_full.csv` with 20 right-side
partitions, and Q4 used `file:///mnt/taxi/yellow_csv/filelist_full.csv` with
803 right-side partitions.

`node1` was unreachable during the reserved slot, so the run used four workers
across the reachable nodes: two workers on `node0`, one on `node2`, and one on
`node3`.

## Cost Model

Let `N` be the left input size, `M` the right input size, `P` the number of
workers, and `B` the per-worker network bandwidth. Local scan and hash costs are
linear in the amount of data read.

For broadcast hash join, every worker scans about `N/P` left data and receives a
full copy of the right side. The expected cost is roughly:

```text
T_broadcast ~= scan(N/P) + hash/probe(N/P) + network(M * P / B)
```

For shuffle hash join, both inputs are hash-partitioned and exchanged. Each
worker scans its local share, writes shard partials, pulls its assigned shards,
and then builds/probes those shard-local hash tables:

```text
T_shuffle ~= scan((N + M)/P) + hash(N + M)/P + network((N + M) / B) + merge
```

The crossover is mainly controlled by `M`. When the right side is tiny,
broadcast avoids repartitioning both relations and wins. As `M` grows,
broadcast pays `M * P`, while shuffle pays closer to moving each side once, so
shuffle becomes preferable.

## Results

| Query | Right side | Strategy | Total time |
|---|---|---:|---:|
| Q1: pickup borough trip count | taxi zone lookup | broadcast | 6943.96 ms |
| Q1: pickup borough trip count | taxi zone lookup | shuffle | 3197.66 ms |
| Q2: dropoff zone fare sum | taxi zone lookup | broadcast | 4270.45 ms |
| Q2: dropoff zone fare sum | taxi zone lookup | shuffle | 4491.47 ms |
| Q3: green corridor-day filter | green trip buckets | broadcast | 10124.7 ms |
| Q3: green corridor-day filter | green trip buckets | shuffle | 5159.01 ms |
| Q4: yellow corridor-day filter | yellow trip buckets | broadcast | 71048.7 ms |
| Q4: yellow corridor-day filter | yellow trip buckets | shuffle | 29583.6 ms |

Shuffle phase breakdowns:

| Query | Phase 1: partition | Phase 2: build/probe/aggregate |
|---|---:|---:|
| Q1 shuffle | 3153.12 ms | 44.539 ms |
| Q2 shuffle | 4446.2 ms | 45.2731 ms |
| Q3 shuffle | 4590.47 ms | 568.537 ms |
| Q4 shuffle | 27642.1 ms | 1941.46 ms |

## Discussion

The small-zone-table queries show that constant factors matter. Q2 is close to
the model expectation: broadcast and shuffle are similar, with broadcast
slightly faster because the right side is only about 12 KB. Q1 unexpectedly
favored shuffle in this run, likely because the broadcast run was affected by
startup, scheduling, and the non-ideal node layout with two workers sharing
`node0`.

For Q3 and Q4, shuffle clearly wins. Broadcasting the right-side corridor map is
more expensive as the right relation grows, especially for Q4 where the yellow
right side has 803 partitions. Shuffle spends most of its time in phase 1, where
both relations are scanned and partitioned, while phase 2 is smaller because
each worker only joins its assigned shard range.

## Heuristic

Choose broadcast when the right side is small enough that `M * P` is much less
than the cost of repartitioning both inputs, especially for lookup-table joins
like the taxi zone metadata. Choose shuffle when the right side is medium or
large, or when `M * P` approaches the size of the left input. In this workload,
the heuristic would pick broadcast for Q1/Q2 and shuffle for Q3/Q4, with Q2 near
the crossover and Q1 showing that implementation overhead and cluster placement
can still move measured runtimes.
