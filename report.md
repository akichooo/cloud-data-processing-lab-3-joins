# Lab 3 Report

## Setup

I ran the experiments on CloudLab with 4 workers and 64 shards. The left input
was `file:///mnt/taxi/filelist.csv`, which had 406 HVFHS partitions.

The right inputs were:

| Query | Right input |
|---|---|
| Q1 | `data/taxi_zone_lookup.csv` |
| Q2 | `data/taxi_zone_lookup.csv` |
| Q3 | `file:///mnt/taxi/green_csv/filelist_full.csv` |
| Q4 | `file:///mnt/taxi/yellow_csv/filelist_full.csv` |

`node1` was not reachable during my slot, so I used two workers on `node0`, one
worker on `node2`, and one worker on `node3`.

I did not include Q0 in the timing table because the required timing comparison
is for Q1-Q4. Q0 uses median fare, so shuffle cannot combine rows early and has
to send many raw fare values.

## Cost Model

I use:

| Symbol | Meaning |
|---|---|
| `N` | size of the left side |
| `M` | size of the right side |
| `P` | number of workers |
| `B` | network bandwidth per worker |

For broadcast join, every worker gets a full copy of the right side and scans
its part of the left side:

```text
T_broadcast ~= scan(N/P) + join(N/P) + network(M * P / B)
```

For shuffle join, both sides are partitioned by the join key. The workers then
exchange the partitions and join their assigned shards:

```text
T_shuffle ~= scan((N + M)/P) + partition((N + M)/P) + network((N + M)/B) + join
```

So broadcast should be good when `M` is small. If `M` gets large, sending the
right side to every worker becomes expensive, and shuffle should be better.

## Results

| Query | Strategy | Total time |
|---|---:|---:|
| Q1 pickup borough count | broadcast | 6943.96 ms |
| Q1 pickup borough count | shuffle | 3197.66 ms |
| Q2 dropoff zone fare | broadcast | 4270.45 ms |
| Q2 dropoff zone fare | shuffle | 4491.47 ms |
| Q3 green corridor filter | broadcast | 10124.7 ms |
| Q3 green corridor filter | shuffle | 5159.01 ms |
| Q4 yellow corridor filter | broadcast | 71048.7 ms |
| Q4 yellow corridor filter | shuffle | 29583.6 ms |

Shuffle phase times:

| Query | Phase 1 partition | Phase 2 join |
|---|---:|---:|
| Q1 shuffle | 3153.12 ms | 44.539 ms |
| Q2 shuffle | 4446.2 ms | 45.2731 ms |
| Q3 shuffle | 4590.47 ms | 568.537 ms |
| Q4 shuffle | 27642.1 ms | 1941.46 ms |

## What I Saw

For Q2 the result matches the idea from the model. The right side is tiny, so
broadcast and shuffle are close, and broadcast is a little faster.

Q1 was different: shuffle was faster than broadcast in my run. I think this is
probably because the setup was not ideal, since two workers were sharing
`node0`, and there can also be startup and scheduling noise.

For Q3 and Q4, shuffle was clearly faster. This makes sense because the right
side is much bigger than the zone table. Broadcasting it to every worker costs a
lot more, especially for Q4 with the yellow taxi data.

In the shuffle runs, most of the time was spent in phase 1. This is where the
data is read and partitioned. Phase 2 was smaller because each worker only joins
the shards assigned to it.

## Heuristic

use broadcast when the right side is very small, for example the
taxi zone lookup table in Q1 and Q2. Use shuffle when the right side is medium
or large, like the green and yellow taxi inputs in Q3 and Q4.

Using this rule, I would choose broadcast for Q1 and Q2, and shuffle for Q3 and
Q4. The measured results mostly agree, except Q1 where shuffle was faster in my
CloudLab run.
