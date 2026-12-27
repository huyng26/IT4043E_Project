# Speed layer: finding and fixing the write bottleneck, 21 December 2026

Single-node K3s (`Standard_D4s_v4`, one Spark executor with one core, HDFS replication 1,
128 GiB Standard SSD data disk). Times are UTC. Base commit `48e7575` plus uncommitted
changes. The trace that located the slow stage is in
[speed-live-2026-12-21](speed-live-2026-12-21.md).

## In plain words

New readings waited in a queue because the speed job ("fast lane") saved its bookkeeping
one item at a time and waited for the disk after each save. We grouped those saves, which
made full batches about 4–5 times faster. We then let the batch layer handle the old queue,
so the speed layer could return to new data. The queue went from about 832,000 to 0. Large
weather rounds are still slower than they arrive.

## Problem

On 18 December the speed job fell behind (rates from archive manifests and checkpoint
offsets):

| Window | Arriving | Processed |
| --- | ---: | ---: |
| 11:14–15:18 | about 26 records/s | about 14 records/s |
| Last four full batches (from 13:50) | about 30 records/s | about 8 records/s |

Full batches of about 10,000 records took 15–29 minutes against a 30-second trigger.

## Cause

1. A PM2.5 hour can change the warnings of the next 24 hours, so one record can affect 25
   keys. Each key was registered and later cleared by its own write: up to
   25 + 1 fact + 25 = **51 separate writes**, each waiting for the MongoDB journal.
2. During the 21 December catch-up the data disk ran at its limit: 550–610 writes/s, up to
   100% busy, almost all from MongoDB. Slow writes in its log typically waited about 0.5 s.
3. Batch 337 spent 852 of 919 s in the ingest stage that contains these writes.

Spark computation and Kafka were not the limit.

## Approaches

| Approach | Decision |
| --- | --- |
| Group the writes of one record | **Chosen.** Same order, so the same crash guarantees |
| Faster disk | Not chosen: costs more and keeps 51 waits per record |
| Replace MongoDB with ClickHouse | Considered, **not tested**: it favours large appends, while this step makes small conditional updates; the serving code would need rewriting |
| Let the speed job replay the whole queue | Not chosen: about 6 hours at the improved speed |
| Clear Kafka or start at the newest offset | Rejected: a later correction would be recomputed from incomplete facts |

## Solution

**Grouped writes.** `register_changes` and `mark_all_applied` (`database/serving.py`) send
one bulk write each: register all keys, store the fact, clear all keys. 51 waits become 3.

**Backlog skip.** `streaming.speed_skip` moves the speed frontier to the cutoff of an active
batch generation. It bulk-loads the skipped facts and registers their keys, so later
corrections still see complete input. It refuses to run without a covering generation.
Procedure: [streaming](../streaming.md#skipping-a-backlog).

## Results

Write sequence for one record with 25 keys, 15 repetitions on a disposable MongoDB 8.0.40:
median **126.1 ms before, 15.7 ms after**.

| Full batches on the cluster | Batches | Records/s | Seconds per batch |
| --- | ---: | ---: | ---: |
| Old code, 18 December | 4 | 7.6 | 920–1,736 |
| Grouped writes, same queue | 3 (338–340) | **34.9** | 259–304 |
| Grouped writes, after the skip | 7 (0–6) | 47.6 | 109–253 |

| Stage | Batch 337 (old) | Batches 338 and 339 (new) |
| --- | ---: | ---: |
| Ingest (changed) | 851.6 s | 185.6 s, 241.6 s |
| Recompute (not changed) | 63.6 s | 64.3 s, 59.0 s |

| Backlog step | Result |
| --- | --- |
| Batch rebuild `live-20261221-a` | 1,811,987 records in 18 min; 518,632 PM2.5 hours, 160,392 weather rows |
| Skip | 758,883 of 758,883 expected records loaded in 12 min |
| Catch-up | 66,095 records in 7 batches, 0 failed keys, 0 dirty keys, lag 0 at 09:28:53 |

### Live operation: weather is still too slow

A weather round started at 09:36, right after the catch-up:

| Batch | Records | Seconds | Records/s | Mean delay |
| --- | ---: | ---: | ---: | ---: |
| 7 | 384 | 17.5 | 22.0 | 23 s |
| 8 | 1,039 | 44.5 | 23.4 | 56 s |
| 9 | 1,324 | 67.5 | 19.6 | 82 s |
| 10 | 2,316 | 93.8 | 24.7 | 116 s |

Nothing failed, but only batch 7 met the 30-second target. About 29 records/s arrived against
about 22 processed, so lag grew from 0 to 4,601 during the burst. The fix groups the keys of
one record, and a weather record has only one key, so weather gains almost nothing from it.

The round was cut short at 09:54, when the collector was limited to 50 places. By then its
delay had passed 6 minutes. The queue (52,032 weather records in batches 7–17) emptied at
10:09:21 and the mean delay peaked at 14.5 minutes.

### Following 50 places

`openaq.station_ids` now lists 50 stations (49 weather points) instead of 894 stations (878
points). After the queue was empty, one round was triggered at 10:10 with every weather,
sensor and WAQI job due at the same moment, which is harsher than the normal schedule:

| Batch | Records | Weather | PM2.5 | Seconds | Mean delay | Maximum delay |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 18 | 1,075 | 700 | 375 | 70.8 | 82 s | 96 s |
| 19 | 4,726 | 4,004 | 721 | 128.7 | 154 s | 199 s |

The round brought 5,801 records (96 weather hours per point) and was fully served about 4
minutes after it was requested: 0 failed keys, 0 dirty keys, lag 0. The 30-second batch
target is still missed during a round. The next option is to group writes across records,
which needs its own crash tests.

### Where every record went

| Kafka records up to the end of catch-up | Records | Share |
| --- | ---: | ---: |
| Processed record by record by the speed job | 1,056,279 | 57% |
| Skipped by the speed job | 794,848 | 43% |
| Total | 1,851,127 | 100% |

The skipped part is 549,843 PM2.5 readings, 209,040 weather rows and 35,965 latest-value
snapshots. The batch rebuild read all of them. The PM2.5 and weather rows were also
bulk-loaded as speed facts. Snapshots feed no hourly product, so they remain only in the
archive (and in Kafka until its seven-day retention ends).

For station `openaq:4946812` the API returned one series of 76 batch hours and 27 speed
hours, all `ready`.

## Limits of this evidence

- The disk was busier with other work in some old measurements. The unchanged recompute stage
  took the same time, which suggests the gain comes mainly from the code, but this was not a
  controlled A/B run.
- Batches 0–6 contain many cheap catalog records and no weather. Use 34.9 records/s, not
  47.6, for the comparison with the old code.
- A complete round for about 1,000 places was never timed from start to finish. It would be
  about 84,000 weather records (878 points × 96 hours).
- The 50-place result is one triggered round, not a long run on the normal schedule.
- Skipped records are missing from the source projections `measurements`,
  `weather_vintages` and `source_latest`.
- Not measured: recovery after a crash on the cluster, and speed/batch agreement on the same
  cluster input. Both are covered by automated tests only.

## Checks

721 tests ran without Spark services (77 skipped). The speed-job and skip tests passed in the
Spark 3.5.8 test image with the final code. The skip tests compare later speed products with
a full run on synthetic input.
