# Live pipeline check, 21 December 2026

Read-only inspection of the single-node `urban-air` K3s namespace. Times are UTC.
One historical PM2.5 result matched end to end through the speed path. Live
processing was paused and batch reconciliation was unverified.

## Trace a single observation

For Hanoi station `openaq:4946812`, hour 12:00–13:00 on 18 December, the
collector outbox recorded 14.84 µg/m³ and a Kafka acknowledgement at 13:33:37
for `air_quality_raw`, partition 2, offset 132478. The serving database had
one measurement for this station and period with the same Kafka coordinates
and normalized value. The event ID was
`662fc8ff1be77740881323a02a4a5f8f07155f7af06524f2dc7ab7baa3089abf`.

With the API service forwarded to localhost port 8000, repeat the read with

```sh
curl -fsS 'http://localhost:8000/api/v1/stations/openaq:4946812/history?scope=live&start=2026-12-18T12:00:00Z&end=2026-12-18T13:00:00Z'
```

At 07:25 the API returned `demo=false`, `ready`, `usable=true`, one observation,
14.84 µg/m³ and `execution=speed`. Coverage was unknown (`catalog_not_provided`).
A later revision or batch rebuild can legitimately change the response.

## Locate the delay

At 07:24:52 Kafka end offsets summed to 1,382,109 over 12 partitions.
The pipeline exporter reported 1,376,517 archived and 960,203 committed by
speed, in next-offset units. All partitions started at offset zero.
The speed gap of 421,906 comprised 207,611 weather, 159,123 raw air quality,
27,723 latest snapshots and 27,449 catalog offsets. The collector outbox is a
separate queue upstream of Kafka. The speed deployment had zero replicas.

MongoDB `speed_batches` and Spark History application
`spark-d5f5b59e67004a4eba20ac059503991b` show 9,994 inputs in 919.34 seconds
for batch 337. Jobs map to the actions in [process_batch](../../streaming/speed.py#L210).

| Spark job | Action | Wall seconds |
| --- | --- | ---: |
| 872 | Read and summarize offsets | 2.42 |
| 873 | Ingest partitions, project source data, decide and write facts | 851.58 |
| 874 | Recompute and publish affected keys | 63.58 |
| 875 | Count affected keys | 1.22 |

Batch 337 published 9,564 keys with zero failed or pending and zero dirty
backlog. It finished 18 December at 15:18:28. Across the last ten completed
batches, 44,653 inputs divided by total processing time gave 7.31 rows/s.
Kafka advanced by 6,175 offsets in 68.3 seconds during the 21 December
inspection. This short burst is not a sustained arrival rate.

HDFS had a commit for 337 and a planned range of 9,993 offsets for 338.
Spark History showed two attempts at 338 without a commit. The live database
had 7,694 dirty keys at inspection. A stopped application can appear running
in History when the event log is incomplete.

## Acceptance checks for a resumed run

1. Retain the existing v2 checkpoint. Check Kafka retention still covers every
   partition and run one driver. Confirm commit 338 and subsequent commits in
   HDFS match the corresponding MongoDB batch IDs. Track pending, failed and
   dirty keys until resolved. A running pod alone cannot establish progress.
2. Record lag on every partition over several commits with
   [the monitoring tools](../deployment.md#session-checklist-and-evidence).
   Show whether the backlog shrinks under normal arrivals. Report backfill
   separately. Track event time, Kafka publication and API visibility separately.
3. Repeat the trace with a newly published event, then compare against a batch
   rebuild covering the same offsets and rules. Compare value, usability and
   observation count. For multiple sensors compute the expected mean first.
4. In an isolated experiment replay a duplicate, restart from the checkpoint,
   and issue a valid null correction for the only usable observation. Verify
   no double counting and that the old value stays retracted after a rebuild.
5. Before optimizing, measure time in source projection, rule evaluation,
   dependency updates and fact writes separately. Job 873 includes all four.
   Run the same bounded input before and after each change and check identical
   outputs, throughput and retry behavior.
