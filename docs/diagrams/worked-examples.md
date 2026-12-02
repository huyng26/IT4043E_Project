# Worked examples

These small examples explain target semantics independently of infrastructure.
Synthetic examples are not source measurements. Existing local behavior is noted
where relevant; product/API flows require later phases.

## 1. Duplicate delivery and revision

A sensor reports PM2.5 for 09:00–10:00 UTC with value 40 µg/m³. Its event identity
uses source/station/sensor/pollutant/period. Repeating the same envelope does not
create another observation.

A later source correction changes 40 to 50. The event identity stays the same,
the content revision changes, and the newer collection order wins. Hourly means
use 50 once. Receipts can show multiple transports while logical count remains one.

This identity/revision behavior exists in the local reference and source
projections; distributed hourly products are P4 work.

## 2. Representation repair

The normal candidate contains numeric value 40 µg/m³. A noisy copy uses a supported
representation such as a strict numeric string or a coherent 0.04 mg/m³ envelope.
The processor records received input and a conversion/parse action; the canonical
value remains 40.

The injector specifies whether the mutation is representation-only or changes
semantic envelope fields and hashes. It never asks the processor to accept stale
integrity claims. The private evaluator compares with the original expected value;
the processor never reads that answer.

## 3. Null correction after a batch publication

Suppose sensor A=40 and sensor B=60 for one station/hour. With both usable, mean=50,
coverage=2/2. Batch generation G1 contains that result.

After G1's cutoff, sensor A receives an identifiable null correction. The key
becomes dirty; a complete recomputation selects A=null and B=60, giving mean=60 and
coverage=1/2. Until recomputation completes, serving reports recomputing/stale status.
It must not show G1 as current merely because a speed row is temporarily absent.

If B also becomes null, the result is null with coverage=0/2, not zero concentration
and not the old mean. The next validated batch incorporates these corrections.

## 4. Malformed input versus unusable observation

Invalid UTF-8 or broken JSON is archived and quarantined without a trusted event
identity. It cannot invalidate an existing observation.

A structurally valid, correctly identified PM2.5 value of −5 is accepted with an
unusable flag. If it is the winning correction, it removes the prior contribution.
These are different failure classes and different dashboard counts.

## 5. Partial weather validity

A weather vintage contains temperature 30 °C, humidity 140%, and wind speed 18 km/h.
Target rules keep temperature usable, flag humidity unusable, and convert wind to
5 m/s with lineage. They do not discard the entire row or clamp humidity to 100%.

If the row's location/time identity is malformed, quarantine the whole candidate
because variables cannot be placed reliably. Weather quality is target P2 work.

## 6. Weather availability

At forecast origin 10:00, weather valid for 11:00 has two vintages:

| Vintage | Available at | Eligible at origin 10:00? |
| --- | --- | --- |
| A | 09:30 | Yes |
| B | 10:30 | No |

Even if B is more accurate, using it in the 10:00 feature row leaks future
information. Historical weather fetched today also cannot be assumed available
at an origin last month.

## 7. Missing intervals

A catalog expects two active hourly sensors over three hours: six sensor-hours.
A noisy replay omits both sensors in the middle hour. Four usable expected
sensor-hours remain, so coverage is 4/6 and the middle hour stays missing.

If expected cadence/activity is unknown, the result is unknown coverage, not
4/4=100% based only on what arrived.

## 8. Archive cutoff and publication failure

A simplified topic has cutoffs partition 0→100 and partition 1→80. The batch reads
only committed records through those inclusive offsets. Speed has applied a new
correction at partition 1 offset 81, so its affected key cannot use this batch as
current.

A crash after writing half of generation G2 leaves G1 active. Restart can rebuild
or finish G2 idempotently, validate it and CAS the pointer. G2's partial rows are
never visible through the active pointer.

## 9. Existing local reference

From the repository root:

```sh
python3 -m streaming.replay data/sample_measurements.jsonl
```

The fixture demonstrates parsing, duplicate/revision handling and local PM2.5
hourly means. It does not exercise weather quality, HDFS, Kubernetes or batch
publication. Use its output/tests as a regression reference, not a distributed
performance claim.
