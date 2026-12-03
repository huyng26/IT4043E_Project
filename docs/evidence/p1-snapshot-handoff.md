# P1.3/P1.4 — frozen multisource snapshot tooling

Branch: `feat/p1-multisource-snapshot`, independently based on main
`df2565d6e13d1c5c935ee9dfde9b6a0ab0e8a478`. P0 baseline is on
`chore/p0-baseline-contracts` at `888117f`. Neither branch has been merged.

## Implemented behavior

Export an explicitly selected frozen outbox JSONL or captured-envelope rows into
`records.jsonl`, `catalog.json`, `station-weather.json` and a manifest. Preserve
exact supplied payload/key bytes and original source content/availability. Check
source identities/revisions/vintages without filling or repairing them. Retain
null/flagged corrections, collapse identical durable records, reject conflicting
ones, fail on input overflow and refuse existing destinations.

Import verifies byte hashes, manifest ID, an optional trusted content ID, strict
schemas, canonical ordering/indices, both domains, source hashes, catalog/mapping
completeness and manifest counts. Unknown cadence stays unknown; retrospective
weather and unknown issue time remain explicit. No clock, API request, database
write or Kafka publication is part of export/import.

Commits for review:

| Commit | Change |
| --- | --- |
| `ffc1f22` | Snapshot-v1 contract before its consumers |
| `805da48` | Pure weather source validator shared with live processing |
| `e9c72b4` | Export/import CLI, strict validation, fixtures and 28 tests |

Source envelope v1, quality wrapper/decision v1, rules-v1, injector-v1/v2 and
serving MongoDB v2 retain their versions and behavior. Moving the weather
validator preserves its public import from `streaming.processing`.

## Validation observed on 2026-12-03

| Command | Observed result |
| --- | --- |
| `.venv/bin/python -m unittest discover -s tests -v` | 207 tests passed, zero skips; Python 3.12.16 |
| `python3 -m unittest discover -s tests -v` | 175 tests discovered, 158 passed, 17 dependency skips |
| `python3 -m streaming.replay --strict data/sample_measurements.jsonl` | Exit 0; original replay semantics retained |
| Snapshot export twice to independent fresh paths | All four files byte-identical |
| Snapshot verify with trusted ID | Exit 0; mismatched-ID rejection covered in tests |
| Export/verify `--help` and `git diff --check` | Passed |

The source revision tested is `e9c72b413795d71f1b2a4d4d908b4a429e429edf`;
only runbook/status documentation was dirty. These are local unit/contract tests,
including external-service fakes, not a service integration run. The new snapshot
tests require only the standard library and run in both interpreters.

Evidence index: [p1-snapshot-index.json](p1-snapshot-index.json), with commands,
UTC timestamps, exit codes, fixture/file hashes, commit and dirty-tree state.
Generated logs/artifacts remain in ignored
`data/outputs/evidence/p1/2026-12-03-final/` and have not been uploaded.

Synthetic fixture snapshot ID:
`b09229e5813bf628cd55ec2036a9cf2d986ac5cda453756bf73217bfab835055`.
It contains one PM2.5 envelope and one weather envelope; it is not real history.
Runnable commands are in the [collection guide](../collectors.md#frozen-multisource-snapshots--p13p14).

## Remaining gates and next task

Full P1 remains incomplete. P1.1 bounded collector selection, P1.2 actual cadence/
coverage, P1.5 wrapper-v2 and exact topic dispatch, and P1.6 real-history forecast
feasibility still need implementation/evidence. There is no archive-cutoff adapter,
HDFS recovery claim, weather quality processing or paired normal/noisy builder.
Snapshot export is bounded local tooling, not distributed processing. A validated
snapshot is not a completeness or stationarity certificate.

Next bounded task: P1.1 validated bounded collection settings and job selection
alongside global scope, with selected/excluded/backlogged reporting and no silent
truncation. Preserve the snapshot contract when adding real-data acquisition.
P2 waits for its prerequisite gate.

Migration: none to existing state. New files use an explicit snapshot schema v1;
legacy PM2.5 envelope files remain separate. Rollback: switch branches or revert
feature commits; no collector, serving or checkpoint data was mutated. Keep
generated snapshots when needed for review rather than treating deletion as
rollback. Review branches separately against main; there is no dependency on
merging the P0 documentation branch first.
