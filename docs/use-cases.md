# Use cases and demonstration flows

Actors are the data operator, analyst/student, application viewer and developer.
Each case identifies its prerequisites and observable outcome. Target cases are
not current product functionality.

## UC01 — Resume collection

**Actor:** operator. **Current foundation; P1/P3/P8 harden it.**
Prerequisites: credentials, control database, Kafka and configured scope.

Start collection, inspect selected sources/backlog, capture responses and publish
outbox rows after ACK. Spark creates serving facts. If quotas defer requests or a
source fails, retain jobs/progress and expose delay. Restart continues from durable
state. Outcome: provenance-preserving facts, with source freshness separate from
scheduler success.

## UC02 — Freeze a comparable dataset

**Actor:** analyst. **Target P1.**
Select stations/time window and include both PM2.5/weather with catalog/mappings.
Export immutable rows and manifest; verify hashes and coverage. Missing weather
or unknown cadence is reported, not filled silently. Outcome: one reproducible
snapshot with an explicit forecast-availability classification.

## UC03 — Build normal/noisy runs

**Actor:** analyst. **PM-only foundation exists; target P2.**
Choose snapshot, seed, fault profile and rule version. Build separate runs under
one comparison ID. Normal copies source candidates; noisy mutates selected copies.
The manifest stays evaluator-only. Repeating the same inputs reproduces bytes.
Outcome: paired streams covering both source domains without modifying live data.

## UC04 — Observe deterministic repairs

**Actor:** viewer/student. **Target P2/P4/P6.**
Replay numeric strings, supported unit changes and timezone equivalents. Inspect
received values, canonical results and repair actions. Compare against unchanged
controls. Invalid ambiguous values remain unusable/quarantined. Outcome:
representation errors are corrected with traceable, measured behavior.

## UC05 — Observe gaps and destructive faults

**Actor:** analyst. **Target P2/P4/P6.**
Replay missing intervals, null values and impossible weather/PM2.5 values.
Show reduced known coverage and missing chart segments. Unknown expected cadence
produces unknown coverage. Outcome: preprocessing exposes loss without inventing
measurements.

## UC06 — Process duplicate and late deliveries

**Actor:** operator. **Existing PM2.5 foundation; target P4/P8.**
Publish twice and reorder delayed events. Receipts increase while logical facts
and means remain stable. Late valid corrections update affected keys even beyond
diagnostic watermarks. Outcome: replay-safe semantics and honest latency.

## UC07 — Invalidate a previous value

**Actor:** viewer/developer. **Target P4/P5/P6.**
An hour initially shows 40 µg/m³. A newer identifiable correction changes its only
usable sensor to null. The key becomes dirty/recomputing, then shows null and
reduced coverage. An older batch 40 must not reappear. A malformed identity cannot
retract the existing observation. Outcome: correction-aware serving.

## UC08 — Reconcile with batch

**Actor:** operator. **Target P5.**
Freeze a committed archive cutoff; build/validate a new generation; atomically
publish it. Unchanged covered keys switch to batch provenance. Keys with newer
inputs retain eligible speed results or recomputing status. Interrupted builds
leave the previous generation active. Outcome: consistent Lambda reads without
double counting.

## UC09 — Inspect quality and compare modes

**Actor:** analyst. **Target P6.**
Select a comparison, station/window and PM2.5/weather variable. View normal,
noisy raw where representable and noisy processed results, plus detection,
repairs, false positives, coverage and aggregate error. Natural defects and
not-assessable metrics remain visible. Outcome: measurable preprocessing value,
not only a clean-looking chart.

## UC10 — Reprocess after a rule change

**Actor:** developer/operator. **Target P5/P8.**
Choose archived input and a new rule version, use a new namespace/checkpoint, and
rebuild decisions/products. Compare versions before promotion. Keep previous
artifacts intact and evaluator labels inaccessible. Outcome: auditable policy
evolution with safe rollback limits.

## UC11 — Train and assess forecasts

**Actor:** analyst. **Target P7.**
Freeze genuine history, chronological splits and reference targets. Fit train-only
transforms; compare MLlib with persistence by horizon. Run noise robustness against
unchanged labels. If history/availability is insufficient, report the blocker or
a clearly labeled retrospective/PM-only experiment. Outcome: reproducible metrics
without future leakage.

## UC12 — View a forecast

**Actor:** viewer. **Target P6/P7.**
Select station/origin/horizon. Show prediction, input freshness, model and quality
status, plus persistence evaluation. Missing features/model produce an explicit
unavailable state. Actual targets appear only when known. Outcome: useful
forecasting with understandable limitations.

## UC13 — Recover and operate within budget

**Actor:** operator. **Target P3/P8.**
Start the cluster, run a bounded session, inject a processing failure, recover
from checkpoints/archive and verify invariants. Stop gracefully, save evidence,
deallocate VMs and inspect retained costs. Outcome: demonstrated recovery and
operation under the USD 80 plan; no HA claim.

## UC14 — Explore station relationships

**Actor:** analyst. **Optional P9.**
Build a graph from station distance and sufficient paired training-window history.
Run graph analysis and show edge criteria/sample counts. Empty graphs are valid;
correlation does not imply pollution transport. Outcome: optional course coverage
without blocking the core.

## Suggested demo order

UC02 → UC03 → UC04/UC05 → UC06/UC07 → UC08 → UC09 → UC11/UC12 → UC13.
Use one small frozen fixture for explainable examples and a separate real sample
for assessment. Explicitly label synthetic demonstration versus measured source data.
