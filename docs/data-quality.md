# Data quality and controlled-noise design

**Current:** PM2.5 local/Compose experiment with rules-v1 and injector-v1/v2;
local paired PM2.5 + weather experiment with rules-v2, injector-v3-multisource
and warnings-v1 on synthetic snapshots ([P2 handoff](evidence/p2-paired-quality-handoff.md)).
**Target:** paired normal/noisy PM2.5 + weather experiments, shared speed/batch
preprocessing and measured downstream effects.

## Experiment protocol

1. Freeze source bytes, catalog, mappings and provenance.
2. Profile natural defects without changing the snapshot.
3. Build normal and noisy runs from that same snapshot. Normal preserves candidate
   payloads; noisy applies deterministic, versioned mutations.
4. Publish separate experiment streams. Archive the actual delivered bytes.
5. Process both modes with the same rules, separately from live data.
6. Evaluate against private mutation metadata and the normal reference outcomes.
7. Compare quality, coverage, aggregates and forecasting on matched keys/windows.

The normal input is a control, not absolute truth. Report natural source defects
separately from injected defects. An omitted gap has no delivered record to flag;
assess it against the frozen expected schedule.

Use stable SHA-256-based selection, never Python's process-dependent `hash()`.
Record seed, selected fraction, eligible candidates, emitted counts, configuration,
snapshot/catalog hashes, injector/rule/code versions and sampling window.

## Shared preprocessing order

1. Validate transport wrapper and raw checksum.
2. Decode/parse candidate bytes; reject malformed structure without losing raw input.
3. Validate required identity, timezone and chronological fields.
4. Apply explicitly allowed representation repairs and record each action.
5. Check semantic identity/hash integrity according to the contract.
6. Attach source flags, physical validity and supported-period/unit flags.
7. Persist decisions and resolve observation revisions.
8. Evaluate usability of the winning revision, per weather variable when possible.
9. Recompute affected hourly products and coverage.
10. Attach history-based warnings without automatically replacing observed values.

The final implementation may combine passes, but these semantic dependencies must
remain. Validation failures cannot be used to guess identities and retract data.

## Fault matrix

| Fault | PM2.5 | Weather | Expected treatment |
| --- | --- | --- | --- |
| Duplicate transport | Same event delivered again | Same vintage delivered again | Deduplicate logical facts; retain receipts |
| Numeric string | Finite JSON-number string | Per-variable string | Parse only strict grammar; record repair |
| Supported unit variant | ug/m3 aliases, mg/m3 | Defined temperature/wind/pressure conversions | Deterministic conversion with lineage |
| Equivalent timezone | Same instant with offset | Valid/availability timestamps | Normalize UTC, preserve meaning |
| Missing/null value | Identifiable null observation | One or several missing variables | Retain missingness; exclude affected values |
| Impossible value | Negative PM2.5 | RH outside 0–100, negative wind/precipitation | Flag unusable, do not clamp |
| Unsupported unit | Unknown concentration unit | Unknown unit for a variable | Preserve raw value; affected variable unusable |
| Malformed payload | Invalid JSON/UTF-8/structure | Same | Quarantine; no trusted identity |
| Integrity mismatch | Changed bytes with stale semantic hash | Same | Quarantine; no silent hash repair |
| Delay/out-of-order | Late period or correction | Late vintage/availability | Preserve event time; recompute affected keys |
| Missing interval | Omit all deliveries for a selected interval | Omit mapped weather interval | Coverage loss, not fabricated values |
| Invalidating correction | New null/flagged revision | New vintage with unusable variables | Do not revive older values under the same selection policy |
| Flatline/spike | Suspicious sequence | Suspicious variable sequence | Warning, not guaranteed repair or automatic exclusion |

Existing v1/v2 injector supports nine row fault types and PM2.5 missing-interval/
correction-to-null groups. Integrity, weather and statistical scenarios above are
target work, not existing commands. Flatline input is currently rejected.

Start with single-fault fixtures, then mixed profiles. Proposed 5%, 15%, 30%
selected-input fractions are experiment presets, not real-world noise estimates.
Group faults and duplicate emissions alter the final corrupted fraction; report
both selected and effective fractions and ineligible selections.

## Deterministic policy

PM2.5 canonical unit is µg/m³. Zero is valid; negative values are unusable. Only
UTC-aligned one-hour periods from eligible stationary sensors enter initial hourly
means. A high but plausible concentration is not automatically an error.

Target weather units and allowed conversions:

| Variable | Canonical unit | Allowed explicit conversions | Physical validity |
| --- | --- | --- | --- |
| Temperature | °C | °F: (x−32)×5/9; K: x−273.15 | Negative °C is valid; below absolute zero invalid |
| Relative humidity | % | Explicit fraction unit ×100 | 0–100 inclusive |
| Surface pressure | hPa | Pa ÷100; kPa ×10 | Must be positive |
| Wind speed | m/s | km/h ÷3.6 | Must be nonnegative |
| Wind direction | degrees | Defined aliases; 360 maps to 0 | 0–360 input; negative/out-of-range invalid |
| Precipitation | mm | Explicit cm ×10 | Must be nonnegative |

Do not guess units from magnitude. Unlisted aliases/conversions require a rules
version update and tests. Null is not zero, bool is not a number, and NaN/infinity
are not usable values. Numeric-string repair accepts finite strict JSON-number
grammar with surrounding whitespace, not locale commas or ad hoc expressions.

Physical plausibility warnings beyond these bounds need documented, configurable
thresholds learned from training/available history. They must not erase legitimate
extremes. A bad humidity value must not erase an otherwise valid temperature if
the row's shared identity and timestamps are trustworthy.

## Corrections, gaps and coverage

Resolve revisions before filtering. If a later identifiable PM2.5 correction is
null, the earlier positive value is removed from the mean. A malformed record
cannot do this because its identity is untrusted.

Expected sensor-hours come from the frozen catalog, cadence and active bounds.
Coverage = usable expected sensor-hours / expected sensor-hours. If expectation is
unknown or denominator is zero, return null with a reason. Never infer full
coverage from only rows that arrived. Distinguish sensor coverage, station-hour
availability and per-variable weather coverage.

A weather correction changes a vintage. Product queries choose the newest
eligible vintage at their declared availability cutoff, including unusable values;
falling back to an earlier vintage needs a separately declared imputation policy.

Do not interpolate measured PM2.5/weather products. ML may use train-fitted
imputation with missingness indicators, but it must not rewrite observations.

## Statistical warnings

For flatlines/spikes, specify minimum history, valid sample count, window length,
threshold version and ordering. Only prior available observations can form a
reference window. Return insufficient-history status instead of a fabricated score.

A controlled spike may resemble a real pollution episode. Evaluate warning
detection and valid-control false positives separately; do not promise perfect
detection or claim a warning corrected the value.

## Evaluation outputs

Report per-domain and per-variable counts, detection precision/recall where labels
are meaningful, repair accuracy, valid-control false positives, duplicate collapse,
lost coverage, correction effects and hourly error versus normal reference.

Assess deterministic repairs to numeric tolerance 1e-9 unless a tested conversion
requires a documented tolerance. Destructive faults should reduce coverage, not
appear as successful reconstruction. Report null/not-assessable with a reason for
empty denominators or scenarios with no eligible candidates.

Transport metrics include published ACK coverage, distinct receipts/decisions,
redelivery, latency and recovery. Quality success does not prove transport success.
Forecast robustness uses untouched normal reference targets; see
[forecasting](forecasting.md).

## Access and reproducibility

Processor containers receive only replay input and legitimate frozen context.
Evaluator-only manifests include original values, mutation labels and expected
outcomes and live outside processor mounts/credentials. A code import check alone
is insufficient; verify job arguments and volume/access boundaries too.

Save configuration, checksums, reports and version lineage. Keep legacy runs
immutable. A new rule version reprocesses archived candidates into new output
namespaces, then compares results before any serving promotion.
