# P2 — paired multisource noise and shared preprocessing (local slice)

Branch: `feat/p2-paired-multisource-quality`, based on main
`e9b1ae704c227480c47fdf710258bdeeeedb4ece`. Not merged.

**Scope:** local, standard-library implementation of P2.1–P2.7 on synthetic
frozen snapshots. No Kafka publication, Spark job, database write or real-data
run is part of this slice. P1 real bounded data (P1.1/P1.2/P1.6) is still open,
so the P2 gate is **not** claimed complete: it still needs a run on a real
frozen snapshot.

## Implemented behavior

| Task | Implementation |
| --- | --- |
| P1.5 (prerequisite) | Wrapper v2 in `streaming/quality/contracts_v2.py`: comparison/run IDs, `mode`, exact topic allowlist `quality_replay_normal`/`quality_replay_noisy`, both source topics, key bytes as base64, unknown fields rejected, mode/topic and run checks |
| P2.1 | `streaming/quality_paired.py build`: normal copies every snapshot payload; noisy applies versioned mutations; one comparison ID, distinct run IDs, same snapshot/rules/seed |
| P2.2 | `rules-v2` (`streaming/quality/rules_v2.py`) and decision v2: domain, identity, timestamps, PM2.5 value or per-variable weather map, record and variable repair lineage. PM2.5 delegates to unchanged rules-v1 |
| P2.3/P2.4 | `injector-v3-multisource`: 10 row faults and 2 group scenarios for **both** domains (table below) |
| P2.5 | `warnings-v1` (`streaming/quality/warnings.py`): robust-z spike and flatline warnings from prior available history only; `insufficient_history` instead of a score; never changes usability |
| P2.6 | `streaming/quality_paired_evaluation.py`: per-fault/per-domain and per-weather-variable match rates, repair accuracy, control false positives, duplicate collapse, correction non-revival, omitted intervals, coverage retained and aggregate error; empty denominators are `null` with a reason |
| P2.7 | `streaming/quality/paired_run.py` reads only `run.json` and one replay file; tests prove it imports no builder/evaluator code and gives identical decisions with `evaluator/` deleted |

Fault compatibility matrix (`injector-v3-multisource`, `rules-v2`):

| Fault | PM2.5 | Weather (one stable-chosen variable) | Expected treatment |
| --- | --- | --- | --- |
| `duplicate_delivery` | Same bytes, new delivery ID | Same | Identical decision; one logical fact |
| `delayed_delivery` | Released after all others | Same | Same decision as normal |
| `numeric_string` | Padded JSON-number string | Same, per variable | `numeric_string_parsed`; hash round-trips |
| `equivalent_timezone` | 4 timestamps at +07:00 | valid/available/collected/ingested at +07:00 | `timestamp_normalized_to_utc` |
| `supported_unit_variation` | mg/m³ | °F, fraction, Pa, km/h, `deg`, cm | Canonical value equals normal within 1e-9 |
| `missing_value` | `value: null` | variable null | Flag; value unusable; other variables untouched |
| `impossible_value` | Negated positive value | RH 150, −300 °C, negative wind/pressure/rain, 400° | Flag; never clamped |
| `unsupported_unit` | `ppb` | `unknown-unit` | Flag; raw value kept |
| `malformed_payload` | Truncated JSON | Same | Quarantine, no identity |
| `integrity_mismatch` | Value +1, stale hash | Variable +1, stale hashes | Quarantine `integrity_mismatch` |
| `missing_interval` (group) | Omit a sensor-hour | Omit a location/model/valid-time | Coverage loss, no fabricated value |
| `correction_to_null` (group) | Later revision, value null | Later vintage, all variables null | Wins selection; old value not revived |

Profiles: `control`, `single-fault`, `mixed` (explicit fraction) and the presets
`mixed-5`, `mixed-15`, `mixed-30`. Selected and effective corrupted fractions,
eligible counts and ineligible selections are in the manifest.

Unchanged: source envelope v1, quality wrapper/decision v1, `rules-v1`,
`injector-v1/v2`, `quality_replay_raw`, serving MongoDB v2 and every live path.
`config/quality-paired.example.json` is disabled (`"enabled": false`).

## Commands

```sh
python3 -m streaming.quality_paired build --config <enabled copy of config/quality-paired.example.json> \
    --snapshot <frozen snapshot dir> [--snapshot-id <trusted id>] --output-dir data/outputs/p2/<run>
python3 -m streaming.quality_paired process --run-dir data/outputs/p2/<run> --mode normal
python3 -m streaming.quality_paired process --run-dir data/outputs/p2/<run> --mode noisy
python3 -m streaming.quality_paired evaluate --run-dir data/outputs/p2/<run>
```

Output: `run.json`, `normal/`, `noisy/` (replay + results) and
`evaluator/manifest.json` + `evaluator/evaluation.json`. Mount only `run.json`
and the mode's replay into a processor.

## Validation observed on 2026-12-04

| Command | Observed result |
| --- | --- |
| `python3 -m unittest discover -s tests` (3.13, no extras) | 214 tests, OK, 17 optional-dependency skips |
| `python3.12 -m unittest discover -s tests` (no extras) | 214 tests, OK, 17 skips |
| venv 3.12 with `.[collectors]`: `python -m unittest discover -s tests` | 246 tests, OK, 0 skips |
| `python3 -m streaming.replay --strict data/sample_measurements.jsonl` | Exit 0 |
| Synthetic `mixed-30` + both group scenarios (3 stations × 8 h, 72 records) | All evaluator checks true; 6 corrections not revived; PM2.5 coverage retained 0.67 |

39 new tests in `tests/test_quality_paired.py`. Mutation checks: widening the
humidity range to 0–1000 failed 2 tests; disabling the conflicting-redelivery
check failed 1 test. Python 3.11 was not available locally; CI covers it.

## Known limitations / next tasks

- Only synthetic snapshots were used. Run on the real P1 bounded snapshot and
  commit a sanitized summary under `docs/evidence/`.
- ~~Spike/flatline injection is not implemented~~ — added on 2026-12-17 under
  `injector-v4-multisource` (see the update section below); `injector-v3-multisource`
  stays unchanged and still rejects them.
- Wrapper v2 is not yet published to Kafka or dispatched in Spark
  (`quality_spark.py` still handles wrapper v1). That is P4.1 work.
- Unit-variation and correction mutations keep `provider_payload` unchanged, as
  injector-v1/v2 do; hashes are refreshed so the candidate is coherent.
- Weather product selection uses the newest vintage before an optional
  `available_before` cutoff; product keys and coverage denominators for weather
  belong to P4.

## Update — 2026-12-17 (`injector-v4-multisource` spike and flatline)

Branch: `feat/p2-spike-flatline-injection` (based on `main` at `56398a4`).

Added `injector-v4-multisource` in `streaming/quality_paired.py` while keeping
`injector-v3-multisource` as the default (`INJECTOR_VERSION`) and preserving
`GROUP_SCENARIOS = ("missing_interval", "correction_to_null")` unchanged for legacy
reproduction and `api/demo.py` fixtures:

- **New group scenarios (`WARNING_SCENARIOS`):** `spike` and `flatline` for both
  `pm25` and `weather`, rejected by `injector-v3-multisource` and rejected in
  `fault_types` (row faults) on both versions.
- **Physical & precedence guards:** injected spikes respect canonical bounds
  (including bounded `relative_humidity_2m` in `[0, 100]` and `wind_direction_10m`
  in `[0, 359]`, skipping `360` to avoid introducing `wind_direction_360_normalized`);
  flatlines skip `flatline_exempt_variables` (default `precipitation`), already-flat
  runs, non-consecutive hours, and candidates where `warnings-v1` spike precedence
  would override `flatline`. Prior reference windows and targets are reserved from
  later group/row mutations, and groups with tied winning timestamps or ambiguous
  non-canonical prior units are skipped conservatively.
- **Reproducibility & isolation:** when `spike` or `flatline` is enabled, the
  validated `warnings` config participates in `_comparison_id`. Expected warning
  metadata (`warning_scenarios`) stays strictly inside `evaluator/manifest.json`;
  `run.json` and `replay.jsonl` carry no labels.
- **Evaluation & report builder:** `streaming/quality_paired_evaluation.py` keeps
  `evaluation-v2`, checks `advisory_value_became_unusable`, adds
  `checks.injected_warnings_detected` (`null` when no warning scenarios were
  injected), and adds aggregate `warnings.injected` counts/rates plus
  `untargeted_new` warnings. `api/report_builder.py` includes `spike` and
  `flatline` in curated `EXAMPLES`, and `dashboard/src/views/Comparison.tsx` adds a
  display label for `injected_warnings_detected`. `config/quality-paired.example.json`
  points at `injector-v4-multisource` with `"enabled": false`.

### Validation observed on 2026-12-17 (commit `fc1fff4`, synthetic snapshots only)

| Command | Interpreter | Observed result |
| --- | --- | --- |
| `python3 -m streaming.replay --strict data/sample_measurements.jsonl > /dev/null` | Python 3.11.14 (`/opt/homebrew/opt/python@3.11/libexec/bin/python3`) | Exit 0 |
| `python3 -m unittest discover -s tests -p test_quality_paired.py` | Python 3.11.14 | 52 tests, OK, 0 skips (13 new `WarningInjectionTests`) |
| `python3 -m unittest discover -s tests` | Python 3.11.14 (no `pyspark`/`pymongo`/`kafka-python`/`pyyaml`) | 551 tests, OK, 87 skips |
| `python3 -m unittest tests.test_api_core tests.test_api_routes` | Python 3.11.14 (with `fastapi`/`httpx`, no `pymongo`) | 61 tests, OK, 1 skip |

Dashboard checks (`npm run check`, `npm test`, `npm run build`) were not executed
locally because `dashboard/node_modules` is not installed; GitHub Actions runs them
on the PR. Real-snapshot P1 validation remains open.
