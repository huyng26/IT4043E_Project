# PM2.5 forecasting and robustness

**Status: target P7; core scope.** `ml/quality_features.py` is a placeholder.
Graph analysis is separate optional P9 work.

## Prediction task

Predict station/hour PM2.5 at horizons 1–24 hours from a declared forecast origin.
Start with persistence and one pooled MLlib GBTRegressor with horizon 1–24 as an
input feature. Expand each eligible origin into direct horizon examples; the model
does not recursively feed its predictions into later horizons. Separate per-horizon
models are a later experiment, not the initial requirement. Keep complexity
subordinate to valid data/splits and reproducibility.

Training requires enough genuine usable history across the selected stations.
The initial 30-day collection target may be insufficient; P1 reports actual
feasibility. Synthetic scale expansion is never training/evaluation history.

## Target and feature contracts

Targets are untouched, usable normal-reference PM2.5 station/hour values at
origin + horizon. Never train or score against injected corrupted labels. Freeze
target revision/cutoff policy in the split manifest; later source corrections
must not silently change a published evaluation.

Candidate features:

| Group | Examples | Availability rule |
| --- | --- | --- |
| PM2.5 history | Lags 1/3/6/12/24/48 h, rolling mean/std | Only values available at origin |
| Time | UTC/local hour, day-of-week, cyclic encoding | Deterministic, version timezone mapping |
| Weather | Temperature, RH, pressure, wind components, precipitation | Vintage available at/before origin |
| Quality | Coverage, missing flags, repairs, source age | Computed from the same available feature inputs |
| Station | Stable identity/location or documented encoding | Mapping known for the feature snapshot |

Avoid arbitrary integer station IDs as ordered numeric meaning. Fit encoders only
on training data and define unseen-station behavior. Wind direction should use
circular features when supported, not a discontinuous 359-to-0 distance.

Use event-time as-of joins with an availability constraint. For PM2.5, select
revisions that were collected/available by the origin, not later corrected values
from today's current projection. Exact availability can be bounded by recorded
ingestion/fetch times; disclose replay limitations.

## Weather availability and historical limitations

A weather value valid at 10:00 but fetched at 13:00 is unavailable for a 10:00
forecast. `issue_time=null` does not authorize substituting valid time as availability.

Historical weather fetched during dataset construction is retrospective unless
an authentic archived forecast vintage establishes earlier availability. Report
retrospective experiments separately. The causal baseline can use only weather
actually available at the origin, or PM2.5-only features where valid weather
history is absent. Do not fabricate vintages to meet a deadline.

For future weather at origin+horizon, use only forecasts already fetched by origin,
not later observations. Record station-weather mapping/model versions.

## Chronological split

Freeze calendar boundaries before fitting. Initial policy: earliest 60% of the
usable timeline for training, next 20% validation, final 20% test, subject to a
minimum-data feasibility check. Use one shared time boundary across stations;
never randomly split rows from overlapping windows.

Purge origins whose target windows overlap the next split: for 24-hour forecasts,
training labels must end before validation begins, and validation labels before
test begins. Use at least a 24-hour boundary gap under the origin-based split.
Historical lag windows may extend into prior periods because those observations
would be available; future target labels must not cross split boundaries.

Fit imputation, scaling, encoding and hyperparameter selection on training/
validation only. Keep test untouched until the model/policy is frozen.
Do not choose anomaly thresholds from the full dataset.

## Missingness

Do not interpolate observation products. In the feature pipeline, fit a documented
imputer on training only, include missingness/coverage indicators and enforce a
maximum missing-history threshold. Use the same fixed transformation at inference.

Never impute target labels for scoring. Report how many targets/origins/stations
are excluded and why. Persistence requires an available prior usable PM2.5 value;
missing baseline predictions are counted, not silently omitted from its report.

## Noise robustness protocol

Use a fixed normal-trained model and fixed reference test targets for the primary
robustness comparison:

1. Normal processed features.
2. Noisy untreated features where representable under a declared minimal adapter.
3. Noisy preprocessed features.

The untreated adapter can decode schema and mark unrepresentable values missing;
it must not secretly apply the repairs being evaluated. Report inference failures
and coverage, not just error on the easy surviving subset.

Compare errors on a common evaluable cohort, and also report each condition's
prediction availability across the full reference cohort. Never improve apparent
accuracy merely by dropping damaged cases. Retraining on noisy/cleaned features is
a separate, labeled secondary experiment with frozen splits.

## Metrics and publication

Report MAE, RMSE, prediction count, target count and coverage by horizon and
station, plus an explicit aggregation method (micro and/or equal-station macro).
Show persistence side by side. Beating persistence is not guaranteed and is not
a reason to change the held-out split.

Promote the learned model only when validation supports its use. Otherwise serve
the explicitly labeled persistence baseline and retain the learned model's honest
evaluation report. Never select deployment policy using repeated test-set tuning.

Save a model card and immutable manifest: model/feature/rule versions, source/
generation/cutoff, snapshot hash, split bounds, target policy, transforms,
hyperparameters, random seed, code/image versions, weather availability class,
metrics and limitations.

Prediction key includes scope/run, station, forecast origin, horizon and model
version. Store predicted value, input cutoff, produced time and quality status.
No uncertainty band is claimed without a separately evaluated method.

## Acceptance tests

- A later weather vintage cannot change an earlier origin's features.
- A later PM2.5 correction cannot leak into a historical feature row.
- Altering test values cannot change train-fitted transforms.
- Changing a corruption seed does not change reference labels.
- Gap/purge logic prevents overlapping future labels.
- Duplicate deliveries do not duplicate training rows.
- All forecast horizons use consistent station/time/model context.
- Missing input/targets produce explicit coverage outcomes.

P7 remains incomplete when genuine history cannot support valid evaluation.
Record the blocker and acquisition plan rather than demonstrating fabricated
predictive performance.
