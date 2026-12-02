# Quality dashboard implementation handoff

**Status: placeholder.** There is no React application here yet. P6 implements the
product after the API and serving contracts stabilize.

Read [API/dashboard design](../../docs/api-dashboard.md),
[data quality](../../docs/data-quality.md) and
[phase P6](../../docs/implementation-plan.md) before coding.

Required views:

- Live versus experiment scope, run mode and active rule version.
- PM2.5 and per-variable weather quality, source age and processing lag.
- Paired normal, noisy raw where representable and noisy processed results.
- Accepted/quarantined counts distinct from overlapping repairs/flags/warnings.
- Known coverage, unknown expectation and visible missing intervals.
- Bounded repair/quarantine examples with provenance.
- Correction-to-null and provisional/batch/recomputing states.
- Prepared evaluation metrics with null/not-assessable explanations.

Never use evaluator labels as processing inputs, connect missing chart segments
as if observed, invent AQI categories or fabricate forecasts. Use explicitly
labeled fixtures until real endpoints exist. P6 acceptance requires actual API/UI
workflows, not only a static mockup.

The frontend implementation task must specify framework/package setup, endpoint
fixtures, loading/error/empty states, accessibility, test commands and handoff
evidence using the [agent workflow](../../docs/agent-workflow.md).
