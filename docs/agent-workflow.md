# Team and coding-agent workflow

This guide makes tasks independently understandable. It does not authorize
deployment, spending, destructive cleanup or automatic agent delegation.

## Before assigning a task

Read [current state](current-state.md), the relevant phase and its owning
contracts. Inspect actual code and tests; do not infer completion from old slides
or module names. Assign a small deliverable that can be reviewed and tested.

One person owns a shared interface at a time. Separate branches/worktrees are
useful when multiple teammates work concurrently, but they do not resolve
conflicting schema assumptions.

## Task specification template

```text
Task ID: P2.4-weather-invalid-values
Objective: Observable behavior to add or fix.
Prerequisites: Phase gates, accepted contracts, fixture/version IDs.
Read first: Exact docs and source modules.
Owned files: Files/modules this task may edit.
Shared interfaces: Schemas, topic names, identities and functions it consumes.
Required behavior: Inputs, outputs, error states and compatibility.
Non-goals: Work explicitly outside this task.
Acceptance cases: Concrete examples and expected outcomes.
Validation: Unit, contract and/or real-service commands; dependency requirements.
Evidence: Expected report/artifact paths and metadata.
Migration/rollback: Version changes, old data compatibility, safe recovery.
Permissions: Local work; separately identify any requested external action.
Handoff: Changed files, results, limitations, next task.
```

Do not put credentials or large datasets in prompts. Refer to local fixture paths,
checksums and environment variable names.

## Ownership boundaries

| Workstream | Primary files | Coordination required |
| --- | --- | --- |
| Collection/snapshot | `collectors/`, collector settings | Snapshot and source contracts |
| Quality rules | `streaming/quality/` | Decision schema, versioning, aggregate semantics |
| Injector/evaluation | Replay/evaluation modules | Transport contract; never import labels into rules |
| Speed/archive | Spark jobs, proposed archive module | Kafka allowlist, raw layout, checkpoint namespace |
| Storage/serving | `database/`, batch publication | Every writer/reader of new keys and generations |
| API/UI | `api/`, `dashboard/` | Resolver contract, response schema, run scope |
| ML | `ml/` | Feature availability, reference targets, generation identity |
| Infrastructure | Proposed `deploy/`, images | Version lock, resources, persistence and service endpoints |

Contract changes must be reviewed with all affected workstreams before dependent
implementation merges. Agree a fixture and schema first; agents can then develop
against the same artifact.

## Implementation rules

1. Reuse existing observation/revision semantics and shared quality modules.
2. Version behavior changes; never silently change rules-v1 or injector-v1/v2.
3. Preserve live/experiment isolation, raw bytes, invalidations and provenance.
4. Do not use the evaluator as the processor's source of expected behavior.
5. Avoid driver-wide data collection; bounded metadata collection is acceptable.
6. Treat Kafka/Mongo retries as normal. Derived counts cannot depend on how many
   times a microbatch happened to run.
7. Keep default corruption disabled. Keep secrets and generated artifacts ignored.
8. Preserve unrelated working-tree changes. Avoid opportunistic refactors outside
   the assigned task.
9. Read the real CLI help before documenting a command. Proposed interfaces must
   be labeled until implemented.
10. Do not mark a phase complete because unit tests with fakes pass when its gate
    requires real services or Kubernetes evidence.

## Version and migration checklist

For a contract change, record old/new versions, strict validation behavior,
canonical serialization, identifier derivation, migration or replay strategy,
old-fixture tests, affected topic/database/checkpoint paths and rollback limits.

Do not reuse a checkpoint when its interpretation changes. Retain old experiment
artifacts; a rule upgrade creates new decisions/results rather than rewriting
history. A schema migration must be retry-safe and tested on representative data.

## Validation and review

Use the smallest tests that prove the behavior, then required phase-level checks.
Review correctness under duplicate delivery, reordered events, null corrections,
partial failure and missing dependencies. Record skips explicitly.

A reviewer should be able to answer: what changed, which invariant it preserves,
what evidence proves it, and what remains unimplemented. Avoid a giant merge that
simultaneously rewrites contracts, infrastructure and the UI without intermediate
acceptance.

## Handoff template

```text
Task/commit:
Implemented behavior:
Files changed:
Contract/rule/schema versions:
Compatibility and migration:
Commands run:
Observed results and skipped checks:
Evidence paths and hashes:
Known limitations / unresolved decisions:
Documentation updated:
Next bounded task:
```

Recommended generated evidence location:
`data/outputs/evidence/<phase>/<run-id>/` (ignored). Commit small sanitized
summaries or fixtures when useful; maintain an index of externally retained
artifacts with checksums.

## Example bounded assignment

Implement weather numeric-string repair under rules-v2. Read data contracts and
quality policy; modify only the weather rules and focused fixtures/tests after
agreeing the decision schema. Accept strict finite JSON-number strings; reject
booleans, NaN and infinity; preserve null and original bytes. Emit per-variable
repair lineage. Prove that malformed humidity does not erase valid temperature.
Do not add Kafka topics, deploy services or implement forecasting in that task.
