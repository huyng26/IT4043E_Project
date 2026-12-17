# Contributing

Start here before working on a feature, whether you are a teammate or a coding
agent. This page is the practical workflow: branches, commits, tests, pull
requests and safety rules. Task design, ownership and handoff details live in
[docs/agent-workflow.md](docs/agent-workflow.md); this page does not repeat them.

> **Coding agents:** follow every section below. When this page and a newer
> owning document disagree, the owning document wins (see
> [docs/README.md](docs/README.md)); mention the conflict in your handoff.

## 1. Before you start

1. Update your local `main`: `git switch main && git pull --rebase origin main`.
2. Read, in this order:
   - [docs/current-state.md](docs/current-state.md): what exists today and its limits.
   - Your phase in [docs/implementation-plan.md](docs/implementation-plan.md)
     (P0–P9): prerequisites, scope and acceptance gates.
   - [docs/agent-workflow.md](docs/agent-workflow.md): task template, ownership
     boundaries, implementation rules.
   - The contracts your feature touches (for example
     [data-contracts.md](docs/data-contracts.md),
     [data-quality.md](docs/data-quality.md),
     [batch-serving.md](docs/batch-serving.md)) and the affected source and tests.
   - [docs/course-requirements.md](docs/course-requirements.md): which course
     requirement your work helps cover, and what evidence it should leave.
   - Any handoff for your area, for example
     [the quality experiment runbook](docs/data-quality.md#running-the-experiments) or `docs/evidence/`.
3. Check that nobody else is on the same work: look at open pull requests and
   remote branches (`git branch -r`). One person owns a shared interface at a time.
4. Write down the task using the
   [task template](docs/agent-workflow.md#task-specification-template): objective,
   owned files, non-goals, acceptance cases. A big feature becomes several small,
   reviewable tasks.

## 2. Branches

**Never commit feature work directly to `main`.** Create a branch from an
up-to-date `main` for every feature, fix or docs change:

```sh
git switch main && git pull --rebase origin main
git switch -c feat/p4-hourly-speed-products
```

Name branches `<type>/<phase>-<short-slug>`, matching the existing history
(`feat/p1-multisource-snapshot`, `chore/p0-baseline-contracts`):

| Type | Use for |
| --- | --- |
| `feat` | New behavior |
| `fix` | Bug fixes |
| `refactor` | Behavior-preserving restructuring |
| `test` | Tests only |
| `docs` | Documentation only |
| `chore` | Tooling, CI, dependencies, housekeeping |

Leave out the phase part when the work belongs to no phase (`fix/outbox-retry`).

- One feature per branch. Keep branches short-lived; merge in slices instead of
  one giant branch that rewrites contracts, infrastructure and UI together.
- Keep the branch current by rebasing: `git pull --rebase origin main`. Do not
  force-push a branch someone else is also using without telling them.
- Running several agents in parallel? Give each its own branch **and** its own
  worktree (`git worktree add ../IT4043E-p6 -b feat/p6-api`) so they do not edit
  the same checkout.

## 3. Commits

- Use [Conventional Commits](https://www.conventionalcommits.org/):
  `type(scope): imperative summary`, for example
  `feat(quality): add weather numeric-string repair` or
  `fix(collectors): stop flagging hasFlags false`. Explain *why* in the body when
  it is not obvious.
- Make small, logical commits that each pass the tests.
- Stage explicit paths (`git add streaming/foo.py tests/test_foo.py`). Avoid
  `git add -A` / `git add .`: they sweep up personal edits (for example a local
  `.gitignore` change), generated files and secrets.
- Never commit `.env`, credentials, API keys, large datasets, generated runs,
  checkpoints or model binaries. Generated output goes in the ignored
  `data/outputs/`.
- Agent-assisted commits may carry a `Co-Authored-By:` trailer for the agent.

## 4. Development environment

- Python **3.11 or newer**. Create a virtual environment and install extras:

  ```sh
  python3 -m venv .venv
  .venv/bin/python -m pip install -e ".[collectors]"   # add ".[streaming]" for Spark work
  cp .env.example .env                                 # only if you need real services
  ```

- Services run through Docker Compose profiles (`pipeline`, `quality`, …); see
  [docs/deployment.md](docs/deployment.md#operations). Never use `docker compose down -v`:
  `-v` deletes volumes, including the databases.
- MongoDB has no memory limit by default and grows its cache. Stop services you
  are not using (`docker compose stop`); data is kept in volumes.

## 5. Tests

Run what CI runs before every push. CI tests Python 3.11 and 3.13, each with and
without the collector dependencies:

```sh
.venv/bin/python -m streaming.replay --strict data/sample_measurements.jsonl > /dev/null
.venv/bin/python -m unittest discover -s tests -v   # with dependencies
python3 -m unittest discover -s tests               # standard library only: skips must be clean
```

- Tests use the standard library `unittest`. Add or change tests with the
  behavior; a feature without tests is not done.
- Modules that need optional dependencies (pymongo, kafka-python, pyspark) must
  import them lazily or skip their tests cleanly when they are missing.
- For critical logic (rules, evaluators, idempotency, migrations), break the code
  on purpose once and confirm a test fails.
- Tests that use fakes do not prove a phase gate that requires real services or
  Kubernetes. Run the real check, or say plainly that it was not run.
- Report skipped checks and failures honestly in the pull request and handoff.

## 6. Safety rules

These protect real data and shared state. The full list is in
[agent-workflow.md](docs/agent-workflow.md#implementation-rules).

- **Live and experiment data stay separate.** Experiments use their own topic
  (`quality_replay_raw`), database and checkpoints; never point them at the live
  serving or collector databases.
- **Version behavior changes.** Never silently change `rules-v1`, `injector-v1/v2`,
  schema versions or identity derivation; add a new version and keep old outputs
  reproducible.
- **Keep corruption disabled by default.** `config/quality.example.json` stays
  `"enabled": false`; copy it to `data/outputs/` to run an experiment.
- **Before any destructive or bulk database change:** back up first
  (`mongodump ... --gzip --archive`), verify the backup, do a dry run, change only
  rows that are still in the expected state, and record what was done in the docs.
- **Run the crawler in one place only.** Collectors share one OpenAQ API key and
  quota; two crawlers also produce two diverging databases.
- **Retries are normal.** Writes must be idempotent; counts must not depend on how
  often a Kafka record or Spark micro-batch was processed.
- Do not refactor code outside your task, and leave unrelated working-tree changes
  alone.

## 7. Documentation

Update docs in the same pull request as the code:

- the owning contract document, *before* changing a shared interface;
- [docs/current-state.md](docs/current-state.md) and your phase's status;
- the relevant handoff (or a new one under `docs/evidence/`), so the next person
  or agent knows where to continue.

Label proposed interfaces as proposed until they exist. Check a command's real
`--help` before documenting it. Put generated evidence under
`data/outputs/evidence/<phase>/<run-id>/` and commit only small, sanitized
summaries.

## 8. Pull requests

1. Push your branch and open a pull request into `main`.
2. Describe: what changed and why, which phase/task it belongs to, the contract or
   version changes, the commands you ran and their results (including skips), and
   what is still unimplemented.
3. CI must be green. Get a review from the owner of any shared interface you
   touched.
4. Merge through the pull request, then delete the branch.

Checklist:

- [ ] Branch created from up-to-date `main`; one feature only
- [ ] Tests added/updated; CI commands pass locally; skips explained
- [ ] No secrets, datasets or generated output committed
- [ ] Versions bumped for behavior/contract changes; old outputs still reproducible
- [ ] Live/experiment isolation preserved
- [ ] Docs, current state and handoff updated

## 9. Rules for coding agents

- Create the feature branch **before** editing files; never work on `main`.
- Unless the person you are working with has said otherwise, give them the commit
  and push commands, and let them run git, PRs and merges themselves.
- Ask before any outward-facing or hard-to-undo action: pushing, opening or merging
  PRs, deploying, spending cloud money, deleting data, bulk database changes, or
  calling external APIs at scale.
- Estimate disk and memory before pulling images or building large artifacts; the
  team's machines are constrained.
- Keep the person informed of what you found, including problems in real data,
  rather than working around them silently.
- Finish with the [handoff template](docs/agent-workflow.md#handoff-template) in the
  pull request or a handoff doc.


## 9. Rules for coding agents

- Create the feature branch **before** editing files; never work on `main`.
- Unless the person you are working with has said otherwise, give them the commit
  and push commands, and let them run git, PRs and merges themselves.
- Ask before any outward-facing or hard-to-undo action: pushing, opening or merging
  PRs, deploying, spending cloud money, deleting data, bulk database changes, or
  calling external APIs at scale.
- Estimate disk and memory before pulling images or building large artifacts; the
  team's machines are constrained.
- Keep the person informed of what you found, including problems in real data,
  rather than working around them silently.
- Finish with the [handoff template](docs/agent-workflow.md#handoff-template) in the
  pull request or a handoff doc.
