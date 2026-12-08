# Urban Air Quality Processing and Forecasting

A coursework project that collects PM2.5 and weather, introduces controlled
defects, and demonstrates preprocessing, distributed analytics and forecasting.

The agreed target is **Lambda Architecture on Kubernetes**: a speed layer produces
provisional results, a batch layer rebuilds history from immutable archives, and
a serving layer selects consistent results. Both paths use shared quality rules.

## Start here

| Need | Document |
| --- | --- |
| What actually runs today | [Current implementation](docs/current-state.md) |
| Scope, design decisions, components and data flow | [Architecture and system design](docs/architecture.md) |
| Course requirements and how we cover them | [Course requirements](docs/course-requirements.md) |
| User workflows | [Use cases](docs/use-cases.md) |
| Implement the next slice | [Phase plan](docs/implementation-plan.md) |
| Start a feature (branches, tests, PRs) | [Contributing](CONTRIBUTE.md) |
| Assign work to a coding agent | [Agent workflow](docs/agent-workflow.md) |
| Find contracts and runbooks | [Documentation index](docs/README.md) |

**Implemented (code in repo):** OpenAQ/Open-Meteo collectors, durable collection
state and outbox, Kafka publication, byte-exact raw Kafka archiving (P3),
multisource snapshot tooling
([snapshot guide](docs/collectors.md#frozen-multisource-snapshots--p13p14)),
local PM2.5 and paired PM2.5 + weather quality experiments (`rules-v1`/`rules-v2`,
`warnings-v1`), hourly PM2.5 + weather speed layer and diagnostic Spark demos
(P4/P4.6), batch rebuild with a per-key serving resolver (P5), FastAPI service
and React dashboard with forecast chart and held-out model metrics views (P6),
Spark MLlib PM2.5 forecasting pipeline and robustness evaluation (`ml/`, P7),
Spark performance benchmarks and optional GraphFrames station graph (`bench/`,
P8.2/P9), and Azure/VM scripts, K3s manifests, Spark History Server, optional
Prometheus/Grafana monitoring, and local single-node rehearsal configs (`deploy/`,
P3.2). Most of this has only been verified with synthetic data, fakes, or offline
checks.

**Pending (gates still open):** a bounded collection profile and real data
snapshot (P1.1/P1.2/P1.6), building images and running Spark/GraphFrames tests
and workloads on Kubernetes with real HDFS (P3.2), speed/batch parity and
reconciliation on real cluster data (P4–P6, P8), genuine multi-week forecasting
evaluation (P7), 100k/1M benchmark and graph evidence (P8.2/P9), and the final
course report. See [current implementation](docs/current-state.md) and
[course requirements](docs/course-requirements.md) for exact gate status.
A module name or diagram is not proof that a capability is verified end to end.

## Run the existing local reference

Python 3.11 or newer:

```sh
python3 -m streaming.replay data/sample_measurements.jsonl
python3 -m unittest discover -s tests -v
```

Some tests skip when optional dependencies are absent. To install the collector
dependencies and run the broader unit suite (other optional extras in
[pyproject.toml](pyproject.toml): `streaming`, `ml`, `api`, `bench`, `deploy`):

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[collectors]'
.venv/bin/python -m unittest discover -s tests -v
```

Use the [collector guide](docs/collectors.md),
[streaming guide](docs/streaming.md), and
[quality experiment runbook](docs/data-quality.md#running-the-experiments) for current service commands.
Compose is a development setup, not the required Kubernetes deployment.

## Agreed constraints

- Azure credit: USD 100; **maximum planned spend: USD 80**.
- Operating window: 14 days, about 6–8 hours/day; deallocate VMs between sessions.
  This is an operating window, not a development deadline.
- Candidate deployment: two 4-vCPU/16-GiB Linux VMs with K3s, subject to pricing,
  quota and measured capacity.
- Paired **normal/noisy** experiments from the same frozen snapshot, covering
  **both PM2.5 and weather**.
- PM2.5 forecasting is core; GraphFrames analysis is optional.
- Preserve source data, keep fault labels outside processing, and compare
  chronological forecasts against persistence.

The [deployment plan](docs/deployment.md) is an estimate, not authorization to
provision resources or spend credit.

## Repository map

| Path | Responsibility |
| --- | --- |
| `collectors/` | OpenAQ/Open-Meteo adapters, polling, jobs, captured responses, outbox, snapshots |
| `streaming/` | Reference semantics, raw archiver, speed/batch Spark jobs, quality experiments, `demos/` |
| `database/` | MongoDB schemas, revisions/facts, speed/batch products, serving resolver, forecasts |
| `ml/` | Spark MLlib feature pipeline, pooled `GBTRegressor` training, inference, robustness |
| `bench/` | Synthetic workload generator, Spark optimization benchmarks, optional GraphFrames graph |
| `api/`, `dashboard/` | FastAPI service, offline report builder, opt-in demo, React/Vite/TypeScript dashboard |
| `config/` | Development collector config and disabled quality experiment examples |
| `data/` | Small fixtures; generated outputs are ignored |
| `tests/` | Unit/contract tests, mostly using synthetic data and external-service fakes |
| `deploy/` | Azure/VM scripts, Spark Dockerfiles, K3s manifests, optional monitoring, local rehearsal |
| `docs/` | Design, contracts, phase gates, runbooks, evidence handoffs and historical assets |
| `compose.yaml` | Existing local Docker Compose service profiles |
