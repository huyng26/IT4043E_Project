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

**Implemented:** collectors, durable collection state/outbox, Kafka publication,
live Spark-to-MongoDB fact projection, a PM2.5 quality experiment runnable locally
or through Compose, multisource snapshots
([snapshot guide](docs/collectors.md#frozen-multisource-snapshots--p13p14)), a local
paired PM2.5 + weather experiment, a raw Kafka archiver, batch rebuild with a
serving resolver, the FastAPI service and React dashboard, and K3s manifests.
Most of this has only run on synthetic data and never on Kubernetes.

**Pending:** a real data snapshot, running on Kubernetes with HDFS, distributed
hourly speed products, forecasting and the course report. See
[course requirements](docs/course-requirements.md) for what is still missing.
A module name or diagram is not proof that a capability is implemented.

## Run the existing local reference

Python 3.11 or newer:

```sh
python3 -m streaming.replay data/sample_measurements.jsonl
python3 -m unittest discover -s tests -v
```

Some tests skip when optional dependencies are absent. To install the collector
dependencies and run the broader unit suite:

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
| `collectors/` | Source adapters, polling, jobs, captured responses, outbox |
| `streaming/` | Reference semantics, Spark processing and quality experiments |
| `database/` | MongoDB schemas and persistence |
| `config/` | Development configuration and disabled quality example |
| `data/` | Small fixtures; generated outputs are ignored |
| `tests/` | Unit/contract tests, often using external-service fakes |
| `api/`, `dashboard/` | FastAPI service and React dashboard |
| `ml/` | Forecasting; implementation pending |
| `deploy/` | K3s manifests and the Spark-on-Kubernetes image |
| `docs/` | Design, contracts, phase gates, runbooks and historical assets |
| `compose.yaml` | Existing local service profiles |
