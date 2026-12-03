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
| Scope and design decisions | [System design](docs/system-design.md) |
| Components and data flow | [Architecture](docs/architecture.md) |
| User workflows | [Use cases](docs/use-cases.md) |
| Implement the next slice | [Phase plan](docs/implementation-plan.md) |
| Start a feature (branches, tests, PRs) | [Contributing](CONTRIBUTE.md) |
| Assign work to a coding agent | [Agent workflow](docs/agent-workflow.md) |
| Find contracts and runbooks | [Documentation index](docs/README.md) |

**Implemented:** collectors, durable collection state/outbox, Kafka publication,
live Spark-to-MongoDB fact projection, and a PM2.5 quality experiment runnable
locally or through Compose. Multisource snapshot export/import is available for
frozen inputs; see the [snapshot guide](docs/collectors.md#frozen-multisource-snapshots--p13p14).

**Pending:** weather quality experiments, Kubernetes, HDFS archive, distributed
hourly aggregation, batch reconciliation, product API/dashboard and forecasting.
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
[quality handoff](docs/quality-handoff.md) for current service commands.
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
| `api/`, `ml/`, `dashboard/quality/` | Product extension points; implementation pending |
| `docs/` | Design, contracts, phase gates, runbooks and historical assets |
| `compose.yaml` | Existing local service profiles |
