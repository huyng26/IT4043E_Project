# P3 handoff: Kubernetes manifests and raw archive

**Task/commit:** P3.1, P3.3–P3.6 on `feat/p3-k3s-raw-archive`, based on `01426c4`,
2026-12-07. **The P3 gate is open:** nothing has run on Kubernetes.

## Implemented behavior

| Task | Result |
| --- | --- |
| P3.1 | `deploy/k3s` manifests, secret templates, volume layout, image lock, Spark image |
| P3.2 | Not started: no cluster or cloud resource was created |
| P3.3 | Kafka, MongoDB, HDFS (1 + 2, replication 2) and idempotent init Jobs, as manifests |
| P3.4 | Client-mode Spark driver with two spread executor pods, as configuration |
| P3.5 | `streaming/archive.py`: `run`, `verify`, `cutoff` |
| P3.6 | Opt-in integration harness; preflight script; install/start/stop runbook |
| P3.7 | Not started: needs a running cluster |

[Deployment](../deployment.md) explains the manifests and submission method,
[operations](../deployment.md#operations) has all commands.

## Contract versions and choices

- Interfaces A (cutoff document) and B (Parquet row) are v1 and unchanged. Archive
  manifest schema is v1.
- `manifest_id` is a 12-digit sequence number. Publishing the next number is the
  compare-and-swap, and each writer publishes an empty claim manifest at startup.
- `topic_epoch` is Kafka's own topic ID. An operator-acknowledged loss continues as
  `<topic id>+<label>`. A cutoff can therefore list several ranges for one topic.
- A live archive's `run_id` is always `live`. An experiment namespace archives the
  complete offset range of its topic, including other runs on it, so a batch must
  still filter by the wrapper's run ID.
- The collector has zero replicas by default, to prevent a second crawler.
- No existing behavior, topic, rule or schema changed. `pyproject.toml` gains the
  optional `deploy` extra (PyYAML) for manifest checks.

## Commands and results, 2026-12-07

| Check | Result |
| --- | --- |
| `.venv/bin/python -m unittest discover -s tests` (3.11, `.[collectors]` + PyYAML) | 315 tests OK, 4 skips (3 opt-in Spark, 1 opt-in integration) |
| `python3 -m unittest discover -s tests` (system 3.14, no collector extras) | 283 tests OK, 22 optional-dependency skips |
| `python -m streaming.replay --strict data/sample_measurements.jsonl` | Exit 0 |
| Archive + integration tests in the Spark 3.5.8/Java 17 image against real Kafka 3.9.1 | 53 tests OK, no skips |
| Six original integration tests with HDFS 3.3.4 (1 NameNode, 2 DataNodes in one container) | OK; the later writer-fencing test also passed there |
| `run`, `verify`, `cutoff` CLI against that Kafka and HDFS | All exit 0 |
| `kustomize build` + `kubeconform -strict`, Kubernetes 1.34 schemas | 40 resources valid |
| MongoDB 8.0.34 with the user and schema scripts | Schemas created twice; reader cannot write; anonymous access denied |
| 14 deliberate breakages (gap, fencing, checksum, retry, format guard, ...) | Each made a test fail |

All containers were temporary, isolated and memory-limited. Python 3.13 was not
available locally; CI covers it.

## Known limitations

- No pod was ever scheduled. The executor entrypoint was started by hand and loaded
  Spark's Kubernetes backend, but driver-to-executor traffic, RBAC, volumes, probes
  and `preflight.sh` are untested.
- The `apache/hadoop:3.3.6` image (0.9 GB) was not pulled; its config is unproven.
  Lost-node recovery was not tested.
- API and dashboard manifests assume P6's images; the batch Job assumes P5's command
  line, and that it honors `SPARK_MASTER` or leaves the Spark master unset.
- CI does not install PyYAML, so the structural manifest tests skip there. The
  exposure, pinning, secret and script tests do run.
- The archiver writes one small file per topic per minute and reads the whole
  manifest chain at startup. Fine for two weeks; longer use needs compaction.
- Lost records can also surface as Spark's own error (exit 1) instead of exit 3.
- Compose does not create `quality_replay_normal`/`_noisy`; only the cluster does.

## Next bounded task

P3.2: bring the stack up on a two-node K3s, correct the runbook, then record executor
placement, HDFS block placement, a restart with data intact, and P3.7 measurements.
