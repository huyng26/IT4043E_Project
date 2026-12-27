# Urban Air Quality Processing and Forecasting

A coursework project that collects global **PM2.5** (OpenAQ v3) and **weather** (Open-Meteo) data, introduces controlled data defects for quality evaluation, and runs a **Lambda Architecture on Kubernetes (K3s)**:

- **Ingestion & Messaging:** Python collectors with durable MongoDB job queues/outbox → **Apache Kafka**
- **Speed Layer (provisional live state):** **Spark Structured Streaming** (`streaming.speed`) → **MongoDB**
- **Immutable Archive:** Python/Spark raw Kafka archiver (`streaming.archive`) → **HDFS** (Parquet + manifests)
- **Batch, Quality & ML Layers:** On-demand Spark jobs for **batch reconciliation** (`streaming.batch`), **paired normal/noisy quality experiments**, **PM2.5 forecasting** (`ml/` — Spark MLlib `GBTRegressor`), **scale benchmarks**, and **GraphFrames station graph** (`bench/`)
- **Serving & Observability:** **FastAPI** (`api/`) + **React/Vite/TypeScript Dashboard** (`dashboard/`) + optional **Prometheus & Grafana** monitoring (`deploy/k3s/monitoring/`)

---

## Documentation index

| Need | Document |
| --- | --- |
| What actually runs today | [Current implementation](docs/current-state.md) |
| Scope, design decisions, components, and data flow | [Architecture and system design](docs/architecture.md) |
| Deployment topology, budgets, and Azure/K3s runbook | [Deployment and operations](docs/deployment.md) |
| Collectors, OpenAQ/Open-Meteo, and frozen snapshots | [Collector guide](docs/collectors.md) |
| Streaming, raw archiver, and diagnostic Spark demos | [Streaming guide](docs/streaming.md) |
| Batch views and per-key serving resolver | [Batch & serving](docs/batch-serving.md) |
| Quality rules and paired normal/noisy experiments | [Data quality](docs/data-quality.md) |
| PM2.5 forecasting pipeline and evaluation | [Forecasting](docs/forecasting.md) |
| Course requirements and phase gate status | [Course requirements](docs/course-requirements.md) |
| User workflows | [Use cases](docs/use-cases.md) |
| Phase implementation plan | [Phase plan](docs/implementation-plan.md) |
| Contributing (branches, tests, PRs) | [Contributing](CONTRIBUTE.md) |
| Coding agent workflow | [Agent workflow](docs/agent-workflow.md) |
| Full documentation map | [Documentation index](docs/README.md) |

---

## Prerequisites & sizing

- **Python:** 3.11 or newer (`pyproject.toml` extras: `collectors`, `streaming`, `ml`, `api`, `bench`, `deploy`)
- **Containers / K8s:** Docker with BuildKit (`docker-buildx`), K3s (`v1.34.13+k3s1`), `kubectl`
- **OpenAQ v3 API key:** required for live air-quality ingestion (Open-Meteo requires no key)
- **Cluster hardware:**
  - **2-node cluster (recommended for full distributed evidence):** Two 4-vCPU / 16-GiB Ubuntu 24.04 VMs (`node a` + `node b`), each with a 128 GiB data disk mounted at `/data`. Runs 2 HDFS DataNodes (replication 2), MongoDB on `node b`, and 2 Spark executors spread across both nodes.
  - **1-node VM / local rehearsal:** One 4-vCPU / 16-GiB VM (`node a`) with `/data` disk (or `k3d` locally via [deploy/local/README.md](deploy/local/README.md)). Uses HDFS replication 1 and 1 Spark executor.

---

## Local development & testing

### 1. Host reference replay & unit tests

```sh
python3 -m streaming.replay data/sample_measurements.jsonl
python3 -m unittest discover -s tests -v
```

Install optional extras in a virtual environment to run the broader host test suite:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[collectors,api,deploy]'
PYTHONPATH=.:tests .venv/bin/python -m unittest discover -s tests -v
```

### 2. Spark & GraphFrames container tests

Build the Spark test image and run the full Python suite (including Spark/MLlib/GraphFrames tests):

```sh
DOCKER_BUILDKIT=1 docker build -f Dockerfile.spark -t urban-air-quality-spark:local .
DOCKER_BUILDKIT=1 docker build -f deploy/docker/Dockerfile.spark-test -t urban-air-quality-spark-test:local deploy/docker
docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src \
  -e PYTHONPATH=/src:/src/tests -e URBAN_AIR_SPARK_TESTS=1 \
  urban-air-quality-spark-test:local \
  python -m unittest discover -s tests -v
```

### 3. API & Dashboard tests

```sh
# API tests inside the API container (includes pymongo + FastAPI)
DOCKER_BUILDKIT=1 docker build -f api/Dockerfile -t urban-air-quality-api:local .
docker run --rm -v "$PWD":/src:ro -w /src -e PYTHONPATH=/app:/src/tests \
  urban-air-quality-api:local \
  python -m unittest discover -s /src/tests -p test_api_core.py -v

# Dashboard TypeScript check + Vitest (or run directly if Node >= 22.12 is installed)
DOCKER_BUILDKIT=1 docker build --target build -t urban-air-quality-dashboard-build:local dashboard
docker run --rm \
  -v "$PWD/dashboard/src:/repo/dashboard/src:ro" \
  -v "$PWD/dashboard/package.json:/repo/dashboard/package.json:ro" \
  -v "$PWD/dashboard/tsconfig.json:/repo/dashboard/tsconfig.json:ro" \
  -v "$PWD/dashboard/vite.config.ts:/repo/dashboard/vite.config.ts:ro" \
  -v "$PWD/tests/fixtures/api:/repo/tests/fixtures/api:ro" \
  urban-air-quality-dashboard-build:local \
  sh -c "ln -s /app/node_modules /repo/dashboard/node_modules && cd /repo/dashboard && npm run check && npm test"
```

### 4. Local Docker Compose (development only)

[compose.yaml](compose.yaml) provides development profiles (`kafka`, `collectors`, `pipeline`, `quality`). Copy `.env.example` to `.env`, set `OPENAQ_API_KEY`, and run a profile (for example `docker compose --profile pipeline up --build`). Use Kubernetes (below) for the full HDFS + Spark-on-K8s architecture.

The Compose `pipeline` profile runs `streaming.spark` for source projections only.
The Compose `quality` profile uses the original PM2.5-only experiment job. To verify
hourly products or paired PM2.5 and weather runs, follow the
[K3s speed job instructions](docs/streaming.md#one-engine-two-scopes).

---

## Hosting on Kubernetes (K3s)

For Azure VM provisioning scripts (`create.sh`, `start.sh`, `stop.sh`, `sync.sh`), see [deploy/azure/](deploy/azure/) and [docs/deployment.md](docs/deployment.md). Below is the step-by-step host setup on Ubuntu 24.04 VMs.

### Step 1: Prepare the data disk and install K3s

On **Node A** (`bigdata1`):

1. **Check if the 128 GiB data disk is pre-mounted at `/mnt`:**
   Azure cloud images often mount the data disk at `/mnt`. If `findmnt /mnt` shows your empty 128 GiB disk (e.g. `/dev/sda` containing only `lost+found`), unmount it and remove its `/mnt` line from `/etc/fstab` before running `bootstrap-node.sh` (otherwise `bootstrap-node.sh` leaves it in `/etc/fstab` and skips mounting `/data`):

   ```sh
   ls -la /mnt
   sudo umount /mnt
   sudo cp /etc/fstab /etc/fstab.pre-urban-air
   sudo sed -i '\|/mnt|d' /etc/fstab
   ```

2. **Bootstrap Node A (mounts `/data`, tunes sysctl/THP/chrony, installs K3s server & Docker):**

   ```sh
   cd ~/IT4043E_Project
   NODE_IP="$(hostname -I | awk '{print $1}')"
   deploy/vm/bootstrap-node.sh a --node-ip "$NODE_IP" --server-ip "$NODE_IP"
   ```

   - Export `KUBECONFIG` in your shell profile so `kubectl` uses `~/.kube/config` instead of root-only `/etc/rancher/k3s/k3s.yaml`:
     ```sh
     export KUBECONFIG="$HOME/.kube/config"
     printf '\nexport KUBECONFIG="$HOME/.kube/config"\n' >> ~/.bashrc
     ```
   - **If behind an outbound `HTTPS_PROXY`:** ensure `/etc/systemd/system/k3s.service.env` also sets `NO_PROXY='127.0.0.0/8,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,localhost,.svc,.cluster.local'` (and `no_proxy`), then `sudo systemctl restart k3s`, so `kubectl logs` and `kubectl port-forward` reach kubelet directly.
   - **If deploying single-node (1 VM only):** create the MongoDB volume directory on Node A:
     ```sh
     sudo mkdir -p /data/urban-air/mongodb
     sudo chown 999:999 /data/urban-air/mongodb
     ```

3. **(2-node cluster only) Join Node B:**
   Copy `/var/lib/rancher/k3s/server/node-token` and `~/.ssh/node_link.pub` from Node A to Node B, then run on Node B:

   ```sh
   cd ~/IT4043E_Project
   deploy/vm/bootstrap-node.sh b \
     --server-ip <NODE_A_PRIVATE_IP> \
     --node-ip <NODE_B_PRIVATE_IP> \
     --token-file ~/node-token \
     --authorize-key-file ~/.ssh/node_link.pub
   ```

   Verify on Node A: `kubectl get nodes -L urban-air/node` shows both nodes `Ready` with labels `a` and `b`.

### Step 2: Build & import the container images

All K3s manifests use `imagePullPolicy: Never`, so images must be imported into K3s's `k8s.io` containerd namespace on every node.

- **2-node cluster (builds on Node A and imports into both Node A and Node B):**
  ```sh
  cd ~/IT4043E_Project
  deploy/vm/build-images.sh --peer-ip <NODE_B_PRIVATE_IP> --peer-user "$USER"
  ```
- **1-node cluster (`--no-peer`):**
  ```sh
  cd ~/IT4043E_Project
  deploy/vm/build-images.sh --no-peer
  ```
  Or build/import manually:
  ```sh
  DOCKER_BUILDKIT=1 docker build -t urban-air-quality-crawler:local .
  DOCKER_BUILDKIT=1 docker build -f Dockerfile.spark -t urban-air-quality-spark:local .
  DOCKER_BUILDKIT=1 docker build -f deploy/docker/Dockerfile.spark-k8s -t urban-air-quality-spark-k8s:local deploy/docker
  DOCKER_BUILDKIT=1 docker build -f api/Dockerfile -t urban-air-quality-api:local .
  DOCKER_BUILDKIT=1 docker build -t urban-air-quality-dashboard:local dashboard

  for img in urban-air-quality-crawler:local urban-air-quality-spark-k8s:local urban-air-quality-api:local urban-air-quality-dashboard:local; do
    docker save "$img" | sudo k3s ctr -n k8s.io images import -
  done
  ```

### Step 3: Create the namespace and secrets

Create `~/urban-air-secrets/` with restrictive permissions (`umask 077`) from the templates in `deploy/k3s/secrets/`:

```sh
umask 077 && mkdir -p ~/urban-air-secrets
for name in mongo-admin mongo-app mongo-reader openaq; do
  cp "deploy/k3s/secrets/$name.env.example" "$HOME/urban-air-secrets/$name.env"
done
```

Edit the 4 `.env` files in `~/urban-air-secrets/`:
- `mongo-admin.env`: set `MONGO_INITDB_ROOT_PASSWORD`, `APP_PASSWORD`, and `READER_PASSWORD` (use alphanumeric/hex passwords such as `openssl rand -hex 20` so URLs need no percent-encoding).
- `mongo-app.env`: replace `<APP_PASSWORD>` in `MONGO_URI=mongodb://urban_air_app:<APP_PASSWORD>@mongodb:27017/?authSource=admin`.
- `mongo-reader.env`: replace `<READER_PASSWORD>` in `MONGO_URI=mongodb://urban_air_reader:<READER_PASSWORD>@mongodb:27017/?authSource=admin`.
- `openaq.env`: set `OPENAQ_API_KEY=<YOUR_OPENAQ_V3_API_KEY>`.

Create the namespace and Kubernetes secrets:

```sh
kubectl apply -f deploy/k3s/namespace.yaml
for name in mongo-admin mongo-app mongo-reader openaq; do
  kubectl -n urban-air create secret generic "$name" --from-env-file="$HOME/urban-air-secrets/$name.env"
done
```

### Step 4: Deploy the stack and run one-time initialization

Grant one-time permission to format an empty HDFS NameNode, apply the stack, wait for all 3 init jobs, and remove the bootstrap flag:

```sh
kubectl -n urban-air create configmap hdfs-bootstrap --from-literal=HDFS_ALLOW_FORMAT=true

# For 2-node cluster:
deploy/k3s/scripts/preflight.sh
kubectl apply -k deploy/k3s

# OR for 1-node VM (see Troubleshooting if Kustomize v5 reports a ../.. cycle or init-hdfs waits for 2 DataNodes):
# kubectl apply -k deploy/k3s/overlays/single-node

kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=15m
kubectl -n urban-air delete configmap hdfs-bootstrap
```

### Step 5: Start live data ingestion

The collector deployment starts at `0` replicas so two crawlers never share one OpenAQ key. Scale it to `1` when ready:

```sh
kubectl -n urban-air scale deployment/collector --replicas=1
kubectl -n urban-air get pods -o wide
kubectl -n urban-air logs deployment/collector --tail=30
```

Verify archived raw data is arriving in HDFS:

```sh
kubectl -n urban-air exec deployment/archiver -- sh -c 'python -m streaming.archive verify --root "$ARCHIVE_ROOT" --dataset live'
```

---

## Optional system monitoring (Grafana & Prometheus)

An optional, bounded monitoring overlay (`~0.23` vCPU / `~0.58 GiB` requests) lives in [deploy/k3s/monitoring/](deploy/k3s/monitoring/kustomization.yaml) and deploys Prometheus, Grafana (`12.2.0`), `node-exporter`, `kube-state-metrics`, `kafka-exporter`, and `pipeline_exporter.py`.

> **Note:** `node-exporter` uses `hostNetwork` and read-only host mounts (`/proc`, `/sys`, `/`). If `namespace/urban-air` enforces `pod-security.kubernetes.io/enforce: baseline`, allow it first (`kubectl label ns urban-air pod-security.kubernetes.io/enforce=privileged pod-security.kubernetes.io/warn=baseline --overwrite`).

```sh
# Deploy monitoring
kubectl apply -k deploy/k3s/monitoring
kubectl -n urban-air get pods -l app.kubernetes.io/part-of=urban-air-monitoring -o wide

# Remove monitoring later to free CPU/RAM headroom before heavy Batch/ML jobs
kubectl delete -k deploy/k3s/monitoring
```

Grafana opens directly (anonymous Viewer access, no login needed) with provisioned system dashboards covering Node CPU/memory/disks (`/data` vs `/`), Pod memory/OOM risk/restarts, Kafka/Archive/Speed lag, HDFS health, MongoDB sizes, and Spark executor heap/tasks/GC.

---

## Accessing UIs & MongoDB from your laptop

Every Kubernetes `Service` is `ClusterIP`-only; nothing is exposed publicly. Access UIs and MongoDB over an **SSH tunnel** to `127.0.0.1` on Node A.

### Option A: Automated Azure tunnel script

From your laptop (configured with `deploy/azure/config.env`):

```sh
deploy/azure/tunnel.sh --monitoring
```

### Option B: Manual loopback port-forwards on Node A + SSH tunnel

On **Node A**, forward the desired services on `127.0.0.1` (or run this via a systemd unit so it stays up across reconnects):

```sh
for entry in \
  "dashboard:8080:8080" \
  "api:8000:8000" \
  "spark-speed-ui:4040:4040" \
  "spark-history:18080:18080" \
  "hdfs-namenode:9870:9870" \
  "mongodb:27017:27017" \
  "grafana:3000:3000" \
  "prometheus:9090:9090"; do
  IFS=: read -r svc local_p target_p <<< "$entry"
  (until kubectl -n urban-air port-forward --address 127.0.0.1 "service/${svc}" "${local_p}:${target_p}"; do sleep 5; done) &
done
wait
```

On your **laptop**, open the SSH tunnel:

```sh
ssh -N \
  -L 8080:127.0.0.1:8080 \
  -L 8000:127.0.0.1:8000 \
  -L 3000:127.0.0.1:3000 \
  -L 9090:127.0.0.1:9090 \
  -L 4040:127.0.0.1:4040 \
  -L 18080:127.0.0.1:18080 \
  -L 9870:127.0.0.1:9870 \
  -L 27017:127.0.0.1:27017 \
  <USER>@<NODE_A_IP>
```

| Local address | Service | Notes |
| --- | --- | --- |
| `http://localhost:8080` | **React Dashboard** | Monitoring, Comparison, Data Quality, Forecast views |
| `http://localhost:8000/api/docs` | **FastAPI Swagger Docs** | Health check at `/health/ready` |
| `http://localhost:3000` | **Grafana** | When monitoring overlay is deployed |
| `http://localhost:9090` | **Prometheus** | When monitoring overlay is deployed |
| `http://localhost:4040` | **Spark Speed UI** | Live micro-batches and executors |
| `http://localhost:18080` | **Spark History Server** | Completed Batch/ML/Benchmark Spark runs |
| `http://localhost:9870` | **HDFS NameNode UI** | Browse `/urban-air` Parquet archives & checkpoints |
| `127.0.0.1:27017` | **MongoDB Compass** | Read-only URI below (no SQL DB; DBeaver not needed) |

**MongoDB Compass connection string (read-only user):**

```text
mongodb://urban_air_reader:<READER_PASSWORD>@127.0.0.1:27017/?authSource=admin&directConnection=true
```

*(Logical databases: `urban_air_quality`, `urban_air_quality_collector`, `urban_air_quality_quality`.)*

---

## Running on-demand Spark, ML & benchmark jobs

Run heavy Spark jobs **one at a time** with `--pause-speed` so they do not compete with `spark-speed` for executor CPU/memory (`--pause-speed` automatically resumes `spark-speed` afterward):

```sh
deploy/k3s/scripts/run-job.sh batch --pause-speed --timeout 60m
deploy/k3s/scripts/run-job.sh spark-demos --pause-speed
deploy/k3s/scripts/run-job.sh archive-experiment
deploy/k3s/scripts/run-job.sh speed-experiment --pause-speed
deploy/k3s/scripts/run-job.sh ml --pause-speed --timeout 90m
deploy/k3s/scripts/run-job.sh bench/generate --pause-speed
deploy/k3s/scripts/run-job.sh bench --pause-speed --timeout 120m
deploy/k3s/scripts/run-job.sh graph --pause-speed
```

*(Note: `ml` training requires at least 7 days / `--min-span-hours 168` of continuous PM2.5 history for chronological train/validation/test splits with ≥ 24 h purge gaps; see [docs/forecasting.md](docs/forecasting.md).)*

---

## Operations, updates & shutdown

### Health checks & evidence capture

```sh
deploy/k3s/scripts/check-health.sh          # pods, disk %, Kafka/archive/speed lag, dirty keys
deploy/vm/post-boot-check.sh                # verify /data mounts, K3s, and node labels after reboot
deploy/k3s/scripts/collect-evidence.sh --label <session-name>
```

### Rebuilding & redeploying after `git pull`

When updating `api/` or `dashboard/`:

```sh
DOCKER_BUILDKIT=1 docker build -f api/Dockerfile -t urban-air-quality-api:local .
DOCKER_BUILDKIT=1 docker build -t urban-air-quality-dashboard:local dashboard
docker save urban-air-quality-api:local | sudo k3s ctr -n k8s.io images import -
docker save urban-air-quality-dashboard:local | sudo k3s ctr -n k8s.io images import -

# On a single-node VM with monitoring running, scale api 0 -> 1 so RollingUpdate doesn't hit CPU request limits:
kubectl -n urban-air scale deployment/api --replicas=0
kubectl -n urban-air wait --for=delete pod -l app.kubernetes.io/name=api --timeout=60s
kubectl -n urban-air scale deployment/api --replicas=1
kubectl -n urban-air rollout restart deployment/dashboard
kubectl -n urban-air rollout status deployment/api deployment/dashboard --timeout=2m
```

### Graceful shutdown & restart

1. **Before stopping/deallocating VMs**, pause writers so Kafka/HDFS/MongoDB flush cleanly:
   ```sh
   kubectl -n urban-air scale deployment/collector deployment/spark-speed deployment/archiver --replicas=0
   ```
2. **Deallocate Azure VMs** (a Linux `poweroff` alone still bills Azure compute):
   ```sh
   deploy/azure/stop.sh
   ```
3. **On restart:** `/data` auto-mounts via `/etc/fstab` (`UUID=...`), `k3s` starts all pods automatically without reformatting HDFS (`hdfs-namenode` preserves existing `/data/name/current/VERSION`), and scaling writers back to `1` resumes from MongoDB/Kafka/HDFS checkpoints.

---

## Troubleshooting

| Symptom | Cause & Fix |
| --- | --- |
| `kubectl` fails with `permission denied` on `/etc/rancher/k3s/k3s.yaml` | Export `KUBECONFIG="$HOME/.kube/config"` (created by `bootstrap-node.sh`). |
| `kubectl logs` fails with `socks connect ... :10250 connection refused` | `HTTPS_PROXY` is set in `/etc/systemd/system/k3s.service.env` without `NO_PROXY` for private/cluster CIDRs (`127.0.0.0/8,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,localhost,.svc,.cluster.local`). Add `NO_PROXY`/`no_proxy` and restart `k3s`. |
| `mongodb-0` crashes with `Linux kernel versions 6.19 and newer has a known incompatibility` | Known MongoDB `8.0.34` check (`SERVER-121912`) on newer Ubuntu Azure kernels (e.g. `7.0.0-azure`). Bump the pinned image in [deploy/k3s/mongodb.yaml](deploy/k3s/mongodb.yaml) to `mongo:8.0.40@sha256:409c6c0c62512e19f2b24460e17d5114ed147d555ef4b782d72c902cb816c81c`. |
| `kubectl apply -k deploy/k3s/overlays/single-node` fails with `cycle detected` | Kustomize v5+ forbids an overlay inside `deploy/k3s/` from referencing ancestor `../..`. Copy the overlay outside `deploy/k3s/` (e.g. `deploy/local/single-node`) with `resources: [../../k3s]`. |
| `init-hdfs` times out on 1-node cluster | [deploy/k3s/config/init-hdfs.sh](deploy/k3s/config/init-hdfs.sh) checks for 2 live DataNodes by default. Make the threshold configurable (`HDFS_MIN_DATANODES="${HDFS_MIN_DATANODES:-2}"`) and set `HDFS_MIN_DATANODES=1` in the single-node overlay. |
| `node-exporter` blocked by `PodSecurity "baseline:latest"` | Label the namespace (`kubectl label ns urban-air pod-security.kubernetes.io/enforce=privileged pod-security.kubernetes.io/warn=baseline --overwrite`) before applying `deploy/k3s/monitoring`. |

---

## Agreed constraints

- Azure credit: USD 100; **maximum planned spend: USD 80**.
- Operating window: 14 days, about 6–8 hours/day; deallocate VMs between sessions.
- Candidate deployment: two 4-vCPU / 16-GiB Linux VMs with K3s, subject to pricing, quota, and measured capacity.
- Paired **normal/noisy** experiments from the same frozen snapshot, covering **both PM2.5 and weather**.
- PM2.5 forecasting is core; GraphFrames analysis is optional.
- Preserve source data, keep fault labels outside processing, and compare chronological forecasts against persistence.

---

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
| `docs/` | Design, contracts, phase gates, runbooks, evidence handoffs, and historical assets |
| `compose.yaml` | Local Docker Compose development profiles |
