# Mining the Global Open-Source Software Ecosystem

Capstone project 3 — **Big Data Storage and Processing** (School of Information and Communication
Technology, HUST). Team of 3.

Focus: semi-structured JSON, schema design, columnar storage and distributed aggregation.

## Business question

How can a scalable data platform characterize the evolution of the open-source ecosystem and detect
repositories or communities whose activity is changing rapidly?

## Dataset

[GH Archive](https://www.gharchive.org/) hourly public GitHub events (`.json.gz`), processed from the
raw archives ourselves. Recommended scope: 6–24 months, ~30–80 GB. The baseline for the required scale
experiments is 30 days (`2024-01-01-0` to `2024-01-30-23`, ~116M events, ~54 GB compressed); extend
toward 6 months when storage allows. Querying a hosted copy alone does not satisfy the project.

## Reference architecture

```
GH Archive -> Ingestion -> MinIO/S3/HDFS -> Raw JSON -> Spark -> Iceberg/Parquet -> Trino -> Superset
```

Deployment must run on Kubernetes or a cloud environment; a single-machine Docker Compose setup is not
sufficient. Major architecture decisions are recorded in [docs/decisions.md](docs/decisions.md).

## Repository layout (planned)

```
config/          environment config, no hardcoded paths or buckets
src/             package gh_ecosystem: ingest, bronze, silver, gold, serving
jobs/            thin spark-submit entrypoints that call src/
k8s/             manifests / Helm for the cluster deployment
notebooks/       scratch exploration only, never imported by jobs/
results/         experiment measurements (CSV) and generated plots
docs/            decisions log + final report
docs/reference/  course brief and other material to read
```

Data is never committed. The cluster target is MinIO/S3 for the raw, bronze, silver and gold zones;
local ingestion keeps a gitignored raw cache until the MinIO upload lands with the platform issue.

## Team ownership

| Responsibility | A — Data Ingestion & Semi-Structured | B — Distributed Processing & Data Model | C — Platform, Serving & Reliability |
|---|---|---|---|
| Technical axis | Semi-structured data engineering: JSON parsing, schema evolution, columnar encoding, file sizing | Distributed compute: data modeling, partitioning, shuffle/skew, scale-out | Distributed storage and serving: catalog consistency, Trino performance, fault recovery |
| System slice (code) | `src/gh_ecosystem/ingest.py`, `jobs/build_bronze.py`, `src/gh_ecosystem/silver/events.py`, `src/gh_ecosystem/gold/activity.py`, `src/gh_ecosystem/storage/parquet.py`, event schema | `jobs/build_silver.py` (common/typed), `jobs/build_gold.py` (driver), `src/gh_ecosystem/gold/community.py`, silver/gold schemas, partitioning | `k8s/`, MinIO, Iceberg, Trino, Superset, Spark runtime/packaging, `experiments.py`, `fault.py`, serving SQL |
| Hard problems owned | Nested `payload` extraction, malformed/unknown events, schema evolution, Parquet sizing/compaction, ingest idempotency | Dedup keys, partition pruning vs small files, shuffle/skew, join strategy, 10M→100M scale-out | Spark↔Trino catalog consistency, Trino query performance, worker failure/recovery, reproducibility |
| Mandatory analytics | Event volume by type/time; active repositories; temporal distribution | Unique contributors; Push/Issue/PR/Fork patterns; repository growth; contributor concentration | Issue-to-PR relationships; fast-growth detection; student-defined community metric |
| Experiments | JSON vs Parquet (size/scan/latency); Parquet file sizing/compaction; ingest/bronze throughput | Partition layouts A/B; representative query at 10M/50M/100M; Spark execution plan/skew | Trino query performance; fault injection/recovery; measurement harness; cross-check |
| Reviews | B | C | A |
| Members | Nguyễn Trí Hiếu | Phạm Gia Linh | Nguyễn Đăng Long |

Report writing, rubric evidence and end-to-end review are shared by all three owners: everyone contributes,
reviews and can explain the full pipeline.

**Hand-off contracts**

- Bronze contract: A owns `ingest.py` and `build_bronze.py`; `bronze.events` keeps `payload` as a string. A owns event-specific extraction in `silver/events.py`; B owns common silver and the gold driver. Shared schema changes require A + B review.
- Local parity: A and B develop against `config/local.yml` and a 1–2 day fixture; the same code runs on the cluster through `CONFIG`, with no local-only paths.
- Catalog: Spark and Trino share one Iceberg JDBC catalog on a dedicated Postgres database; changes are recorded in `docs/decisions.md`.

**Team rules**

- Reviews are executable: the reviewer runs the acceptance command and checks the CSV row, not just the diff.
- Merge to `main` through a pull request with at least one approval and the `ci` check; do not push directly.
  The repository owner can bypass for an emergency, but the normal path is review first.
- Every owner can run the full `make` pipeline and explain the end-to-end flow.
- Integration work rotates; no owner is the permanent integrator.

## How to run

Copy the local config once, then use `CONFIG=config/local.yml` for local runs:

```bash
cp config/contract-local.example.yml config/local.yml
make help
make inspect HOUR=2024-01-01-0 CONFIG=config/local.yml
make measure-source CONFIG=config/local.yml
make ingest HOUR=2024-01-01-0 CONFIG=config/local.yml
make status
make test
make check
```

`inspect`, `contract-check`, `measure-source`, `capacity-check`, `ingest`, `bronze`, `silver`, `gold`,
`all`, `serve`, `exp`, `fault`, `status`, `doctor`, `up`, `down` and `test` are implemented.
`config/dev.yml` is the tracked default; `config/local.yml` is gitignored and may override it.

`make up` needs Docker plus `k3d` and `kubectl`, creates the local `gh` cluster with one server and two
agents, and starts MinIO, Spark, Trino and Superset inside it. It checks ports 9000/8080/8088, uploads and
downloads the smoke hour, and writes `results/issue_2_smoke.json`; it needs about 4 GiB free memory.
Run `make doctor` first, and `make down` to delete the cluster. Cluster secrets are generated on the
first run and are not committed.

### Serving & Dashboard Runbook

`make serve` verifies all 8 Gold tables and all 8 queries in `k8s/superset/queries.sql` against Trino,
provisions the idempotent Superset dashboard (`gh-ecosystem-mandatory-analytics`) via
`k8s/superset/bootstrap.py`, and writes execution evidence to `results/issue_19_serving.json`.

To run locally against the smoke cluster:

```bash
make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0
```

To open the Superset dashboard in a browser (the k3d services use ClusterIP without host port mappings):

1. Forward port `8088` to the Superset service:
   ```bash
   make dashboard CONFIG=config/local.yml
   ```
2. Retrieve the generated `admin` password:
   ```bash
   kubectl -n gh get secret superset-secret -o jsonpath='{.data.SUPERSET_ADMIN_PASSWORD}' | base64 -d; echo
   ```
3. Open `http://localhost:8088/superset/dashboard/gh-ecosystem-mandatory-analytics/` and sign in as `admin`.

For the AWS deployment, start the loopback forwarder from the EC2 checkout after boot:

```bash
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-host CONFIG=/etc/gh/runtime-long-run.yml
```

To automatically refresh stale k3d node kubelet TLS certificates (when Docker reassigns bridge IPs after an EC2 stop/start) and restart the loopback forwarder on boot:

```bash
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-boot-enable CONFIG=/etc/gh/runtime-long-run.yml
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-recover CONFIG=/etc/gh/runtime-long-run.yml
```

### AWS Cloud Reproducibility (`k3d-gh-aws` on EC2 + S3)

All cloud resources, pipeline stages, isolated demo runs, and experiments are reproducible through `make` using `config/aws-*.example.yml` (copied and filled in with your account/bucket/EC2 settings):

1. **Preflight, Infrastructure & Host Bootstrap:**
   ```bash
   make aws-preflight CONFIG=config/aws-pipeline.example.yml
   make aws-plan CONFIG=config/aws-bootstrap.example.yml
   make aws-apply CHANGE_SET=gh-ecosystem-review CONFIG=config/aws-bootstrap.example.yml
   make aws-bootstrap CONFIG=config/aws-bootstrap.example.yml
   ```
2. **Full Pipeline & Serving (`gh` namespace / `iceberg` catalog):**
   ```bash
   make all FROM=2024-01-01-0 TO=2024-01-31-23 CONFIG=/etc/gh/runtime-long-run.yml
   make serve CONFIG=/etc/gh/runtime-long-run.yml SMOKE_HOUR=2024-01-01-0
   ```
3. **Boot Auto-Recovery & Browser Dashboard Access (after any EC2 stop/start):**
   - Enable once on EC2 (automatically refreshes stale k3d kubelet TLS certs after Docker IP reassignment and starts `gh-superset-port-forward.service` on `127.0.0.1:8088`):
     ```bash
     sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-boot-enable CONFIG=/etc/gh/runtime-long-run.yml
     ```
   - To start the stopped EC2 and open Superset in a browser from Windows PowerShell (or via AWS Console → EC2 → Instances → select instance → **Instance state → Start instance**, wait ~2 minutes):
     ```powershell
     aws login --profile gh-project --region ap-southeast-2
     aws ec2 start-instances --instance-ids <instance-id> --profile gh-project --region ap-southeast-2
     # Wait ~2 minutes for gh-aws-boot-recover.service, then open the SSM tunnel:
     aws ssm start-session --target <instance-id> --region ap-southeast-2 --profile gh-project --document-name AWS-StartPortForwardingSession --parameters "portNumber=8088,localPortNumber=8088"
     ```
   - Open `http://localhost:8088/superset/dashboard/gh-ecosystem-mandatory-analytics/` in your browser (sign in as `admin`).
4. **Isolated Live Demo (`gh-demo` namespace / `iceberg_demo` catalog):**
   ```bash
   sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-reset CONFIG=/etc/gh/runtime-demo-hour.yml APPLY=1
   sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-run CONFIG=/etc/gh/runtime-demo-hour.yml FROM=2024-01-01-0 TO=2024-01-01-0
   ```
5. **Experiments & Fault Recovery (`results/experiments.csv`):**
   ```bash
   make exp EXP=EXP-001 CONFIG=config/dev.yml
   make exp EXP=EXP-022 CONFIG=config/contract-cluster.example.yml
   make exp EXP=EXP-023 CONFIG=config/exp-023-cluster.example.yml
   sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make fault CONFIG=/etc/gh/runtime-fault-demo.yml
   ```

On your laptop, keep this tunnel open while using the dashboard. Install the AWS CLI and Session Manager plugin first. Use `PY=python` on Windows if your Python executable is named `python`.

```powershell
make dashboard DASHBOARD_MODE=ssm INSTANCE_ID=<instance-id> AWS_REGION=<region> AWS_PROFILE=gh-owner PY=python
```

Replace the instance and region placeholders before running the command. Set `DASHBOARD_PORT` if the laptop's port 8088 is already in use, then use that port in the dashboard URL.

#### Operations & Maintenance

- **Restart vs Rebuild from Scratch:**
  - *Restart Superset pod* (`kubectl -n gh rollout restart deploy/superset`): retains the `superset-data` PVC; rerun `make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0` to verify existing IDs stay intact.
  - *Rebuild from scratch* (`make down && make up SMOKE_HOUR=2024-01-01-0 CONFIG=config/local.yml`): destroys and recreates MinIO, Trino, Spark, and Superset PVCs; follow with `make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/local.yml && make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0` to repopulate Gold tables and dashboard assets.
- **Adding a Chart:** Add the Gold table / chart spec in `src/gh_ecosystem/serving_spec.py` (`GOLD_TABLES` and `CHART_SPECS`), append the matching `-- @query: <key>` query in `k8s/superset/queries.sql`, update `tests/test_serving.py`, and rerun `make serve`.
- **Debugging a Failed Dataset or Chart:** Run the corresponding query from `k8s/superset/queries.sql` directly in Trino, verify Gold tables were produced by `make gold`, rerun `make serve` to force dataset schema refresh (`PUT /api/v1/dataset/{id}`), and inspect Superset logs with `kubectl -n gh logs deploy/superset --tail=100`.

### Fault Injection & Recovery Runbook

`make fault` validates a cluster Spark configuration (`spark.master` starting with `spark://` and `spark.job_timeout_seconds > 0`), submits a Gold driver Job (`fault-gold-<id>`), deletes one Ready `spark-worker` pod mid-execution, measures detection/worker-ready/recovery timings, runs a clean Gold idempotency re-run verified via Trino, writes `results/issue_24_fault.json`, and appends `EXP-024` rows to `results/experiments.csv`.

- **Prerequisites:**
  - Cluster running (`make up`)
  - `silver.events` populated (e.g., `make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/contract-cluster.example.yml`)
  - At least one `spark-worker` pod Ready:
    ```bash
    kubectl -n gh get pods -l app=spark-worker
    ```
- **Reproduce:**
  ```bash
  make fault CONFIG=config/contract-cluster.example.yml
  ```
- **Inspect during/after failure:**
  - Watch worker termination and Deployment replacement:
    ```bash
    kubectl -n gh get pods -l app=spark-worker -w
    ```
  - List driver Jobs (`fault-gold-<id>`) and inspect driver logs for executor/task loss (`ExecutorLost` / task retry) and `GOLD_RESULT=`:
    ```bash
    kubectl -n gh get jobs
    kubectl -n gh logs job/<driver_job>
    ```
  - Check persisted evidence in `results/issue_24_fault.json` and `EXP-024` rows in `results/experiments.csv`.
- **Manual recovery if interrupted:**
  - Confirm the worker Deployment is healthy:
    ```bash
    kubectl -n gh rollout status deploy/spark-worker
    ```
  - Inspect Jobs and delete any stale or failed driver Job by name (driver Jobs created by `spark_submit.cluster_job` have no `app` label, so delete by `<driver_job>` name rather than `-l`; deleting the Job also cleans up its owner-referenced `-input` ConfigMap):
    ```bash
    kubectl -n gh get jobs
    kubectl -n gh delete job <driver_job>
    ```
  - Re-run Gold cleanly (idempotent overwrite):
    ```bash
    make gold CONFIG=config/contract-cluster.example.yml
    ```

## Documentation rules

- Root holds exactly two markdown files: this one and [AGENTS.md](AGENTS.md).
- The course brief is [docs/reference/BDSP_6_Project_Topics_2026-2.pdf](docs/reference/BDSP_6_Project_Topics_2026-2.pdf).
- Working notes, decisions and results go to [docs/decisions.md](docs/decisions.md) and `results/`.
- The final report is written once, at the end, in `docs/report.md`.
