# Mining the Global Open-Source Software Ecosystem — Final Report

**Course:** Big Data Storage and Processing (Capstone Project 3 — School of Information and Communication Technology, HUST)  
**Repository:** `mining-opensource-project`  
**Team:** Nguyễn Trí Hiếu (Owner A), Phạm Gia Linh (Owner B), Nguyễn Đăng Long (Owner C)  
**Course Brief:** [BDSP_6_Project_Topics_2026-2.pdf](reference/BDSP_6_Project_Topics_2026-2.pdf)  
**Architecture Decision Log:** [docs/decisions.md](decisions.md)  
**Measurement Ledger:** [results/experiments.csv](../results/experiments.csv)

---

## 1. Problem Statement, Business Question, and Dataset

### 1.1 Business Question

> *How can a scalable data platform characterize the evolution of the open-source ecosystem and detect repositories or communities whose activity is changing rapidly?*

Public GitHub activity is emitted as heterogeneous, semi-structured JSON events (pushes, pull requests, issues, reviews, forks, stars, releases, and branch/tag operations) with event-specific nested `payload` structures. Processing this stream at tens to hundreds of millions of events requires:
1. Preserving immutable raw `.json.gz` archives with verifiable provenance and idempotent ingestion.
2. Enforcing a strict common-column contract while isolating event-type schema heterogeneity.
3. Transforming raw JSON into columnar Iceberg/Parquet tables for distributed Spark aggregation and low-latency Trino/Superset analytics.
4. Quantifying storage efficiency, partitioning trade-offs, scale-out behavior (10M → 50M → 100M+ events), Spark execution plans, and worker fault tolerance.

### 1.2 Dataset & Measured Scope

All data is sourced directly from [GH Archive](https://www.gharchive.org/) hourly public `.json.gz` archives and processed end-to-end by our own pipeline (no hosted copy is queried):

- **1-hour schema & contract inspection (`S0-SCHEMA-001`, `run_id=dd27e9bc-4213-4747-8873-56e99f600e94`):** Hour `2024-01-01-0` (`74,527,660` bytes compressed, `503,253,982` bytes uncompressed, `153,619` events across `15` event types, `0` malformed lines, `0` duplicate `event_id`s). Evidence: [issue_1_sample.json](../results/issue_1_sample.json), [schema_fields.csv](../results/schema_fields.csv), [event_types.csv](../results/event_types.csv).
- **24-hour capacity measurement (`S0-SOURCE-001`, `run_id=3897b146-315a-4e48-9c97-15fe18358d9e`):** Full UTC day `2024-01-01-0` to `2024-01-01-23` (`1,811,820,137` bytes compressed, `3,879,843` events). Based on this observed day, linear capacity planning (`D-010`) selected a 30-day target window (`2024-01-01-0` to `2024-01-30-23`, planning assumption `116,395,290` events / `54,354,604,110` bytes compressed) within a `64 GiB` (`68,719,476,736` bytes) raw budget. Evidence: [issue_3_capacity.json](../results/issue_3_capacity.json).
- **Full distributed pipeline & 100M+ scale dataset (`ISSUE-15` `run_id=d0742e25-78a0-4e21-a2c2-7719026362c2`, `ISSUE-16` `run_id=cb886e31-1743-4a9f-b659-9c9a5ee7a817`, `EXP-023` `run_id=3d60e4a1-3408-4485-b79f-1dbc42c56c05`):** 22 consecutive UTC days (`2024-01-01` to `2024-01-22`, `528` hours) ingested and processed through Bronze, Silver, and Gold on the `k3d` cluster:
  - `bronze.events`: `102,592,512` rows
  - `silver.events` (globally deduplicated): `102,592,407` rows (`105` duplicate `event_id`s removed, `0` conflicts)
  - All 8 `gold.*` tables: derived from `102,592,407` events across `22` UTC days.

---

## 2. System Architecture & Major Decisions

### 2.1 End-to-End Architecture

The platform follows the course reference architecture deployed on Kubernetes (`k3d` cluster `gh`, namespace `gh`, 1 server + 2 agent nodes; `D-012`, `D-014`, `D-017`):

```text
GH Archive (.json.gz)
   └─▶ Ingestion (src/gh_ecosystem/ingest.py, manifest + SHA-256 verification)
          └─▶ MinIO S3 (raw/ bucket)
                 └─▶ Spark 3.5.5 (jobs/build_bronze.py)
                        └─▶ Iceberg v2 / Parquet (bronze/ bucket, JDBC Postgres catalog)
                               └─▶ Spark 3.5.5 (jobs/build_silver.py)
                                      └─▶ Iceberg v2 / Parquet (silver/ bucket)
                                             └─▶ Spark 3.5.5 (jobs/build_gold.py)
                                                    └─▶ Iceberg v2 / Parquet (gold/ bucket)
                                                           └─▶ Trino 484 (shared JDBC catalog)
                                                                  └─▶ Superset 4.1.2 Dashboard
```

### 2.2 Key Architectural Decisions & Justification

All major decisions are logged in [docs/decisions.md](decisions.md) (`D-001`–`D-026`):

1. **Kubernetes (`k3d`) over Docker Compose (`D-012`):** The course brief requires Kubernetes or a cloud environment. `k3d` runs a multi-node cluster (`k3d-gh-server-0`, `k3d-gh-agent-0`, `k3d-gh-agent-1`; [issue_2_smoke.json](../results/issue_2_smoke.json)) with separate MinIO, PostgreSQL, Spark Master/Workers, Trino, and Superset pods, enabling real pod-level fault injection (`kubectl delete pod`).
2. **Shared Iceberg JDBC Catalog (`D-005`, `D-014`, `D-017`):** Spark 3.5.5 (Iceberg 1.10.0) and Trino 484 share a single Iceberg JDBC catalog (`gh_ecosystem`) backed by PostgreSQL (`iceberg_tables`, `iceberg_namespace_properties`), with zone-isolated MinIO buckets (`raw`, `bronze`, `silver`, `gold`). Rejected: separate catalogs per engine or reading JSONL directly from Trino.
3. **Config-Driven Local/Cluster Parity (`D-005`, `D-016`):** All bucket names, paths, memory limits, and scale knobs come from `config/*.yml` (`config/dev.yml`, `config/local.yml`, `config/contract-cluster.example.yml`, `config/exp-023-cluster.example.yml`). The same Python package (`src/gh_ecosystem/`) and Spark driver jobs (`jobs/*.py`) execute locally and on `k3d` via `CONFIG=...` without code changes.
4. **Unified Spark Submission & Trino Cross-Verification (`D-017`):** `src/gh_ecosystem/spark_submit.py` provides one parameterized runner (`--job bronze|silver|gold|exp-*`) that automatically verifies row and event counts in Trino after Spark writes before recording evidence.

---

## 3. Event Schema & Raw-to-Curated Transformation

### 3.1 Event Contract & Schema Inspection

The schema contract is formally specified in [src/gh_ecosystem/event_contract_v1.json](../src/gh_ecosystem/event_contract_v1.json) (`D-002`, `D-003`):
- **Common fields observed across 100% of events in `S0-SCHEMA-001`:** `id` (`string`), `type` (`string`), `actor` (`object`), `repo` (`object`), `payload` (`object`), `public` (`boolean`), `created_at` (`string`, UTC ISO-8601).
- **Nullable field:** `org` was missing in `128,230` of `153,619` events (`83.47%`) and present in `25,389` events (`16.53%`), so `org_id` is explicitly nullable while all other common fields are non-null.
- **Event type distribution:** `15` event types observed in `2024-01-01-0`, dominated by `PushEvent` (`110,370`, `71.85%`), `CreateEvent` (`12,107`), `PullRequestEvent` (`9,613`), `IssueCommentEvent` (`7,161`), `IssuesEvent` (`3,964`), `DeleteEvent` (`3,408`), and `WatchEvent` (`3,400`).

### 3.2 Raw → Bronze → Silver Transformation (`D-002`, `D-003`, `D-015`, `D-018`, `D-026`)

1. **Ingestion (`src/gh_ecosystem/ingest.py`, `D-009`, `D-019`):** Downloads hourly `.json.gz` archives, verifies gzip integrity and SHA-256 checksums, tracks state (`ok`, `pending`, `failed`) in `manifest.csv`, and enforces `capacity.raw_budget_bytes` before downloading.
2. **Bronze (`jobs/build_bronze.py`, `D-015`):** Spark reads `.json.gz`, validates common fields on executors against `event_contract_v1.json` (failing fast on malformed records rather than silent coercion), extracts typed common columns (`event_id`, `event_type`, `actor_id`, `repo_id`, `org_id`, `created_at` UTC), and preserves `payload` as a raw JSON string along with `ingested_at` and `source_file` (canonical archive URL). Bronze retains source duplicates and overwrites affected UTC days idempotently while preserving other archives on the same day.
3. **Silver (`jobs/build_silver.py`, `src/gh_ecosystem/silver/driver.py`, `D-018`, `D-026`):**
   - **Global Deduplication (`silver.events`):** Deduplicates globally by `event_id` using earliest `ingested_at`, then `source_file`, then canonical payload hash. In `D-026`, `silver/driver.py` was optimized to a 2-branch deduplication that avoids hashing/shuffling the `99.9%+` unique rows, logging any true `event_id` payload collisions into `silver.conflicts`.
   - **Typed Event-Specific Tables:** Extracts nested `payload` fields using native Spark SQL `from_json` (replacing Python RDDs for 100M+ scale) into `silver.push_events` plus the `10` mandatory event-specific tables (`create_events`, `delete_events`, `fork_events`, `issue_comment_events`, `issues_events`, `pull_request_events`, `pull_request_review_comment_events`, `pull_request_review_events`, `release_events`, `watch_events`).
   - **Schema Evolution Handling (`D-026`):** Real GH Archive events occasionally contain hidden/empty `payload = '{}'` (e.g., `IssueCommentEvent event_id=34634096758`). Typed Silver tables apply `ALTER TABLE ... DROP NOT NULL` on payload-derived columns so valid events are preserved rather than dropped or silently coerced.

---

## 4. Storage & Schema Design

| Zone | Table(s) | Grain | Partitioning | Write Strategy |
|---|---|---|---|---|
| **Raw** | `.json.gz` archives | 1 UTC hour / file | `YYYY-MM-DD-H` | Immutable, SHA-256 manifest (`D-009`) |
| **Bronze** | `bronze.events` | 1 row / raw event | `days(created_at)` | Per-day idempotent replace (`D-015`) |
| **Silver** | `silver.events`, `silver.conflicts`, 11 typed tables | 1 row / unique `event_id` | `days(created_at)` | Global atomic `overwrite(true)` (`D-017`, `D-018`) |
| **Gold** | 8 analytical tables (`gold.*`) | `event_date`, `(event_date, event_type)`, `(event_date, repo_id)`, or `(event_date, event_hour, event_type)` | `event_date` | Global atomic `overwrite(true)` (`D-017`, `D-020`, `D-022`) |

All Bronze, Silver, and Gold tables use **Apache Iceberg v2** backed by **Parquet** on MinIO (`s3://{zone}/{entity}`). Curated storage footprint for the 24-hour sample (`2024-01-01`, `3,879,843` raw/bronze events, `3,879,837` silver events; raw `.json.gz` `1,811,820,137` bytes) is `2,701,181,401` bytes total across all curated Iceberg zones (`bronze`, `silver`, `gold`: `1,169,154,591` bytes in `bronze.events`, `1,169,131,225` bytes in `silver.events`, `0` bytes in `silver.conflicts`, plus typed Silver and Gold tables; `ISSUE-18` `run_id=9b99cf9b-b063-4932-a476-32a431424b27`).

---

## 5. Distributed Analytics & Serving

All 8 mandatory Gold tables are implemented in pure Spark SQL (zero Python UDFs) across `src/gh_ecosystem/gold/activity.py`, `src/gh_ecosystem/gold/metrics.py` (`D-022`), and `src/gh_ecosystem/gold/community.py` (`D-020`), and verified in both Spark and Trino (`ISSUE-16`, `run_id=cb886e31-1743-4a9f-b659-9c9a5ee7a817`, `102,592,407` events):

| Gold Table | Mandatory Analytic Covered | Grain | 102.6M Run Row Count (Spark = Trino) |
|---|---|---|---|
| `gold.event_volume_daily` | Event volume by type over time | `(event_date, event_type)` | `330` |
| `gold.active_repositories_daily` | Active repositories over time | `event_date` | `22` |
| `gold.temporal_activity` | Temporal activity distribution (UTC hour `0..23`) | `(event_date, event_hour, event_type)` | `7,920` |
| `gold.repository_activity_daily` | Unique contributors & Push/Issue/PR/Fork patterns | `(event_date, repo_id)` | `17,295,224` |
| `gold.contributor_concentration_daily` | Contributor concentration (`top_contributor_share`, `contributor_hhi`) | `(event_date, repo_id)` | `17,295,224` |
| `gold.repository_growth_daily` | Repository growth trajectories & fast-growth ranking (`growth_rank`) | `(event_date, repo_id)` | `17,295,224` |
| `gold.issue_pr_relationships_daily` | Issue-to-PR cross-references & closing links (`#N`, `fixes/closes/resolves`) | `(event_date, repo_id)` | `572,346` |
| `gold.community_development_daily` | **Student-defined metric:** new vs. returning contributors | `(event_date, repo_id)` | `17,295,224` |

### Key Analytical Design Choices
- **Hash-Based Contributor Concentration (`D-022`):** `gold.contributor_concentration_daily` computes `top_contributor_share = max(actor_events) / sum(actor_events)` and Herfindahl–Hirschman Index `contributor_hhi = sum(actor_events^2) / sum(actor_events)^2` via a single-pass hash aggregation over `(event_date, repo_id, actor_id)` → `(event_date, repo_id)` instead of an expensive `Window` sort.
- **Calendar-Day Growth Self-Join (`D-020`):** `gold.repository_growth_daily` joins `prev.event_date + 1 = curr.event_date` instead of `LAG()`, preventing false growth comparisons across inactive days, and ranks deterministically via `(relative_growth IS NULL ASC, relative_growth DESC, event_count DESC, repo_id ASC)`.
- **Student-Defined Community Metric (`D-020`):** `gold.community_development_daily` tracks `active_contributors`, `new_contributors` (first appearance of `actor_id` in `repo_id` within the loaded snapshot), `returning_contributors`, and `new_contributor_share`. *Known limitation:* newness is bounded by the ingested window (day 1 of any snapshot has `new_contributor_share = 1.0`).
- **Issue-to-PR Linking (`D-020`):** Extracts same-repository `#N` references and closing keywords from `silver.pull_request_events` and `silver.issue_comment_events` (`pull_request_url IS NOT NULL`) using normalized regexes, left-joining `silver.issues_events` to report `observed_issue_match_count` without dropping links to issues created prior to the window.

---

## 6. Dashboard

The Superset serving layer is declaratively defined in [src/gh_ecosystem/serving_spec.py](../src/gh_ecosystem/serving_spec.py), backed by 8 Trino queries in [k8s/superset/queries.sql](../k8s/superset/queries.sql), and provisioned idempotently via `make serve` (`k8s/superset/bootstrap.py`; `D-023`).

- **Dashboard:** `GH Ecosystem — Mandatory Analytics` (`slug: gh-ecosystem-mandatory-analytics`), containing 8 charts mapped 1-to-1 to the 8 Gold datasets, with native UTC `Event Date` and `Repository ID` filters.
- **Verification (`results/issue_19_serving.json`):** `make serve` verified all 8 Gold tables and all 8 `query_pack` SQL queries in Trino (`event_volume_by_type`: 15 rows, `active_repositories_daily`: 1 row, `temporal_activity_hourly`: 15 rows, and 50 rows each for the 5 `LIMIT 50` repo-level queries on the smoke hour `2024-01-01-0`).
- **Visual Evidence:** [results/issue_19_dashboard.png](../results/issue_19_dashboard.png).

---

## 7. System Experiments & Quantitative Results

### 7.1 Raw JSON vs. Parquet/Iceberg Storage & Scan Benchmark (`EXP-001`, `#21`)

Measured on `2024-01-01` (`24` hours, `3,879,843` events) via `make exp EXP=EXP-001` (`run_id=8601a72c-8608-4ddb-8bda-036ad03da926`, [src/gh_ecosystem/bench_storage_scan.py](../src/gh_ecosystem/bench_storage_scan.py)):

| Metric | Raw `.json.gz` / Uncompressed JSON | Iceberg / Parquet (`11` files) | Ratio / Speedup |
|---|---:|---:|---|
| Storage size | `1,811,820,137` B (`.json.gz`) / `12,876,438,167` B (raw) | `1,169,279,309` B | **`1.55×`** smaller vs `.json.gz`; **`11.01×`** smaller vs raw JSON |
| Bytes per event | `3,318.80` B (uncompressed) | `301.37` B | **`11.01×`** reduction |
| Full scan time | `9.637` s (`402,610` events/s) | `9.304` s (`417,014` events/s) | `1.04×` faster |
| Projected scan time | `4.216` s | `2.174` s | **`1.94×`** faster (column pruning) |
| Analytical query (cold) | `4.772` s | `1.101` s | **`4.34×`** faster |
| Analytical query (warm) | `4.346` s | `2.738` s | **`1.59×`** faster (`result_parity = 1`) |

Columnar Parquet + Iceberg reduces storage by `11.01×` over raw JSON (`1.55×` even over gzipped JSON) and accelerates projected column scans and cold analytical queries (`4.34×`).

### 7.2 Partition Layout A/B & Compaction (`EXP-022`, `#22`, `D-024`)

Evaluated on `gh_ecosystem.silver.events` (`468,585` events, `2` UTC days `2024-01-01..2024-01-02`, `15` event types) comparing **Layout A** `days(created_at)` vs. **Layout B** `(days(created_at), event_type)` before and after Iceberg `binpack` compaction (`target-file-size-bytes = 128 MiB`, `write_tasks = 32` on cluster, `run_id=c2418a71-230f-4906-8772-dbfb5dbde11f`, [issue_22_partition_ab_cluster.json](../results/issue_22_partition_ab_cluster.json)):

- **Small-file & skew explosion before compaction:** `day_raw` produced `64` files (`avg=2.37 MiB`, `0` files `< 1 MiB`, `skew=1.40×`), whereas `day_type_raw` produced `958` files (`avg=0.14 MiB`, `930/958 = 97.1%` small files down to `3.0 KiB`, `skew=7.44×`), making full-day query `q_day_all` **`4.16×` slower** (`7.389s` vs `1.777s`).
- **Compaction impact & limits:** `binpack` compaction reduced `day` from `64 → 2` files (`11.610s`, `avg=74.79 MiB`, `0%` small files, `q_day_all` `1.777s → 0.591s`), and `day_type` from `958 → 30` files (`19.830s`, `q_day_all` `7.389s → 0.543s`). However, because compaction cannot merge across partition boundaries, `day_type_compacted` permanently retained **`15×` more files** (`30` vs `2`), `19/30` (`63.3%`) files `< 1 MiB` (smallest `8.0 KiB`), and `7.77×` partition skew.
- **Pruning trade-off:** For a rare event filter (`ForkEvent`, `1,520` events), `day_type_compacted` scanned `0.61 MiB` (`1` file, `0.214s`) vs `105.13 MiB` (`0.247s`) on `day_compacted`; for dominant `PushEvent` (`211,021` events), scan savings shrank (`28.33 MiB` vs `105.13 MiB`). Because event-type queries are already served by typed Silver tables (`D-018`) and Gold tables, production `silver.events` keeps `days(created_at)` + periodic compaction.

### 7.3 Scale-Out (10M → 50M → 100M+ Events) & Spark Execution Plan (`EXP-023`, `#23`, `D-026`)

Executed via `make exp EXP=EXP-023` on `k3d-gh` (`2` workers, `4` total cores, `executor_memory=1536m`, `driver_memory=1g`, `shuffle_partitions=128`) running `daily_repo_activity_and_contributor_hhi_top50` over `gh_ecosystem.silver.events` (`run_id=3d60e4a1-3408-4485-b79f-1dbc42c56c05`, [issue_23_scale_cluster.json](../results/issue_23_scale_cluster.json); byte summaries below use SI decimal `MB`/`GB` with exact byte counts in parentheses):

| Scale Slice | Window (UTC) | Events | Wall Time | Throughput | Files Scanned / Skipped | Scan Bytes | Shuffle Read/Write | Mem / Disk Spill | Tasks (`p50` / `max` / `skew`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| `scale_10m` | `2024-01-01..03` (3d) | `12,998,995` | `8.780 s` | `1,480,476` ev/s | `32` / `215` | `4.02 GB` (`4,022,419,823` B) | `121.16 MB` (`121,158,363` B) | `0 B` / `0 B` | `45` (`457 ms` / `2,533 ms` / `5.54×`) |
| `scale_50m` | `2024-01-01..12` (12d) | `54,648,153` | `34.353 s` | `1,590,792` ev/s | `135` / `112` | `17.16 GB` (`17,162,329,450` B) | `529.57 MB` (`529,572,653` B) | `2.70 GB` (`2,696,935,552` B) / `0.35 GB` (`353,106,917` B) | `145` (`335 ms` / `11,289 ms` / `33.70×`) |
| `scale_100m` | `2024-01-01..22` (22d) | `102,592,407` | `46.694 s` | `2,197,117` ev/s | `247` / `0` | `31.29 GB` (`31,294,148,876` B) | `978.99 MB` (`978,985,397` B) | `4.81 GB` (`4,806,668,992` B) / `0.65 GB` (`652,001,236` B) | `262` (`319 ms` / `8,192 ms` / `25.68×`) |

- **Sublinear Wall Time / Superlinear Throughput:** Scaling data **`7.89×`** (`13.0M → 102.6M`) increased wall time by only **`5.32×`** (`8.780s → 46.694s`), raising throughput **`1.48×`** (`1.48M → 2.20M` events/s) as fixed Iceberg planning and stage overhead amortized over larger batches and AQE coalesced shuffle partitions cleanly.
- **Execution Plan & Dominant Cost Analysis:** The AQE `finalPhysicalPlan()` consists of `BatchScan gh_ecosystem.silver.events` (pushing `created_at` partition filters and pruning `payload` to read only 4 columns: `event_type`, `actor_id`, `repo_id`, `created_at`) → 2 wide-shuffle stages (`Exchange hashpartitioning(event_date, repo_id, actor_id, 128)` → `Exchange hashpartitioning(event_date, repo_id, 128)`) with `AQEShuffleRead coalesced` → 4 `HashAggregate` operators → `TakeOrderedAndProject(limit=50)`.
  - Compared to an earlier under-provisioned `2 cores / 512m` baseline on `bronze.events` (`run_id=bfefdb10-b46c-4fcc-aab6-b991f6921de9`, `216.245s` at `102.6M` with `9.58 GB` total spill where **spill** dominated), upgrading to `4 cores / 1536m` cut `102.6M` runtime by **`4.63×`** (`216.245s → 46.694s`), eliminated spill at `13.0M`, nearly halved spill at `102.6M` (`9.58 GB → 5.46 GB`), and shifted the dominant cost to **two-stage wide shuffle** (`978.99 MB` read/write).

### 7.4 Fault Injection & Recovery (`EXP-024`, `#24`, `D-025`)

Executed via `make fault CONFIG=config/contract-cluster.example.yml` (`src/gh_ecosystem/fault.py`, `run_id=94fe1d01-3f18-410e-905e-b99f45af089b`, [issue_24_fault.json](../results/issue_24_fault.json)) while running the `gold` Spark job over the 1-hour `gh_ecosystem.silver.events` dataset (`153,619` events):

1. **Injection:** Driver job `fault-gold-c41fb912` entered active execution, then worker pod `spark-worker-64fb5b85c-lgv56` was terminated (`kubectl delete pod ... --wait=false`).
2. **Detection & Replacement:** Spark driver detected the lost executor (`worker lost: 10.42.0.21:35279 got disassociated`) in **`2.592` s** (`detection_seconds`). Kubernetes Deployment brought up replacement pod `spark-worker-64fb5b85c-cwvww` to `Ready` in **`18.845` s** (`worker_ready_seconds`).
3. **Task Rescheduling & Atomic Commit:** Spark Standalone rescheduled lost tasks and completed the atomic Iceberg overwrites in **`129.035` s** (`recovery_seconds`; total wall time **`135.680` s** vs **`109.675` s** on the clean rerun `gold-8f75220b00`).
4. **Idempotency & Data Integrity:** Trino cross-verification after fault recovery and after clean rerun (`after_fault_counts == after_rerun_counts`) confirmed exact parity across all `8` Gold tables (`gold.event_volume_daily`: `15` rows / `153,619` events; `gold.temporal_activity`: `15` rows / `153,619` events; `gold.repository_activity_daily`: `59,125` rows / `153,619` events; `idempotent = 1`).

---

## 8. Limitations, Rejected Alternatives, and Reproducibility

### 8.1 Known Limitations
- **Snapshot-bounded new contributors:** `gold.community_development_daily.new_contributors` identifies first appearances within the loaded `silver.events` window rather than all-time GitHub history (`D-020`).
- **Same-repo Issue–PR regex matching:** `gold.issue_pr_relationships_daily` captures explicit same-repository `#N` references and closing keywords; cross-repo links (`owner/repo#N`) are excluded by design (`D-020`).
- **Local `k3d` resource ceiling:** `EXP-023` scaled to `22` days (`102,592,407` events, `>100M` threshold) on the `k3d` cluster; extending to 30+ days (~116M) or 6 months uses the exact same `CONFIG` mechanism when larger cluster storage/RAM is attached.

### 8.2 Summary of Rejected Alternatives
- **Docker Compose only (`D-012`):** Rejected; does not satisfy Kubernetes deployment or pod-level fault-recovery testing.
- **Parsing `payload` into a monolithic struct in Bronze (`D-002`) or silent type coercion (`D-018`):** Rejected; causes brittle failures or silent data loss across heterogeneous event types.
- **Partitioning `silver.events` by `(days(created_at), event_type)` (`D-024`):** Rejected; caused `97.1%` small files pre-compaction and `63.3%` permanent small files + `7.77×` skew post-compaction.
- **Python UDFs in Gold aggregations (`D-020`, `D-022`):** Rejected; native Spark SQL keeps execution on JVM/Catalyst/AQE at 100M+ scale.
- **Using `LAG()` for daily growth (`D-020`):** Rejected; silently compares non-consecutive calendar dates when a repository has inactive days.

### 8.3 Reproducibility (`make` Entrypoints)

All steps run through `Makefile` targets with `CONFIG=config/local.yml` (local) or `CONFIG=config/contract-cluster.example.yml` (cluster):

```bash
make doctor                                  # Verify Docker, k3d, kubectl, Python prerequisites
make up                                      # Provision k3d cluster, MinIO, Postgres, Spark, Trino, Superset
make all FROM=2024-01-01-0 TO=2024-01-01-23 CONFIG=config/local.yml  # Ingest -> Bronze -> Silver -> Gold
make serve CONFIG=config/local.yml           # Verify Trino Gold tables + queries, bootstrap Superset dashboard
make exp EXP=EXP-001 CONFIG=config/dev.yml   # Storage/scan benchmark -> results/experiments.csv
make exp EXP=EXP-022 CONFIG=config/contract-cluster.example.yml  # Partition A/B & compaction
make exp EXP=EXP-023 CONFIG=config/exp-023-cluster.example.yml   # Scale 10M->50M->100M+ & plan
make fault CONFIG=config/contract-cluster.example.yml            # Worker kill & idempotent recovery
make test                                    # Unit & contract tests
make check                                   # Verify markdown allowlist
```

---

## 9. Rubric-to-Evidence Mapping

| Rubric Criterion (Weight) | Report Section | Code / Config Evidence | Artifact / Measurement Evidence |
|---|---|---|---|
| **Data-engineering architecture (15%)** | §2 | [k8s/](../k8s/), [Makefile](../Makefile), [spark_submit.py](../src/gh_ecosystem/spark_submit.py), [decisions.md](decisions.md) (`D-004`–`D-017`) | [issue_2_smoke.json](../results/issue_2_smoke.json), [issue_18_acceptance.json](../results/issue_18_acceptance.json) (`ISSUE-18`) |
| **Semi-structured data handling (15%)** | §3 | [event_contract_v1.json](../src/gh_ecosystem/event_contract_v1.json), [ingest.py](../src/gh_ecosystem/ingest.py), [build_bronze.py](../jobs/build_bronze.py), [silver/driver.py](../src/gh_ecosystem/silver/driver.py), [silver/events.py](../src/gh_ecosystem/silver/events.py) | [issue_1_sample.json](../results/issue_1_sample.json), [schema_fields.csv](../results/schema_fields.csv), [event_types.csv](../results/event_types.csv), [issue_15_silver_cluster.json](../results/issue_15_silver_cluster.json) (`S0-SCHEMA-001`, `ISSUE-13`, `ISSUE-15`) |
| **Storage and schema design (15%)** | §4, §7.2 | [event_contract_v1.json](../src/gh_ecosystem/event_contract_v1.json), [partition_experiment.py](../src/gh_ecosystem/partition_experiment.py), [decisions.md](decisions.md) (`D-002`–`D-004`, `D-024`) | [issue_22_partition_ab_cluster.json](../results/issue_22_partition_ab_cluster.json), [issue_22_partition_ab.json](../results/issue_22_partition_ab.json) (`EXP-022`, `ISSUE-18`) |
| **Distributed analytics (15%)** | §5 | [gold/activity.py](../src/gh_ecosystem/gold/activity.py), [gold/metrics.py](../src/gh_ecosystem/gold/metrics.py), [gold/community.py](../src/gh_ecosystem/gold/community.py), [gold/driver.py](../src/gh_ecosystem/gold/driver.py) | [issue_16_gold_cluster.json](../results/issue_16_gold_cluster.json), [issue_17_gold_cluster.json](../results/issue_17_gold_cluster.json) (`ISSUE-14`, `ISSUE-16`, `ISSUE-17`) |
| **Storage-format experiments (15%)** | §7.1, §7.2 | [bench_storage_scan.py](../src/gh_ecosystem/bench_storage_scan.py), [run_exp_001.py](../jobs/run_exp_001.py), [experiments.py](../src/gh_ecosystem/experiments.py) | [experiments.csv](../results/experiments.csv) (`EXP-001` `run_id=8601a72c-8608-4ddb-8bda-036ad03da926`, `EXP-022`) |
| **Scalability and fault tolerance (15%)** | §7.3, §7.4 | [scale_experiment.py](../src/gh_ecosystem/scale_experiment.py), [run_exp_023.py](../jobs/run_exp_023.py), [fault.py](../src/gh_ecosystem/fault.py), [exp-023-cluster.example.yml](../config/exp-023-cluster.example.yml) | [issue_23_scale_cluster.json](../results/issue_23_scale_cluster.json) (`EXP-023`), [issue_24_fault.json](../results/issue_24_fault.json) (`EXP-024`) |
| **Dashboard (5%)** | §6 | [serving_spec.py](../src/gh_ecosystem/serving_spec.py), [queries.sql](../k8s/superset/queries.sql), [bootstrap.py](../k8s/superset/bootstrap.py), [serving.py](../src/gh_ecosystem/serving.py) | [issue_19_serving.json](../results/issue_19_serving.json), [issue_19_dashboard.png](../results/issue_19_dashboard.png) |
| **Report, reproducibility and presentation (5%)** | §8, §9 | [report.md](report.md), [README.md](../README.md), [Makefile](../Makefile), [decisions.md](decisions.md) | `make check`, [experiments.csv](../results/experiments.csv), [issue_3_capacity.json](../results/issue_3_capacity.json) |
