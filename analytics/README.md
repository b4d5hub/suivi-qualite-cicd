# Analytics Module — Gold Hudi Tables, DORA Metrics & MLlib

## 1. Overview & Architecture

This folder (`analytics/`, owned by **Kamal**) implements the **Gold analytics** layer on top of the Silver Hudi tables produced by the Lakehouse module:

1. **Spark SQL Gold tables** in Apache Hudi (`COPY_ON_WRITE`, unpartitioned) for build success, duration, workflow summary and flaky jobs.
2. **DORA indicators** (deployment frequency, lead time, summary KPIs) derived from `silver_deployments`.
3. **MLlib build-failure prediction** for the `CI - Node.js` workflow (Logistic Regression + Random Forest).

```text
+-----------------------------------------------------------------------------------+
|                   Silver Hudi tables (Lakehouse module, Mohamed)                  |
|   silver_builds (7,438)  |  silver_tests (22,744)  |  silver_deployments (303)    |
+------------------------------+----------------------------------------------------+
                               |
                               | Spark batch read (format("hudi")) via s3a://
                               v
+-----------------------------------------------------------------------------------+
|                Gold Hudi tables: s3a://cicd-lakehouse/gold/<table>                |
|                                                                                   |
|  gold_metrics.py                                                                  |
|   - gold_build_success_daily       (482)                                          |
|   - gold_build_workflow_summary    (90)                                           |
|   - gold_build_duration_daily      (482)                                          |
|   - gold_flaky_jobs                (73)                                           |
|  gold_dora.py                                                                     |
|   - gold_dora_deployments_daily    (54)                                           |
|   - gold_dora_deployments_weekly   (7)                                            |
|   - gold_dora_lead_time            (144)                                          |
|   - gold_dora_summary              (10)                                           |
|  ml_failure.py                                                                    |
|   - gold_ml_failure_metrics        (2)                                            |
|   - gold_ml_failure_predictions    (726 = 363 test rows x 2 models)              |
+------------------------------+----------------------------------------------------+
                               |
                               v
                    Airflow orchestration (Youssef) / Grafana dashboard
```

### Directory Layout

```text
analytics/
├── .gitattributes          # LF line endings for *.sh (Linux containers)
├── Dockerfile              # Spark 3.5.1 + numpy/pandas required by PySpark MLlib
├── README.md               # This file
├── compose.analytics.yml   # One-shot Spark container, reuses ingestion_default + lakehouse Ivy cache
├── submit.sh               # Central spark-submit wrapper (Hudi 0.15.0 / Spark 3.5.1 / hadoop-aws 3.3.4)
├── run_all.sh              # Full Gold pipeline + verification
├── src/
│   ├── gold_config.py      # Paths, thresholds, test-job classifier regexes
│   ├── gold_common.py      # Silver loader, Gold Hudi upsert writer, Gold reader
│   ├── gold_metrics.py     # Success rate, duration, flaky jobs
│   ├── gold_dora.py        # DORA deployment frequency / lead time / summary
│   └── ml_failure.py       # MLlib failure prediction for CI - Node.js
└── tools/
    ├── inspect_silver.py   # Read-only Silver inventory (profiling helper)
    └── verify_gold.py      # Asserts Gold row counts, keys, distributions, ML metrics
```

---

## 2. Prerequisites

- **Kafka + Lakehouse already executed**: the 3 Silver Hudi tables must exist in MinIO (`s3a://cicd-lakehouse/silver/...`).
- **MinIO running** (`lakehouse-minio`, S3 API on the Docker network at `http://minio:9000`).
- **Docker network `ingestion_default`** must exist (created by `ingestion/compose.kafka.yml`).
- **Ivy cache volume** `lakehouse_lakehouse_ivy_cache` must exist (created by a Lakehouse Spark run). It is mounted as an external volume to avoid re-downloading JARs.
- **First build**: the analytics image extends `apache/spark:3.5.1-scala2.12-java17-python3-ubuntu` with `numpy` and `pandas` (PySpark MLlib imports them). Because the service uses `profiles: ["tools"]`, build with the profile enabled.

---

## 3. Quick Start (from repository root)

```powershell
# 0. One-time (or after Dockerfile changes): build the analytics image
docker compose -f analytics/compose.analytics.yml --profile tools build

# 1. Make sure Silver exists (Lakehouse pipeline, if not already run)
docker compose -f lakehouse/compose.lakehouse.yml up -d minio
docker compose -f lakehouse/compose.lakehouse.yml run --rm --entrypoint bash spark /opt/lakehouse/run_all.sh

# 2. Run the entire analytics pipeline + verification (~10 minutes on a laptop)
docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh
```

Expected final output:

```text
ANALYTICS PIPELINE SUMMARY
  - gold_metrics               : PASS
  - gold_dora                  : PASS
  - ml_failure                 : PASS
  - verify_gold                : PASS
ALL GOLD VERIFICATION CHECKS PASSED
```

---

## 4. Command Reference

All commands run from the repository root. The one-shot `analytics` service is removed after exit (`--rm`).

| Action | Command | Result |
| :--- | :--- | :--- |
| **Build image (first time)** | `docker compose -f analytics/compose.analytics.yml --profile tools build` | Builds `cicd-analytics-spark:local` |
| **Full pipeline + verify** | `docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh` | Runs 3 jobs then `verify_gold` |
| **Pipeline without verification** | `... /opt/analytics/run_all.sh --skip-verify` | Runs `gold_metrics`, `gold_dora`, `ml_failure` |
| **Single step** | `... /opt/analytics/run_all.sh --only <step>` | `gold_metrics`, `gold_dora`, `ml_failure`, `verify_gold` |
| **Build metrics Gold only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/gold_metrics.py` | Writes 4 Gold tables |
| **DORA Gold only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/gold_dora.py` | Writes 4 DORA tables |
| **ML only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/ml_failure.py` | Writes metrics + predictions |
| **Verify Gold** | `docker compose -f analytics/compose.analytics.yml run --rm analytics tools/verify_gold.py` | Read-only assertions, exit code 0/1 |
| **Inspect Silver** | `docker compose -f analytics/compose.analytics.yml run --rm analytics tools/inspect_silver.py` | Prints Silver counts/distributions |

Every step is idempotent: Gold Hudi tables are written with `upsert` on a stable record key, so re-running produces the same current state.

---

## 5. Gold Tables & Metrics

All tables are written with `write_gold()` in `src/gold_common.py`:
- Path: `s3a://cicd-lakehouse/gold/<table_name>`
- Hudi `COPY_ON_WRITE`, `hoodie.metadata.enable=false`, `NonpartitionedKeyGenerator`
- Extra column `refreshed_at` (timestamp) used as Hudi `precombine` field, so the latest run wins.

### 5.1 `gold_build_success_daily` (482 rows)

| Column | Type | Notes |
| :--- | :--- | :--- |
| `run_date` | Date | `to_date(coalesce(started_at, created_at))` (record key part 1) |
| `workflow` | String | Workflow name (record key part 2) |
| `total_runs` | Long | All Silver build rows for that day/workflow |
| `successes` | Long | `conclusion = 'success'` |
| `failures` | Long | `conclusion = 'failure'` |
| `total_completed` | Long | successes + failures |
| `excluded_runs` | Long | cancelled / action_required / startup_failure |
| `success_rate` | Double | `successes / total_completed` |
| `refreshed_at` | Timestamp | Write timestamp (precombine) |

Read with `spark.read.format("hudi").load("s3a://cicd-lakehouse/gold/gold_build_success_daily")`.

### 5.2 `gold_build_workflow_summary` (90 rows)

One row per `workflow` (record key), with `total_runs`, `successes`, `failures`, `excluded_runs`, `success_rate`, `failure_rate`, `median_duration_s`, `p90_duration_s`, `avg_duration_s`, `duration_outlier_count`, `first_run_at`, `last_run_at`.

Global totals verified: **5,857 successes / 808 failures** (`success_rate = 0.8788`). Excluded: 561 cancelled + 207 action_required + 5 startup_failure.

### 5.3 `gold_build_duration_daily` (482 rows)

`run_date` + `workflow` (composite record key), `sampled_runs`, `median_duration_s`, `p90_duration_s`, `p95_duration_s`, `avg_duration_s`, `duration_outlier_count`.

### 5.4 `gold_flaky_jobs` (73 rows)

One row per distinct `job_name` (all 73 Silver job names, including jobs that were only ever skipped/cancelled).

| Column | Notes |
| :--- | :--- |
| `job_name` | Record key |
| `total_executions` | All job rows (any conclusion) |
| `executions_considered` | Only `success` / `failure` |
| `successes`, `failures` | Counts among considered |
| `skipped`, `cancelled` | Other conclusions |
| `distinct_commits` | Distinct `head_sha` |
| `mixed_commits` | Commits where the same job both succeeded and failed |
| `flaky_failures` | Failures on a mixed commit |
| `failure_rate` | `failures / executions_considered` |
| `flaky_score` | `flaky_failures / executions_considered` |
| `is_flaky` | `executions_considered >= 20 AND flaky_score > 0.05` |
| `first_seen_at`, `last_seen_at` | Job time bounds |
| `is_test_job` | Regex classifier applied in `gold_metrics.py` |

### 5.5 DORA tables

- **`gold_dora_deployments_daily`** (54 rows): `deployment_date` (record key), `deployments`, `successful_deployments`, `failed_deployments`. Successful filter: `is_prd_environment = true AND was_successful = true` (144 total).
- **`gold_dora_deployments_weekly`** (7 rows): `week_start` (record key), `deployments`. Sum = 144.
- **`gold_dora_lead_time`** (144 rows): one row per successful production deployment, keyed by `deployment_id`.
  - `lead_time_seconds` is approximated by joining `silver_deployments.sha` to `silver_builds.head_sha` and using the build's `started_at` as the change-creation proxy: `first_success_at - min(build.started_at)`.
  - Rows without a matching build keep `lead_time_seconds = null`; **105/144** deployments matched.
- **`gold_dora_summary`** (10 rows, long format): `metric`, `value`, `unit`, `available`, `details`.
  - `deployment_frequency_per_day = 2.6667` (144 deployments over 54 calendar days with activity)
  - `deployment_frequency_per_week = 18.6667` (144 / 7 observed weeks; uses the observed week span, not a full quarter)
  - `lead_time_median_hours = 3.79`, `lead_time_avg_hours = 30.64`
  - `build_success_rate = 0.8788`, `flaky_test_jobs`, deployment totals
  - `change_failure_rate` and `time_to_restore_hours` are **`available = false`, `value = null`** (see limitations).

### 5.6 ML tables

- **`gold_ml_failure_metrics`** (2 rows, key `model_name`): `workflow`, `train_rows`, `test_rows`, `auc`, `accuracy`, `precision`, `recall`, `f1`, `positive_rate_test`, `baseline_accuracy`, `threshold`, `feature_list`, `trained_at`.
- **`gold_ml_failure_predictions`** (726 rows, key `model_name,run_id,run_attempt`): held-out test predictions for both models, with `event`, `branch`, `run_date`, `actual_failure`, `predicted_failure`, `failure_probability`, `split`.

---

## 6. Modeling & Metric Decisions

### 6.1 Build success and duration

- Success/failure only for `conclusion IN ('success', 'failure')`; cancelled/action_required/startup_failure are excluded from rates, as required by the cahier des charges.
- `silver_builds.duration_s` is approximate (`updated_at - started_at`). Outliers above **86,400 s (24 h)** are excluded from percentiles and counted in `duration_outlier_count`; the **median** is the headline value. In `CI - Node.js`: median 1,507 s, p90 2,471 s, 75 outliers.

### 6.2 Flaky jobs

- A job is **flaky** when, **on the same commit (`head_sha`)**, it both failed and succeeded (a retry without a code change).
- `flaky_score = flaky_failures / executions_considered`; job flagged when `executions_considered >= 20` and `flaky_score > 0.05`.
- Result on the snapshot: **1 flagged job**: `Check PR Template` (non-test), 130 flaky failures / 1,304 executions = **0.0997**.
- No **test-like** job crosses 0.05. The most unstable test-like job is `E2E / Run Playwright Tests (chromium)` at **0.0435** (2/46), followed by `Test` at 0.0206 (2/97). This is reported explicitly by `gold_metrics.py` and `verify_gold.py`, and `is_test_job` lets the dashboard filter test-like jobs.

### 6.3 DORA

- **Deployment frequency**: computed from successful production deployments (`is_prd_environment = true AND was_successful = true`, 144 rows), grouped by `first_success_at`. Never use `latest_status = 'success'` (262/303 are `inactive`) or `production_environment` (always `false`).
- **Lead time**: commit authorship/merge timestamps are not in the dataset. We approximate with a join to `silver_builds.head_sha` (105/144 matched) and document the bias.
- **Change Failure Rate / MTTR**: not reliably computable (only 2 failed deployments, no incident/rollback data). Reported as `available = false` per the team guide.

### 6.4 ML failure prediction

- Workflow: `CI - Node.js` (2,323 runs; 1,814 considered success/failure).
- Features: `event_is_pr`, `branch_is_main`, `hour_of_day`, `day_of_week`, `prev_label`, `failure_rate_last_10`.
- Chronological split: oldest **80% train (1,451)**, newest **20% test (363)**.
- Results (positive class = failure):

| Model | AUC | Accuracy | Precision | Recall | F1 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Logistic Regression | 0.6964 | 0.7328 | 0.5405 | 0.2000 | 0.2920 |
| Random Forest | **0.7039** | 0.7328 | 0.5385 | 0.2100 | 0.3022 |

Baseline majority-class accuracy is 0.7245. Random Forest meets the target **AUC >= 0.70**; recall is low because failures are only ~27.6% of the test set.

---

## 7. What `verify_gold.py` Proves

- `gold_build_workflow_summary` sums to **5,857 successes / 808 failures** (matches Silver).
- Daily tables are populated and their composite keys are unique.
- `gold_flaky_jobs` covers **all 73** job names with unique keys, flags at least one flaky job, and `is_flaky` matches the `>=20` / `>0.05` rule.
- DORA daily/weekly sums are both **144**; lead time has one row per deployment, 105 matched, no negative values; the summary contains all required metrics and marks CFR/MTTR unavailable.
- Both ML models have valid AUC in `[0, 1]`, predictions are populated and keyed uniquely, and the best AUC is compared against 0.70.
- All 10 Gold tables exist and are non-empty.

Exit code is `0` only if every check passes.

---

## 8. Design Decisions

1. **Gold Hudi upsert with `NonpartitionedKeyGenerator`** — composite keys (`run_date,workflow`, `model_name,run_id,run_attempt`) work with Hudi 0.15 without partitioning; the dataset is tiny, so `COPY_ON_WRITE` keeps reads fast.
2. **`refreshed_at` precombine** — each Gold row gets a write timestamp and is upserted on the business key, making re-runs idempotent.
3. **Reuse the Lakehouse Ivy cache** — `analytics/compose.analytics.yml` mounts the external volume `lakehouse_lakehouse_ivy_cache` at `/tmp/ivy`, so JARs are downloaded once.
4. **Local analytics Dockerfile** — `numpy==1.26.4` and `pandas==2.2.3` are installed because the upstream Spark image does not include them and PySpark MLlib imports them. `numpy<2` is pinned for compatibility with PySpark 3.5.
5. **`run_all.sh` with `--only`** — mirrors the Lakehouse runner so each step can become an independent Airflow task with a non-zero exit code on failure.

---

## 9. Known Limitations

1. **No test-like flaky job above 0.05** on this snapshot; the dashboard should show the ranked list (E2E chromium 0.0435 at the top), not only flagged jobs.
2. **Lead time is approximated** via `sha` join and only covers 105/144 deployments; it measures build-start → deployment-success, not commit → deployment.
3. **CFR / MTTR unavailable** because failures and incidents are not tracked in the 3 Kafka topics.
4. **ML recall is low** (~0.20) despite AUC ≥ 0.70; precision/recall can be tuned by lowering the decision threshold, but the pipeline stores the default 0.5 threshold and `failure_probability` so dashboards can re-threshold.
5. **Weekly deployment frequency uses observed weeks** (7 buckets, including partial weeks with 39 deployments); it is not normalized to a full quarter.

---

## 10. Handover for Youssef (Airflow / Grafana)

- **One command for the full analytics stage**:
  ```bash
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh
  ```
- **Per-task commands** (`BashOperator`, non-zero exit on failure):
  ```bash
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only gold_metrics
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only gold_dora
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only ml_failure
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only verify_gold
  ```
- **Read the Gold tables** with `spark.read.format("hudi").load("s3a://cicd-lakehouse/gold/<table>")`.
- **Dashboard entry points**: `gold_build_success_daily`, `gold_build_workflow_summary`, `gold_build_duration_daily`, `gold_flaky_jobs`, `gold_dora_summary`, `gold_dora_deployments_weekly`, `gold_ml_failure_metrics`.

---

## 11. Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| `ModuleNotFoundError: No module named 'numpy'` / `'pandas'` | Image built before the analytics Dockerfile existed, or MLlib requirements missing | `docker compose -f analytics/compose.analytics.yml --profile tools build` |
| `No services to build` | The `analytics` service uses `profiles: ["tools"]` | Add `--profile tools` to `docker compose build` |
| `network ingestion_default declared as external, but could not be found` | Kafka stack not started | `docker compose -f ingestion/compose.kafka.yml up -d kafka` |
| Volume `lakehouse_lakehouse_ivy_cache` not found | Lakehouse Spark never ran | Run the Lakehouse pipeline once, or remove the external volume mount |
| Ivy re-download on every run | The Ivy volume is not mounted or was deleted | Check `docker volume ls` for `lakehouse_lakehouse_ivy_cache`; re-run to repopulate |
| `Timeout waiting to lock ...` / Spark container OOM | Too little Docker RAM | Keep `mem_limit: 2g`, `--driver-memory 1g`, `local[2]` (already configured) |
| `Permission denied` on `submit.sh` / `run_all.sh` | CRLF line endings | `analytics/.gitattributes` enforces LF; re-checkout the scripts |
