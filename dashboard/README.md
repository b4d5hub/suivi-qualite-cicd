# Dashboard Module — Grafana dashboard and EF-12 alert

This folder (`dashboard/`, owned by **Youssef**) contains everything Grafana needs, **as code**:
the PostgreSQL datasource, the dashboard and the alert rule are files in Git, loaded automatically
when Grafana starts (provisioning). It covers **EF-11** (dashboard) and **EF-12** (alert).

```text
dashboard/
├── postgres/init/01-init.sql                      # databases + users (airflow, gold_writer, grafana_reader)
└── grafana/
    ├── provisioning/
    │   ├── datasources/postgres.yml               # connection to cicd_gold (read-only user)
    │   ├── dashboards/dashboards.yml              # where Grafana loads dashboard JSON files from
    │   └── alerting/ci_alerts.yml                 # EF-12 alert rule
    └── dashboards/cicd_quality.json               # the dashboard
```

**Access**: http://localhost:3000 (login `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env`).
The dashboard is the home page.

---

## 1. Data source

Grafana reads the PostgreSQL database `cicd_gold`, filled every day by the Airflow task
`export_postgres` (see `orchestration/README.md`). Grafana cannot read Hudi files directly.

- Datasource uid: **`cicd-gold-pg`** (every panel refers to it; do not change it).
- User: **`grafana_reader`**, `SELECT` only. The password comes from `GRAFANA_DB_PASSWORD`.

| PostgreSQL table | Source |
|---|---|
| `gold_build_success_daily`, `gold_build_workflow_summary`, `gold_build_duration_daily` | Gold — stability |
| `gold_flaky_jobs` | Gold — flaky jobs |
| `gold_dora_deployments_daily`, `gold_dora_deployments_weekly`, `gold_dora_lead_time`, `gold_dora_summary` | Gold — DORA |
| `gold_ml_failure_metrics`, `gold_ml_failure_predictions` | Gold — MLlib |
| `ci_runs` | Silver `silver_builds` (one row per run; has the `branch` column needed by the alert) |

## 2. Dashboard "CI/CD Quality — freeCodeCamp"

A **Workflow** selector at the top (default `CI - Node.js`) drives the per-workflow panels.

| Section | Panels | Requirement |
|---|---|---|
| **0. Alerte EF-12** | Success rate of CI - Node.js on main over 24 h, live alert state | EF-12 |
| **1. Stabilité des builds** | Global success rate, successes / failures / excluded runs, success rate per day (80 % line), runs per day, median and P90 duration, summary per workflow | EF-06 |
| **2. Jobs instables** | Number of flaky jobs (and test jobs among them), top 15 flaky scores with the 0.05 threshold, detail table | EF-07 |
| **3. Indicateurs DORA** | Deployment frequency (day / week), lead time (median and per deployment), change failure rate and time to restore shown as **"Non disponible"** with the reason, deployments per day and per week, summary table | EF-08 |
| **4. Prédiction d'échec** | Best AUC vs the 0.70 target, model metrics, confusion matrix, predicted probability vs actual result, latest predictions | EF-09 |

Expected values on the snapshot data: success rate **87.9 %** (5,857 / 808), **1** flaky job
(`Check PR Template`, 0.0997), **2.67** deployments per day, lead time **~3.8 h**, best AUC **0.704**.

> The data covers 17 Sep → 17 Nov 2026 and the default time range is the last 90 days.
> If the charts look empty, widen the time range (top right).

## 3. EF-12 alert

Rule **"CI - Node.js (main) : taux de réussite < 80 % sur 24 h"** (`provisioning/alerting/ci_alerts.yml`):

- **Query A**: success rate of `CI - Node.js` on `main`, counting only `success` and `failure`,
  over the **24 hours before the latest run received**.
- **Condition C**: fire when A < 0.80. Evaluated every minute. No data → `OK`.

**Why "the 24 hours before the latest run" and not "the last 24 hours from now"?**
With live data (collector every 5 minutes) the latest run is a few minutes old, so both are the same.
With the snapshot (data ends on 17 Nov) a "now"-based window would always be empty and the alert could
never be tested. On the snapshot the value is **100 %** (10 successes, 0 failures) → state **Normal**.

**Testing the alert**: set `params: [1.01]` in `ci_alerts.yml`, restart Grafana
(`docker compose restart grafana`), wait 1–2 minutes → **Firing**. Put `[0.8]` back and restart.

Notifications: the alert state is shown in Grafana (Alerting page and dashboard panel). A Discord or
Slack webhook contact point can be added in `provisioning/alerting/` if needed.

## 4. Changing the dashboard

The dashboard can be edited in the UI (`allowUiUpdates: true`), but UI changes live only in Grafana's
database. To keep them:

1. **Save** the dashboard.
2. **Share → Export → Export as JSON** ("Export for sharing externally" **off**) → **Save to file**.
3. Replace `grafana/dashboards/cicd_quality.json` with the downloaded file and commit it.

Provisioning files are read at start-up only: after editing a YAML file, run `docker compose restart grafana`.
