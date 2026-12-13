# Lakehouse Pipeline Runbook

> **Scope:** Odoo → Bronze (PySpark) → Silver & Gold (dbt + Iceberg WAP) → Airflow

---

## 1. Incident Triage & Observability Map

Start at the top when an alert fires — move from high-level alerts down to data quarantine, compute, and container health.

| Investigation Need | Primary Surface | How to Use It |
| :--- | :--- | :--- |
| **Real-time incident timeline** | Discord alerts channel (`DISCORD_WEBHOOK_URL` in `.env`) | First stop for `WARNING` and `CRITICAL` events: shows affected layer, DAG/run ID, Bronze `incident_id`, failing dbt tests, or freshness breach. |
| **Task failures, exit codes & run latency** | Airflow UI (`http://localhost:8082`) → **DAG Grid / Logs / Gantt** | Check task logs and exit codes (`exit 42` = Bronze schema freeze, `exit 1` = dbt WAP audit failure, `exit 2` = dbt/catalog runtime error). Use Gantt view to locate slow or stuck tasks during a `DeadlineAlert`. |
| **Latest batch volume & freshness (no SQL)** | Airflow UI (`http://localhost:8082`) → **Assets** | Read emitted Asset metadata per Bronze/Silver/Gold table (`rows_affected`, `target_row_count`, `table_max_event_ts`, `freshness_lag_seconds`, `snapshot_id`) for the current run. |
| **Historical batch metrics & cross-layer trends** | Trino (`https://localhost:8443`) / Spark Thrift (`localhost:10000`) → `iceberg.observability.pipeline_batch_metrics` | Query past runs to compare Bronze vs. Silver vs. Gold row counts and spot creeping freshness lag or volume anomalies. |
| **Structured dbt audit results (pass/warn/fail)** | `lakehouse-platform-airflow-scheduler-1` → `/tmp/dbt/audit_wap/<dag_id>/<task_id>/<run_id>/<try>/run_results.json` | Inspect exact warned/failed dbt test names, breached row counts, and compiled SQL paths from `audit_wap`. |
| **Quarantined Bronze payloads (`exit 42`)** | Trino / Spark → `iceberg.quarantine.bronze_dead_letter` | Filter by `incident_id` or `target_table` to inspect `violations`, `incoming_schema`, and JSON `raw_payload` rows blocked before Bronze. |
| **Quarantined Silver / Gold rows (`exit 1` WAP)** | Trino / Spark → Silver/Gold table `FOR VERSION AS OF 'audit_<run_id>'` | Query the isolated WAP branch to inspect failing rows without affecting live `main`. Use the Trino Web UI (`https://localhost:8443`, self-signed TLS) if a query fails or stalls. |
| **Slow, stuck, or OOM Spark jobs** | Spark Master (`:8081`), Workers (`:8083`, `:8084`), Driver (`:4040`), History (`:18080`) | Use `:4040` for active Bronze jobs and `:18080` for completed Bronze jobs (stages, shuffle spill, memory). Use `:8081`/`:8083`/`:8084` for worker logs and Spark Thrift executors (Thrift does not log to History Server). |
| **Upstream Odoo state & Postgres catalog** | PostgreSQL (`localhost:5433`: `odoo_db`, `airflow`, `iceberg_catalog`) & Odoo / Simulator (`:8069`, `:8090`) | Check `pg_stat_activity` for connection slot exhaustion (`max_connections`), verify raw Odoo `write_date`/schema drift, or inspect recent simulator events. |
| **Container health & service logs** | Host CLI (`.\scripts\stack.ps1 status` / `docker logs <container>`) | First check when any UI is down or storage/services fail to connect (`airflow-scheduler`, `spark-thrift`, `trino`, `db`, `minio`). |

---

## 2. Alert-to-Playbook Index

Match the **Discord alert title** below to jump directly to the corresponding playbook.

| Alert Title (`source` tag) | Severity | Trigger & Exit Behavior | Pipeline Impact | Playbook |
| :--- | :--- | :--- | :--- | :--- |
| **`Schema contract violation: <table>`** (`spark-schema-contract`) | `CRITICAL` | Schema change detected under `freeze` policy (`exit 42`, **no retry**). | Bronze write blocked; bad batch written to `iceberg.quarantine.bronze_dead_letter`; downstream Silver/Gold skipped. | [3.1](#31-bronze-schema-contract-violation-critical--exit-42) |
| **`Schema drift handled: <table>`** (`spark-schema-contract`) | `WARNING` | Schema change detected under `evolve` policy (`exit 0`). | Bronze Iceberg table evolved via `ALTER TABLE ADD COLUMNS`; pipeline continues normally. | [3.2](#32-bronze-schema-drift-warning--evolve) |
| **`WAP audit failed (<layer>)`** (`airflow-dbt-wap`) | `CRITICAL` | One or more blocking (`error`) dbt SLO tests failed in `audit_wap` (`exit 1`, **no retry**). | `publish_wap` blocked; live Iceberg `main` branch stays untouched; failed data remains isolated on `audit_<run_id>`. | [3.3](#33-silver--gold-wap-audit-failure-critical--exit-1) |
| **`WAP audit soft warning (<layer>)`** (`airflow-dbt-wap`) | `WARNING` | One or more soft (`warn`) dbt SLO tests breached in `audit_wap` (`exit 0`, sent by `on_success_callback`). | Non-blocking — pipeline proceeds to `publish_wap` and fast-forwards `main`; flagged tests & row counts listed in Discord and `run_results.json`. | [3.4](#34-silver--gold-soft-threshold-breach-warning--exit-0) |
| **`Freshness SLO missed (<dag_id>)`** (`airflow-freshness-slo`) | `CRITICAL` *(or `WARNING` if tiered)* | Airflow `DeadlineAlert` (`DAGRUN_QUEUED_AT + 15m` budget for the 75m hourly SLO) passes before the DAG run reaches `success`. | Alert only — running tasks are **not** cancelled; fires for slow, stuck, or failed-and-unrecovered runs. | [3.5](#35-freshness-slo-miss-deadlinealert) |

---

## 3. Incident Playbooks

### 3.1 Bronze Schema Contract Violation (`CRITICAL` — exit 42)

**Trigger:** Discord alert **`Schema contract violation: <table>`** (`spark-schema-contract`). Airflow task `bronze_odoo_ingestion.load_<table>` fails immediately with `exit code 42` (no retry), blocking writes to `iceberg.bronze.<table>` and halting downstream Silver/Gold tasks.

#### 1. Diagnose
1. **Read the Discord alert** and note `Target`, `Start Hour`, `Incident ID`, and `Violations` (expected vs. actual Spark SQL type, or missing column name).
2. **Inspect the quarantined batch** in Trino (`https://localhost:8443`) or Spark using the `incident_id` from Discord:
   ```sql
   SELECT
       incident_id,
       source_table,
       target_table,
       _processing_time,
       quarantined_at,
       violations,
       incoming_schema,
       raw_payload
   FROM iceberg.quarantine.bronze_dead_letter
   WHERE incident_id = '<incident_id>'
   LIMIT 10;
   ```
3. **Compare the live Odoo schema against the contract and Iceberg baseline:**
   - Contract file: `spark/jobs/contracts/bronze/<table>.json` (`data_type: "freeze"`, `missing_columns: "freeze"`, `pinned_columns`).
   - Live source schema in PostgreSQL (`odoo_db`):
     ```powershell
     docker compose --project-directory . --env-file .env -f .\compose\odoo_docker_compose.yml exec db psql -U odoo -d odoo_db -c "\d public.<table>"
     ```
   - Existing Bronze Iceberg schema (in Trino/Spark):
     ```sql
     DESCRIBE iceberg.bronze.<table>;
     ```

#### 2. Resolve
Choose the path that matches the root cause:
- **Path A — Accidental / unauthorized source DDL change:**
  1. Revert the breaking DDL change in `odoo_db`.
  2. Re-check `\d public.<table>` to confirm the column name and type match `spark/jobs/contracts/bronze/<table>.json` and `iceberg.bronze.<table>`.
- **Path B — Intentional upstream schema change:**
  1. Update `pinned_columns` (and policy, if needed) in `spark/jobs/contracts/bronze/<table>.json`.
  2. Apply the matching schema evolution to `iceberg.bronze.<table>` (e.g., `ALTER TABLE` for Iceberg-supported type widening, or coordinate table migration for incompatible casts), and update downstream Silver (`dbt/models/silver/<table>.sql`) / Gold models if they select the changed column.

#### 3. Recover & Verify
1. **Replay the failed window:** Run a targeted Airflow **Backfill** (Airflow UI → **Backfill**, or `airflow backfill create` in [Section 4.1](#41-manual-run-backfill--replay)) for the exact failed `Start Hour` (or missed hour range) using `--reprocess-behavior failed`.
2. **Verify recovery:**
   - `bronze_odoo_ingestion.load_<table>` exits `0` with log line `Schema contract passed for iceberg.bronze.<table>`.
   - No new rows are added to `iceberg.quarantine.bronze_dead_letter` for the replayed `run_id`.
   - Airflow Assets (or `iceberg.observability.pipeline_batch_metrics`) show fresh Bronze, Silver, and Gold rows for the recovered batch.

---

### 3.2 Bronze Schema Drift (`WARNING` — `evolve`)

**Trigger:** Discord alert **`Schema drift handled: <table>`** (`spark-schema-contract`). Spark detected a schema change governed by an `evolve` policy in `spark/jobs/contracts/bronze/<table>.json`, applied the non-breaking action automatically, and continued loading (`exit 0`).

| Drift Type (`evolve`) | Current Status | Automated Spark Action | Discord Alert Field |
| :--- | :--- | :--- | :--- |
| **New source column** (`columns: "evolve"`) | Active (default) | Runs `ALTER TABLE iceberg.bronze.<table> ADD COLUMNS (...)`; older partitions read `NULL` for the new column. | `Added Columns (evolve)` |
| **Missing source column** (`missing_columns: "evolve"`) | Supported *(opt-in; default is `freeze`)* | Null-fills the missing column (`CAST(NULL AS <expected_type>)`) so historical Bronze columns remain intact. | `Null-Filled Columns` |
| **Data type change** (`data_type: "evolve"`) | Not implemented *(intentionally `freeze`)* | Reserved for future use — would preserve history by adding a new typed/variant column rather than mutating the column in place. *(Currently raises `NotImplementedError` if configured.)* | N/A |

#### 1. Diagnose
1. **Read the Discord alert** and note `Target`, `Start Hour`, `Run ID`, and which drift field fired (`Added Columns (evolve)` or `Null-Filled Columns`).
2. **Verify the Bronze table schema and recent rows** in Trino (`https://localhost:8443`) or Spark:
   ```sql
   DESCRIBE iceberg.bronze.<table>;

   SELECT id, write_date, <affected_column>, _processing_time
   FROM iceberg.bronze.<table>
   ORDER BY _processing_time DESC
   LIMIT 10;
   ```
3. **Confirm downstream completed cleanly** in Airflow UI (`http://localhost:8082`) — verify Silver and Gold tasks finished green for `Run ID`.

#### 2. Triage & Follow-Up
No immediate outage; handle follow-up based on the drift case:
- **New column (`Added Columns`):**
  - *Needed downstream:* Expose it in `dbt/models/silver/<table>.sql` (and Gold models/tests if applicable), and add Apache Ranger PII masking if sensitive.
  - *Not needed downstream:* Leave it in Bronze as raw history (optionally pin it in `pinned_columns` to guard its type).
  - *Unwanted / accidental column (e.g., simulator test):* Remove it in `odoo_db` **and** drop it from Bronze Iceberg so the next run does not trip `missing_columns: "freeze"` ([Playbook 3.1](#31-bronze-schema-contract-violation-critical--exit-42)):
    ```sql
    ALTER TABLE iceberg.bronze.<table> DROP COLUMN <new_column>;
    ```
- **Missing column (`Null-Filled Columns`, when `missing_columns: "evolve"` is enabled):**
  - Confirm whether the column was intentionally deprecated in Odoo or dropped by mistake.
  - Check whether any Silver/Gold model or dbt `not_null` SLO test reads that column (null-filled values will fail downstream `not_null` checks in [Playbook 3.3](#33-silver--gold-wap-audit-failure-critical--exit-1) if it is a required key).
  - If permanently retired, remove it from downstream Silver/Gold models and optionally drop it from `iceberg.bronze.<table>` once no longer needed.
- **Data type change (`data_type: "evolve"`, future):**
  - If enabled in the future via a variant column (e.g. `<col>_v2`), verify the new variant column populated cleanly and update downstream Silver models to coalesce/cast from the new column.

#### 3. Verify
- On the next hourly run (once any unintended drift is reverted or accepted), `bronze_odoo_ingestion.load_<table>` logs `Schema contract passed for iceberg.bronze.<table> (no schema drift)` — or, for an accepted `missing_columns: "evolve"`, confirm Silver/Gold `audit_wap` passes with no `not_null` failures.

---

### 3.3 Silver / Gold WAP Audit Failure (`CRITICAL` — exit 1)

**Trigger:** Discord alert **`WAP audit failed (<layer>)`** (`airflow-dbt-wap`). Airflow task `<layer>_wap.audit_wap` fails immediately with `exit code 1` (no retry), blocking `publish_wap` and downstream tasks. Live Iceberg `main` remains untouched while the staged bad batch stays isolated on branch `audit_<sanitized_run_id>`.

#### 1. Diagnose
1. **Read the Discord alert** and note `Layer`, `Run ID`, `Audit Branch` (`audit_<sanitized_run_id>`), and `Failed Tests` (exact test names + breached row counts).
2. **Inspect the dbt audit artifact and compiled failing SQL** inside `lakehouse-platform-airflow-scheduler-1` (or open `audit_wap` logs in Airflow UI at `http://localhost:8082`):
   ```powershell
   docker exec lakehouse-platform-airflow-scheduler-1 cat "/tmp/dbt/audit_wap/<dag_id>/<task_id>/<run_id>/<try_number>/run_results.json"
   ```
   *(Compiled SQL for each failing test is stored alongside `run_results.json` under `.../compiled/lakehouse/`.)*
3. **Inspect the bad rows directly on the isolated WAP branch** in Trino (`https://localhost:8443`) without impacting live `main`:
   ```sql
   SELECT *
   FROM iceberg.<layer>.<table> FOR VERSION AS OF '<audit_branch>'
   LIMIT 20;
   ```
   *(Run the compiled failing test SQL against `FOR VERSION AS OF '<audit_branch>'` to see exact failing keys and `failure_reason` values — e.g., `assert_sale_order_line_validity`, `assert_dim_customer_scd2_integrity`, `assert_fact_sales_amounts`.)*

#### 2. Resolve
Choose the path matching the root cause:
- **Path A — Bad upstream source data:**
  - Fix or clean the corrupt record in `odoo_db` (or handle/filter the edge case in the Silver dbt model if source cannot be modified immediately).
- **Path B — dbt transformation bug:**
  - Fix the model under `dbt/models/<layer>/` and validate locally with `dbt compile --select path:models/<layer>`.
- **Path C — Outdated / overly strict SLO rule:**
  - Update the test under `dbt/tests/<layer>/` or `dbt/models/<layer>/_<layer>__models.yml` only if business semantics intentionally changed, and keep the Pipeline SLOs doc in sync.

#### 3. Recover & Verify
1. **Replay the failed (or target earlier) hour:** Run a targeted Airflow **Backfill** (Airflow UI → **Backfill**, or `airflow backfill create` in [Section 4.1](#41-manual-run-backfill--replay)) for that specific hour (`--reprocess-behavior failed`, or `completed` if replaying an earlier already-succeeded hour after a source fix).
   > **Airflow 3.3.2 note:** Do **not** use **Clear Task** in the UI on DAGs with `DeadlineReference.DAGRUN_QUEUED_AT` (triggers a known Airflow 3.3.2 `TypeError` during deadline recalculation). Always replay via **Backfill** or trigger a fresh DAG run instead.
2. **Verify recovery:**
   - `<layer>_wap.audit_wap` exits `0` (`PASS`), `publish_wap` fast-forwards `main` and drops the new run's branch, and `emit_*_asset` succeeds.
   - Live `iceberg.<layer>.<table>` reflects the corrected data.
3. **Clean up the failed orphan branch:** Once triage is finished, drop the failed run's leftover `<audit_branch>` using [Section 4.2](#42-iceberg-rollback--branch-cleanup) so unused snapshots do not accumulate.

---

### 3.4 Silver / Gold Soft-Threshold Breach (`WARNING` — exit 0)

**Trigger:** Discord alert **`WAP audit soft warning (<layer>)`** (`airflow-dbt-wap`), fired by `audit_wap`'s `on_success_callback`. Because soft SLO tests use `severity='warn'`, `dbt test` still exits `0` and **`publish_wap` proceeds to fast-forward `main`** (and drops the WAP branch).

#### 1. Diagnose
1. **Read the Discord alert** (`Layer`, `Run ID`, `Summary`, `Warned Tests`) to identify which soft SLO breached.
2. **Check `run_results.json` or Airflow `audit_wap` logs** for the warning message and compiled SQL path:
   ```powershell
   docker exec lakehouse-platform-airflow-scheduler-1 cat "/tmp/dbt/audit_wap/<dag_id>/<task_id>/<run_id>/<try_number>/run_results.json"
   ```
3. **Inspect the flagged rows or summary metrics on live `main`** in Trino (`https://localhost:8443`) or Spark by running the compiled test query (since the batch was already published to `main`, no `FOR VERSION AS OF` branch clause is needed).

#### 2. Triage & Action
No immediate pipeline blockage; decide the appropriate follow-up:
- **Expected / benign edge case:** Acknowledge — no backfill needed.
- **High unknown key fallback rate (`>= 5%` on `fact_*`):** Check whether older master records (`res_partner`, `product_product`, `product_template`) were never ingested into Bronze/Silver; run a targeted master-data backfill if needed ([Section 4.1](#41-manual-run-backfill--replay)).
- **Real upstream data quality issue:** Escalate to the Odoo data owner; replay the affected window only after source data is corrected.
- **Consistently noisy threshold:** If the true business baseline differs from the initial SLO, adjust the threshold in `dbt/tests/<layer>/<test>.sql` and update the Pipeline SLOs doc.

#### 3. Verify
- Confirm the next hourly batch logs `[alerts] WAP audit (<layer>) passed with 0 soft warnings` (no repeat Discord `WARNING` alerts) — or, after a targeted fix/backfill, run `dbt test --select <test_name>` and verify `PASS`.

---

### 3.5 Freshness SLO Miss (`DeadlineAlert`)

**Trigger:** Discord alert **`Freshness SLO missed (<dag_id>)`** (`airflow-freshness-slo`), fired via Airflow `DeadlineAlert` (`SyncCallback` → `utils.alerts.on_freshness_deadline_missed`) when a DAG run fails to reach `success` within its post-interval budget (`DAGRUN_QUEUED_AT + 15m` for the 75m hourly SLO). Running tasks are **not** cancelled.

#### 1. Diagnose
1. **Read `Run State` in the Discord alert** to immediately narrow the cause:
   - **`failed`:** An upstream task already failed and wasn't recovered before the deadline — follow [Playbook 3.1](#31-bronze-schema-contract-violation-critical--exit-42) or [3.3](#33-silver--gold-wap-audit-failure-critical--exit-1) (or inspect the Airflow task log for other task failures).
   - **`queued`:** The run waited in queue behind an earlier active run (`max_active_runs=1`), saturated `AIRFLOW__CORE__PARALLELISM` (`2`), or a stalled scheduler/Postgres DB.
   - **`running`:** A task is slow or hung — open Airflow UI (`http://localhost:8082`) → **Gantt** view for `Run ID` to pinpoint the bottleneck task.
2. **Inspect compute & metrics to separate slow Spark execution from upstream lag:**
   - For slow Bronze loads: inspect Live Driver (`http://localhost:4040`) or Spark History (`http://localhost:18080`) for stage skew, shuffle spill, or waiting executors on Spark Master (`http://localhost:8081`).
   - Query `iceberg.observability.pipeline_batch_metrics` via Trino (`https://localhost:8443`) or Spark to compare `duration_seconds`, `batch_finished_at`, `table_max_event_ts`, and `freshness_lag_seconds`:
     ```sql
     SELECT
         layer,
         target_table,
         run_id,
         batch_finished_at,
         duration_seconds,
         rows_affected,
         table_max_event_ts,
         freshness_lag_seconds
     FROM iceberg.observability.pipeline_batch_metrics
     ORDER BY batch_finished_at DESC
     LIMIT 15;
     ```

#### 2. Recover & Verify
1. **If the run is still progressing cleanly:** Let it complete (WAP and idempotent Bronze writes keep partial runs safe).
2. **If a task is genuinely hung/deadlocked:** Mark the stuck DAG run as `failed` in Airflow UI, resolve the underlying bottleneck (e.g., restart the stalled Spark/service container via Docker), and run a targeted **Backfill** ([Section 4.1](#41-manual-run-backfill--replay)) for that failed/missed hourly interval (`--reprocess-behavior failed`).
3. **Verify recovery:** Confirm the fresh DAG run completes `success` within the 15-minute budget (silently pruning its `DeadlineAlert`) and Airflow Assets / `pipeline_batch_metrics` show up-to-date `batch_finished_at` across Bronze, Silver, and Gold.

---

## 4. Routine Operations & Recovery

### 4.1 Manual Run, Backfill & Replay

#### Start, Check & Stop the Local Stack
```powershell
# Start Odoo/Postgres source stack first, then the lakehouse platform
.\scripts\stack.ps1 up

# Check container status across both stacks
.\scripts\stack.ps1 status

# Stop platform first (closes DB connections cleanly), then source
.\scripts\stack.ps1 stop
```
*(Use `.\scripts\stack.ps1 up -Build` after Dockerfile changes. `stack.ps1 stop` preserves Docker volumes; avoid `docker compose down -v` unless you intend to wipe local Postgres, MinIO, and Iceberg data.)*

#### Trigger a Manual Run (Current Window)
- **Airflow UI (`http://localhost:8082`):** Open `odoo_bronze_hourly` → **Trigger DAG**. To choose the time range to pull, change the data interval to **Specify manually**, then pick the start time to the hour of choice and set end time to a future time — the DAG will pull from `start time` to `start time + 1 hour`. Leave `lookback_hours_override` and `lookback_<table>` blank for defaults — only increase lookback parameters when re-reading **late-arriving data**.
- **CLI:**
  ```powershell
  docker exec lakehouse-platform-airflow-scheduler-1 airflow dags trigger odoo_bronze_hourly
  ```

#### Targeted Historical Backfill / Replay
Use Airflow **Backfill** to replay a failed hour, re-run an earlier hour after fixing source data, or catch up a missed window without expanding the lookback window:
- **Airflow UI (`http://localhost:8082`):** Ensure `odoo_bronze_hourly` is **unpaused**, then open **Backfill**, set **From Date**, **To Date**, **Max Active Runs = `1`**, and **Reprocess Behavior**:
  - `failed` — replay failed runs in the range.
  - `completed` — re-run hours that already succeeded (e.g., after an upstream data fix).
  - `none` — run only missing hours.
- **CLI (Airflow 3.3.2):**
  ```powershell
  docker exec lakehouse-platform-airflow-scheduler-1 airflow backfill create `
    --dag-id odoo_bronze_hourly `
    --from-date "2026-12-05T04:00:00+07:00" `
    --to-date "2026-12-05T06:00:00+07:00" `
    --max-active-runs 1 `
    --reprocess-behavior failed
  ```
  *(Always set `--max-active-runs 1`: Airflow 3 backfill defaults to `10`, overriding the DAG's `max_active_runs=1` and causing Spark contention / WAP `fast_forward` conflicts. Pass `--dry-run` first to preview intervals, and optionally `--dag-run-conf '{"lookback_hours_override": 0}'` for a strict 1-hour-per-slot clean backfill. Note: on DAGs with `DAGRUN_QUEUED_AT` `DeadlineAlert`, `--reprocess-behavior failed` calls `dag.clear()` internally and can hit the Airflow 3.3.2 deadline bug if the failed run's deadline has not fired yet — use **Trigger DAG → Specify manually** for that hour if hit; see [Playbook 3.3](#33-silver--gold-wap-audit-failure-critical--exit-1).)*

#### Rebuild a dbt Layer (`--full-refresh`)
Use when rebuilding Gold (or Silver) from existing upstream Iceberg tables after model logic or schema changes. Pass writable `/tmp` target/log paths because `/opt/lakehouse/dbt` is mounted read-only:
```powershell
docker exec `
  -e DBT_TARGET_PATH=/tmp/dbt/manual `
  -e DBT_LOG_PATH=/tmp/dbt/logs `
  lakehouse-platform-airflow-scheduler-1 /home/airflow/dbt-venv/bin/dbt run `
  --full-refresh `
  --select path:models/gold `
  --project-dir /opt/lakehouse/dbt `
  --profiles-dir /opt/lakehouse/dbt `
  --profile lakehouse `
  --target dev
```
Follow immediately with `dbt test --select path:models/gold` (using the same `-e` env vars and project/profile flags) to verify all Gold tests pass. *(Running dbt directly omits WAP branch isolation, `pipeline_batch_metrics`, and Airflow Asset emission — it writes straight to `main`. Prefer `--full-refresh` over incremental when running Gold outside a DAG so existing facts are also re-keyed against rebuilt SCD2 dimensions.)*

---

### 4.2 Iceberg Rollback & Branch Cleanup

Run Iceberg rollback procedures and branch DDL against **Spark Thrift** (`lakehouse-platform-spark-thrift-1`):
```powershell
docker exec -it lakehouse-platform-spark-thrift-1 /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000
```

#### 1. List Snapshots & Preview a Historical Snapshot
```sql
SELECT snapshot_id, committed_at, operation
FROM iceberg.<layer>.<table>.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- Preview data at a candidate snapshot before rolling back (Spark SQL)
SELECT *
FROM iceberg.<layer>.<table> VERSION AS OF <snapshot_id>
LIMIT 20;
```
*(In Trino, query `iceberg.<layer>."<table>$snapshots"` and `FROM iceberg.<layer>.<table> FOR VERSION AS OF <snapshot_id>`.)*

#### 2. Roll Back `main` to a Last Known-Good Snapshot
```sql
CALL iceberg.system.rollback_to_snapshot('<layer>.<table>', <snapshot_id>);
```
Verify `main` now points to `<snapshot_id>`:
```sql
SELECT name, type, snapshot_id
FROM iceberg.<layer>.<table>.refs
WHERE name = 'main';
```
*(If rolling back a Silver table, also roll back or replay dependent Gold tables so cross-layer state stays aligned.)*

#### 3. List & Drop Stale `audit_*` WAP Branches
When `audit_wap` fails (`exit 1`), `publish_wap` is skipped and the isolated `audit_<sanitized_run_id>` branch remains for triage. Drop it once investigation is done:
```sql
-- List active branches on the table
SELECT name, type, snapshot_id
FROM iceberg.<layer>.<table>.refs
WHERE type = 'BRANCH';

-- Drop the orphan WAP branch
ALTER TABLE iceberg.<layer>.<table> DROP BRANCH IF EXISTS `<audit_branch>`;
```

---

### 4.3 Quarantine and Metrics Inspection

Run these read-only queries in **Trino** (`https://localhost:8443`) or **Spark Thrift** (`localhost:10000`).

#### 1. Inspect Quarantined Bronze Batches (`iceberg.quarantine.bronze_dead_letter`)
```sql
-- Recent schema-contract incidents summarized by incident_id
SELECT
    incident_id,
    target_table,
    run_id,
    _processing_time,
    MAX(quarantined_at) AS quarantined_at,
    COUNT(*) AS quarantined_rows,
    MAX(violations) AS violations
FROM iceberg.quarantine.bronze_dead_letter
GROUP BY incident_id, target_table, run_id, _processing_time
ORDER BY quarantined_at DESC
LIMIT 20;

-- Drill into raw JSON payloads and incoming schema for one incident
SELECT
    incident_id,
    _processing_time,
    violations,
    incoming_schema,
    raw_payload
FROM iceberg.quarantine.bronze_dead_letter
WHERE incident_id = '<incident_id>'
LIMIT 20;
```

#### 2. Inspect Batch Volume & Freshness Metrics (`iceberg.observability.pipeline_batch_metrics`)
```sql
-- Latest batch runs across Bronze, Silver, and Gold
SELECT
    layer,
    target_table,
    run_id,
    _processing_time,
    batch_finished_at,
    ROUND(duration_seconds, 1) AS duration_s,
    rows_affected,
    target_row_count,
    table_max_event_ts,
    freshness_lag_seconds,
    snapshot_id
FROM iceberg.observability.pipeline_batch_metrics
ORDER BY batch_finished_at DESC
LIMIT 25;

-- Cross-layer breakdown for a single DAG run (spot volume drops or missing layers)
SELECT
    layer,
    target_table,
    rows_affected,
    target_row_count,
    table_max_event_ts,
    freshness_lag_seconds,
    ROUND(duration_seconds, 1) AS duration_s
FROM iceberg.observability.pipeline_batch_metrics
WHERE run_id = '<run_id>'
ORDER BY layer, target_table;
```
