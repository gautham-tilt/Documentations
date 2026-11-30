# `amp-airflow` — Detailed Architecture & Codebase Report

> **Scope:** Read-only analysis of `/home/tilt/Desktop/project/amp-airflow` (68,532 Python LOC across `dags/`, `plugins/`, `cloud_functions/`, `scripts/`, and `tests/`). No repository files were modified.

---

## 1. Platform Overview & GCP Project Topology

**`amp-airflow`** is a multi-tenant data orchestration platform running on **Google Cloud Composer 3 (Apache Airflow 2.11.1, Python 3.12)**. A Firestore **client registry** serves as the single source of truth; each multi-tenant pipeline is implemented as a **TaskFlow DAG factory** that generates one isolated Airflow DAG per `(client, platform)` or `(client, account)` binding ([ADR-0002](file:///home/tilt/Desktop/project/amp-airflow/docs/adr/0002-dag-factory-per-client.md)).

Per [ADR-0008](file:///home/tilt/Desktop/project/amp-airflow/docs/adr/0008-raw-and-platform-projects.md) and [environment.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/environment.py), GCP resources are split across logical project boundaries (collapsed into `amp-dev-environment` in dev, separated in prod):

| Logical Project | Env Var / Default | Dev Project | Prod Project | Hosted Resources |
|---|---|---|---|---|
| **Platform Project** | `AMP_PLATFORM_PROJECT` | `amp-dev-environment` | `mercury-prod-environment` | Firestore registries, Secret Manager, Cloud Functions, Composer 3, SAs, BigQuery job billing, `alchemy_{slug}` CDC datasets, GCS buckets |
| **Raw Project** | `AMP_RAW_PROJECT` | `amp-dev-environment` | `mercury-raw-data` | Vendor raw datasets (`{platform}_{slug}`), file-import shared datasets (`shared_{platform}`), `google_sheets_brahmin` |
| **dbt Output Project** | `AMP_DBT_OUTPUT_PROJECT` | `amp-dbt-dev` | `amp-dbt-prod` | Client analytics datasets (`analytics_{client_guid}`, `amp_analytics_{client_guid}`) |
| **Upstream Alchemy** | `AMP_ALCHEMY_INSTANCE` / maps | `mercury-dev-environment` | `mercury-prod-environment` | Cloud SQL Postgres (`advertising`, `products`, `tagging`, `clients` DBs), tenant secrets, Pub/Sub lifecycle topics |

```mermaid
flowchart LR
    subgraph Sources["Upstream Sources"]
        V["Vendor APIs (Criteo, Meta, TikTok, Google Ads, DV360, CM360, GA4, Microsoft Ads)"]
        GCS_DROP["Partner CSV Drops (gs://{env}-amp-file-import)"]
        GSHEET["Google Sheets External Table"]
        ALCH_PG["Alchemy Cloud SQL Postgres (client_{guid} schemas)"]
        PUBSUB["Alchemy Lifecycle Pub/Sub Topics"]
    end

    subgraph Composer["Cloud Composer 3 (Airflow 2.11 DAG Factories)"]
        BRIDGE["lifecycle_bridge_sync (every 5m)"]
        ING["Vendor Reporting & Entities Factories"]
        FIMP["File Import Factory ({platform}_file_import_{config_id})"]
        FWD["alchemy_postgres_cdc_{slug} (every 5m)"]
        DBT["dbt Jobs Factory (dbt_{job}_{slug} / dbt_amp_dbt_{job}_{slug})"]
        REV["alchemy_bigquery_cdc_{slug} (every 5m)"]
    end

    subgraph ControlPlane["Platform Project Control & Staging"]
        CF["Cloud Functions (client_create / client_update / client_remove)"]
        FS_REG["Firestore ({env}-client-registry)"]
        FS_FIMP["Firestore ({env}-file-import-config)"]
        GCS_STG["GCS Staging (gs://{env}-amp-incoming)"]
        SM["Secret Manager (Vendor Tokens & Tenant DB Passwords)"]
    end

    subgraph Storage["BigQuery Storage Tiers"]
        BQ_RAW["Raw Project: {platform}_{slug} & shared_{platform}"]
        BQ_CDC["Platform Project: alchemy_{slug} (US, covering us-west1 Cloud SQL)"]
        BQ_ANA["dbt Output Project: analytics_{guid} & amp_analytics_{guid} (US)"]
    end

    PUBSUB --> BRIDGE --> CF --> FS_REG
    CF --> BQ_RAW
    CF --> BQ_CDC
    CF --> BQ_ANA

    V --> ING
    SM --> ING
    ING --> GCS_STG --> BQ_RAW

    GCS_DROP --> FIMP --> BQ_RAW
    GSHEET --> ING
    FS_FIMP --> FIMP

    ALCH_PG -- "EXTERNAL_QUERY" --> FWD --> BQ_CDC
    BQ_RAW --> DBT
    BQ_CDC --> DBT
    DBT --> BQ_ANA
    BQ_ANA --> REV -- "pg8000 over Cloud SQL Connector" --> ALCH_PG
    SM --> REV

    FS_REG -. "Parse-time enumeration + Runtime routing" .-> Composer
```

---

## 2. Repository Structure & Metrics

| Directory | Responsibility | Files / Volume | Key Entrypoints |
|---|---|---|---|
| [dags/](file:///home/tilt/Desktop/project/amp-airflow/dags) | 12 pipeline packages + 54 BigQuery JSON schemas across 17 service dirs | 18,756 Python LOC | [client_dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/dags/client_dbt_transform.py), [lifecycle_bridge_sync.py](file:///home/tilt/Desktop/project/amp-airflow/dags/lifecycle_bridge_sync.py), vendor & CDC packages |
| [plugins/](file:///home/tilt/Desktop/project/amp-airflow/plugins) | Shared Airflow-independent & Composer-compatible helper modules | 7,039 Python LOC | [client_registry.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/client_registry.py), [dataset_routing.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dataset_routing.py), [dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_transform.py), [dbt_jobs.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_jobs.py) |
| [cloud_functions/](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions) | HTTP Cloud Functions + idempotent GCP resource provisioner | 3,987 Python LOC | [client_create/main.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_create/main.py), [client_update/main.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_update/main.py), [client_remove/main.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_remove/main.py), [client_provisioner.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/client_provisioner.py) |
| [scripts/](file:///home/tilt/Desktop/project/amp-airflow/scripts) | Operator CLIs, Firestore bootstrap, release/hotfix automation | 3,436 Python LOC | [amp_clients_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/amp_clients_cli.py), [file_import_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/file_import_cli.py), [release.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/release.py) |
| [terraform/](file:///home/tilt/Desktop/project/amp-airflow/terraform) | Per-env GCP IaC (buckets, Pub/Sub bridge, Cloud Build triggers, IAM) | 15 `.tf` + `.tfvars` | [cloudbuild.tf](file:///home/tilt/Desktop/project/amp-airflow/terraform/cloudbuild.tf), [file_import.tf](file:///home/tilt/Desktop/project/amp-airflow/terraform/file_import.tf), [pubsub_lifecycle_bridge.tf](file:///home/tilt/Desktop/project/amp-airflow/terraform/pubsub_lifecycle_bridge.tf) |
| [tests/](file:///home/tilt/Desktop/project/amp-airflow/tests) | Unit, DagBag, dbt compile/sandbox, Cloud Functions, emulator & live tests | 90 `test_*.py` (35,314 LOC) | [test_dag_integrity.py](file:///home/tilt/Desktop/project/amp-airflow/tests/test_dag_integrity.py), [test_provisioner.py](file:///home/tilt/Desktop/project/amp-airflow/tests/test_provisioner.py), [tests/dbt/](file:///home/tilt/Desktop/project/amp-airflow/tests/dbt) |
| [docs/](file:///home/tilt/Desktop/project/amp-airflow/docs) | 11 ADRs (`0001`–`0011`), playbooks, connector guides, identity diagrams | Markdown + Mermaid | [coding-standards.md](file:///home/tilt/Desktop/project/amp-airflow/docs/coding-standards.md), [dag-design-guide.md](file:///home/tilt/Desktop/project/amp-airflow/docs/dag-design-guide.md), [identity-model.md](file:///home/tilt/Desktop/project/amp-airflow/docs/identity-model.md) |

> [!NOTE]
> **Dual Import Pattern:** Cloud Composer exposes `plugins/` contents directly at top-level `core_functions`, whereas local pytest and Cloud Functions import `plugins.core_functions`. Shared code uses `try: from plugins.core_functions... except ModuleNotFoundError: from core_functions...`, and [plugins/.airflowignore](file:///home/tilt/Desktop/project/amp-airflow/plugins/.airflowignore) prevents Airflow's plugin scanner from importing helper modules standalone.

---

## 3. Client Registry, Lifecycle & Pub/Sub Bridge

### 3.1 Firestore Data Model (`{env}-client-registry`)
Defined in [client_registry.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/client_registry.py):
- **`clients/{client_slug}` (`ClientRecord`)**: Holds `client_slug` (`^[a-z][a-z0-9-]{1,31}$`), `client_guid`, `display_name`, `enabled`, `alchemy_enabled`, `alchemy_analytics_sa`, `alchemy_raw_dataset`, `analytics_dataset`, `analytics_sa`, and `platforms: dict[str, PlatformBinding]` (`raw_dataset`, `analytics_dataset`, `analytics_sa`).
- **`account_mappings/{service}__{safe_account}` (`AccountMapping`)**: Maps `(service, account_id)` → `(client_slug, platform, paused, paused_reason)`. Unsafe Firestore ID characters are replaced and suffixed with an 8-char SHA-256 hash to prevent collisions.
- **`processed_events/{event_id}`**: Idempotency ledger managed by [idempotency.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/lifecycle_bridge/idempotency.py) for the Pub/Sub bridge.

### 3.2 Lifecycle Flow & Provisioning Sequence
1. Upstream Alchemy emits client/account lifecycle events to Pub/Sub, or an operator runs [amp_clients_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/amp_clients_cli.py).
2. [lifecycle_bridge_sync.py](file:///home/tilt/Desktop/project/amp-airflow/dags/lifecycle_bridge_sync.py) runs every 5 minutes (`subscriptions` → `verify_subscriptions` → `drain.expand`), calling [processor.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/lifecycle_bridge/processor.py).
3. Request bodies are validated strictly (`extra="forbid"`) via [schemas.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/schemas.py); reserved platform names (`alchemy`, `shared`, and prefixes `alchemy_*`, `shared_*`) are rejected to prevent dataset collisions.
4. [provisioning.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/provisioning.py) and [client_provisioner.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/client_provisioner.py) idempotently converge datasets, tables, SAs, Cloud SQL connections, and IAM bindings, refusing to re-home existing datasets across projects (`_refuse_rehoming`).

```mermaid
sequenceDiagram
    autonumber
    participant PS as "Pub/Sub Subscriptions (client & account)"
    participant DAG as "lifecycle_bridge_sync (every 5m)"
    participant FS as "Firestore ({env}-client-registry)"
    participant CF as "Cloud Functions (create/update/remove)"
    participant GCP as "GCP Provisioner (BQ / IAM / Conn)"

    DAG->>PS: Pull up to 20x100 messages
    DAG->>FS: Check processed_events/{event_id}
    alt Duplicate event
        DAG->>PS: Ack & skip
    else Actionable event
        opt Account event (guid only)
            DAG->>FS: get_client_by_guid(client_guid)
            Note over DAG,FS: Missing client raises ClientNotReadyError -> un-ack for retry
        end
        DAG->>CF: HTTP POST (Pydantic validated, extra="forbid")
        CF->>GCP: Ensure raw/CDC/analytics datasets, tables, SAs, IAM, Cloud SQL connections
        CF->>FS: Upsert ClientRecord / AccountMapping
        CF-->>DAG: 2xx / 4xx / 5xx
        alt 2xx Success or 4xx Rejected
            DAG->>FS: mark_processed(event_id)
            DAG->>PS: Ack message
        else 5xx Transient Error
            Note over DAG,PS: Un-acked (redelivered -> DLQ after max_delivery_attempts)
        end
    end
```

---

## 4. Ingestion & File-Import Pipelines

### 4.1 All Ingestion DAGs

| Package | Generated DAG IDs | Schedule | Discovery Source | Staging / Write Path | Live Table(s) |
|---|---|---|---|---|---|
| [criteo](file:///home/tilt/Desktop/project/amp-airflow/dags/criteo/reporting_dag.py) | `criteo_entities_{acct}`, `criteo_reporting_{acct}`, `_backfill` | `@weekly`, `@daily`, `@weekly` (catchup) | BQ `public_criteo_credentials` filtered by `registered_account_ids` | `gs://{env}-amp-incoming` → BQ staging → `MERGE`/append | 8 entity tables + 9 report tables |
| [meta_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/meta_ads/reporting_dag.py) | `meta_ads_reporting_{slug}_{acct}` & `_backfill` | `@daily` / manual | Firestore `meta_ads` + `_META_REPORTING_FALLBACKS` | `gs://{env}-amp-incoming` → BQ staging → append | `meta_ads_insights_raw` |
| [tiktok_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/tiktok_ads/reporting_dag.py) | `tiktok_ads_reporting_{slug}_{adv}` & `_backfill` | `@daily` / manual | Firestore `tiktok_ads` + `_REPORT_CONFIG_OVERRIDES` | `gs://{env}-amp-incoming` → BQ staging → append | `tiktok_ads_insights_raw`, `_gmv_max_`, `_audience_` |
| [google_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/google_ads/reporting_dag.py) | `google_ads_reporting_{slug}_{cid}` & `_backfill` | `@daily` / manual | `registered_account_ids` + `_GOOGLE_ADS_REPORTING_FALLBACKS` | `gs://{env}-amp-incoming` → BQ staging → append | `google_ads_campaign_daily_performance_raw`, `google_ads_ad_daily_performance_raw` |
| [dv360](file:///home/tilt/Desktop/project/amp-airflow/dags/dv360/reporting_dag.py) | `dv360_reporting_{slug}_{adv}` & `_backfill` | `@daily` / manual | `registered_account_ids` + `_DV360_REPORTING_FALLBACKS` | `gs://{env}-amp-incoming` → BQ staging → append | `dv360_youtube_ad_daily_performance_raw` |
| [cm360_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/cm360_ads/reporting_dag.py) | `cm360_ads_reporting_{slug}_{adv}` & `_backfill` | `@daily` / manual | Firestore `cm360_ads` + `_CM360_SITE_FILTERS` / identity overrides | `gs://{env}-amp-incoming` → BQ staging → append | `cm360_ads_standard_performance_raw` |
| [ga4](file:///home/tilt/Desktop/project/amp-airflow/dags/ga4/reporting_dag.py) | `ga4_reporting_{slug}_{prop}` & `_backfill` | `@daily` / manual | Firestore `ga4` + `_REPORT_CONFIG_OVERRIDES` / identity overrides | `gs://{env}-amp-incoming` → BQ staging → append | `ga4_campaign_event_attribution_purchase_raw`, `ga4_session_attribution_raw`, `ga4_session_performance_raw` |
| [microsoft_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/microsoft_ads/reporting_dag.py) | `microsoft_ads_reporting_{slug}_{acct}` & `_backfill` | `0 10 * * *` / manual | `registered_account_ids` | `gs://{env}-amp-incoming` → BQ staging → append | `microsoft_ads_campaign_performance_raw` |
| [file_import](file:///home/tilt/Desktop/project/amp-airflow/dags/file_import/import_dag.py) | `{platform}_file_import_{config_id}` | Per-config cron/preset/`manual` | Firestore `{env}-file-import-config` | `gs://{env}-amp-file-import` → staging → append → archive/failed | Client `{platform}_{slug}` or shared `shared_{platform}` (`sirius_report`, `viant_*`) |
| [google_sheets](file:///home/tilt/Desktop/project/amp-airflow/dags/google_sheets/reporting_dag.py) | `google_sheets_reporting_brahmin_channel_benchmarks` | Manual (`None`) | Static DAG | BigQuery `CREATE TABLE AS SELECT` from external Sheet | `google_sheets_brahmin.channel_benchmarks_{year}_raw` |

### 4.2 Typical Runtime Task Flow (Vendor Reporting & File Import)

```mermaid
flowchart TD
    subgraph Vendor["Vendor Reporting DAG (e.g. dv360 / google_ads / meta_ads / tiktok_ads)"]
        V1["resolve_destination / setup_table: call resolve_raw_dataset() at runtime; validate schema & add missing NULLABLE columns"]
        V2["build_date_windows: compute attribution lookback (e.g. 30d in 7d chunks) or explicit backfill dates"]
        V3["extract_window (mapped, pooled): fetch credentials once / impersonate SA -> call API -> stream NDJSON to GCS"]
        V4["load_staging & append_live: load GCS NDJSON to transient staging -> INSERT INTO live table with run_uuid, row_uuid, timestamps, source_file"]
        V5["cleanup_staging (all_done): drop transient staging table"]
        V1 --> V2 --> V3 --> V4 --> V5
    end

    subgraph FileImport["File Import DAG ({platform}_file_import_{config_id})"]
        F1["resolve_destination: client mode (resolve_route) OR shared mode (resolve_shared_route)"]
        F2["ensure_live_table: check_destination_matches -> validate_live_table_contract & add_missing_schema_fields"]
        F3["list_incoming: oldest max_files_per_run CSVs under gs://{env}-amp-file-import/{prefix}"]
        F4["import_file (mapped, concurrency=4): validate headers -> load staging -> append live (stamp _client_id in shared mode) -> move to archive/ or failed/"]
        F5["report (all_done) & cleanup_staging (all_done): fail run if any file quarantined"]
        F1 --> F2 --> F3 --> F4 --> F5
    end
```

---

## 5. Bidirectional Alchemy CDC & Identity Isolation

Per [docs/identity-model.md](file:///home/tilt/Desktop/project/amp-airflow/docs/identity-model.md) and [client_credentials.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/client_credentials.py), both CDC directions execute every 5 minutes per enabled client (`alchemy_enabled=True`) using **keyless SA impersonation**: the Composer worker SA mints short-lived tokens for `alchemy-{slug}-sa`, so cross-tenant reads/writes fail with `403 Access Denied` at the IAM layer.

- **Forward CDC (`alchemy_postgres_cdc_{slug}`)**: Syncs 8 snapshot tables defined in [tables.json](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/tables.json) via BigQuery `EXTERNAL_QUERY` (no data transits the Airflow worker). Datasets and connections default to the `US` multi-region (`AMP_ALCHEMY_LOCATION`) to cover the `us-west1` Cloud SQL instance.
- **Reverse CDC (`alchemy_bigquery_cdc_{slug}`)**: Syncs 4 flows defined in [flows.json](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_bigquery_cdc/flows.json) (`products`, `campaigns`, `line_items`, `ad_groups`) into Postgres tenant schemas `client_{guid}` using `cloud-sql-python-connector[pg8000]` ([cloudsql_writer.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/cloudsql_writer.py)), bounded by the `cloudsql_writers` Airflow pool.

```mermaid
flowchart LR
    WSA["Composer Worker SA (holds tokenCreator + cloudsql.client tunnel only)"]
    CSA["Client SA: alchemy-{slug}-sa"]
    WSA -- "generateAccessToken" --> CSA

    subgraph Forward["Forward CDC: alchemy_postgres_cdc_{slug} (every 5m)"]
        F_SETUP["verify_destination: check alchemy_{slug} (US) & 8 tables"]
        F_SYNC["sync_table (mapped): MAX(watermark) -> EXTERNAL_QUERY -> staging -> MERGE"]
        F_CLEAN["cleanup_staging_tables (all_done) & assert_all_synced"]
        F_SETUP --> F_SYNC --> F_CLEAN
    end

    subgraph Reverse["Reverse CDC: alchemy_bigquery_cdc_{slug} (every 5m)"]
        R_SETUP["verify_targets: verify bq_* & target tables in Postgres client_{guid}"]
        R_SYNC["sync_flow (mapped, cloudsql_writers pool): read BQ -> temp-swap bq_* -> pre_insert SQL -> INSERT WHERE NOT EXISTS -> post_hooks"]
        R_LEAF["assert_all_synced"]
        R_SETUP --> R_SYNC --> R_LEAF
    end

    CSA -- "jobUser + connectionUser + dataEditor on alchemy_{slug}" --> Forward
    CSA -- "dataViewer on analytics_{guid} + secretAccessor on tenant password" --> Reverse
    PG[("Cloud SQL Postgres (client_{guid} schema)")]
    Forward <-- "EXTERNAL_QUERY" --> PG
    Reverse -- "pg8000 as role client_{guid}" --> PG
```

---

## 6. Self-Hosted `dbt-core` Jobs Factory

[dags/client_dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/dags/client_dbt_transform.py) implements [ADR-0006](file:///home/tilt/Desktop/project/amp-airflow/docs/adr/0006-dbt-jobs-factory.md) and [ADR-0007](file:///home/tilt/Desktop/project/amp-airflow/docs/adr/0007-multi-dbt-project-factory.md) across two external dbt repositories deployed to GCS (`dags/dbt/alchemy/` from `alchemy-dbt-v3` and `dags/dbt/amp-dbt/` from `amp-dbt`).

### Key Execution & Isolation Mechanics
1. **Parse-Time Resilience (5 Boundaries)**: File-level YAML parsing ([dbt_jobs.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_jobs.py)), jobs loader, registry binding enumeration, per-`(job, client)` DAG build, and deploy stat checks all degrade to fewer DAGs rather than a DagBag failure (unless a non-`ValueError` builder bug yields 0 DAGs).
2. **Command Guardrail**: Rejects `--target`/`-t`, `--profile`, `--vars`, `--project-dir`, `--profiles-dir`, `--target-path`, and `--log-path` (including clustered/glued click short forms like `-tdev`, `-ft`) so job YAMLs cannot redirect output or clobber shared dirs.
3. **Prod-Only Schedules**: Declared cron schedules are rendered **only when `resolve_environment() == "prod"`** (or `AMP_DBT_ALLOW_DEV_SCHEDULES=1`), rendering `schedule=None` in dev to avoid unconsumed daily BQ spend.
4. **Impersonation & Vars Contract**: Injects `DBT_IMPERSONATE_SA={slug}-analytics-sa` via [profiles.yml](file:///home/tilt/Desktop/project/amp-airflow/dags/dbt/profiles.yml) (requiring impersonation by default via `AMP_DBT_REQUIRE_IMPERSONATION=true`) and passes sorted JSON `--vars` (`client_slug`, `client_guid`, `client_mapping_keys`, `raw_warehouse`) to scope SQL reads.
5. **Cost & Reliability Controls ([dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_transform.py))**:
   - **Symlink Clone + Parse Cache**: Runs each task in an isolated temp symlink clone with worker-local `partial_parse.msgpack` cache (`$AMP_DBT_CACHE_DIR/{dag_id}`, 1 GB LRU cap).
   - **Per-Dataset `--state` Baselines**: Stores baselines under `/home/airflow/gcs/data/dbt/state/{project}/{dataset}/manifest.json`; preflights `state:` selectors with `dbt ls --quiet` and refuses runs exceeding `AMP_DBT_STATE_MAX_SHARE` (default `0.4`).
   - **Smart Retries**: Saves failed `run_results.json` + `manifest.json` stamped with `run_id` to `/home/airflow/gcs/data/dbt/rerun/` so attempt 2+ runs `dbt retry`, while terminal failures raise `AirflowFailException` without consuming retries.

```mermaid
flowchart TD
    DEPLOY["External dbt Repo CI (alchemy-dbt-v3 / amp-dbt) syncs to dags/dbt/{project}/"]
    JOBS["dbt_jobs.load_jobs(): validate job.schema.json contract & check_command() guardrail"]
    REG["dbt_transform.enumerate_dbt_bindings(): list enabled clients + account_mappings"]
    SCHED{"Env == prod or AMP_DBT_ALLOW_DEV_SCHEDULES=1?"}
    DAG_PROD["Render DAG with declared schedule"]
    DAG_DEV["Render DAG with schedule=None (manual / on_deploy)"]

    DEPLOY --> JOBS --> SCHED
    REG --> SCHED
    SCHED -- Yes --> DAG_PROD --> TASK1
    SCHED -- No --> DAG_DEV --> TASK1

    subgraph Runtime["Per-Client DAG Runtime (dbt_{job}_{slug})"]
        TASK1["log_dbt_config (default_pool): print target, SA identity, env vars, --vars payload"]
        TASK2["_run_dbt_step (dbt_pool / amp_dbt_pool): symlink clone + restore parse cache + state preflight"]
        EXEC["dbt subprocess impersonating {slug}-analytics-sa -> write analytics_{client_guid}"]
        OUT{"Outcome"}
        OK["Record per-dataset baseline (if whole-project or state:modified+)"]
        RETRY["Retryable error -> save run_id rerun slot -> Airflow retry runs dbt retry"]
        FAIL["Terminal error / state guard failure -> AirflowFailException (no retry)"]

        TASK1 --> TASK2 --> EXEC --> OUT
        OUT -- "Exit 0" --> OK
        OUT -- "Transient" --> RETRY
        OUT -- "Terminal" --> FAIL
    end
```

---

## 7. CI/CD, Deployment & Release Pipeline

- **Pre-merge (GitHub Actions)**: [uv-lock-check.yml](file:///home/tilt/Desktop/project/amp-airflow/.github/workflows/uv-lock-check.yml) verifies `uv.lock` agrees with `pyproject.toml` on PRs.
- **Dev Deploy (Cloud Build on push to `develop`)**:
  1. `uv run --locked ruff check .` + `ruff format --check .` + `pytest --cov` (45% branch coverage floor).
  2. `gcloud storage rsync` `plugins/` **before** `dags/` (preserving `dbt/(alchemy|amp-dbt)/` and `airflow_monitoring.py`), guarded by [ci_superseded.sh](file:///home/tilt/Desktop/project/amp-airflow/scripts/ci_superseded.sh).
  3. Deploys `client_create`, `client_update`, and `client_remove` via [cloud_functions/deploy.sh](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/deploy.sh).
- **Prod Deploy (Cloud Build on `N.N.N` tag on `main`)**: Managed via `make release-*` / `hotfix-*` ([release.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/release.py)); the Release gate in [cloudbuild.yaml](file:///home/tilt/Desktop/project/amp-airflow/cloudbuild.yaml) verifies the tag is `N.N.N`, an ancestor of `origin/main`, and carries no dev substitutions before deploying to `mercury-prod-environment`.

---

## 8. Notable Findings & Technical Debt Summary

1. **Connector-Local Account Allowlists & Overrides**: [google_ads/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/google_ads/targets.py), [meta_ads/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/meta_ads/targets.py), and [dv360/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/dv360/targets.py) require a code PR to whitelist new account IDs; [tiktok_ads/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/tiktok_ads/targets.py), [ga4/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/ga4/targets.py), and [cm360_ads/targets.py](file:///home/tilt/Desktop/project/amp-airflow/dags/cm360_ads/targets.py) hold per-account config/identity overrides in Python dicts (including ADR-0011 cross-env dev SA overrides for Brahmin).
2. **Cross-Connector Duplication**:
   - `GCS_BUCKET_MAP` is duplicated in **8** `dags/` modules.
   - Only `dv360` and `file_import` use the shared [live_table_contract.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/live_table_contract.py); `cm360_ads`, `google_ads`, `ga4`, `tiktok_ads`, and `meta_ads` still keep private schema helpers (`meta_ads` lacks type-mismatch validation and still calls `create_dataset`).
   - [google_sheets/reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/google_sheets/reporting_dag.py) implements its own `resolve_raw_project()` instead of reusing [environment.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/environment.py).
3. **Parse-Time Filtering Asymmetry**: `google_ads`, `dv360`, `microsoft_ads`, and `criteo` filter by `registered_account_ids(..., include_paused=True)`, whereas `meta_ads`, `tiktok_ads`, `ga4`, and `cm360_ads` only call `list_mappings_for_service()`, generating DAGs even for disabled clients or unprovisioned platforms.
4. **Remaining Isolation & Cutover Items**:
   - dbt reads against `raw_warehouse` and reverse-CDC `ad_groups` reads against `mercury-analytics-345523` rely on SQL `client_guid` predicates rather than IAM read isolation.
   - Legacy Criteo modules (`entities_dag.py`, `reporting_dag.py`, `criteo_sdk_client.py`, `criteo_report_operator.py`) still await test backfill (`#21`).
   - dbt `notifications` toggles are rendered into `doc_md` only (no alert transport yet), `_ALCHEMY.dag_prefix` remains `"dbt"` pending coordinated `alchemy-dbt-v3` cutover (`#339`), and `_AMP_DBT.required` stays `False` until its deploy trigger is wired.
5. **Minor Repo Hygiene**: [dags/.airflowignore](file:///home/tilt/Desktop/project/amp-airflow/dags/.airflowignore) lists support files for `criteo` and `file_import` only, and [docs/tickets/](file:///home/tilt/Desktop/project/amp-airflow/docs/tickets/pubsub-client-registry-lifecycle.md) still contains two legacy docs despite [CLAUDE.md](file:///home/tilt/Desktop/project/amp-airflow/CLAUDE.md) noting the directory was retired.
