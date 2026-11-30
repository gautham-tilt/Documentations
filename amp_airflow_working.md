# `amp-airflow` — Project Workflow & Data Storage Guide

> **Purpose:** Explains end-to-end how the project works, where client data comes from, how each pipeline processes it, and exactly where every piece of data is stored.

---

## 1. End-to-End Project Workflow

At a high level, `amp-airflow` connects **external advertising/analytics sources** and **Alchemy's operational Postgres database** to **per-client BigQuery datasets** and **dbt analytics**, then pushes curated entities back into Alchemy.

```mermaid
flowchart LR
    subgraph Step1["1. Client Onboarding"]
        ALCH_EVT["Alchemy Pub/Sub or CLI"] --> BRIDGE["lifecycle_bridge_sync DAG / Cloud Functions"]
        BRIDGE --> REG["Firestore Client Registry"]
        BRIDGE --> PROV["Provision BQ Datasets, Tables, SAs & Cloud SQL Connections"]
    end

    subgraph Step2["2. Data Arrival (Sources)"]
        ADS["Vendor Ad & Analytics APIs"]
        CSV["Partner CSV Drops in GCS"]
        PG_SRC["Alchemy Cloud SQL Postgres"]
        SHEET["Google Sheets External Table"]
    end

    subgraph Step3["3. Staging & Raw Storage"]
        GCS_IN["GCS Staging Bucket ({env}-amp-incoming)"]
        BQ_RAW["BigQuery Raw ({platform}_{slug} or shared_{platform})"]
        BQ_CDC["BigQuery CDC (alchemy_{slug} in US, covering us-west1 Cloud SQL)"]
    end

    subgraph Step4["4. Transform & Reverse Sync"]
        DBT["dbt-core Jobs (impersonating {slug}-analytics-sa)"]
        BQ_ANA["BigQuery Analytics (analytics_{client_guid} in US)"]
        REV["Reverse CDC (pg8000 as role client_{guid})"]
    end

    ADS --> GCS_IN --> BQ_RAW
    CSV --> BQ_RAW
    SHEET --> BQ_RAW
    PG_SRC -- "EXTERNAL_QUERY" --> BQ_CDC

    BQ_RAW --> DBT
    BQ_CDC --> DBT
    DBT --> BQ_ANA
    BQ_ANA --> REV --> PG_SRC
```

### How the Lifecycle Works Step by Step

1. **Client Creation / Onboarding**
   - Either Alchemy publishes a lifecycle message to Pub/Sub (drained every 5 minutes by [lifecycle_bridge_sync.py](file:///home/tilt/Desktop/project/amp-airflow/dags/lifecycle_bridge_sync.py)), or an operator uses [amp_clients_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/amp_clients_cli.py).
   - That calls the HTTP Cloud Functions ([client_create](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_create/main.py), [client_update](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_update/main.py), [client_remove](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_remove/main.py)).
   - The Cloud Functions provision:
     - Raw BigQuery dataset `{platform}_{slug}` + tables from `dags/schema/<service>/*.json`
     - Alchemy CDC dataset `alchemy_{slug}` + BigQuery `EXTERNAL_QUERY` Cloud SQL connections
     - Analytics dataset `analytics_{client_guid}` + per-client service account `{slug}-analytics-sa`
     - Firestore documents in `{env}-client-registry` (`clients/{client_slug}` and `account_mappings/{service}__{account_id}`)

2. **Airflow Parses Factories into Per-Client DAGs**
   - Every ~30 seconds, Cloud Composer parses `dags/`.
   - Each pipeline module is a **DAG factory**: it reads the Firestore registry (or `{env}-file-import-config` for file imports) to see which clients/accounts exist and creates **one separate DAG per client or account** (e.g., `meta_ads_reporting_brahmin_10155906433030034`, `alchemy_postgres_cdc_brahmin`, `dbt_build_daily_brahmin`).
   - If Firestore is temporarily unreachable at parse time, factories degrade safely to 0 DAGs rather than crashing the Airflow `DagBag`.

3. **Runtime Destination Resolution (When a DAG Runs)**
   - DAGs **never** bake dataset destinations in at parse time for ingestion.
   - Inside a `@task`, the DAG calls [dataset_routing.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dataset_routing.py) (`resolve_raw_dataset`, `resolve_table_id`, `resolve_route`, or `resolve_shared_route`) or [alchemy_cdc.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/alchemy_cdc.py) (`resolve_alchemy_client`).
   - If a client is disabled or a mapping is paused, routing raises an error before any data moves.

---

## 2. Where Client Data Comes From (All 4 Sources)

Client data enters the platform through four distinct channels:

```mermaid
flowchart TD
    subgraph S1["Channel 1: Vendor APIs"]
        V_CRITEO["Criteo Retail Media API (OAuth refresh token in Secret Manager)"]
        V_META["Meta Graph API v26.0 (Token in Secret Manager)"]
        V_TIKTOK["TikTok Business API v1.3 (Token in Secret Manager)"]
        V_MS["Microsoft Ads API (Token in Secret Manager)"]
        V_GOOG["Google Ads / DV360 / CM360 / GA4 (Keyless SA Impersonation)"]
    end

    subgraph S2["Channel 2: Partner File Drops"]
        F_GCS["CSV files uploaded to gs://{env}-amp-file-import/{client}/{feed}/incoming/"]
    end

    subgraph S3["Channel 3: Alchemy Operational Postgres"]
        P_DB["Cloud SQL Postgres DBs (advertising, products, tagging, clients) under schema client_{client_guid}"]
    end

    subgraph S4["Channel 4: Google Sheets"]
        G_SH["Sheet-backed BigQuery External Table (ext_channel_benchmarks_current)"]
    end
```

### Details per Data Source

| Channel | How Data Arrives | Who Authenticates / How It Is Fetched | Code Location |
|---|---|---|---|
| **1. Vendor APIs (Token Auth)** | Airflow tasks call vendor REST/SDK APIs over HTTP (daily lookback windows + manual backfills) | Composer worker reads per-client secret from Secret Manager (e.g., `airflow-variables-meta_token_{slug}`, `airflow-variables-tiktok_token_{slug}`, `airflow-variables-microsoft_ads_token_{slug}`, or Criteo OAuth secret) | [criteo](file:///home/tilt/Desktop/project/amp-airflow/dags/criteo/reporting_dag.py), [meta_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/meta_ads/reporting_dag.py), [tiktok_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/tiktok_ads/reporting_dag.py), [microsoft_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/microsoft_ads/reporting_dag.py) |
| **1b. Vendor APIs (Google SA Auth)** | Airflow tasks query Google Ads GAQL, DV360 Bid Manager, CM360 `dfareporting`, or GA4 Data API | Composer worker impersonates a Google Service Account that was granted read access inside the client's ad account/property | [google_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/google_ads/reporting_dag.py), [dv360](file:///home/tilt/Desktop/project/amp-airflow/dags/dv360/reporting_dag.py), [cm360_ads](file:///home/tilt/Desktop/project/amp-airflow/dags/cm360_ads/reporting_dag.py), [ga4](file:///home/tilt/Desktop/project/amp-airflow/dags/ga4/reporting_dag.py) |
| **2. Partner CSV Drops** | External partners or SFTP/sync tools drop CSV files into a client-specific incoming GCS prefix (e.g., `brahmin/viant_performance_spend_report/incoming/`) | Mapped Airflow tasks validate headers, stage CSV to BQ, append to live table, then move the file to `archive/` or `failed/` | [import_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/file_import/import_dag.py), [common.py](file:///home/tilt/Desktop/project/amp-airflow/dags/file_import/common.py) |
| **3. Alchemy Cloud SQL Postgres** | Application operational data lives in tenant-isolated schemas `client_{client_guid}` inside Alchemy's Cloud SQL instance | Every 5 minutes, BigQuery runs federated `EXTERNAL_QUERY` directly against Postgres (via per-client BQ connections); **no rows pass through the Airflow worker** | [alchemy_postgres_cdc](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/cdc_dag.py), [extract.py](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/extract.py) |
| **4. Google Sheets** | Brahmin annual channel benchmarks maintained in a Google Sheet | Manual DAG runs `CREATE TABLE ... AS SELECT` from BigQuery external table `ext_channel_benchmarks_current` | [google_sheets](file:///home/tilt/Desktop/project/amp-airflow/dags/google_sheets/reporting_dag.py) |

> [!IMPORTANT]
> **How a file or API record knows which client it belongs to:**
> - **Vendor APIs:** Each `account_id` (e.g., Meta Ad Account ID, Google Ads Customer ID) is registered in Firestore `account_mappings/{service}__{account_id}` pointing to `client_slug`.
> - **File Imports:** Routing is by **folder path** (`source_path_pattern`), never by file contents. Each config in `{env}-file-import-config` owns one non-overlapping incoming folder and one `client_slug`.
> - **Alchemy CDC:** Routing is by **`client_guid`**, which maps directly to Postgres schema `client_{client_guid}` and BigQuery dataset `alchemy_{slug}`.

---

## 3. How Data Moves Through Pipelines (Stage → Raw → Transform → Reverse Sync)

### A. Ingestion Pattern (Append-Only Raw)
1. **Extract to GCS Staging:** Vendor connectors convert API responses into **NDJSON** files in `gs://{env}-amp-incoming/{vendor}/...`.
2. **Load into Transient BQ Staging:** GCS NDJSON (or incoming CSV for `file_import`) is loaded into a temporary BigQuery staging table inside the client's raw dataset.
3. **Metadata-Enriched Append:** A BigQuery `SELECT` job (using a deterministic `job_id` for retry safety) appends rows into the live raw table and attaches 5 standard lineage columns:
   - `run_uuid`, `row_uuid`, `created_at`, `updated_at`, `source_file`
   - *(File imports also stamp `date_uploaded`, `upload_file_name`, `_client_id`, and `_client_name`.)*
4. **Why Append-Only?** Overlapping lookback windows (e.g., 30-day attribution restatements) intentionally re-ingest rows. **Deduplication is never done in DAGs** — dbt staging models deduplicate downstream using business keys + latest `updated_at`/`created_at` ([coding-standards.md](file:///home/tilt/Desktop/project/amp-airflow/docs/coding-standards.md)).

### B. Forward CDC Pattern (Postgres → BigQuery)
1. Impersonate client SA `alchemy-{slug}-sa`.
2. For incremental tables, query `MAX(watermark)` from BigQuery destination; for snapshot tables (`tables.json` currently sets all 8 tables to `snapshot`), pull full table.
3. Run `EXTERNAL_QUERY` into a temporary staging table (`{table}_stg_{run_suffix}`), casting Postgres `uuid`/`jsonb`/enum columns to `text` inside Postgres and parsing/casting to BigQuery types in the outer query.
4. Run `MERGE` into `alchemy_{slug}.{table}` (with `WHEN NOT MATCHED BY SOURCE THEN DELETE` for snapshots to propagate hard deletes).
5. Drop staging tables (`trigger_rule="all_done"`).

### C. dbt Transform Pattern (Raw + Warehouse → Analytics)
1. [client_dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/dags/client_dbt_transform.py) runs external dbt projects (`alchemy-dbt-v3` and `amp-dbt`) synced into `dags/dbt/{alchemy,amp-dbt}/`.
2. Every step task runs `dbt` **in-process on the Composer worker** inside a temp symlink clone (bounded by `dbt_pool` / `amp_dbt_pool`).
3. **Isolation:** The run impersonates `{slug}-analytics-sa` (so BigQuery enforces write isolation to `analytics_{client_guid}`), while `--vars` passes `client_slug`, `client_guid`, and `client_mapping_keys` so SQL models filter shared raw warehouse tables to that client.
4. **Prod-only schedules:** Non-prod environments render `schedule=None` (manual or `on_deploy` only) to avoid wasteful daily dev rebuilds.

### D. Reverse CDC Pattern (BigQuery → Cloud SQL Postgres)
1. Impersonate `alchemy-{slug}-sa`.
2. Query `products`, `campaigns`, and `line_items` from `amp-dbt-{env}.analytics_{guid}` (and `ad_groups` from `mercury-analytics-345523` filtered by `client_guid`).
3. Read tenant Postgres password from Secret Manager (`tenant-role-password-{guid}`) and open a mTLS Cloud SQL tunnel (`pg8000`) **as the tenant Postgres role `client_{guid}`**.
4. Inside one `READ COMMITTED` transaction: drop/create `bq_*_temp` → batched multi-row `INSERT` → swap live `bq_*` staging table → run enrichment SQL → run `INSERT ... WHERE NOT EXISTS` into transactional tables (`products`, `campaign`, `"lineItem"`, `ad_groups`) → commit → fire post-hooks (e.g., clear products cache).

---

## 4. Where Data Is Stored (Complete Storage Map)

```mermaid
flowchart TB
    subgraph PlatformProj["Platform GCP Project (dev: amp-dev-environment | prod: mercury-prod-environment)"]
        FS1[("Firestore: {env}-client-registry\n- clients/{client_slug}\n- account_mappings/{service}__{id}\n- processed_events/{event_id}")]
        FS2[("Firestore: {env}-file-import-config\n- file_import_configs/{config_id}")]
        SM[("Secret Manager\n- Vendor OAuth & API tokens\n- c.f. criteo-oauth-*, meta_token_*, etc.")]
        GCS_IN[("GCS: gs://{env}-amp-incoming\n- Temporary NDJSON staging files")]
        GCS_FI[("GCS: gs://{env}-amp-file-import\n- incoming/, archive/, failed/ CSVs")]
        GCS_COMP[("GCS: Composer Bucket\n- dags/, plugins/\n- data/dbt/rerun/ (retry slots)\n- data/dbt/state/ (per-dataset manifests)")]
        BQ_CDC[("BigQuery (US): alchemy_{slug}\n- 8 replicated Alchemy tables\n(public_campaign, public_products, etc.)")]
    end

    subgraph RawProj["Raw GCP Project (dev: amp-dev-environment | prod: mercury-raw-data)"]
        BQ_CLIENT[("BigQuery: {platform}_{slug}\n- Client-isolated raw vendor & file tables\n(e.g. criteo_brahmin, meta_brahmin, viant_brahmin)")]
        BQ_SHARED[("BigQuery: shared_{platform}\n- Multi-client file import tables\n(rows tagged with _client_id)")]
        BQ_GS[("BigQuery: google_sheets_brahmin\n- channel_benchmarks_{year}_raw")]
    end

    subgraph DbtProj["dbt Output Project (dev: amp-dbt-dev | prod: amp-dbt-prod)"]
        BQ_ANA[("BigQuery (US): analytics_{client_guid}\n- alchemy-dbt-v3 staging & mart tables")]
        BQ_AMP[("BigQuery (US): amp_analytics_{client_guid}\n- amp-dbt staging & mart tables")]
    end

    subgraph AlchemyProj["Alchemy GCP Project (mercury-{env}-environment)"]
        PG[("Cloud SQL Postgres\n- DBs: advertising, products, tagging, clients\n- Per-tenant schemas: client_{client_guid}")]
        SM_ALCH[("Secret Manager\n- tenant-role-password-{client_guid}")]
    end
```

### Quick Reference Table: Where Everything Lives

| Store | Naming Convention | Environment / Project | Retention / Purpose |
|---|---|---|---|
| **Client Registry** | `{env}-client-registry` (Firestore) | Platform project | Permanent control-plane state (`clients`, `account_mappings`, `processed_events`) |
| **File Import Configs** | `{env}-file-import-config` (Firestore) | Platform project | Permanent feed configs loaded by [file_import_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/file_import_cli.py) |
| **Vendor NDJSON Staging** | `gs://{env}-amp-incoming/...` | Platform project | Ephemeral staging between API extract and BigQuery load |
| **Partner CSV Landing** | `gs://{env}-amp-file-import/{client}/{feed}/...` | Platform project | Moves `incoming/` → `archive/YYYY/MM/DD/` or `failed/YYYY/MM/DD/` |
| **dbt Rerun & State** | `/home/airflow/gcs/data/dbt/{rerun,state}/` | Platform project (Composer bucket) | Cross-worker `dbt retry` state & per-dataset `manifest.json` baselines |
| **Vendor Raw Tables (Isolated)** | `{raw_project}.{platform}_{slug}.<table>` | `amp-dev-environment` / `mercury-raw-data` | Append-only raw vendor & client-mode file data |
| **File Import Tables (Shared)** | `{raw_project}.shared_{platform}.<table>` | `amp-dev-environment` / `mercury-raw-data` | Multi-tenant shared tables filtered by `_client_id` in dbt |
| **Alchemy CDC Tables** | `{platform_project}.alchemy_{slug}.<table>` | Platform project (`US`, covering `us-west1` Cloud SQL) | Mirrored Postgres operational tables (deleted when removed from source) |
| **Client Analytics Tables** | `amp-dbt-{env}.analytics_{client_guid}.<table>` | `amp-dbt-dev` / `amp-dbt-prod` (`US`) | Per-client transformed staging/marts built by dbt-core |
| **Operational Transactional DB** | `client_{client_guid}.<table>` | Alchemy Cloud SQL (`mercury-{env}-environment`) | Live app tables + `bq_*` reverse-CDC staging tables |
| **Credentials & Passwords** | Secret Manager (`airflow-variables-*`, `criteo-oauth-*`, `tenant-role-password-*`) | Platform project (vendors) / Alchemy project (Postgres) | Read at task runtime only; never stored in Firestore or DAG code |

---

## 5. Step-by-Step Onboarding & First-Run Sequence

```mermaid
sequenceDiagram
    autonumber
    participant Op as "Operator / Alchemy Pub/Sub"
    participant CF as "Cloud Functions (create/update)"
    participant GCP as "Firestore + BigQuery + IAM"
    participant AF as "Cloud Composer (DAG Factories)"
    participant BQ as "BigQuery (Raw -> Analytics)"

    Op->>CF: Create client (slug, guid) + add_mapping (service, platform, account_id)
    CF->>GCP: Create {platform}_{slug}, alchemy_{slug}, analytics_{guid}, SAs & tables
    CF->>GCP: Write ClientRecord & AccountMapping to Firestore
    AF->>GCP: Parse cycle enumerates enabled clients & mappings
    Note over AF: Generates paused ingestion DAGs + CDC DAGs + dbt DAGs
    Op->>AF: Store vendor token in Secret Manager (or grant SA in vendor UI) & unpause DAG
    AF->>BQ: Ingestion DAG extracts API/GCS -> staging -> append to {platform}_{slug}
    AF->>BQ: alchemy_postgres_cdc_{slug} syncs Cloud SQL -> alchemy_{slug}
    AF->>BQ: dbt_build_initial_{slug} (impersonating {slug}-analytics-sa) builds analytics_{guid}
    Note over BQ: Records per-dataset manifest.json baseline for future state:modified+ builds
    AF->>Op: alchemy_bigquery_cdc_{slug} writes products/campaigns/line_items back to Cloud SQL
```
