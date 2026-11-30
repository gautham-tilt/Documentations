# `amp-airflow` — Complete Project Guide

> **One-stop reference** covering what `amp-airflow` is, how to explain it to anyone, how data arrives and moves through every pipeline, where every piece of data is stored, and how it compares to `alchemy-airflow`.

---

## 1. Plain-English Overview (How to Explain It to Anyone)

### The 30-Second Pitch
> "`amp-airflow` is our multi-tenant data pipeline platform running on Google Cloud Composer (Airflow). Whenever a client is onboarded, it automatically creates private BigQuery storage and security credentials for that client, pulls their advertising and app data every day, cleans and transforms it with dbt, and syncs curated updates back to the Alchemy app. Every client gets isolated pipelines and storage, so one client's issue never affects another."

### The Everyday Analogy
- **`alchemy-airflow` (Legacy / Co-mingled):** Like **one giant shared warehouse** where everyone's boxes (mostly Amazon e-commerce + partner feeds) are stacked in the same room.
- **`amp-airflow` (Current Multi-Tenant Platform):** Like a **modern storage facility with private, keycard-locked lockers per client**. A central front-desk directory (Firestore) tracks every client and their ad accounts, automatically builds their private lockers (BigQuery datasets + tables), issues their own security badge (Service Account), and dispatches dedicated pipelines per client.

---

## 2. Big-Picture Architecture & Data Flow

```mermaid
flowchart LR
    subgraph Sources["1. Where Client Data Comes From"]
        V["Vendor Ad & Analytics APIs\n(Criteo, Meta, TikTok, Google Ads,\nDV360, CM360, GA4, Microsoft Ads)"]
        CSV["Partner CSV Drops\n(gs://{env}-amp-file-import)"]
        PG["Alchemy Cloud SQL Postgres\n(client_{guid} schemas)"]
        SHEET["Google Sheets\n(External BQ Table)"]
        EVT["Alchemy Lifecycle Pub/Sub\n(client & account events)"]
    end

    subgraph Control["2. Onboarding & Control Plane"]
        BRIDGE["lifecycle_bridge_sync DAG\n(pulls Pub/Sub every 5m)"]
        CF["Cloud Functions\n(client_create / update / remove)"]
        REG[("Firestore\n{env}-client-registry\n& {env}-file-import-config")]
    end

    subgraph Composer["3. Cloud Composer 3 (Per-Client DAG Factories)"]
        ING["Vendor Reporting & Entities DAGs\n(API -> GCS NDJSON -> BQ Raw)"]
        FIMP["File Import DAGs\n(GCS CSV -> BQ Client or Shared)"]
        FWD["Forward CDC DAGs\n(alchemy_postgres_cdc_{slug})"]
        DBT["dbt-core Jobs Factory\n(dbt_{job}_{slug})"]
        REV["Reverse CDC DAGs\n(alchemy_bigquery_cdc_{slug})"]
    end

    subgraph Storage["4. Where Data Is Stored"]
        GCS_STG[("GCS Staging\n{env}-amp-incoming")]
        BQ_RAW[("BigQuery Raw\n{platform}_{slug} & shared_{platform}")]
        BQ_CDC[("BigQuery CDC\nalchemy_{slug}")]
        BQ_ANA[("BigQuery Analytics\nanalytics_{client_guid}")]
        SM[("Secret Manager\nVendor Tokens & DB Passwords")]
    end

    EVT --> BRIDGE --> CF --> REG
    CF -. "provisions datasets, tables, SAs, IAM" .-> Storage
    REG -. "parse-time DAG generation\n& runtime table routing" .-> Composer

    V --> ING
    SM --> ING
    ING --> GCS_STG --> BQ_RAW
    CSV --> FIMP --> BQ_RAW
    SHEET --> ING

    PG -- "EXTERNAL_QUERY\n(every 5m)" --> FWD --> BQ_CDC
    BQ_RAW --> DBT
    BQ_CDC --> DBT
    DBT -- "impersonates {slug}-analytics-sa" --> BQ_ANA
    BQ_ANA --> REV -- "pg8000 as role client_{guid}\n(every 5m)" --> PG
    SM --> REV
```

---

## 3. How Things Work Step by Step

### Step 1: Client Onboarding & Provisioning
A client enters the system either automatically via **Alchemy Pub/Sub events** (drained every 5 minutes by [lifecycle_bridge_sync.py](file:///home/tilt/Desktop/project/amp-airflow/dags/lifecycle_bridge_sync.py)) or manually via [amp_clients_cli.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/amp_clients_cli.py). Both invoke the HTTP Cloud Functions ([client_create](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_create/main.py), [client_update](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_update/main.py), [client_remove](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/client_remove/main.py)):

1. **Strict Validation:** [schemas.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/schemas.py) enforces `extra="forbid"` and blocks reserved platform prefixes (`alchemy*`, `shared*`).
2. **Idempotent GCP Provisioning:** [provisioning.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/provisioning.py) and [client_provisioner.py](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/shared/client_provisioner.py) create:
   - `{platform}_{slug}` raw dataset + tables from `dags/schema/<service>/*.json` + Composer worker `dataEditor` grant.
   - `alchemy_{slug}` CDC dataset + 4 `EXTERNAL_QUERY` Cloud SQL connections + `alchemy-{slug}-sa`.
   - `analytics_{client_guid}` output dataset + `{slug}-analytics-sa`.
3. **Registry Write:** Saves `clients/{client_slug}` and `account_mappings/{service}__{account_id}` in Firestore ([client_registry.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/client_registry.py)).

```mermaid
sequenceDiagram
    autonumber
    participant Source as "Alchemy Pub/Sub or Operator CLI"
    participant Bridge as "lifecycle_bridge_sync (every 5m)"
    participant CF as "Cloud Functions (create/update/remove)"
    participant GCP as "BigQuery + IAM + Cloud SQL Conn"
    participant FS as "Firestore ({env}-client-registry)"

    Source->>Bridge: Client / Account Lifecycle Event
    Bridge->>FS: Check processed_events/{event_id}
    opt Account event carries guid only
        Bridge->>FS: Look up client_slug by client_guid
    end
    Bridge->>CF: HTTP POST (Pydantic validated)
    CF->>GCP: Converge datasets, tables, SAs, IAM, connections
    CF->>FS: Upsert ClientRecord & AccountMapping
    CF-->>Bridge: 2xx / 4xx / 5xx
    alt 2xx OK or 4xx Rejected
        Bridge->>FS: Mark event processed
        Bridge-->>Source: Ack message
    else 5xx or ClientNotReadyError
        Bridge-->>Source: Leave un-acked for retry / DLQ
    end
```

### Step 2: Parse-Time DAG Generation vs. Run-Time Routing
- **Parse Time (Every ~30s in Composer):** Each pipeline file is a **DAG factory** that queries Firestore in bulk (`registered_account_ids`, `enumerate_dbt_bindings`, `enumerate_alchemy_clients`) and creates **one isolated DAG per client or account** ([ADR-0002](file:///home/tilt/Desktop/project/amp-airflow/docs/adr/0002-dag-factory-per-client.md)). Outages degrade cleanly to 0 DAGs instead of breaking `DagBag`.
- **Run Time (Inside `@task`s):** Ingestion DAGs resolve the exact BigQuery destination inside tasks using [dataset_routing.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dataset_routing.py) (`resolve_raw_dataset`, `resolve_table_id`, `resolve_route`, `resolve_shared_route`). Disabled clients or paused mappings fail loudly before any data moves.

### Step 3: Where Client Data Comes From (4 Channels)

| Channel | Sources Covered | How Data Is Fetched | Client Identification |
|---|---|---|---|
| **1. Vendor APIs (Tokens)** | Criteo, Meta Ads, TikTok Ads, Microsoft Ads | Tasks read per-client secrets from Secret Manager (`criteo-oauth-*`, `airflow-variables-{vendor}_token_{slug}`) and pull date windows | `account_id` in Firestore `account_mappings` |
| **1b. Vendor APIs (Google SAs)** | Google Ads, DV360, CM360, GA4 | Tasks impersonate a Google Service Account granted read access on the client's ad account/property | `account_id` in Firestore `account_mappings` |
| **2. Partner CSV Drops** | Sirius, Viant (6 report types) | Partner drops CSVs into `gs://{env}-amp-file-import/{client}/{feed}/incoming/` | Non-overlapping `source_path_pattern` in `{env}-file-import-config` |
| **3. Alchemy Postgres DB** | Operational tables (`campaign`, `lineItem`, `products`, `ad_group_overrides`, `profile_overrides`, `item_tags`, `item_tag_entities`, `tag_groups`) | BigQuery `EXTERNAL_QUERY` pulls directly from tenant schema `client_{client_guid}` across 4 service DBs (`advertising`, `products`, `tagging`, `clients`) | `client_guid` on `ClientRecord` |
| **4. Google Sheets** | Brahmin annual channel benchmarks | Manual DAG snapshots BigQuery external table `ext_channel_benchmarks_current` | One-off Brahmin dataset `google_sheets_brahmin` |

### Step 4: How Data Moves & Transforms
1. **Append-Only Raw Ingestion:** Vendor APIs stream NDJSON to `gs://{env}-amp-incoming`, load into a transient staging table, and run a deterministic-job-ID `WRITE_APPEND` query into the live table—attaching 5 lineage columns (`run_uuid`, `row_uuid`, `created_at`, `updated_at`, `source_file`). Overlapping lookback runs (e.g., 30-day attribution restatements) intentionally create raw duplicates so late conversions are captured; **dbt deduplicates downstream**.
2. **File Imports:** Validate CSV headers against `dags/schema/file_{format}/`, load via `cfg8`-scoped staging, append to either `{platform}_{slug}` (`client` mode) or `shared_{platform}` (`shared` mode, stamped with `_client_id`), then move files to `archive/YYYY/MM/DD/` or `failed/YYYY/MM/DD/`.
3. **Forward CDC (`alchemy_postgres_cdc_{slug}`):** Every 5 minutes, impersonates `alchemy-{slug}-sa`, casts Postgres-unsupported types (`uuid`, `jsonb`, enums) to `text` inside `EXTERNAL_QUERY` ([extract.py](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/extract.py)), and `MERGE`s into `alchemy_{slug}` (propagating hard deletes on snapshot tables via [merge.py](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/merge.py)).
4. **dbt-core Transforms (`dbt_{job}_{slug}`):** [client_dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/dags/client_dbt_transform.py) runs external dbt projects (`alchemy-dbt-v3`, `amp-dbt`) in-process on workers inside temp symlink clones, impersonating `{slug}-analytics-sa` and writing to `analytics_{client_guid}` (or `amp_analytics_{client_guid}`).
5. **Reverse CDC (`alchemy_bigquery_cdc_{slug}`):** Every 5 minutes, impersonates `alchemy-{slug}-sa`, reads `products`, `campaigns`, `line_items` from `analytics_{guid}` (and `ad_groups` from `mercury-analytics-345523`), connects directly to Cloud SQL via `pg8000` **as Postgres role `client_{guid}`** ([cloudsql_writer.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/cloudsql_writer.py)), swaps `bq_*` staging tables, and inserts new rows into transactional tables.

---

## 4. Complete Data & Storage Map

```mermaid
flowchart TB
    subgraph Platform["Platform Project (dev: amp-dev-environment | prod: mercury-prod-environment)"]
        FS_REG[("Firestore: {env}-client-registry\nclients, account_mappings, processed_events")]
        FS_FI[("Firestore: {env}-file-import-config\nfile_import_configs")]
        GCS_IN[("GCS: gs://{env}-amp-incoming\nEphemeral API NDJSON staging")]
        GCS_FI[("GCS: gs://{env}-amp-file-import\nincoming / archive / failed CSVs")]
        GCS_COMP[("GCS: Composer Bucket\ndags/, plugins/, data/dbt/rerun/, data/dbt/state/")]
        BQ_CDC[("BigQuery (US): alchemy_{slug}\n8 mirrored Alchemy operational tables")]
        SM_V[("Secret Manager\nVendor OAuth & API tokens")]
    end

    subgraph Raw["Raw Project (dev: amp-dev-environment | prod: mercury-raw-data)"]
        BQ_RAW[("BigQuery: {platform}_{slug}\nClient-isolated raw vendor & file tables")]
        BQ_SH[("BigQuery: shared_{platform}\nMulti-client shared file-import tables (_client_id)")]
        BQ_GS[("BigQuery: google_sheets_brahmin\nchannel_benchmarks_{year}_raw")]
    end

    subgraph DbtOut["dbt Output Project (dev: amp-dbt-dev | prod: amp-dbt-prod)"]
        BQ_ANA[("BigQuery (US): analytics_{client_guid}\nalchemy-dbt-v3 staging & marts")]
        BQ_AMP[("BigQuery (US): amp_analytics_{client_guid}\namp-dbt staging & marts")]
    end

    subgraph Alchemy["Alchemy Project (mercury-{env}-environment)"]
        PG[("Cloud SQL Postgres\nDBs: advertising, products, tagging, clients\nSchemas: client_{client_guid}")]
        SM_PG[("Secret Manager\ntenant-role-password-{client_guid}")]
    end
```

### BigQuery Location Rules ([locations.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/locations.py))
- **Vendor raw datasets:** `AMP_DATASET_LOCATION` (code default `us-west1`; set to `US` in deployed envs via `cloudbuild.yaml`).
- **Alchemy CDC (`alchemy_{slug}`):** `AMP_ALCHEMY_LOCATION` (`US` multi-region, which covers the `us-west1` Cloud SQL instance for `EXTERNAL_QUERY`).
- **dbt Output (`analytics_{client_guid}`):** `AMP_DBT_OUTPUT_LOCATION` (`US` multi-region so dbt can join the `US` warehouse).

---

## 5. Complete DAG & Pipeline Inventory

| Pipeline | Generated DAG IDs | Schedule | Primary Code |
|---|---|---|---|
| **Criteo Entities** | `criteo_entities_{account}` | `@weekly` | [entities_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/criteo/entities_dag.py) |
| **Criteo Reporting** | `criteo_reporting_{account}`, `_backfill` | `@daily` / `@weekly` | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/criteo/reporting_dag.py) |
| **Meta Ads** | `meta_ads_reporting_{slug}_{acct}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/meta_ads/reporting_dag.py) |
| **TikTok Ads** | `tiktok_ads_reporting_{slug}_{adv}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/tiktok_ads/reporting_dag.py) |
| **Google Ads** | `google_ads_reporting_{slug}_{cid}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/google_ads/reporting_dag.py) |
| **DV360** | `dv360_reporting_{slug}_{adv}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/dv360/reporting_dag.py) |
| **CM360** | `cm360_ads_reporting_{slug}_{adv}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/cm360_ads/reporting_dag.py) |
| **GA4** | `ga4_reporting_{slug}_{prop}`, `_backfill` | `@daily` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/ga4/reporting_dag.py) |
| **Microsoft Ads** | `microsoft_ads_reporting_{slug}_{acct}`, `_backfill` | `0 10 * * *` / manual | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/microsoft_ads/reporting_dag.py) |
| **Google Sheets** | `google_sheets_reporting_brahmin_channel_benchmarks` | Manual (`None`) | [reporting_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/google_sheets/reporting_dag.py) |
| **File Import** | `{platform}_file_import_{config_id}` | Per-config / `manual` | [import_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/file_import/import_dag.py) |
| **Postgres → BQ CDC** | `alchemy_postgres_cdc_{slug}` | `*/5 * * * *` | [cdc_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_postgres_cdc/cdc_dag.py) |
| **BQ → Postgres CDC** | `alchemy_bigquery_cdc_{slug}` | `*/5 * * * *` | [cdc_dag.py](file:///home/tilt/Desktop/project/amp-airflow/dags/alchemy_bigquery_cdc/cdc_dag.py) |
| **dbt-core Transforms** | `dbt_{job}_{slug}`, `dbt_amp_dbt_{job}_{slug}` | Prod: job YAML; Non-prod: `None` | [client_dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/dags/client_dbt_transform.py) |
| **Lifecycle Bridge** | `lifecycle_bridge_sync` | `*/5 * * * *` | [lifecycle_bridge_sync.py](file:///home/tilt/Desktop/project/amp-airflow/dags/lifecycle_bridge_sync.py) |

---

## 6. `amp-airflow` vs. `alchemy-airflow` (Key Differences)

| Area | `amp-airflow` | `alchemy-airflow` |
|---|---|---|
| **Architecture** | **Multi-tenant:** isolated per-client datasets (`{platform}_{slug}`, `alchemy_{slug}`, `analytics_{guid}`) | **Single shared warehouse:** `dev_warehouse` / `qa_warehouse` / `prod_warehouse` |
| **Registry & Config** | Firestore `{env}-client-registry` + `{env}-file-import-config` | Airflow Variables (`account_list`) + BQ token tables (`token_central.py`) + `auto_import` |
| **Security Model** | Keyless SA impersonation per client (`alchemy-{slug}-sa`, `{slug}-analytics-sa`, vendor SAs) | Shared worker SA / JSON connections + GCS-cached tokens |
| **Onboarding** | Automated Cloud Functions (`client_create/update/remove`) + Pub/Sub bridge | Manual/scripted; only `criteo_accounts` Cloud Function exists |
| **Pipelines** | Ad/analytics connectors (`meta`, `tiktok`, `google_ads`, `dv360`, `cm360`, `ga4`, `microsoft`, `criteo`), `file_import`, bidirectional Alchemy CDC, `dbt-core` jobs factory | 430 DAG files centered on Amazon (`sp_api`, `ams`, `amc`, `avc`, Scrapy/Selenium crawlers) + 20+ partner/retail feeds (`instacart`, `kroger`, `citrus`, `skai`, `trade_desk`, `auto_import`, etc.) |
| **dbt & CDC** | Built-in `dbt-core` jobs factory + bidirectional Postgres↔BQ CDC DAGs | Neither runs inside `alchemy-airflow` DAGs |
| **DAG Style** | Strictly TaskFlow (`@dag`, `@task`, `@setup`) in modular packages | Mix of `@task`, legacy operator DAGs, crawlers, Dataflow scripts |
| **Tooling & CI** | `uv` (`uv.lock`), `ruff` (`0.17.3`), `pytest` + `pytest-cov` (45% floor), `DagBag` integrity test, Terraform IaC, `composer-local-dev` | `nox` + `pip`, `pylint` + `ruff` (`0.15.12`) + `snyk_scan`, no `DagBag` CI gate, custom `docker-compose.yml` |

---

## 7. Safety, Cost Guardrails & CI/CD

### Built-In Guardrails
- **dbt Cost Controls ([dbt_jobs.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_jobs.py), [dbt_transform.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/dbt_transform.py)):**
  - **Prod-only cron schedules:** Non-prod dbt DAGs render `schedule=None` unless `AMP_DBT_ALLOW_DEV_SCHEDULES=1`.
  - **CLI Flag Guardrail:** Rejects `--target`/`-t`, `--profile`, `--vars`, `--project-dir`, `--profiles-dir`, `--target-path`, `--log-path` (including clustered short flags) so external job YAMLs cannot hijack another tenant's target.
  - **Per-Dataset `--state` Guard:** Preflights `state:` selectors with `dbt ls --quiet` and blocks builds selecting >40% (`AMP_DBT_STATE_MAX_SHARE=0.4`) of the graph.
  - **Smart Retries & Classification:** Terminal/quota errors raise `AirflowFailException` without spending retries; transient errors save `run_id`-stamped artifacts to GCS so the retry runs `dbt retry` on failed/skipped nodes only.
- **Composer Worker Pinning ([requirements.txt](file:///home/tilt/Desktop/project/amp-airflow/requirements.txt)):** Holds `dbt-core>=1.11,<1.12` and `click==8.2.1` because `click>=8.3` crash-loops Composer 3 Celery workers.

### CI/CD ([cloudbuild.yaml](file:///home/tilt/Desktop/project/amp-airflow/cloudbuild.yaml) & [release.py](file:///home/tilt/Desktop/project/amp-airflow/scripts/release.py))
- **PRs:** `.github/workflows/uv-lock-check.yml` ensures `uv.lock` matches `pyproject.toml`.
- **Push to `develop` (Dev):** Runs `uv run --locked` (`ruff check`, `ruff format --check`, `pytest --cov`), rsyncs `plugins/` **before** `dags/` (protecting external `dags/dbt/{alchemy,amp-dbt}/`), and deploys Cloud Functions via [cloud_functions/deploy.sh](file:///home/tilt/Desktop/project/amp-airflow/cloud_functions/deploy.sh), standing down superseded builds ([ci_superseded.sh](file:///home/tilt/Desktop/project/amp-airflow/scripts/ci_superseded.sh)).
- **Push `N.N.N` tag on `main` (Prod):** Enforced by `make release-*` and the Cloud Build Release gate (verifies tag format, `origin/main` ancestry, and prod substitutions).

---

## 8. Known Technical Debt & Open Items

1. **Hardcoded Account Metadata in `targets.py`:** `google_ads`, `meta_ads`, and `dv360` require a code PR to allowlist new accounts; `tiktok_ads`, `ga4`, and `cm360_ads` hold per-account overrides/identity exceptions (ADR-0011) in Python dicts.
2. **Cross-Connector Duplication:** `GCS_BUCKET_MAP` is repeated in 8 `dags/` files; 5 connectors still keep private copies of live-table schema helpers instead of [live_table_contract.py](file:///home/tilt/Desktop/project/amp-airflow/plugins/core_functions/live_table_contract.py); `google_sheets` re-implements `resolve_raw_project()`.
3. **Parse-Time Filtering Asymmetry:** `google_ads`, `dv360`, `microsoft_ads`, and `criteo` filter by `registered_account_ids(..., include_paused=True)`, whereas `meta_ads`, `tiktok_ads`, `ga4`, and `cm360_ads` do not.
4. **Pending Cutovers:** SQL-only read isolation on dbt `raw_warehouse` & reverse-CDC `ad_groups`, legacy Criteo test backfill (`#21`), dbt failure notifications (`#133`), `dbt_alchemy_` prefix rename (`#339`), and `amp-dbt` deploy trigger (`#219`).

---

## 9. Quick Q&A Cheat Sheet

- **Q: How is a new client added?**
  - *A:* Automatically via Alchemy Pub/Sub → `lifecycle_bridge_sync` → Cloud Functions, or manually via `scripts/amp_clients_cli.py`. Then store vendor API credentials in Secret Manager (or grant the SA access in the vendor UI) and unpause the generated DAGs.
- **Q: Why do raw BigQuery tables contain duplicate rows?**
  - *A:* By design—ingestion is append-only over overlapping lookback windows so late attribution updates are captured; dbt deduplicates downstream.
- **Q: What happens if one client's pipeline fails?**
  - *A:* Because every client has its own DAGs, failures are isolated to that client's DAG; other clients keep running normally.
- **Q: Does `amp-airflow` replace `alchemy-airflow` completely?**
  - *A:* No—`alchemy-airflow` still handles Amazon (`sp_api`, `ams`, `amc`, `avc`, crawlers) and legacy single-warehouse feeds, while `amp-airflow` is the multi-tenant platform for per-client ingestion, Alchemy CDC, and `dbt-core` transforms.
