This is a missing-field rejection, not a type mismatch: dev's table was missing
  `target_details.theme_id` entirely, and the load job wasn't allowed to add it. Root cause:
  dev's table schema had drifted behind prod's (prod already has `theme_id` as `STRING`).
 
- **Resolution used**: rather than patching dev's schema field-by-field, replaced dev's table
  wholesale by copying prod's current schema + data down to dev. This closes the `theme_id` gap
  automatically (prod already has the field) but carries prod's still-open `product_age_range_resolved`
  `INTEGER` bug forward too — migrate dev separately afterward if needed.
```sql
  CREATE OR REPLACE TABLE `mercury-dev-environment.dev_warehouse.ams_targets_export`
  AS
  SELECT *
  FROM `mercury-raw-data.prod_warehouse.ams_targets_export`;
```
 
  Requirements/caveats:
  - Both datasets must be in the same BigQuery region/location for cross-project `CREATE TABLE ...
    AS SELECT` to work; otherwise use `bq cp` (Data Transfer Service) instead.
  - 564 GiB read + write — real cost and runtime, run in a low-traffic window.
  - Destroys whatever was previously in dev's table. Back up first if needed:
```bash
    bq cp mercury-dev-environment:dev_warehouse.ams_targets_export \
          mercury-dev-environment:dev_warehouse.ams_targets_export_backup_pre_copy
```
  - Requires `bigquery.tables.getData` on the prod source project and
    `bigquery.tables.create`/`update` on the dev destination project.
- **Dev-specific CAST migration** — once dev's table has `theme_id` (via the copy above or
  otherwise), run this to fix `product_age_range_resolved` on dev the same way as prod:
```sql
  CREATE OR REPLACE TABLE `mercury-dev-environment.dev_warehouse.ams_targets_export`
  AS
  SELECT
    * REPLACE (
      (
        SELECT AS STRUCT
          target_details.* REPLACE (
            CAST(target_details.product_age_range_resolved AS STRING) AS product_age_range_resolved
          )
      ) AS target_details
    )
  FROM `mercury-dev-environment.dev_warehouse.ams_targets_export`;
```
 
- Alternative if you want schema-only (no data) parity instead of a full copy:
```bash
  bq show --schema --format=prettyjson \
    mercury-raw-data:prod_warehouse.ams_targets_export \
    > prod_ams_targets_export_schema.json
 
  bq mk --table --force \
    --schema=prod_ams_targets_export_schema.json \
    mercury-dev-environment:dev_warehouse.ams_targets_export
```
 
  Preferred over hand-writing DDL from the BigQuery console's schema tab — the console's flattened
  column list loses nesting/indentation, making manual reconstruction error-prone (ambiguous which
  fields sit inside `target_details` vs. as top-level siblings after it).