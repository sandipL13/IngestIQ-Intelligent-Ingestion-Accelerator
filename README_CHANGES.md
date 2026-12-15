# IngestIQ Framework - Added Features & Modifications Reference

This document outlines the custom features, metadata fields, archiving logic, and logging enhancements added to the IngestIQ Intelligent Ingestion Accelerator.

---

## 1. Custom Metadata Columns & Features (DynamoDB)

### A. The `filter` Column (`TABLE_LOAD_TYPE`)
* **How it works:**
  Allows users to define custom filtering rules at the table level in DynamoDB. When specified, IngestIQ constructs a SQL query appending the custom clause:
  ```sql
  SELECT *
  FROM {table_name}
  WHERE {filter_condition}
  ```
* **Trigger Conditions:**
  * Has **medium-high priority** (evaluated right after `query_path`).
  * Triggers **only if** `query_path` is empty/absent and the `filter` field is populated.
  * Completely overrides standard `load_type` logic (so `full_load` / `cdc_load` logic is bypassed).

### B. The `query_path` Column (`TABLE_LOAD_TYPE`)
* **How it works:**
  Enables running custom SQL query scripts stored in S3. 
  1. The code pulls the filename from the `QUERY_PATH` column in DynamoDB.
  2. Resolves the S3 path as `metadata_related_files/{database_name}/{query_path}`.
  3. Uses `boto3` to retrieve the SQL script content, decodes it as UTF-8, trims trailing spaces/semicolons, and executes it as the base ingestion query.
* **Trigger Conditions:**
  * Has the **highest priority** in query generation.
  * If `query_path` is present and not empty, it will **always trigger first**, ignoring metadata filters and the configured `load_type`.

### C. The `table_id` Column (`TABLE_LOAD_TYPE`)
* **How it works:**
  * Fetched in [metadata.py](file:///c:/temp/IngestIQ-Package-Updated/Jana-Bank-IngestIQ-Package-Updated_09_07%20(3)/Jana-Bank-IngestIQ-Package-Updated/Jana-Bank-IngestIQ-Package/IngestIQ-Intelligent-Ingestion-Accelerator/IngestIQ/utils/metadata.py#L112) as `"table_id": item.get("table_id")`.
  * Provides a unique alphanumeric identifier for auditing, logging, and mapping tables in external metadata catalogs or downstream jobs.

---

## 2. Execution Runtime Tracking

### The `refresh_timestamp` Column (`TABLE_RUN_TIME_METADATA`)
* **How it works:**
  Keeps track of the exact system execution timestamp when IngestIQ processes a table.
* **Update Process:**
  * Handled inside `update_timestamp` in `metadata.py`.
  * Updated at the end of every successful ingestion run (both for `full_load` and `cdc_load` tables).
  * Calculated in the **Asia/Kolkata** (IST) timezone (`ZoneInfo("Asia/Kolkata")`) with format `%Y-%m-%d %H:%M:%S.%f`.
  * For CDC runs, IngestIQ updates both the incremental marker `last_updated_on` (representing source data freshness) and `refresh_timestamp` (representing system processing time).

---

## 3. Data Archiving Logic

### The `archive_existing_data` Function (`loader.py`)
* **Why it is needed:**
  During `full_load` executions, Spark is configured to write in `overwrite` mode. However, since files are written to S3 in timestamp/date-partitioned directories, traditional overwrites might leave older, redundant runs and clutters of historical data in place. Archiving ensures the active prefix is clean while preserving previous loads.
* **How it works:**
  1. Triggered in [etl_job.py](file:///c:/temp/IngestIQ-Package-Updated/Jana-Bank-IngestIQ-Package-Updated_09_07%20(3)/Jana-Bank-IngestIQ-Package-Updated/Jana-Bank-IngestIQ-Package/IngestIQ-Intelligent-Ingestion-Accelerator/IngestIQ/jobs/etl_job.py#L143-L144) only when `load_type == "full_load"`.
  2. Lists all existing keys in the active target prefix: `{source_type}/{database_name}/{table_name}/`.
  3. If no objects exist (first-time ingestion), it skips execution.
  4. Copies all existing files to an archive location: `archive/{source_type}/{database_name}/{table_name}/`.
  5. Once copy operations are fully completed, it deletes the original keys in batches of 1,000 (following S3 bulk delete API limits).

---

## 4. Metadata Synchronization Script

### Excel-Based Metadata Population (`populate_metadata.py`)
* **How it works:**
  Allows bulk configuration of ingestion parameters via Excel spreadsheets uploaded to S3, rather than manual DynamoDB entries.
* **Glue Job Parameters:**
  * `--BUCKET`: The S3 bucket name.
  * `--KEY_LOAD_TYPE`: S3 object key pointing to the `TABLE_LOAD_TYPE` Excel sheet.
  * `--KEY_RUN_TIME_METADATA`: S3 object key pointing to the `TABLE_RUN_TIME_METADATA` Excel sheet.
* **Data Processing & Type Casting:**
  Reads sheets via `pd.read_excel()` and handles conversion using `_dynamo_value` to ensure DynamoDB compatibility:
  * **Null/NaN cells:** Written as empty strings (`""`) to ensure fields are always initialized.
  * **Booleans:** Converted to `"TRUE"` or `"FALSE"` strings.
  * **Numbers:** Integers are cast to `int` and floating-point values are converted to `Decimal` objects (required by AWS DynamoDB Boto3 resource API).

---

## 5. Execution Logging & Metrics

Detailed logging output has been added across the ingestion lifecycle:
* **Query Execution Audit:** Prints the raw queries, partitioned boundaries, and final compiled SQL strings before pushing them to JDBC.
* **Data Extraction Stats:** Prints total extracted rows per table: `Rows extracted: {df.count()}` or `Rows extracted: 0 — skipping {table_name}`.
* **Write Lifecycle logs:** Logs the beginning and completion of the S3 write lifecycle (`Writing to S3 for {table_name}....` -> `Completed writing to S3 for table: {table_name}`).
