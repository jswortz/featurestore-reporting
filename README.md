# Feature Store Metrics Reporting Loop

An automated synchronization and metrics reporting solution for Vertex AI Feature Online Stores (FeatureView) sourced from BigQuery.

## How It Works

This solution automates the end-to-end data lifecycle from BigQuery ingestion to Vertex AI Online Serving, featuring an intelligent **Reporting Loop** that monitors synchronization progress.

### 1. Ingestion Strategy: Batch Load vs. Streaming
A critical architectural feature of this repository is the use of **BigQuery Batch Loads** (`load_table_from_json`) instead of the traditional Streaming API.
- **Problem**: Streaming inserts are held in a buffer that is invisible to Vertex AI Feature View sync jobs, often resulting in "0 rows synced" reports even when data is present in BigQuery.
- **Solution**: Batch loading ensures that data is committed and immediately visible to the sync job, providing reliable and predictable metrics.

### 2. The Reporting Loop
Because Vertex AI does not expose a native "total entity count" API, this script implements a **Reporting Loop** that:
- Triggers a Feature View Sync.
- Waits for completion.
- Scans `FeatureViewSync` metadata to extract `row_synced` for the latest and historical jobs.
- Reports a cumulative view of entities synced per job.

## Scope
- **Sources**: BigQuery (New-line delimited JSON).
- **Destinations**: Vertex AI Feature Online Store (FeatureView).
- **Metrics**: Entity count by sync job, Data Freshness (Cloud Monitoring).

## Inputs
The script requires a BigQuery table with the following schema:
- `user_id` (STRING, REQUIRED): The unique entity identifier.
- `age` (INTEGER, NULLABLE): A sample feature field.
- `feature_timestamp` (TIMESTAMP, REQUIRED): The event timestamp used for differential syncing.

### Environment Configuration
The following identifiers are configured in `main.py`:
- `PROJECT_ID`: Your GCP Project.
- `LOCATION`: e.g., `us-central1`.
- `DATASET_ID` / `TABLE_ID`: The BigQuery source.
- `ONLINE_STORE_ID` / `FEATURE_VIEW_ID`: The Vertex AI targets.

## Outputs
The primary output is the **Entities Synced by Job Report**, presented in a clean, human-readable format:

```text
----------------------------------------
ENTITIES SYNCED BY JOB REPORT
----------------------------------------
Job ID: 4400120460616925184  | Entities Synced: 0
Job ID: 2691004402029821952  | Entities Synced: 36
Job ID: 6123099161807028224  | Entities Synced: 33
Job ID: 2665742022870040576  | Entities Synced: 30
----------------------------------------
```

## Quick Start
```bash
uv run python main.py
```
This will run the setup, ingestion, sync, and report in one sequence.
