"""
Feature Store Metrics Reporting Loop

This script automates the process of:
1. Setting up a BigQuery table with sample user data.
2. Provisioning a Vertex AI Feature Online Store and Feature View.
3. Synchronizing data from BigQuery to the Online Store.
4. Generating a simplified report of entities synced by job.

Key Architectural Decisions:
- Batch Loading: We use `load_table_from_json` instead of streaming (`insert_rows_json`) 
  because streaming data stays in a buffer that is invisible to Vertex AI sync jobs for 
  variable amounts of time. Batch loads are available immediately.
- Global Metrics: Since Vertex AI does not expose a native 'total entity count' API, 
  we rely on the 'row_synced' metric from the most recent successful sync job.
"""
import os
import time
from google.cloud import bigquery
from google.cloud import aiplatform
from google.cloud import monitoring_v3
from google.api_core import exceptions as google_exceptions
from google.cloud.aiplatform_v1 import (
    FeatureOnlineStoreAdminServiceClient,
    FeatureOnlineStoreServiceClient,
    FeatureOnlineStore,
    FeatureView,
    FetchFeatureValuesRequest,
    FeatureViewDataKey
)

PROJECT_ID = "wortz-project-352116"
LOCATION = "us-central1"
DATASET_ID = "featurestore_demo"
TABLE_ID = "users_fs_reporting"
ONLINE_STORE_ID = "fs_test_store"
FEATURE_VIEW_ID = "users_view"

def setup_bigquery():
    """
    Initializes the BigQuery dataset and table for Feature Store sourcing.
    Inserts sample data using a Batch Load job to ensure immediate visibility for syncs.
    """
    client = bigquery.Client(project=PROJECT_ID)
    
    # Dataset reference
    dataset_ref = f"{PROJECT_ID}.{DATASET_ID}"
    
    # Create table
    table_ref = f"{dataset_ref}.{TABLE_ID}"
    schema = [
        bigquery.SchemaField("user_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("age", "INTEGER", mode="NULLABLE"),
        bigquery.SchemaField("feature_timestamp", "TIMESTAMP", mode="REQUIRED"),
    ]
    table = bigquery.Table(table_ref, schema=schema)
    try:
        table = client.create_table(table, exists_ok=True)
        print(f"Table {table.table_id} created/exists.")
    except Exception as e:
        print(f"Error creating table: {e}")

    # Insert sample data using Batch Load (more reliable for Feature Store Sync than Streaming)
    rows_to_insert = [
        {"user_id": "user1", "age": 25, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
        {"user_id": "user2", "age": 30, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
        {"user_id": "user3", "age": 35, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
    ]
    
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    try:
        load_job = client.load_table_from_json(rows_to_insert, table_ref, job_config=job_config)
        load_job.result() # Wait for completion
        print(f"Batch load complete. {len(rows_to_insert)} rows added to {TABLE_ID}.")
    except Exception as e:
        print(f"Error loading data to BigQuery: {e}")

def setup_feature_store():
    """
    Provision or retrieve the Vertex AI Feature Online Store and Feature View.
    Ensures idempotency by catching 'AlreadyExists' exceptions and retrieving the existing resources.
    """
    # Initialize Vertex AI
    aiplatform.init(project=PROJECT_ID, location=LOCATION)
    
    admin_client = FeatureOnlineStoreAdminServiceClient(client_options={"api_endpoint": f"{LOCATION}-aiplatform.googleapis.com"})
    
    parent = f"projects/{PROJECT_ID}/locations/{LOCATION}"
    
    # Create Feature Online Store
    try:
        fos = FeatureOnlineStore(
            bigtable=FeatureOnlineStore.Bigtable(
                auto_scaling=FeatureOnlineStore.Bigtable.AutoScaling(
                    min_node_count=1,
                    max_node_count=2,
                    cpu_utilization_target=80
                )
            )
        )
        print("Creating Feature Online Store...")
        operation = admin_client.create_feature_online_store(
            parent=parent,
            feature_online_store=fos,
            feature_online_store_id=ONLINE_STORE_ID
        )
        operation.result()
        print("Feature Online Store created.")
    except google_exceptions.AlreadyExists:
        print(f"Feature Online Store {ONLINE_STORE_ID} already exists.")
    except Exception as e:
        print(f"Error creating Feature Online Store: {e}")

    # Create Feature View
    store_path = f"{parent}/featureOnlineStores/{ONLINE_STORE_ID}"
    try:
        fv = FeatureView(
            big_query_source=FeatureView.BigQuerySource(
                uri=f"bq://{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}",
                entity_id_columns=["user_id"]
            ),
            sync_config=FeatureView.SyncConfig(
                cron="0 0 * * *"
            )
        )
        print("Creating Feature View...")
        operation = admin_client.create_feature_view(
            parent=store_path,
            feature_view=fv,
            feature_view_id=FEATURE_VIEW_ID
        )
        operation.result()
        print("Feature View created.")
    except google_exceptions.AlreadyExists:
        print(f"Feature View {FEATURE_VIEW_ID} already exists.")
    except Exception as e:
        print(f"Error creating Feature View: {e}")

    # Sync Feature View
    try:
        view_path = f"{parent}/featureOnlineStores/{ONLINE_STORE_ID}/featureViews/{FEATURE_VIEW_ID}"
        print(f"Starting sync for {view_path}...")
        response = admin_client.sync_feature_view(feature_view=view_path)
        print(f"Sync started: {response.feature_view_sync}")
        
        # Wait for sync to complete (basic polling)
        print("Waiting for sync to complete...")
        while True:
            sync_info = admin_client.get_feature_view_sync(name=response.feature_view_sync)
            if sync_info.run_time.end_time: # Has an end time
                print(f"Sync completed. Status: {sync_info.status if hasattr(sync_info, 'status') else 'done' }")
                break
            time.sleep(10)
    except Exception as e:
        print(f"Error starting/polling sync: {e}")

    # Perform a sample read to generate serving metrics
    try:
        serving_client = FeatureOnlineStoreServiceClient(client_options={"api_endpoint": f"{LOCATION}-aiplatform.googleapis.com"})
        
        print(f"Performing sample read for user 'user1'...")
        view_path = f"{parent}/featureOnlineStores/{ONLINE_STORE_ID}/featureViews/{FEATURE_VIEW_ID}"
        read_request = FetchFeatureValuesRequest(
            feature_view=view_path,
            data_key=FeatureViewDataKey(key="user1")
        )
        read_response = serving_client.fetch_feature_values(request=read_request)
        print("Read successful.")
        if hasattr(read_response, 'key_values') and read_response.key_values.features:
            for feature in read_response.key_values.features:
                print(f" - Feature: {feature.name}, Value: {feature.value}")
        else:
            print(" - No features returned (check if user exists in store)")
    except Exception as e:
        print(f"Error performing sample read: {e}")

class FeatureStoreReport:
    """
    A utility class for gathering and formatting metrics from BigQuery, 
    Vertex AI Feature Store Admin, and Cloud Monitoring.
    """
    def __init__(self, project_id, location, online_store_id, feature_view_id):
        self.project_id = project_id
        self.location = location
        self.os_id = online_store_id
        self.fv_id = feature_view_id
        self.admin_client = FeatureOnlineStoreAdminServiceClient(
            client_options={"api_endpoint": f"{LOCATION}-aiplatform.googleapis.com"}
        )
        self.bq_client = bigquery.Client(project=project_id)
        self.monitoring_client = monitoring_v3.MetricServiceClient()

    def get_bq_ground_truth(self):
        query = f"SELECT COUNT(DISTINCT user_id) as entity_count FROM `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}`"
        results = self.bq_client.query(query).result()
        for row in results:
            return row.entity_count
        return 0

    def get_sync_stats(self):
        """
        Retrieves the history of sync jobs for the Feature View.
        Fetches the full 'FeatureViewSync' object for each job to extract 'row_synced'.
        """
        parent = f"projects/{self.project_id}/locations/{self.location}/featureOnlineStores/{self.os_id}/featureViews/{self.fv_id}"
        sync_list = list(self.admin_client.list_feature_view_syncs(parent=parent))
        
        report = []
        for sync in sync_list[:5]: # Last 5 syncs
            # Fetch full sync object to get sync_summary
            full_sync = self.admin_client.get_feature_view_sync(name=sync.name)
            sync_id = full_sync.name.split("/")[-1]
            rows = 0
            if hasattr(full_sync, 'sync_summary') and hasattr(full_sync.sync_summary, 'row_synced'):
                rows = full_sync.sync_summary.row_synced
            
            # Format timestamp safely
            end_time_str = "N/A"
            if full_sync.run_time.end_time:
                try:
                    # Convert protobuf Timestamp to python datetime
                    dt = full_sync.run_time.end_time
                    if hasattr(dt, 'to_datetime'):
                        dt = dt.to_datetime()
                    end_time_str = dt.strftime("%Y-%m-%d %H:%M:%S UTC")
                except Exception:
                    end_time_str = str(full_sync.run_time.end_time)

            report.append({
                "job_id": sync_id,
                "status": "COMPLETED" if full_sync.run_time.end_time else "RUNNING",
                "rows_synced": rows,
                "end_time": end_time_str
            })
        return report

    def get_store_summary(self, sync_stats):
        """Computes the estimated total capacity by finding the latest non-zero sync."""
        latest_data_sync = next((s for s in sync_stats if s['rows_synced'] > 0), None)
        return {
            "estimated_total": latest_data_sync['rows_synced'] if latest_data_sync else 0,
            "last_active_job": latest_data_sync['job_id'] if latest_data_sync else "None"
        }

    def get_serving_metrics(self):
        project_name = f"projects/{self.project_id}"
        metric_type = 'aiplatform.googleapis.com/featureonlinestore/serving_data_ages'
        now = time.time()
        interval = monitoring_v3.TimeInterval({
            "end_time": {"seconds": int(now)},
            "start_time": {"seconds": int(now - 3600)},
        })
        request = monitoring_v3.ListTimeSeriesRequest(
            name=project_name, filter=f'metric.type = "{metric_type}"', interval=interval
        )
        try:
            results = list(self.monitoring_client.list_time_series(request))
            return results
        except Exception:
            return []

    def print_report(self):
        sync_stats = self.get_sync_stats()
        
        print("\n" + "-"*40)
        print("ENTITIES SYNCED BY JOB REPORT")
        print("-"*40)
        
        for sync in sync_stats:
            print(f"Job ID: {sync['job_id']:20} | Entities Synced: {sync['rows_synced']}")
        
        print("-"*40 + "\n")
        
        # Return a mock bq_count and sync_stats for the loop to function
        return 0, sync_stats

def reporting_loop():
    """
    The main execution loop.
    Iteratively prints the sync report and waits until a job with non-zero 
    synced rows is detected, indicating a successful data migration.
    """
    reporter = FeatureStoreReport(PROJECT_ID, LOCATION, ONLINE_STORE_ID, FEATURE_VIEW_ID)
    
    print("Starting Reporting Loop...")
    for i in range(10): # Max 10 iterations
        bq_count, sync_stats = reporter.print_report()
        
        # Heuristic for success: at least one completed sync with rows
        completed_syncs = [s for s in sync_stats if s['status'] == "COMPLETED" and s['rows_synced'] > 0]
        
        if completed_syncs:
            print(f"Success! Found {len(completed_syncs)} completed syncs with data.")
            break
        else:
            print(f"Report incomplete or no data synced yet. Waiting 30s (Iteration {i+1}/10)...")
            time.sleep(30)

if __name__ == "__main__":
    setup_bigquery()
    setup_feature_store()
    reporting_loop()
