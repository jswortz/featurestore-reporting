import os
import time
from google.cloud import bigquery
from google.cloud import aiplatform
from google.cloud import monitoring_v3

PROJECT_ID = "wortz-project-352116"
LOCATION = "us-central1"
DATASET_ID = "featurestore_demo"
TABLE_ID = "users_fs_reporting"
ONLINE_STORE_ID = "fs_test_store"
FEATURE_VIEW_ID = "users_view"

def setup_bigquery():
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

    # Insert sample data
    rows_to_insert = [
        {"user_id": "user1", "age": 25, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
        {"user_id": "user2", "age": 30, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
        {"user_id": "user3", "age": 35, "feature_timestamp": "2023-01-01 00:00:00 UTC"},
    ]
    
    errors = client.insert_rows_json(table_ref, rows_to_insert)
    if not errors:
        print("New rows have been added.")
    else:
        print(f"Encountered errors while inserting rows: {errors}")

def setup_feature_store():
    # Initialize Vertex AI
    aiplatform.init(project=PROJECT_ID, location=LOCATION)

    from google.cloud.aiplatform_v1 import (
        FeatureOnlineStoreAdminServiceClient,
        FeatureOnlineStore,
        FeatureView,
        BigQuerySource
    )
    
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
    except Exception as e:
        print(f"Store exists or error: {e}")

    # Create Feature View
    try:
        store_path = f"{parent}/featureOnlineStores/{ONLINE_STORE_ID}"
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
    except Exception as e:
        print(f"Feature View exists or error: {e}")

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

def get_metrics():
    client = monitoring_v3.MetricServiceClient()
    project_name = f"projects/{PROJECT_ID}"
    
    # Wait for metrics to propagate
    print("Waiting 30 seconds for metrics to propagate...")
    time.sleep(30)

    metric_type = 'aiplatform.googleapis.com/featureonlinestore/online_serving/sync_rows_count'
    now = time.time()
    seconds = int(now)
    nanos = int((now - seconds) * 10**9)
    interval = monitoring_v3.TimeInterval(
        {
            "end_time": {"seconds": seconds, "nanos": nanos},
            "start_time": {"seconds": (seconds - 3600 * 24), "nanos": nanos},
        }
    )

    request = monitoring_v3.ListTimeSeriesRequest(
        name=project_name,
        filter=f'metric.type = "{metric_type}"', 
        interval=interval,
        view=monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL
    )

    try:
        while True:
            try:
                results = client.list_time_series(request)
                results_list = list(results)
                if not results_list:
                    print("No metrics found yet, waiting 30s...")
                    time.sleep(30)
                    continue
                
                print("Metrics retrieval results for sync_rows_count:")
                for result in results_list:
                    print(f"Resource: {result.resource.type}")
                    for label, value in result.metric.labels.items():
                        print(f"  {label}: {value}")
                    for point in result.points:
                        print(f"  Value: {point.value.int64_value}")
                break # Success!
            except Exception as e:
                if "404" in str(e) or "Cannot find metric(s)" in str(e):
                    print("Metrics not yet available (404), waiting 30s...")
                    time.sleep(30)
                else:
                    raise e
    except Exception as e:
        print(f"Error retrieving metrics: {e}")

if __name__ == "__main__":
    setup_bigquery()
    setup_feature_store()
    get_metrics()
