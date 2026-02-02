from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowTemplatedJobStartOperator
from airflow.utils.dates import days_ago

GCS_INPUT_PATH = "gs://dataflow-test-amantha/sample_data/erp/erp/inventory_snapshot_2025_10_20.csv"  
BQ_OUTPUT_TABLE = "project-dc4d6928-1602-4889-a9e.raw_db.erp_inventory" 
TEMP_DIR = "gs://dataflow-test-amantha/tmp_data_loading/raw/" 

with DAG(
    dag_id="raw_ingestion_erp",
    start_date=days_ago(1),
    schedule_interval=None,  
    catchup=False,
    max_active_runs=1,
    tags=["raw", "erp"]
) as dag:

    start_dag = EmptyOperator(
        task_id="start_dag"
    )

    erp_inventory = DataflowTemplatedJobStartOperator(
        task_id="erp_inventory",
        template="gs://dataflow-templates/latest/GCS_CSV_to_BigQuery",
        parameters={
            "inputFilePattern": GCS_INPUT_PATH,
            "outputTable": BQ_OUTPUT_TABLE,
            "bigQueryLoadingTemporaryDirectory": TEMP_DIR,
            "schemaJSONPath": "gs://dataflow-test-amantha/schemas/raw/erp_inventory_schema.json",
            "badRecordsOutputTable": "project-dc4d6928-1602-4889-a9e.raw_db.erp_inventory_bad_records",
            "delimiter": ",",
            "csvFormat": "Default"
        },
        location="asia-southeast1",  
        project_id="project-dc4d6928-1602-4889-a9e"  
    )

    end_dag = EmptyOperator(
        task_id="end_dag"
    )

    start_dag >> erp_inventory >> end_dag