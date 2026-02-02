from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowTemplatedJobStartOperator
from airflow.utils.dates import days_ago


GCS_INPUT_PATH = "gs://dataflow-test-amantha/sample_data/crm/crm/crm_customer_profiles_1000.csv"  
BQ_OUTPUT_TABLE = "project-dc4d6928-1602-4889-a9e.raw_db.crm_customer_profiles" 
TEMP_DIR = "gs://dataflow-test-amantha/tmp_data_loading/raw/" 


with DAG(
    dag_id="raw_ingestion_crm",
    start_date=days_ago(1),
    schedule_interval=None,  
    catchup=False,
    max_active_runs=1,
    tags=["raw", "crm"]
) as dag:

    start_dag = EmptyOperator(
        task_id="start_dag"
    )

    crm_customer_profiles = DataflowTemplatedJobStartOperator(
        task_id="crm_customer_profiles",
        template="gs://dataflow-templates/latest/GCS_CSV_to_BigQuery",
        parameters={
            "inputFilePattern": GCS_INPUT_PATH,
            "outputTable": BQ_OUTPUT_TABLE,
            "bigQueryLoadingTemporaryDirectory": TEMP_DIR,
            "schemaJSONPath": "gs://dataflow-test-amantha/schemas/raw/crm_customer_profiles_schema.json",
            "badRecordsOutputTable": "project-dc4d6928-1602-4889-a9e.raw_db.crm_customer_profiles_bad_records",
            "delimiter": ",",
            "csvFormat": "Default"
        },
        location="asia-southeast1",  
        project_id="project-dc4d6928-1602-4889-a9e"  
    )

    end_dag = EmptyOperator(
        task_id="end_dag"
    )

    start_dag >> crm_customer_profiles >> end_dag
