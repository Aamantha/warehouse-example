from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.utils.dates import days_ago
from datetime import timedelta


GCS_INPUT_PATH = "gs://dataflow-test-amantha/sample_data/ecommerce/ecommerce/ecommerce_orders_*.json"  
BQ_OUTPUT_TABLE = "project-dc4d6928-1602-4889-a9e.raw_db.ecommerce_orders" 
TEMP_DIR = "gs://dataflow-test-amantha/tmp_data_loading/raw/" 
BEAM_SCRIPT = "/home/airflow/gcs/dags/beam/ecommerce_orders_loader.py"
BQ_SCHEMA = "order_id:STRING,customer_id:STRING,store_id:STRING,total_amount:FLOAT,payment_type:STRING,timestamp:STRING"

with DAG(
    dag_id="raw_ingestion_ecommerce",
    start_date=days_ago(1),
    schedule_interval="0 * * * *",  
    catchup=False,
    max_active_runs=1,
    tags=["raw", "ecommerce"]
) as dag:

    start_dag = EmptyOperator(
        task_id="start_dag"
    )

    ecommerce_orders = BeamRunPythonPipelineOperator(
        task_id="ecommerce_orders",
        py_file=BEAM_SCRIPT,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'temp_location': TEMP_DIR,
            'staging_location': TEMP_DIR,
            'job_name': 'ecommerce-orders-loader',
            'max_num_workers': 2,
            'gcs_input_path': GCS_INPUT_PATH,
            'bq_output_table': BQ_OUTPUT_TABLE,
            'bq_schema': BQ_SCHEMA,
        },
        py_requirements=['apache-beam[gcp]==2.50.0'],
    )

    end_dag = EmptyOperator(
        task_id="end_dag"
    )

    start_dag >> ecommerce_orders >> end_dag
