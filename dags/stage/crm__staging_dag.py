# Import statements
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowConfiguration


yesterday = datetime.now() - timedelta(days=1)

project_id = "project-dc4d6928-1602-4889-a9e"
region = "asia-southeast1"
python_file = "gs://us-central1-composer-scd2-5607404f-bucket/dags/scripts/crm_tble_staging.py"
temp_location = "gs://data_eng_demos/temp"
staging_location = "gs://data_eng_demos/staging"
source_dataset = "raw_db"
source_table = "crm_customer_profiles"
target_dataset = "stage_db"
target_table = "crm_customer_profiles_stg"


# Default arguments
default_args = {
    'start_date': yesterday,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# DAG definition
with DAG(
    dag_id='crm_table_staging_dataflow',
    catchup=False,
    schedule_interval=timedelta(days=1),
    default_args=default_args
) as dag:

    # Dummy start task
    start = DummyOperator(
        task_id='start'
    )

    # Dataflow batch job
    dataflow_batch_process_logs = BeamRunPythonPipelineOperator(
        task_id='dataflow_batch_process_logs',
        py_file=python_file,
        runner='DataflowRunner',
        pipeline_options={
            'project': project_id,
            'region': region,
            'source-dataset': source_dataset,
            'source-table': source_table,
            'target-dataset': target_dataset,
            'target-table': target_table,
            'temp_location': temp_location,
            'staging_location': staging_location,
        },
        py_interpreter='python3',
        py_system_site_packages=False,
        dataflow_config=DataflowConfiguration(
            job_name='crm-table-staging',
            project_id=project_id,
            location=region,
            gcp_conn_id='google_cloud_default',
            wait_until_finished=True
        )
    )

    # Dummy end task
    end = DummyOperator(
        task_id='end'
    )

    # Task dependencies
    start >> dataflow_batch_process_logs >> end
