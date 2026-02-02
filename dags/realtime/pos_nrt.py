from airflow import DAG
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
from airflow.operators.empty import EmptyOperator


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


with DAG(
    dag_id='pos_nrt_batch_processing',
    default_args=default_args,
    description='Near-Real-Time POS data batch processing every 15 minutes',
    schedule_interval='*/15 * * * *',
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
) as dag:
    
    start = EmptyOperator(
        task_id='start'
    )

    end_dag = EmptyOperator(
        task_id='end_dag'
    )

    BEAM_AGGREGATED_FILE = 'gs://dataflow-test-amantha/scripts/rt_pos.py'


    nrt_pos_batch = BeamRunPythonPipelineOperator(
        task_id='run_pos_nrt_batch_pipeline',
        py_file=BEAM_AGGREGATED_FILE,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'staging_location': 'gs://dataflow-staging-asia-southeast1-636794316686/staging',
            'temp_location': 'gs://dataflow-staging-asia-southeast1-636794316686/tmp',
            'autoscaling_algorithm': 'THROUGHPUT_BASED',
            'max_num_workers': 1,
            'worker_machine_type': 'n1-standard-1'
        }
    )

    start >> nrt_pos_batch >> end_dag
