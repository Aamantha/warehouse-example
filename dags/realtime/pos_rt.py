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
    dag_id='pubsub_to_bq_streaming',
    default_args=default_args,
    description='Stream POS transactions from PubSub to BigQuery using Dataflow',
    schedule_interval=None,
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

    # Path to your Beam pipeline scripts
    BEAM_PYTHON_FILE = 'gs://dataflow-test-amantha/scripts/pos_rt_aggregated.py'


    # Beam Python job operator - Raw streaming
    rt_pos = BeamRunPythonPipelineOperator(
        task_id='run_pubsub_to_bq_pipeline',
        py_file=BEAM_PYTHON_FILE,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'streaming': True,
            'staging_location': 'gs://dataflow-staging-asia-southeast1-636794316686/staging',
            'temp_location': 'gs://dataflow-staging-asia-southeast1-636794316686/tmp',
            'autoscaling_algorithm': 'THROUGHPUT_BASED',
            'max_num_workers': 1,
            'worker_machine_type': 'n1-standard-1'
        }
    )

    start >> [rt_pos] >> end_dag