from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago
from datetime import timedelta


BEAM_ECOMMERCE_SCRIPT = "gs://us-central1-airflow-test-0e687cef-bucket/dags/beam/fact_ecommerce_sales.py"
BEAM_ECOMMERCE_DAILY_SCRIPT = "gs://us-central1-airflow-test-0e687cef-bucket/dags/beam/fact_ecommerce_sales_daily.py"
TEMP_DIR = "gs://dataflow-test-amantha/tmp_data_loading/stage/"
BEAM_POS_SCRIPT = "gs://us-central1-airflow-test-0e687cef-bucket/dags/beam/fact_pos_transaction.py"
BEAM_POS_DAILY_SCRIPT = "gs://us-central1-airflow-test-0e687cef-bucket/dags/beam/fact_pos_transactions_daily.py"

with DAG(
    dag_id="stage_db_fact",
    start_date=days_ago(1),
    schedule_interval="0 2 * * *",  # Daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=["stage", "fact"]
) as dag:

    start_dag = EmptyOperator(
        task_id="start_dag"
    )

    # dependancy_check_dim_customer = ExternalTaskSensor(
    #     task_id="dependancy_check_dim_customer",
    #     external_dag_id="raw_ingestion_ecommerce",
    #     external_task_id="end_dag",
    #     allowed_states=['success'],
    #     failed_states=['failed', 'upstream_failed'],
    #     mode='reschedule',
    #     poke_interval=60,
    #     timeout=3600,
    # )

    dependancy_check_dim_customer = EmptyOperator(
        task_id="dependancy_check_dim_customer"
    )

    # ====== ECOMMERCE PIPELINE ======
    fact_ecommerce_sales = BeamRunPythonPipelineOperator(
        task_id="fact_ecommerce_sales",
        py_file=BEAM_ECOMMERCE_SCRIPT,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'temp_location': TEMP_DIR,
            'staging_location': TEMP_DIR,
            'job_name': 'fact-ecommerce-sales-build',
            'max_num_workers': 2,
            'source_project': 'project-dc4d6928-1602-4889-a9e',
            'source_dataset': 'raw_db',
            'source_table': 'e_commerce',
            'dest_project': 'project-dc4d6928-1602-4889-a9e',
            'dest_dataset': 'warehouse',
            'dest_table': 'fact_ecommerce_sales',
        }
    )

    fact_ecommerce_sales_daily = BeamRunPythonPipelineOperator(
        task_id="fact_ecommerce_sales_daily",
        py_file=BEAM_ECOMMERCE_DAILY_SCRIPT,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'temp_location': TEMP_DIR,
            'staging_location': TEMP_DIR,
            'job_name': 'fact-ecommerce-sales-daily-partition',
            'max_num_workers': 1,
            'source_project': 'project-dc4d6928-1602-4889-a9e',
            'source_dataset': 'stage_db',
            'source_table': 'fact_ecommerce_sales',
            'dest_project': 'project-dc4d6928-1602-4889-a9e',
            'dest_dataset': 'stage_db',
            'dest_table': 'fact_ecommerce_sales_daily',
        }
    )

    # ====== POS PIPELINE ======
    fact_pos_transactions = BeamRunPythonPipelineOperator(
        task_id="fact_pos_transactions",
        py_file=BEAM_POS_SCRIPT,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'temp_location': TEMP_DIR,
            'staging_location': TEMP_DIR,
            'job_name': 'fact-pos-transactions-build',
            'max_num_workers': 1,
            'source_project': 'project-dc4d6928-1602-4889-a9e',
            'source_dataset': 'raw_rt_db',
            'source_table': 'pos_rt',
            'dest_project': 'project-dc4d6928-1602-4889-a9e',
            'dest_dataset': 'stage_db',
            'dest_table': 'fact_pos_transaction',
            'dest_failed_table': 'fact_pos_transaction_failed',
        }
    )

    fact_pos_transactions_daily = BeamRunPythonPipelineOperator(
        task_id="fact_pos_transactions_daily",
        py_file=BEAM_POS_DAILY_SCRIPT,
        pipeline_options={
            'runner': 'DataflowRunner',
            'project': 'project-dc4d6928-1602-4889-a9e',
            'region': 'asia-southeast1',
            'temp_location': TEMP_DIR,
            'staging_location': TEMP_DIR,
            'job_name': 'fact-pos-transactions-daily-partition',
            'max_num_workers': 1,
            'source_project': 'project-dc4d6928-1602-4889-a9e',
            'source_dataset': 'stage_db',
            'source_table': 'fact_pos_transaction',
            'dest_project': 'project-dc4d6928-1602-4889-a9e',
            'dest_dataset': 'stage_db',
            'dest_table': 'fact_pos_transaction_daily',
        }
    )

    end_dag = EmptyOperator(
        task_id="end_dag"
    )

    fact_sales = EmptyOperator(
        task_id="fact_sales"
    )


    start_dag >> dependancy_check_dim_customer >> fact_ecommerce_sales >> fact_ecommerce_sales_daily >> fact_sales >> end_dag
    start_dag >> dependancy_check_dim_customer >> fact_pos_transactions >> fact_pos_transactions_daily >> fact_sales >> end_dag