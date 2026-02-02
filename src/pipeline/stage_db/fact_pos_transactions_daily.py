import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery
from apache_beam.transforms.sql import SqlTransform
from datetime import datetime, timedelta
import logging
import argparse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def run_pipeline(
    source_project: str,
    source_dataset: str,
    source_table: str,
    dest_project: str,
    dest_dataset: str,
    dest_table: str,
    temp_location: str
):
    """Run the Beam pipeline using SqlTransform"""
    
    options = PipelineOptions(
        project=source_project,
        runner='DataflowRunner',
        region='asia-southeast1',
        temp_location=temp_location,
        staging_location=temp_location,
        job_name='fact-pos-transactions-daily-partition',
        max_num_workers=2,
    )
    
    source_db = f"{source_project}.stage_db"
    dest_db = f"{dest_project}.stage_db"
    
    # Get yesterday's date for partition
    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')
    yesterday_date_key = int(yesterday)
    
    sql_query = f"""
    SELECT 
        transaction_id,
        store_id,
        customer_id,
        amount,
        currency,
        payment_method,
        date_key,
        created_date
    FROM `{source_db}.fact_pos_transactions`
    WHERE date_key = {yesterday_date_key}
    """
    
    with beam.Pipeline(options=options) as p:
        
        # Read from source table using SqlTransform
        transactions = (
            p
            | 'Read Transactions with SQL' >> SqlTransform(sql_query)
        )
        
        # Write to destination partitioned table with yesterday's partition
        _ = (
            transactions
            | 'Write to Partitioned Table' >> WriteToBigQuery(
                table=f"{dest_db}.{dest_table}${yesterday}",
                schema='transaction_id:STRING,store_id:STRING,customer_id:STRING,amount:FLOAT,currency:STRING,payment_method:STRING,date_key:INTEGER,created_date:TIMESTAMP',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        logger.info(f"Loaded data for date_key {yesterday_date_key} into partition {yesterday}")


def main():
    parser = argparse.ArgumentParser(description='Load Fact POS Transactions Daily to Partitioned Table')
    parser.add_argument('--source_project', required=True, help='Source GCP project ID')
    parser.add_argument('--source_dataset', required=True, help='Source dataset')
    parser.add_argument('--source_table', required=True, help='Source fact table')
    parser.add_argument('--dest_project', required=True, help='Destination GCP project ID')
    parser.add_argument('--dest_dataset', required=True, help='Destination dataset')
    parser.add_argument('--dest_table', required=True, help='Destination partitioned table')
    parser.add_argument('--temp_location', required=True, help='Temporary location for Dataflow')
    
    args = parser.parse_args()
    
    run_pipeline(
        source_project=args.source_project,
        source_dataset=args.source_dataset,
        source_table=args.source_table,
        dest_project=args.dest_project,
        dest_dataset=args.dest_dataset,
        dest_table=args.dest_table,
        temp_location=args.temp_location
    )


if __name__ == '__main__':
    main()