import apache_beam as beam
import sys
import os
import json
from datetime import datetime

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions, SetupOptions
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
from apache_beam.transforms import window

PROJECT_ID = "project-dc4d6928-1602-4889-a9e"
PUBSUB_SUBSCRIPTION = "projects/project-dc4d6928-1602-4889-a9e/subscriptions/pos-transactions-sub"
BIGQUERY_TABLE = "project-dc4d6928-1602-4889-a9e:analytics.sales_realtime"
TEMP_LOCATION = "gs://dataflow-staging-asia-southeast1-636794316686/tmp"
STAGING_LOCATION = "gs://dataflow-staging-asia-southeast1-636794316686/staging"

# BigQuery schema for aggregated analytics table
BQ_SCHEMA = {
    "fields": [
        {"name": "window_start", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "window_end", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "store_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "total_sales", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "transaction_count", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "avg_transaction_value", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "unique_customers", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "currency", "type": "STRING", "mode": "NULLABLE"},
        {"name": "processing_time", "type": "TIMESTAMP", "mode": "NULLABLE"}
    ]
}

def parse_and_validate(message):
    """
    Parse PubSub message and validate/clean data.
    Returns None if message is invalid.
    """
    try:
        data = json.loads(message.decode("utf-8"))
        
        # Validation rules
        if not data.get('transaction_id'):
            return None
            
        if data.get('event_type') != 'sale':
            return None
        
        # Clean and validate amount
        amount = data.get('amount')
        if amount is None or amount <= 0:
            return None
        
        # Ensure required fields exist
        data['store_id'] = data.get('store_id', 'UNKNOWN')
        data['customer_id'] = data.get('customer_id')
        data['currency'] = data.get('currency', 'USD')
        data['amount'] = float(amount)
        
        return data
        
    except (json.JSONDecodeError, ValueError, TypeError) as e:
        # Log error and skip invalid messages
        print(f"Error parsing message: {e}")
        return None


class AggregateSalesMetrics(beam.DoFn):
    """
    Custom DoFn to aggregate sales metrics per store per window.
    """
    def process(self, element, window=beam.DoFn.WindowParam):
        store_id, transactions = element
        
        # Filter out None values
        valid_transactions = [t for t in transactions if t is not None]
        
        if not valid_transactions:
            return
        
        # Calculate aggregated metrics
        total_sales = sum(t['amount'] for t in valid_transactions)
        count = len(valid_transactions)
        
        # Get unique customers (filter out None values)
        customers = [t['customer_id'] for t in valid_transactions if t.get('customer_id')]
        unique_customers = len(set(customers))
        
        # Get most common currency (or first one)
        currency = valid_transactions[0].get('currency', 'USD')
        
        # Calculate average
        avg_transaction = total_sales / count if count > 0 else 0.0
        
        yield {
            'window_start': window.start.to_utc_datetime().isoformat(),
            'window_end': window.end.to_utc_datetime().isoformat(),
            'store_id': store_id,
            'total_sales': round(total_sales, 2),
            'transaction_count': count,
            'avg_transaction_value': round(avg_transaction, 2),
            'unique_customers': unique_customers,
            'currency': currency,
            'processing_time': datetime.utcnow().isoformat()
        }


def run():
    """
    Main pipeline execution function.
    """
    options = PipelineOptions()
    
    # Enable streaming mode
    options.view_as(StandardOptions).streaming = True
    
    # GCP options
    gcp_options = options.view_as(GoogleCloudOptions)
    gcp_options.project = PROJECT_ID
    gcp_options.job_name = "pos-analytics-streaming"
    gcp_options.staging_location = STAGING_LOCATION
    gcp_options.temp_location = TEMP_LOCATION
    gcp_options.region = "asia-southeast1"  # Set your region
    
    # Setup options
    options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=options) as p:
        (
            p
            # Read from PubSub
            | "Read from PubSub" >> ReadFromPubSub(subscription=PUBSUB_SUBSCRIPTION)
            
            # Parse and validate messages (filter out invalid ones)
            | "Parse and Validate" >> beam.Map(parse_and_validate)
            | "Filter Invalid" >> beam.Filter(lambda x: x is not None)
            
            # Apply 1-minute fixed windows for real-time aggregation
            | "Apply 1-Min Window" >> beam.WindowInto(
                window.FixedWindows(60),  # 60 seconds = 1 minute
                allowed_lateness=30  # Allow 30 seconds of late data
            )
            
            # Key by store_id for grouping
            | "Key by Store" >> beam.Map(lambda x: (x['store_id'], x))
            
            # Group all transactions per store per window
            | "Group by Store" >> beam.GroupByKey()
            
            # Aggregate metrics
            | "Aggregate Metrics" >> beam.ParDo(AggregateSalesMetrics())
            
            # Write to BigQuery
            | "Write to BigQuery" >> WriteToBigQuery(
                table=BIGQUERY_TABLE,
                schema=BQ_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                custom_gcs_temp_location=TEMP_LOCATION
            )
        )


if __name__ == "__main__":
    run()