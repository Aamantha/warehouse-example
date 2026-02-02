import apache_beam as beam
import sys
import os
import json

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions, SetupOptions
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition

PROJECT_ID = "project-dc4d6928-1602-4889-a9e"
PUBSUB_SUBSCRIPTION = "projects/project-dc4d6928-1602-4889-a9e/subscriptions/pos-transactions-sub"
BIGQUERY_TABLE = "project-dc4d6928-1602-4889-a9e:raw_rt_db.pos_rt"
TEMP_LOCATION = "gs://dataflow-staging-asia-southeast1-636794316686/tmp"
STAGING_LOCATION = "gs://dataflow-staging-asia-southeast1-636794316686/staging"

# BigQuery schema matching your actual table
BQ_SCHEMA = {
    "fields": [
        {"name": "transaction_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "store_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "customer_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "event_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "amount", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "currency", "type": "STRING", "mode": "NULLABLE"},
        {"name": "timestamp", "type": "TIMESTAMP", "mode": "NULLABLE"}
    ]
}

def parse_pubsub_message(message):
    """
    Parse Pub/Sub JSON message to match BigQuery schema.
    """
    data = json.loads(message.decode("utf-8"))
    return data

def run():
    options = PipelineOptions()
    
    # Enable streaming
    options.view_as(StandardOptions).streaming = True
    
    # GCP options
    gcp_options = options.view_as(GoogleCloudOptions)
    gcp_options.project = PROJECT_ID
    gcp_options.job_name = "pos-pubsub-to-bq-streaming"
    gcp_options.staging_location = STAGING_LOCATION
    gcp_options.temp_location = TEMP_LOCATION
    options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=options) as p:
        (
            p
            | "Read from PubSub" >> ReadFromPubSub(subscription=PUBSUB_SUBSCRIPTION)
            | "Parse JSON" >> beam.Map(parse_pubsub_message)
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
