import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
import logging
import argparse

from utils.db_utils import (
    get_bigquery_read_transform,
    create_pipeline_options
)

logger = logging.getLogger(__name__)


def run_pipeline(
    project: str,
    region: str,
    source_dataset: str,
    source_table: str,
    target_dataset: str,
    target_table: str,
    temp_location: str
):
    logger.info(f"Ingesting raw data from {source_dataset}.{source_table} to {target_dataset}.{target_table}")

    pipeline_options = create_pipeline_options(
        project=project,
        region=region,
        runner="DataflowRunner",
        temp_location=temp_location,
        staging_location=temp_location,
        job_name="dim-customer-raw-ingest",
        max_num_workers=50,
        autoscaling_algorithm="THROUGHPUT_BASED"
    )

    source_db = f"{project}.{source_dataset}"
    target_db = f"{project}.{target_dataset}"
    dim_table_spec = f"{target_db}.{target_table}"

    with beam.Pipeline(options=pipeline_options) as p:

        raw_data = (
            p
            | "Read raw customer data" >> get_bigquery_read_transform(
                db=source_db,
                table_name=source_table,
                where_conditions=None
            )
        )

        # Write raw data directly to dimension table
        _ = (
            raw_data
            | "Write to dim_customer" >> WriteToBigQuery(
                table=dim_table_spec,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                method="STREAMING_INSERTS"
            )
        )

    logger.info("Pipeline finished.")


def main():
    parser = argparse.ArgumentParser(description="Raw Data Ingestion to Dimension Customer Table")
    parser.add_argument("--project", required=True, help="GCP Project ID")
    parser.add_argument("--region", default="us-central1", help="GCP Region")
    parser.add_argument("--source-dataset", required=True, help="Source dataset")
    parser.add_argument("--source-table", required=True, help="Source table")
    parser.add_argument("--target-dataset", required=True, help="Target dataset")
    parser.add_argument("--target-table", required=True, help="Target table")
    parser.add_argument("--temp-location", required=True, help="Temporary location for Dataflow")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)

    run_pipeline(
        project=args.project,
        region=args.region,
        source_dataset=args.source_dataset,
        source_table=args.source_table,
        target_dataset=args.target_dataset,
        target_table=args.target_table,
        temp_location=args.temp_location
    )


if __name__ == "__main__":
    main()