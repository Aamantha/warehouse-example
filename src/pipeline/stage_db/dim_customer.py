import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
import logging
import argparse
import hashlib
import uuid
import datetime

from utils.db_utils import (
    get_bigquery_read_transform,
    create_pipeline_options
)
from utils.date_time import get_yesterday_date, get_current_date

logger = logging.getLogger(__name__)


def compute_hash(row):
    """Compute deterministic hash of mutable customer attributes"""
    fields = [
        str(row.get('first_name', '')),
        str(row.get('last_name', '')),
        str(row.get('email', '')),
        str(row.get('loyalty_status', '')),
        str(row.get('city', '')),
        str(row.get('country', ''))
    ]
    return hashlib.sha256('|'.join(fields).encode('utf-8')).hexdigest()


def generate_surrogate_key(customer_id: str, effective_from: str) -> int:
    """Deterministic but still quite unique surrogate key"""
    seed = f"{customer_id}|{effective_from}"
    return uuid.uuid5(uuid.NAMESPACE_OID, seed).int >> 64


class SCD2DeltaDoFn(beam.DoFn):
    """
    Produces:
      - expire rows (only keys + changed fields)
      - insert new version rows (full)
    """

    def process(self, element):
        customer_id, groups = element
        src_rows = groups.get('src', [])
        dim_rows = groups.get('dim', [])

        if not src_rows:
            return

        src = src_rows[0]
        now = src.get('updated_at') or datetime.utcnow().isoformat()
        src_hash = src['record_hash']

        if not dim_rows:
            # Brand new customer
            yield beam.pvalue.TaggedOutput('insert',
                {
                    'customer_sk': generate_surrogate_key(customer_id, now),
                    'customer_id': customer_id,
                    'first_name': src['first_name'],
                    'last_name': src['last_name'],
                    'email': src['email'],
                    'loyalty_status': src['loyalty_status'],
                    'city': src['city'],
                    'country': src['country'],
                    'record_hash': src_hash,
                    'effective_from': now,
                    'effective_to': '9999-12-31T00:00:00Z',
                    'is_current': True
                })
            return

        current = dim_rows[0]

        if current['record_hash'] == src_hash:
            return

        # Change detected - expire old version
        yield beam.pvalue.TaggedOutput('expire',
            {
                'customer_sk': current['customer_sk'],
                'effective_to': now,
                'is_current': False,
            })

        # Insert new version
        yield beam.pvalue.TaggedOutput('insert',
            {
                'customer_sk': generate_surrogate_key(customer_id, now),
                'customer_id': customer_id,
                'first_name': src['first_name'],
                'last_name': src['last_name'],
                'email': src['email'],
                'loyalty_status': src['loyalty_status'],
                'city': src['city'],
                'country': src['country'],
                'record_hash': src_hash,
                'effective_from': now,
                'effective_to': '9999-12-31T00:00:00Z',
                'is_current': True
            })


def run_pipeline(
    project: str,
    region: str,
    source_dataset: str,
    source_table: str,
    target_dataset: str,
    target_table: str,
    temp_location: str
):
    yesterday = get_current_date()
    logger.info(f"Processing partition: {yesterday}")

    pipeline_options = create_pipeline_options(
        project=project,
        region=region,
        runner="DataflowRunner",
        temp_location=temp_location,
        staging_location=temp_location,
        job_name="crm-scd2-append-delta",
        max_num_workers=50,
        autoscaling_algorithm="THROUGHPUT_BASED"
    )

    source_db = f"{project}.{source_dataset}"
    target_db = f"{project}.{target_dataset}"
    dim_table_spec = f"{target_db}.{target_table}"

    with beam.Pipeline(options=pipeline_options) as p:

        stg_raw = (
            p
            | "Read staging" >> get_bigquery_read_transform(
                db=source_db,
                table_name=source_table,
                where_conditions=None  # Read ALL records, not just yesterday's
            )
        )

        stg = (
            stg_raw
            | "Compute hash" >> beam.Map(lambda r: {**r, 'record_hash': compute_hash(r)})
            | "Key src" >> beam.Map(lambda r: (r['customer_id'], r))
        )

        dim_raw = (
            p
            | "Read active dim" >> get_bigquery_read_transform(
                db=target_db,
                table_name=target_table,
                where_conditions="is_current = TRUE"
            )
        )

        current_dim = (
            dim_raw
            | "Key dim" >> beam.Map(lambda r: (r['customer_id'], r))
        )

        joined = (
            {'src': stg, 'dim': current_dim}
            | "CoGroupByKey" >> beam.CoGroupByKey()
        )

        deltas = joined | "Generate SCD2 deltas" >> beam.ParDo(SCD2DeltaDoFn()).with_outputs('expire', main='insert')

        # Write expire updates
        deltas.expire | "Write expire updates" >> WriteToBigQuery(
            table=dim_table_spec,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            method="STREAMING_INSERTS"
        )

        # Write new versions
        deltas.insert | "Write new versions" >> WriteToBigQuery(
            table=dim_table_spec,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            method="STREAMING_INSERTS"
        )

    logger.info("Pipeline finished.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--region", default="us-central1")
    parser.add_argument("--source-dataset", required=True)
    parser.add_argument("--source-table", required=True)
    parser.add_argument("--target-dataset", required=True)
    parser.add_argument("--target-table", required=True)
    parser.add_argument("--temp-location", required=True)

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