import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery
import json
import logging
import argparse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_json(line):
    """Parse JSON line into dictionary"""
    if not line or line.strip() == '':
        return None
    
    try:
        record = json.loads(line)
        return record
    except json.JSONDecodeError as e:
        logger.error(f"Error parsing JSON line: {line}, Error: {e}")
        return None


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--gcs_input_path', required=True, help='GCS input file path pattern')
    parser.add_argument('--bq_output_table', required=True, help='BigQuery output table')
    parser.add_argument('--schema', required=True, help='BigQuery table schema')
    
    known_args, pipeline_args = parser.parse_known_args(argv)
    
    pipeline_options = PipelineOptions(pipeline_args)
    
    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | 'Read JSON from GCS' >> beam.io.ReadFromText(known_args.gcs_input_path)
            | 'Parse JSON' >> beam.Map(parse_json)
            | 'Filter None' >> beam.Filter(lambda x: x is not None)
            | 'Write to BigQuery' >> WriteToBigQuery(
                table=known_args.bq_output_table,
                schema=known_args.schema,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        )


if __name__ == '__main__':
    run()