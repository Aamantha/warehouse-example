import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import ParDo, Map, Filter
from datetime import datetime, date
import logging
from typing import Dict, Tuple
import argparse

class QualityCheckFn(ParDo):
    """Quality checks for transaction data"""
    
    def process(self, element: Dict):
        issues = []
        
        # Check for missing required fields (excluding amount which has default)
        required_fields = ['transaction_id', 'store_id', 'customer_id', 'event_type', 'currency', 'timestamp']
        for field in required_fields:
            if field not in element or element[field] is None or element[field] == '':
                issues.append(f"Missing or empty {field}")
        
        # Check for negative amounts
        try:
            amount = element.get('amount')
            if amount is None or amount == '':
                amount = 0
            if float(amount) < 0:
                issues.append("Negative amount detected")
        except (ValueError, TypeError):
            issues.append("Invalid amount format")
        
        # Check for valid timestamp format
        try:
            datetime.fromisoformat(element.get('timestamp', '').replace('Z', '+00:00'))
        except:
            issues.append("Invalid timestamp format")
        
        # Check for valid currency
        valid_currencies = ['USD', 'EUR', 'GBP']
        if element.get('currency') not in valid_currencies:
            issues.append(f"Invalid currency: {element.get('currency')}")
        
        if issues:
            yield beam.pvalue.TaggedOutput('failed', (element, issues))
        else:
            yield beam.pvalue.TaggedOutput('passed', element)

class DataCleansingFn(ParDo):
    """Data cleansing transformations"""
    
    def process(self, element: Dict):
        try:
            # Clean and standardize data
            amount = element.get('amount')
            if amount is None or amount == '':
                amount = 0
            
            cleaned = {
                'transaction_id': element['transaction_id'].strip(),
                'store_id': element['store_id'].strip(),
                'customer_id': element['customer_id'].strip() if element.get('customer_id') else None,
                'event_type': element['event_type'].strip().lower(),
                'amount': float(amount),
                'currency': element['currency'].strip().upper(),
                'timestamp': element['timestamp'].strip(),
                'processed_at': datetime.utcnow().isoformat()
            }
            yield cleaned
        except Exception as e:
            logging.error(f"Error cleansing record: {e}")

def run(source_project, source_dataset, source_table, dest_project, dest_dataset, dest_table_clean, dest_table_failed):
    """Run the Beam pipeline"""
    options = PipelineOptions()
    
    today = date.today().isoformat()
    
    with beam.Pipeline(options=options) as pipeline:
        # Read from BigQuery with today's partition
        raw_data = (
            pipeline 
            | 'Read from BQ' >> beam.io.ReadFromBigQuery(
                table=f'{source_project}.{source_dataset}.{source_table}${today.replace("-", "")}',
                use_standard_sql=True
            )
        )
        
        # Apply quality checks
        quality_checked = (
            raw_data
            | 'Quality Check' >> ParDo(QualityCheckFn()).with_outputs('passed', 'failed')
        )
        
        # Process passed records
        passed_records = (
            quality_checked.passed
            | 'Data Cleansing' >> ParDo(DataCleansingFn())
        )
        
        # Write clean data to BigQuery
        _ = (
            passed_records
            | 'Write Clean Data' >> beam.io.WriteToBigQuery(
                table=f'{dest_project}.{dest_dataset}.{dest_table_clean}',
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
            )
        )
        
        # Write failed records for investigation
        _ = (
            quality_checked.failed
            | 'Write Failed Data' >> beam.io.WriteToBigQuery(
                table=f'{dest_project}.{dest_dataset}.{dest_table_failed}',
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                schema='transaction_id:STRING,store_id:STRING,customer_id:STRING,event_type:STRING,amount:STRING,currency:STRING,timestamp:STRING,issues:STRING'
            )
        )

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Data Quality Check and Cleansing Pipeline')
    parser.add_argument('--source_project', required=True, help='Source GCP project ID')
    parser.add_argument('--source_dataset', required=True, help='Source BigQuery dataset')
    parser.add_argument('--source_table', required=True, help='Source BigQuery table')
    parser.add_argument('--dest_project', required=True, help='Destination GCP project ID')
    parser.add_argument('--dest_dataset', required=True, help='Destination BigQuery dataset')
    parser.add_argument('--dest_table_clean', default='transactions_cleaned', help='Destination table for clean data')
    parser.add_argument('--dest_table_failed', default='transactions_failed', help='Destination table for failed records')
    
    args = parser.parse_args()
    
    run(args.source_project, args.source_dataset, args.source_table, 
        args.dest_project, args.dest_dataset, args.dest_table_clean, args.dest_table_failed)