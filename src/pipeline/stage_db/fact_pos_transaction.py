import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import ReadFromBigQuery, WriteToBigQuery
from apache_beam.transforms import ParDo, Map
from datetime import datetime, timedelta
import logging
import argparse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class QualityCheckFn(ParDo):
    """Quality checks for POS transaction data"""
    
    def process(self, element):
        issues = []
        
        # Check for missing required fields
        required_fields = ['transaction_id', 'store_id', 'customer_id', 'amount', 'currency', 'timestamp']
        for field in required_fields:
            if not element.get(field):
                issues.append(f"Missing required field: {field}")
        
        # Check for negative amounts
        try:
            amount = float(element.get('amount', 0))
            if amount < 0:
                issues.append(f"Negative amount: {amount}")
        except (ValueError, TypeError):
            issues.append(f"Invalid amount format: {element.get('amount')}")
        
        # Check for valid currency format
        if element.get('currency') and len(element.get('currency', '')) != 3:
            issues.append(f"Invalid currency format: {element.get('currency')}")
        
        # Check timestamp format
        try:
            datetime.fromisoformat(element.get('timestamp', '').replace('Z', '+00:00'))
        except ValueError:
            issues.append(f"Invalid timestamp format: {element.get('timestamp')}")
        
        if issues:
            yield beam.pvalue.TaggedOutput('failed', {
                'transaction_id': element.get('transaction_id'),
                'data': element,
                'issues': ', '.join(issues)
            })
        else:
            yield beam.pvalue.TaggedOutput('passed', element)


class DataCleansingFn(ParDo):
    """Clean and normalize POS transaction data"""
    
    def process(self, element):
        try:
            # Normalize currency to uppercase
            currency = element.get('currency', '').upper()
            
            # Parse and normalize timestamp
            timestamp_str = element.get('timestamp', '')
            timestamp_obj = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            
            # Round amount to 2 decimal places
            amount = round(float(element.get('amount', 0)), 2)
            
            # Trim whitespace from string fields
            cleaned = {
                'transaction_id': element.get('transaction_id', '').strip(),
                'store_id': element.get('store_id', '').strip(),
                'customer_id': element.get('customer_id', '').strip(),
                'amount': amount,
                'currency': currency,
                'timestamp': timestamp_obj.isoformat(),
                'payment_method': element.get('payment_method', '').strip().upper(),
            }
            
            yield cleaned
        except Exception as e:
            logger.error(f"Error cleaning record: {element}, Error: {e}")


class EnrichWithDateKeyFn(ParDo):
    """Enrich transaction data with date_key"""
    
    def process(self, element):
        try:
            timestamp_str = element.get('timestamp', '')
            date_obj = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            date_key = int(date_obj.strftime('%Y%m%d'))
            
            enriched = {
                'transaction_id': element.get('transaction_id'),
                'store_id': element.get('store_id'),
                'customer_id': element.get('customer_id'),
                'amount': element.get('amount'),
                'currency': element.get('currency'),
                'payment_method': element.get('payment_method'),
                'date_key': date_key,
                'created_date': element.get('timestamp'),
            }
            
            yield enriched
        except Exception as e:
            logger.error(f"Error enriching record: {element}, Error: {e}")


def create_record_key(record):
    """Create a unique key for deduplication"""
    return (
        record.get('transaction_id'),
        record.get('store_id'),
        record.get('timestamp')
    )


def run_pipeline(
    source_project: str,
    source_dataset: str,
    source_table: str,
    dest_project: str,
    dest_dataset: str,
    dest_table: str,
    dest_failed_table: str,
    temp_location: str
):
    """Run the Beam pipeline"""
    
    options = PipelineOptions(
        project=source_project,
        runner='DataflowRunner',
        region='asia-southeast1',
        temp_location=temp_location,
        staging_location=temp_location,
        job_name='fact-pos-daily-build',
        max_num_workers=1,
    )
    
    source_db = f"{source_project}.{source_dataset}"
    dest_db = f"{dest_project}.{dest_dataset}"
    
    # Get yesterday's date for partition
    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')
    yesterday_date_key = int(yesterday)
    
    with beam.Pipeline(options=options) as p:
        
        # Read POS transactions from yesterday's partition
        transactions = (
            p
            | 'Read POS Transactions' >> ReadFromBigQuery(
                table=f"{source_db}.{source_table}${yesterday}",
                use_standard_sql=True
            )
        )
        
        # Quality checks
        quality_checked = (
            transactions
            | 'Quality Check' >> ParDo(QualityCheckFn()).with_outputs('passed', 'failed', main='passed')
        )
        
        # Data cleansing on passed records
        cleaned_data = (
            quality_checked.passed
            | 'Data Cleansing' >> ParDo(DataCleansingFn())
        )
        
        # Enrich with date_key
        enriched_data = (
            cleaned_data
            | 'Enrich With Date Key' >> ParDo(EnrichWithDateKeyFn())
        )
        
        # Deduplication
        deduplicated_data = (
            enriched_data
            | 'Add Keys' >> beam.Map(lambda x: (create_record_key(x), x))
            | 'Deduplicate' >> beam.CombinePerKey(lambda values: next(iter(values)))
            | 'Extract Values' >> beam.Map(lambda x: x[1])
        )
        
        # Write clean data to fact table
        _ = (
            deduplicated_data
            | 'Write to Fact Table' >> WriteToBigQuery(
                table=f"{dest_db}.{dest_table}${yesterday}",
                schema='transaction_id:STRING,store_id:STRING,customer_id:STRING,amount:FLOAT,currency:STRING,payment_method:STRING,date_key:INTEGER,created_date:TIMESTAMP',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        # Write failed records for investigation
        _ = (
            quality_checked.failed
            | 'Write Failed Records' >> WriteToBigQuery(
                table=f"{dest_db}.{dest_failed_table}",
                schema='transaction_id:STRING,data:STRING,issues:STRING',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        logger.info(f"Loaded POS data for date_key {yesterday_date_key} into partition {yesterday}")


def main():
    parser = argparse.ArgumentParser(description='Build Fact POS Daily Table')
    parser.add_argument('--source_project', required=True, help='Source GCP project ID')
    parser.add_argument('--source_dataset', required=True, help='Source dataset')
    parser.add_argument('--source_table', required=True, help='Source POS transactions table')
    parser.add_argument('--dest_project', required=True, help='Destination GCP project ID')
    parser.add_argument('--dest_dataset', required=True, help='Destination dataset')
    parser.add_argument('--dest_table', required=True, help='Destination fact table')
    parser.add_argument('--dest_failed_table', default='fact_pos_daily_failed', help='Failed records table')
    parser.add_argument('--temp_location', required=True, help='Temporary location for Dataflow')
    
    args = parser.parse_args()
    
    run_pipeline(
        source_project=args.source_project,
        source_dataset=args.source_dataset,
        source_table=args.source_table,
        dest_project=args.dest_project,
        dest_dataset=args.dest_dataset,
        dest_table=args.dest_table,
        dest_failed_table=args.dest_failed_table,
        temp_location=args.temp_location
    )


if __name__ == '__main__':
    main()