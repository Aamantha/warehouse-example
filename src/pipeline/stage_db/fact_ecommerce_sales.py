import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import ReadFromBigQuery, WriteToBigQuery
from apache_beam.transforms import ParDo, Map
from datetime import datetime, timedelta
import logging
import argparse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EnrichWithDimensionsFn(ParDo):
    """Enrich order data with dimension lookups"""
    
    def process(self, element):
        try:
            # Extract timestamp and create date_key
            order_timestamp = element.get('timestamp', '')
            date_obj = datetime.fromisoformat(order_timestamp.replace('Z', '+00:00'))
            date_key = int(date_obj.strftime('%Y%m%d'))
            
            # Build enriched record
            enriched = {
                'order_id': element.get('order_id'),
                'customer_id': element.get('customer_id'),
                'store_id': element.get('store_id'),
                'total_amount': element.get('total_amount'),
                'date_key': date_key,
                'payment_type': element.get('payment_type'),
                'created_date': order_timestamp,
            }
            
            yield enriched
        except Exception as e:
            logger.error(f"Error enriching record: {element}, Error: {e}")


class JoinWithDimensionsFn(ParDo):
    """Join with customer and payment type dimensions"""
    
    def __init__(self, customers_dict, payment_types_dict):
        self.customers_dict = customers_dict
        self.payment_types_dict = payment_types_dict
    
    def process(self, element):
        customer_id = element.get('customer_id')
        payment_type = element.get('payment_type')
        
        # Check if customer exists in dimension
        if customer_id not in self.customers_dict:
            logger.warning(f"Customer {customer_id} not found in dimension")
            return
        
        # Check if payment type exists in dimension
        if payment_type not in self.payment_types_dict:
            logger.warning(f"Payment type {payment_type} not found in dimension")
            return
        
        # Build final record with dimension keys
        final_record = {
            'order_id': element.get('order_id'),
            'customer_id': customer_id,
            'store_id': element.get('store_id'),
            'total_amount': element.get('total_amount'),
            'date_key': element.get('date_key'),
            'payment_type_id': self.payment_types_dict[payment_type],
            'created_date': element.get('created_date'),
        }
        
        yield final_record


def create_record_key(record):
    """Create a unique key for deduplication"""
    return (
        record.get('order_id'),
        record.get('customer_id'),
        record.get('store_id'),
        record.get('created_date')
    )


class DeduplicateFn(ParDo):
    """Remove duplicate records based on order_id and timestamp"""
    
    def process(self, element):
        # Emit record with its key
        key = create_record_key(element)
        yield beam.pvalue.TaggedOutput('dedupe', (key, element))


def run_pipeline(
    source_project: str,
    source_dataset: str,
    source_table: str,
    dest_project: str,
    dest_dataset: str,
    dest_table: str,
    temp_location: str
):
    """Run the Beam pipeline"""
    
    options = PipelineOptions(
        project=source_project,
        runner='DataflowRunner',
        region='asia-southeast1',
        temp_location=temp_location,
        staging_location=temp_location,
        job_name='fact-ecommerce-sales-build',
        max_num_workers=2,
    )
    
    source_db = f"{source_project}.{source_dataset}"
    dest_db = f"{dest_project}.{dest_dataset}"
    
    # Get yesterday's date for partition
    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')
    
    with beam.Pipeline(options=options) as p:
        
        # Read orders from yesterday's partition
        orders = (
            p
            | 'Read Orders' >> ReadFromBigQuery(
                table=f"{source_db}.{source_table}${yesterday}",
                use_standard_sql=True
            )
        )
        
        # Read customer dimension
        customers = (
            p
            | 'Read Customer Dim' >> ReadFromBigQuery(
                table=f"{source_db}.dim_customers",
                use_standard_sql=True
            )
            | 'Extract Customer IDs' >> beam.Map(lambda x: (x['customer_id'], x['customer_id']))
        )
        
        # Read payment type dimension
        payment_types = (
            p
            | 'Read Payment Type Dim' >> ReadFromBigQuery(
                table=f"{source_db}.dim_payment_type",
                use_standard_sql=True
            )
            | 'Extract Payment Types' >> beam.Map(lambda x: (x['payment_type'], x['id']))
        )
        
        # Convert to dictionaries for lookup
        customers_dict = (
            customers
            | 'To Dict Customers' >> beam.combiners.ToDict()
        )
        
        payment_types_dict = (
            payment_types
            | 'To Dict Payment Types' >> beam.combiners.ToDict()
        )
        
        enriched_orders = (
            orders
            | 'Enrich With Dimensions' >> ParDo(EnrichWithDimensionsFn())
        )
        
        # Join with dimensions
        final_orders = (
            enriched_orders
            | 'Join With Dimensions' >> beam.ParDo(
                JoinWithDimensionsFn(customers_dict, payment_types_dict)
            )
        )
        
        # Remove duplicates - keep only first occurrence
        deduplicated_orders = (
            final_orders
            | 'Add Keys' >> beam.Map(lambda x: (create_record_key(x), x))
            | 'Deduplicate' >> beam.CombinePerKey(lambda values: next(iter(values)))
            | 'Extract Values' >> beam.Map(lambda x: x[1])
        )
        
        # Write to fact table
        _ = (
            deduplicated_orders
            | 'Write to BigQuery' >> WriteToBigQuery(
                table=f"{dest_db}.{dest_table}",
                schema='order_id:STRING,customer_id:STRING,store_id:STRING,total_amount:FLOAT,date_key:INTEGER,payment_type_id:INTEGER,created_date:STRING',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        )


def main():
    parser = argparse.ArgumentParser(description='Build Fact Ecommerce Sales Table')
    parser.add_argument('--source_project', required=True, help='Source GCP project ID')
    parser.add_argument('--source_dataset', required=True, help='Source dataset')
    parser.add_argument('--source_table', required=True, help='Source staging table (stg_ecommerce_orders)')
    parser.add_argument('--dest_project', required=True, help='Destination GCP project ID')
    parser.add_argument('--dest_dataset', required=True, help='Destination dataset')
    parser.add_argument('--dest_table', required=True, help='Destination fact table')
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