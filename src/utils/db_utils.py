import apache_beam as beam
from apache_beam.io.gcp.bigquery import ReadFromBigQuery, WriteToBigQuery
from apache_beam.options.pipeline_options import PipelineOptions
from typing import Optional, List, Dict, Any, Union
import logging

logger = logging.getLogger(__name__)


def build_read_query(
    db: str,
    table_name: str,
    where_conditions: Optional[str] = None,
    columns: str = "*"
) -> str:
    """
    Build a SQL query string for reading from BigQuery.
    
    Args:
        db: The dataset/database name
        table_name: The table name
        where_conditions: Optional WHERE conditions
        columns: The columns to read
    
    Returns:
        SQL query string
    """
    query = f"SELECT {columns} FROM `{db}.{table_name}`"
    
    if where_conditions:
        query += f" WHERE {where_conditions}"
    
    return query


def build_datetime_filter_query(
    db: str,
    table_name: str,
    datetime_column: str,
    start_datetime: str,
    end_datetime: Optional[str] = None,
    additional_conditions: Optional[str] = None,
    columns: str = "*"
) -> str:
    """
    Build a SQL query string with datetime filter.
    
    Args:
        db: The dataset/database name
        table_name: The table name
        datetime_column: The datetime column to filter on
        start_datetime: The start datetime
        end_datetime: The end datetime
        additional_conditions: Optional additional WHERE conditions
        columns: The columns to read
    
    Returns:
        SQL query string
    """
    conditions = f"{datetime_column} >= '{start_datetime}'"
    
    if end_datetime:
        conditions += f" AND {datetime_column} < '{end_datetime}'"
    
    if additional_conditions:
        conditions += f" AND {additional_conditions}"
    
    return build_read_query(db, table_name, conditions, columns)


def get_bigquery_read_transform(
    db: str,
    table_name: str,
    where_conditions: Optional[str] = None,
    columns: str = "*",
    use_standard_sql: bool = True
) -> ReadFromBigQuery:
    """
    Get an Apache Beam ReadFromBigQuery transform.
    
    Args:
        db: The dataset/database name
        table_name: The table name
        where_conditions: Optional WHERE conditions
        columns: The columns to read
        use_standard_sql: Whether to use standard SQL (default: True)
    
    Returns:
        ReadFromBigQuery transform
    
    Example:
        with beam.Pipeline(options=pipeline_options) as p:
            rows = (
                p
                | "Read from BQ" >> get_bigquery_read_transform(
                    "my_project.my_dataset",
                    "products",
                    where_conditions="price > 10"
                )
                | "Process" >> beam.Map(process_row)
            )
    """
    query = build_read_query(db, table_name, where_conditions, columns)
    logger.info(f"BigQuery read query: {query}")
    
    return ReadFromBigQuery(
        query=query,
        use_standard_sql=use_standard_sql
    )


def get_bigquery_read_transform_with_datetime_filter(
    db: str,
    table_name: str,
    datetime_column: str,
    start_datetime: str,
    end_datetime: Optional[str] = None,
    additional_conditions: Optional[str] = None,
    columns: str = "*",
    use_standard_sql: bool = True
) -> ReadFromBigQuery:
    """
    Get an Apache Beam ReadFromBigQuery transform with datetime filter.
    
    Args:
        db: The dataset/database name
        table_name: The table name
        datetime_column: The datetime column to filter on
        start_datetime: The start datetime
        end_datetime: The end datetime
        additional_conditions: Optional additional WHERE conditions
        columns: The columns to read
        use_standard_sql: Whether to use standard SQL (default: True)
    
    Returns:
        ReadFromBigQuery transform
    
    Example:
        with beam.Pipeline(options=pipeline_options) as p:
            rows = (
                p
                | "Read from BQ" >> get_bigquery_read_transform_with_datetime_filter(
                    "my_project.my_dataset",
                    "events",
                    "event_timestamp",
                    "2024-01-01",
                    "2024-01-31"
                )
                | "Process" >> beam.Map(process_row)
            )
    """
    query = build_datetime_filter_query(
        db, table_name, datetime_column, start_datetime,
        end_datetime, additional_conditions, columns
    )
    logger.info(f"BigQuery read query: {query}")
    
    return ReadFromBigQuery(
        query=query,
        use_standard_sql=use_standard_sql
    )


def get_bigquery_write_transform(
    db: str,
    table_name: str,
    schema: Optional[Dict[str, str]] = None,
    write_disposition: str = "WRITE_APPEND",
    create_disposition: str = "CREATE_IF_NEEDED"
) -> WriteToBigQuery:
    """
    Get an Apache Beam WriteToBigQuery transform.
    
    Args:
        db: The dataset/database name
        table_name: The table name
        schema: Optional table schema as dict {"field_name": "FIELD_TYPE"}
                Types: STRING, INTEGER, FLOAT, BOOLEAN, TIMESTAMP, DATE, etc.
        write_disposition: How to handle existing data
            - "WRITE_APPEND": Append to existing data (default)
            - "WRITE_TRUNCATE": Overwrite existing data
            - "WRITE_EMPTY": Only write if table is empty
        create_disposition: How to handle table creation
            - "CREATE_IF_NEEDED": Create table if it doesn't exist (default)
            - "CREATE_NEVER": Never create table
    
    Returns:
        WriteToBigQuery transform
    
    Example:
        schema = {
            "id": "INTEGER",
            "name": "STRING",
            "price": "FLOAT",
            "created_at": "TIMESTAMP"
        }
        
        with beam.Pipeline(options=pipeline_options) as p:
            (
                p
                | "Create data" >> beam.Create([{"id": 1, "name": "Item A"}])
                | "Write to BQ" >> get_bigquery_write_transform(
                    "my_project.my_dataset",
                    "products",
                    schema=schema,
                    write_disposition="WRITE_TRUNCATE"
                )
            )
    """
    table_id = f"{db}.{table_name}"
    logger.info(f"BigQuery write target: {table_id}")
    
    # Convert schema dict to BigQuery schema format
    bq_schema = None
    if schema:
        bq_schema = {
            "fields": [
                {"name": name, "type": field_type}
                for name, field_type in schema.items()
            ]
        }
    
    return WriteToBigQuery(
        table=table_id,
        schema=bq_schema,
        write_disposition=write_disposition,
        create_disposition=create_disposition
    )


def create_pipeline_options(
    project: str,
    region: str = "us-central1",
    runner: str = "DataflowRunner",
    temp_location: Optional[str] = None,
    staging_location: Optional[str] = None,
    job_name: Optional[str] = None,
    **kwargs
) -> PipelineOptions:
    """
    Create pipeline options for Dataflow.
    
    Args:
        project: GCP project ID
        region: GCP region
        runner: Pipeline runner (DataflowRunner, DirectRunner)
        temp_location: GCS temp location
        staging_location: GCS staging location
        job_name: Dataflow job name
        **kwargs: Additional pipeline options
    
    Returns:
        PipelineOptions object
    
    Example:
        options = create_pipeline_options(
            project="my-project",
            region="us-central1",
            temp_location="gs://my-bucket/temp",
            job_name="my-etl-job"
        )
        
        with beam.Pipeline(options=options) as p:
            # pipeline logic
    """
    options_dict = {
        "project": project,
        "region": region,
        "runner": runner,
        **kwargs
    }
    
    if temp_location:
        options_dict["temp_location"] = temp_location
    
    if staging_location:
        options_dict["staging_location"] = staging_location
    
    if job_name:
        options_dict["job_name"] = job_name
    
    return PipelineOptions(**options_dict)