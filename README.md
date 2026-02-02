# Quoria Warehouse - Data Pipeline

A comprehensive data warehousing solution built on Google Cloud Platform (GCP) that ingests data from multiple sources (CRM, E-commerce, ERP, POS systems) and provides real-time and batch analytics using Apache Beam, Dataflow, and BigQuery.


## Overview

This data warehouse ingests transaction and master data from multiple business systems and provides:

- **Real-time Analytics**: Streaming POS transactions via Google Cloud Pub/Sub
- **Batch Processing**: Periodic ingestion of CRM, E-commerce, and ERP data
- **Near Real-Time (NRT)**: 15-minute batch processing for frequent data updates
- **Data Transformation**: Stage-level transformations and dimensional/fact table creation
- **Data Quality**: Validation and cleansing of all incoming data

### Key Technologies

- **Apache Beam**: Data processing framework
- **Google Cloud Dataflow**: Serverless execution engine
- **Google BigQuery**: Data warehouse
- **Google Cloud Pub/Sub**: Real-time messaging
- **Apache Airflow**: Workflow orchestration
- **Avro/JSON**: Data serialization formats

## Architecture

```
Sources (CRM, E-commerce, ERP, POS)
        ↓
    Pub/Sub (streaming) / GCS (batch)
        ↓
    Dataflow / Beam Pipelines
        ↓
    BigQuery (Raw Layer)
        ↓
    BigQuery (Stage Layer & Analytics)
```

### Data Flow Layers

1. **Raw Layer**: Ingested data in its original format
2. **Stage Layer**: Cleaned, deduplicated, and structured data
3. **Analytics**: Dimensional and fact tables for reporting



## Data Sources

### 1. **CRM System**
- Customer profiles, interactions, loyalty status
- Schema: [crm_customer_profiles_schema.json](schemas/crm_customer_profiles_schema.json)

### 2. **E-commerce Portal**
- Product catalog, orders, customer activity
- Schema: [e_commerce.json](schemas/e_commerce.json)

### 3. **ERP System**
- Inventory, transactions, financial data
- Schema: [erp_inventory_schema.json](schemas/erp_inventory_schema.json)

### 4. **POS System**
- Real-time point-of-sale transactions
- Ingested via Google Cloud Pub/Sub
- Schema: [avro_schema.json](schemas/avro_schema.json)

## Installation & Setup

### Prerequisites

- Python 3.8+
- Apache Airflow 2.0+
- Google Cloud SDK
- Access to GCP project with BigQuery, Dataflow, and Pub/Sub


## DAG Configuration

### Real-time Streaming DAG (`pos_rt.py`)
- **Schedule**: Continuous streaming
- **Trigger**: Runs on demand or scheduled start
- **Operator**: BeamRunPythonPipelineOperator
- **Pipeline**: Streams POS data from Pub/Sub to BigQuery
- **Autoscaling**: THROUGHPUT_BASED (max 1 worker)

### Near Real-Time DAG (`pos_nrt.py`)
- **Schedule**: Every 15 minutes (`*/15 * * * *`)
- **Operator**: BeamRunPythonPipelineOperator
- **Purpose**: Batch processing of recent POS transactions
- **Max Active Runs**: 1 (prevent overlapping)

### Raw Ingestion DAGs
- **Schedule**: Configurable per source (typically daily)
- **Sources**: CRM, E-commerce, ERP
- **Format**: Batch processing with GCS staging

### Stage Transformation DAGs
- **Schedule**: Runs after raw ingestion completes
- **Tasks**: Data cleaning, deduplication, dimension/fact creation
- **Dependencies**: Raw layer tables must exist

## Pipeline Components

### Raw Database Pipeline (`src/pipeline/raw_db/`)
```
read_json_from_gcs.py - Read JSON files from GCS and ingest to BigQuery
```

### Real-time Pipeline (`src/pipeline/realtime/`)
```
pos_rt.py - Streaming POS transactions to BigQuery
pos_rt_aggregated.py - Real-time aggregation and analytics
rt_pos.py - Alternative real-time processing
```

### Stage Database Pipeline (`src/pipeline/stage_db/`)
```
dim_customer.py - Customer dimension table
fact_ecommerce_sales.py - E-commerce fact table
fact_pos_transaction.py - POS transaction facts
fact_sales.py - Consolidated sales facts
```

### Utilities (`src/utils/`)
- **db_utils.py**: BigQuery connection and table operations
- **date_time.py**: Date/time handling and transformations
- **table.py**: Table schema and metadata utilities

## Running the Pipelines

### Via Airflow UI

1. Access Airflow at `http://localhost:8080`
2. Locate your DAG in the DAG list
3. Click on the DAG to view details
4. Click **Trigger DAG** to manually execute

```

### Via Dataflow

```bash
# Submit a Beam pipeline directly to Dataflow
python src/pipeline/realtime/pos_rt_aggregated.py \
  --runner DataflowRunner \
  --project <your-project> \
  --region asia-southeast1
```

## Data Quality & Validation

### POS Transaction Quality Check (`validation/pos_rt_quality_check.py`)

Validates:
- Null/missing required fields
- Duplicate transactions (within time window)
- Out-of-range values
- Timestamp validity
- Currency validation

Run quality checks:
```bash
python validation/pos_rt_quality_check.py \
  --dataset raw_pos \
  --table transactions
```

## Analysis Queries (`part_b/`)

Sample business analytics queries:

- **Top Selling Products**: [1_top_selling_product.sql](part_b/1_top_selling_product.sql)
- **Month-over-Month Growth**: [2_Month-over-Month_growth.sql](part_b/2_Month-over-Month_growth.sql)
- **Duplicate Removal**: [4_rremove_duplicates.sql](part_b/4_rremove_duplicates.sql)
- **Net Sales Analysis**: [5_net_sales.sql](part_b/5_net_sales.sql)


Test publishing messages to Pub/Sub:

```bash
python pub_sub_publisher.py
```

This will publish sample transaction records to verify the streaming pipeline.

## Performance Optimization

See [Optimization_notes.md](Optimization_notes.md) for:
- Dataflow job tuning
- Worker scaling recommendations
- Query optimization strategies
- Cost reduction techniques

## Contributing

1. Create a feature branch
2. Make your changes
3. Test thoroughly
4. Submit a pull request

## License

[Specify your license here]

## Support

For issues or questions, please refer to [Design_doc.md](Design_doc.md) for architecture details or contact the data engineering team.
