# job create 

gcloud dataflow jobs run raw_ingestion_to_user_table --gcs-location gs://dataflow-templates-us-central1/latest/GCS_CSV_to_BigQuery --region us-central1 --staging-location gs://dataflow-test-amantha/tmp_data_save/ --parameters ^~^inputFilePattern=gs://dataflow-test-amantha/sample_data/sample_100_records.csv~schemaJSONPath=gs://dataflow-test-amantha/schemas/raw/user_table_schema.json~outputTable=project-dc4d6928-1602-4889-a9e:raw_db.test_raw_table~bigQueryLoadingTemporaryDirectory=gs://dataflow-test-amantha/tmp_data_loading/~badRecordsOutputTable=project-dc4d6928-1602-4889-a9e:raw_db.test_raw_table~containsHeaders=false~delimiter=,~csvFormat=Defult~csvFileEncoding=UTF-8



gcloud dataflow jobs run raw_ingestion_to_user_table --gcs-location gs://dataflow-templates-northamerica-northeast1/latest/GCS_CSV_to_BigQuery --region northamerica-northeast1 --num-workers 2 --staging-location gs://dataflow-test-amantha/tmp_data_save/ --additional-experiments shuffle_mode=auto,use_runner_v2 --parameters ^~^inputFilePattern=gs://dataflow-test-amantha/sample_data/sample_100_records.csv~schemaJSONPath=gs://dataflow-test-amantha/schemas/raw/user_table_schema.json~outputTable=project-dc4d6928-1602-4889-a9e:raw_db.test_raw_table~bigQueryLoadingTemporaryDirectory=gs://dataflow-test-amantha/tmp_data_loading/~badRecordsOutputTable=project-dc4d6928-1602-4889-a9e:raw_db.test_raw_table~containsHeaders=false~delimiter=,~csvFormat=Defult~csvFileEncoding=UTF-8


python -m pipeline.crm_tble_staging \
    --project my-project \
    --region us-central1 \
    --source-dataset raw_crm \
    --source-table customers \
    --target-dataset staging \
    --target-table customers_staged \
    --temp-location gs://my-bucket/temp \
    --runner DataflowRunner



## fact pos 
python fact_pos_daily.py \
  --source_project project-dc4d6928-1602-4889-a9e \
  --source_dataset raw_rt_db \
  --source_table pos_rt \
  --dest_project project-dc4d6928-1602-4889-a9e \
  --dest_dataset stage_db \
  --dest_table fact_pos_daily \
  --temp_location gs://dataflow-test-amantha/tmp


# crm staging 
python3 -m src.pipeline.stage_db.crm_tble_staging \
    --project project-dc4d6928-1602-4889-a9e \
    --region asia-southeast1 \
    --source-dataset "raw_db" \
    --source-table "crm_customer_profiles" \
    --target-dataset "stage_db" \
    --target-table "dim_customers" \
    --temp-location gs://dataflow-test-amantha/sample_data/crm/


python fact_pos_transactions_daily.py \
  --source_project project-dc4d6928-1602-4889-a9e \
  --source_dataset stage_db \
  --source_table fact_pos_transaction \
  --dest_project project-dc4d6928-1602-4889-a9e \
  --dest_dataset stage_db \
  --dest_table fact_pos_transaction_daily \
  --temp_location gs://dataflow-staging/tmp