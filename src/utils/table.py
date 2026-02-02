from google.cloud import bigquery

def table_exists(project: str, dataset: str, table_name: str) -> bool:
    """
    Check if a BigQuery table exists.

    Args:
        project: GCP project ID
        dataset: BigQuery dataset name
        table_name: Table name

    Returns:
        True if the table exists, False otherwise.
    """
    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.{table_name}"
    try:
        client.get_table(table_id)
        return True
    except Exception as e:
        if "Not found" in str(e):
            return False
        raise