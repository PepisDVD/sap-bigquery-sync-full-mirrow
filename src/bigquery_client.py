"""
bigquery_client.py
------------------
Operaciones contra BigQuery:
- Ejecutar queries SQL (DDL, DML)
- Leer esquema de una tabla desde INFORMATION_SCHEMA.COLUMNS
- Cargar datos desde GCS (formato Avro)
- Consultas escalares (COUNT, validaciones)
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from google.cloud import bigquery

logger = logging.getLogger("mirrorload")


def get_client(project_id: str) -> bigquery.Client:
    """Crea y retorna un cliente de BigQuery."""
    return bigquery.Client(project=project_id)


def run_query(client: bigquery.Client, sql: str) -> bigquery.table.RowIterator:
    """Ejecuta un query SQL y retorna el iterador de resultados."""
    logger.debug("BQ query: %s", sql[:200])
    job = client.query(sql)
    return job.result()


def run_query_with_params(
    client: bigquery.Client,
    sql: str,
    parameters: List[bigquery.ScalarQueryParameter],
) -> bigquery.table.RowIterator:
    """
    Ejecuta un query SQL parametrizado.
    Se usa para evitar errores de escape en strings (por ejemplo error_message).
    """
    logger.debug("BQ query parametrizado: %s", sql[:200])
    job_config = bigquery.QueryJobConfig(query_parameters=parameters)
    job = client.query(sql, job_config=job_config)
    return job.result()


def run_query_to_dataframe(client: bigquery.Client, sql: str):
    """Ejecuta un query y retorna los resultados como lista de dicts."""
    rows = run_query(client, sql)
    return [dict(row) for row in rows]


def scalar_query(client: bigquery.Client, sql: str) -> Any:
    """Ejecuta un query que retorna un solo valor escalar."""
    rows = run_query(client, sql)
    for row in rows:
        return row[0]
    return None


def get_table_schema(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    table_name: str,
) -> List[Dict[str, Any]]:
    """
    Lee el esquema de una tabla desde INFORMATION_SCHEMA.COLUMNS.
    Retorna lista de dicts con: column_name, data_type, is_nullable, ordinal_position
    """
    sql = f"""
        SELECT
            column_name,
            data_type,
            is_nullable,
            ordinal_position
        FROM `{project_id}.{dataset_id}.INFORMATION_SCHEMA.COLUMNS`
        WHERE table_name = '{table_name}'
        ORDER BY ordinal_position
    """
    return run_query_to_dataframe(client, sql)


def load_avro_from_gcs(
    client: bigquery.Client,
    gcs_uri_pattern: str,
    destination_table: str,
    write_disposition: str = "WRITE_APPEND",
) -> bigquery.LoadJob:
    """
    Carga archivos Avro desde GCS a una tabla BigQuery.
    gcs_uri_pattern: ej. gs://bucket/prefix/*
    destination_table: ej. project.dataset.table
    """
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.AVRO,
        write_disposition=write_disposition,
        # Avro tiene esquema embebido, pero usamos el esquema de la tabla destino
        use_avro_logical_types=True,
    )

    logger.info("Cargando Avro desde %s → %s", gcs_uri_pattern, destination_table)
    load_job = client.load_table_from_uri(
        gcs_uri_pattern,
        destination_table,
        job_config=job_config,
    )
    load_job.result()  # Espera a que termine
    logger.info(
        "Carga completada: %d filas cargadas", load_job.output_rows or 0
    )
    return load_job
