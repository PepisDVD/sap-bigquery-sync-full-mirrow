"""
shadow_loader.py
----------------
Gestión de la tabla shadow en BigQuery:
- Crear la tabla shadow (vacía, copiando estructura del target)
- Cargar datos Avro desde GCS a la shadow
- Validar la shadow (count, PK nulls, PK duplicates)
- Reemplazar la tabla target con la shadow
- Limpiar (drop) la shadow al final
"""
from __future__ import annotations

import logging
from typing import List

from google.cloud import bigquery

from bigquery_client import run_query, scalar_query, load_avro_from_gcs

logger = logging.getLogger("mirrorload")


def create_shadow_table(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    shadow_table: str,
    target_table: str,
) -> None:
    """
    Crea la tabla shadow vacía con la misma estructura que target.
    Primero elimina si existe, luego crea con SELECT * WHERE 1=0.
    """
    fq_shadow = f"`{project_id}.{dataset_id}.{shadow_table}`"
    fq_target = f"`{project_id}.{dataset_id}.{target_table}`"

    # Drop si existe
    drop_sql = f"DROP TABLE IF EXISTS {fq_shadow}"
    run_query(client, drop_sql)

    # Crear vacía con estructura del target
    create_sql = f"CREATE TABLE {fq_shadow} AS SELECT * FROM {fq_target} WHERE 1=0"
    run_query(client, create_sql)

    logger.info("Shadow table creada: %s (estructura de %s)", shadow_table, target_table)


def load_gcs_to_shadow(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    shadow_table: str,
    gcs_wildcard_uri: str,
) -> int:
    """
    Carga todos los archivos Avro del prefijo GCS a la tabla shadow.
    Retorna la cantidad de filas cargadas.
    """
    destination = f"{project_id}.{dataset_id}.{shadow_table}"
    job = load_avro_from_gcs(
        client=client,
        gcs_uri_pattern=gcs_wildcard_uri,
        destination_table=destination,
        write_disposition="WRITE_APPEND",
    )
    return job.output_rows or 0


def validate_shadow(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    shadow_table: str,
    pk_columns: List[str],
) -> None:
    """
    Validaciones mínimas sobre la tabla shadow:
    1. COUNT(*) > 0
    2. PK nulls = 0
    3. PK duplicates = 0
    Lanza excepción si alguna validación falla.
    """
    fq = f"`{project_id}.{dataset_id}.{shadow_table}`"

    # 1. La shadow no debe estar vacía
    count = scalar_query(client, f"SELECT COUNT(*) FROM {fq}")
    if count is None or count == 0:
        raise ValueError(f"Validación fallida: shadow '{shadow_table}' está vacía")
    logger.info("Validación COUNT: %d filas en shadow", count)

    # 2. PK sin nulls
    for pk_col in pk_columns:
        null_count = scalar_query(
            client,
            f"SELECT COUNT(*) FROM {fq} WHERE `{pk_col}` IS NULL"
        )
        if null_count and null_count > 0:
            raise ValueError(
                f"Validación fallida: {null_count} nulls en PK '{pk_col}' de shadow"
            )

    # 3. PK sin duplicados
    pk_list = ", ".join(f"`{c}`" for c in pk_columns)
    dup_sql = f"""
        SELECT COUNT(*) FROM (
            SELECT {pk_list}, COUNT(*) as cnt
            FROM {fq}
            GROUP BY {pk_list}
            HAVING cnt > 1
        )
    """
    dup_count = scalar_query(client, dup_sql)
    if dup_count and dup_count > 0:
        raise ValueError(
            f"Validación fallida: {dup_count} PKs duplicadas en shadow"
        )

    logger.info("Validación shadow OK: %d filas, sin nulls en PK, sin duplicados", count)


def replace_target_from_shadow(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    target_table: str,
    shadow_table: str,
) -> None:
    """
    Reemplaza la tabla target con los datos de la shadow.
    Usa CREATE OR REPLACE TABLE para operación atómica.
    """
    fq_target = f"`{project_id}.{dataset_id}.{target_table}`"
    fq_shadow = f"`{project_id}.{dataset_id}.{shadow_table}`"

    sql = f"CREATE OR REPLACE TABLE {fq_target} AS SELECT * FROM {fq_shadow}"
    run_query(client, sql)
    logger.info("Target reemplazado: %s ← %s", target_table, shadow_table)


def drop_shadow_table(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    shadow_table: str,
) -> None:
    """Elimina la tabla shadow (limpieza final)."""
    fq = f"`{project_id}.{dataset_id}.{shadow_table}`"
    run_query(client, f"DROP TABLE IF EXISTS {fq}")
    logger.info("Shadow eliminada: %s", shadow_table)
