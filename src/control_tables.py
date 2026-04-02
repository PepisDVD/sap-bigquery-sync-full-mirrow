"""
control_tables.py
-----------------
Lectura y escritura en las tablas de control de BigQuery:
- ctrl_table_state:  metadata de cada tabla fuente (activa, estrategia, PK, etc.)
- ctrl_pipeline_runs: registro de cada ejecución del pipeline
"""
from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from google.cloud import bigquery

from bigquery_client import (
    run_query,
    run_query_to_dataframe,
    run_query_with_params,
)

logger = logging.getLogger("mirrorload")


# ---------------------------------------------------------------------------
# ctrl_table_state
# ---------------------------------------------------------------------------

def read_table_state(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    source_table: str,
) -> Dict[str, Any]:
    """
    Lee la configuración de una tabla fuente desde ctrl_table_state.
    Valida que is_active = true y load_strategy = FULL_MIRROR.
    Retorna dict con la metadata de la tabla.
    """
    sql = f"""
        SELECT *
        FROM `{project_id}.{dataset_id}.ctrl_table_state`
        WHERE source_table = '{source_table}'
        LIMIT 1
    """
    rows = run_query_to_dataframe(client, sql)

    if not rows:
        raise ValueError(
            f"No se encontró '{source_table}' en ctrl_table_state"
        )

    state = rows[0]

    # Validar que la tabla esté activa
    if not state.get("is_active", False):
        raise ValueError(
            f"La tabla '{source_table}' no está activa (is_active = false)"
        )

    # Validar estrategia de carga
    strategy = state.get("load_strategy", "")
    if strategy != "FULL_MIRROR":
        raise ValueError(
            f"Estrategia no soportada para '{source_table}': {strategy}. "
            "Este flujo solo soporta FULL_MIRROR."
        )

    logger.info(
        "ctrl_table_state OK: %s → %s (strategy=%s)",
        source_table, state.get("target_table"), strategy,
    )
    return state


def update_table_state_timestamp(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    source_table: str,
    updated_at: str,
) -> None:
    """Actualiza el campo updated_at en ctrl_table_state."""
    sql = f"""
        UPDATE `{project_id}.{dataset_id}.ctrl_table_state`
        SET updated_at = '{updated_at}'
        WHERE source_table = '{source_table}'
    """
    run_query(client, sql)
    logger.info("ctrl_table_state.updated_at actualizado para '%s'", source_table)


# ---------------------------------------------------------------------------
# ctrl_pipeline_runs
# ---------------------------------------------------------------------------

def insert_pipeline_run(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    run_id: str,
    source_system: str,
    source_table: str,
    target_table: str,
    tmp_table_name: str,
    pipeline_name: str,
    started_at: str,
    status: str = "RUNNING",
) -> None:
    """Registra el inicio de una ejecución en ctrl_pipeline_runs."""
    sql = f"""
        INSERT INTO `{project_id}.{dataset_id}.ctrl_pipeline_runs`
        (
            run_id,
            pipeline_name,
            source_system,
            source_table,
            target_table,
            tmp_table_name,
            status,
            started_at,
            updated_at
        )
        VALUES
        (
            '{run_id}',
            '{pipeline_name}',
            '{source_system}',
            '{source_table}',
            '{target_table}',
            '{tmp_table_name}',
            '{status}',
            TIMESTAMP('{started_at}'),
            TIMESTAMP('{started_at}')
        )
    """
    run_query(client, sql)
    logger.info("Pipeline run registrado: %s (status=%s)", run_id, status)


def update_pipeline_run_success(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    run_id: str,
    ended_at: str,
    extracted_rows: int,
    merged_rows: int,
) -> None:
    """Actualiza ctrl_pipeline_runs con resultado exitoso."""
    sql = f"""
        UPDATE `{project_id}.{dataset_id}.ctrl_pipeline_runs`
        SET
            status = 'SUCCESS',
            ended_at = TIMESTAMP('{ended_at}'),
            extracted_rows = {extracted_rows},
            merged_rows = {merged_rows},
            updated_at = TIMESTAMP('{ended_at}')
        WHERE run_id = '{run_id}'
    """
    run_query(client, sql)
    logger.info("Pipeline run %s → SUCCESS (%d filas)", run_id, extracted_rows)


def update_pipeline_run_failed(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    run_id: str,
    ended_at: str,
    error_message: str,
) -> None:
    """Actualiza ctrl_pipeline_runs con resultado de error."""
    sql = f"""
        UPDATE `{project_id}.{dataset_id}.ctrl_pipeline_runs`
        SET
            status = 'FAILED',
            ended_at = TIMESTAMP(@ended_at),
            error_message = @error_message,
            updated_at = TIMESTAMP(@ended_at)
        WHERE run_id = @run_id
    """
    params = [
        bigquery.ScalarQueryParameter("ended_at", "STRING", ended_at),
        bigquery.ScalarQueryParameter("error_message", "STRING", error_message[:2000]),
        bigquery.ScalarQueryParameter("run_id", "STRING", run_id),
    ]
    run_query_with_params(client, sql, params)
    logger.info("Pipeline run %s → FAILED: %s", run_id, error_message[:100])
