"""
main.py
-------
Orquestador del flujo FULL_MIRROR:
  SQL Server → Avro → GCS → Shadow (BigQuery) → Target (BigQuery)

Pasos:
  1.  Cargar configuración y generar metadata de ejecución
  2.  Leer ctrl_table_state (validar activa + FULL_MIRROR)
  3.  Registrar inicio en ctrl_pipeline_runs (RUNNING)
  4.  Crear tabla shadow vacía en BigQuery
  5.  Leer esquema de la shadow
  6.  Paginación keyset desde SQL Server
  7.  Por cada página: normalizar → Avro → GCS
  8.  Cargar Avro desde GCS a shadow
  9.  Validar shadow (count, PK nulls, PK dups)
  10. Reemplazar target con shadow
  11. Actualizar ctrl_pipeline_runs (SUCCESS)
  12. Actualizar ctrl_table_state.updated_at
  13. Limpiar shadow
  En caso de error: marcar FAILED, intentar limpiar shadow.
"""
from __future__ import annotations

import math
import os
import tempfile
import time

import pyodbc

from config import load_settings
from db import DbConfig, build_connection_string, test_connection, count_rows
from utils import generate_run_id, utc_now_iso, setup_logging
from bigquery_client import get_client as get_bq_client, get_table_schema
from gcs_client import (
    upload_file,
    build_object_prefix,
    build_object_name,
    build_gcs_wildcard_uri,
)
from pagination import init_pagination, fetch_next_page
from normalizer import normalize_rows, build_schema_map
from avro_writer import build_avro_schema, write_avro_file
from control_tables import (
    read_table_state,
    update_table_state_timestamp,
    insert_pipeline_run,
    update_pipeline_run_success,
    update_pipeline_run_failed,
)
from shadow_loader import (
    create_shadow_table,
    load_gcs_to_shadow,
    validate_shadow,
    replace_target_from_shadow,
    drop_shadow_table,
)


def _split_dataset_table(target_table: str, default_dataset: str) -> tuple[str, str]:
        """
        Separa target_table en (dataset, table).
        Soporta formatos:
            - tabla
            - dataset.tabla
        """
        clean = target_table.strip().strip("`")
        if "." in clean:
                dataset_id, table_name = clean.split(".", 1)
                return dataset_id, table_name
        return default_dataset, clean


def main() -> None:
    logger = setup_logging()
    started_perf = time.perf_counter()
    logger.info("=" * 60)
    logger.info("FULL_MIRROR — Inicio del pipeline")
    logger.info("=" * 60)

    # ------------------------------------------------------------------
    # 1. Cargar configuración y generar metadata de ejecución
    # ------------------------------------------------------------------
    settings = load_settings()

    # Activar credenciales de GCP
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = settings.google_application_credentials

    run_id = generate_run_id()
    started_at = utc_now_iso()

    logger.info("run_id:       %s", run_id)
    logger.info("source_table: %s", settings.source_table)
    logger.info("batch_size:   %d", settings.batch_size)
    if settings.full_load:
        logger.info("modo_carga:   FULL_LOAD=true (ignora MAX_TEST_ROWS)")
    else:
        logger.info("modo_carga:   TEST/CONTROLADO")
    logger.info("max_test_rows:%s", settings.max_test_rows or "sin límite")

    # Conexión SQL Server (reutiliza la lógica existente)
    db_config = DbConfig(
        server=settings.server,
        database=settings.database,
        username=settings.username,
        password=settings.password,
        driver=settings.driver,
        encrypt=settings.encrypt,
        trust_server_certificate=settings.trust_server_certificate,
    )
    conn_str = build_connection_string(db_config)

    # Cliente BigQuery
    bq_client = get_bq_client(settings.gcp_project_id)

    # Variables para el bloque de error
    target_dataset_id = settings.gcp_dataset_id
    shadow_table_name = ""
    total_rows = 0
    loaded_rows = 0
    total_pages_expected = 0

    try:
        # ------------------------------------------------------------------
        # 2. Leer ctrl_table_state
        # ------------------------------------------------------------------
        table_state = read_table_state(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=settings.gcp_dataset_id,
            source_table=settings.source_table,
        )

        # Extraer metadata de la tabla
        source_table = table_state["source_table"]
        target_table_raw = table_state["target_table"]
        source_system = table_state.get("source_system", "sql_server")
        pk_columns_raw = table_state.get("pk_columns", "")
        pk_columns = [c.strip() for c in pk_columns_raw.split(",") if c.strip()]

        if not pk_columns:
            raise ValueError(f"pk_columns vacío para '{source_table}'")

        target_dataset_id, target_table = _split_dataset_table(
            target_table_raw,
            settings.gcp_dataset_id,
        )
        shadow_table_name = f"shadow_{target_table}"
        pipeline_name = f"full_mirror_{source_table}"

        logger.info("target_table:  %s.%s", target_dataset_id, target_table)
        logger.info("pk_columns:    %s", pk_columns)
        logger.info("shadow_table:  %s", shadow_table_name)

        # ------------------------------------------------------------------
        # 3. Construir run metadata (implícito en variables locales)
        # ------------------------------------------------------------------

        # ------------------------------------------------------------------
        # 4. Registrar inicio en ctrl_pipeline_runs
        # ------------------------------------------------------------------
        insert_pipeline_run(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=settings.gcp_dataset_id,
            run_id=run_id,
            source_system=source_system,
            source_table=source_table,
            target_table=f"{target_dataset_id}.{target_table}",
            tmp_table_name=f"{target_dataset_id}.{shadow_table_name}",
            pipeline_name=pipeline_name,
            started_at=started_at,
            status="RUNNING",
        )

        # ------------------------------------------------------------------
        # 5. Crear tabla shadow en BigQuery
        # ------------------------------------------------------------------
        create_shadow_table(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=target_dataset_id,
            shadow_table=shadow_table_name,
            target_table=target_table,
        )

        # ------------------------------------------------------------------
        # 6. Leer esquema de la shadow desde INFORMATION_SCHEMA
        # ------------------------------------------------------------------
        schema_rows = get_table_schema(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=target_dataset_id,
            table_name=shadow_table_name,
        )
        schema_map = build_schema_map(schema_rows)
        logger.info("Esquema shadow: %d columnas", len(schema_map))

        # ------------------------------------------------------------------
        # 7. Construir esquema Avro
        # ------------------------------------------------------------------
        avro_schema = build_avro_schema(schema_map, record_name=target_table)

        # Prefijo GCS para esta ejecución
        object_prefix = build_object_prefix(
            prefix_base=settings.gcs_prefix_base,
            table_name=source_table,
            run_id=run_id,
        )

        # ------------------------------------------------------------------
        # 8-12. Paginación + Normalización + Avro + GCS
        # ------------------------------------------------------------------
        with pyodbc.connect(conn_str, timeout=30) as sql_conn:
            test_connection(sql_conn)
            logger.info("Conexión SQL Server OK")

            # Calcular filas y páginas esperadas para el reporte y logs de avance
            source_total_rows = count_rows(sql_conn, source_table)
            if settings.full_load:
                rows_to_process = source_total_rows
            else:
                # Modo prueba/controlado: respeta MAX_TEST_ROWS si se define (>0)
                if settings.max_test_rows > 0:
                    rows_to_process = min(source_total_rows, settings.max_test_rows)
                else:
                    rows_to_process = source_total_rows

            total_pages_expected = (
                math.ceil(rows_to_process / settings.batch_size)
                if rows_to_process > 0 else 0
            )

            logger.info("Filas origen totales: %d", source_total_rows)
            logger.info("Filas objetivo a procesar: %d", rows_to_process)
            logger.info("Páginas estimadas: %d", total_pages_expected)

            effective_max_rows = 0 if settings.full_load else settings.max_test_rows
            pag_state = init_pagination(
                pk_columns=pk_columns,
                batch_size=settings.batch_size,
                max_test_rows=effective_max_rows,
                total_pages_expected=total_pages_expected,
            )

            with tempfile.TemporaryDirectory(prefix="mirrorload_") as tmp_dir:
                while pag_state.continue_paging:
                    # 8. Extraer página desde SQL Server
                    rows = fetch_next_page(sql_conn, source_table, pag_state)

                    if not rows:
                        break

                    # 10. Normalizar filas según esquema BigQuery
                    normalized = normalize_rows(
                        rows=rows,
                        schema_map=schema_map,
                        run_id=run_id,
                        updated_at=started_at,
                    )

                    # 11. Serializar chunk en Avro
                    avro_path = write_avro_file(
                        rows=normalized,
                        avro_schema=avro_schema,
                        page_num=pag_state.page_num,
                        temp_dir=tmp_dir,
                    )

                    # 12. Subir Avro a GCS
                    blob_name = build_object_name(object_prefix, pag_state.page_num)
                    upload_file(
                        file_path=avro_path,
                        bucket_name=settings.gcs_bucket_name,
                        blob_path=blob_name,
                    )

        total_rows = pag_state.fetched_rows
        logger.info("Extracción completada: %d filas en %d páginas", total_rows, pag_state.page_num)

        # ------------------------------------------------------------------
        # 13. Cargar Avro desde GCS → shadow
        # ------------------------------------------------------------------
        gcs_uri = build_gcs_wildcard_uri(settings.gcs_bucket_name, object_prefix)
        loaded_rows = load_gcs_to_shadow(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=target_dataset_id,
            shadow_table=shadow_table_name,
            gcs_wildcard_uri=gcs_uri,
        )
        logger.info("Filas cargadas en shadow: %d", loaded_rows)

        # ------------------------------------------------------------------
        # 14. Validar shadow
        # ------------------------------------------------------------------
        validate_shadow(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=target_dataset_id,
            shadow_table=shadow_table_name,
            pk_columns=pk_columns,
        )

        # ------------------------------------------------------------------
        # 15. Reemplazar target con shadow
        # ------------------------------------------------------------------
        replace_target_from_shadow(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=target_dataset_id,
            target_table=target_table,
            shadow_table=shadow_table_name,
        )

        # ------------------------------------------------------------------
        # 16. Actualizar ctrl_pipeline_runs → SUCCESS
        # ------------------------------------------------------------------
        ended_at = utc_now_iso()
        update_pipeline_run_success(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=settings.gcp_dataset_id,
            run_id=run_id,
            ended_at=ended_at,
            extracted_rows=total_rows,
            merged_rows=loaded_rows,
        )

        # ------------------------------------------------------------------
        # 17. Actualizar ctrl_table_state.updated_at
        # ------------------------------------------------------------------
        update_table_state_timestamp(
            client=bq_client,
            project_id=settings.gcp_project_id,
            dataset_id=settings.gcp_dataset_id,
            source_table=source_table,
            updated_at=ended_at,
        )

        logger.info("=" * 60)
        logger.info("FULL_MIRROR — Pipeline completado exitosamente")
        elapsed_seconds = time.perf_counter() - started_perf
        logger.info(
            "run_id: %s | filas_extraidas: %d | filas_cargadas: %d",
            run_id,
            total_rows,
            loaded_rows,
        )
        logger.info(
            "reporte_final: páginas_cargadas=%d/%d | duración_total=%.2f segundos",
            pag_state.page_num,
            total_pages_expected,
            elapsed_seconds,
        )
        logger.info("=" * 60)

    except Exception as exc:
        # ------------------------------------------------------------------
        # 19. En caso de error: FAILED + limpiar shadow
        # ------------------------------------------------------------------
        logger.error("ERROR en pipeline: %s", exc)
        elapsed_seconds = time.perf_counter() - started_perf
        logger.error(
            "reporte_fallo: filas_extraidas=%d | páginas_procesadas=%d/%d | duración_total=%.2f segundos",
            total_rows,
            0 if 'pag_state' not in locals() else pag_state.page_num,
            total_pages_expected,
            elapsed_seconds,
        )
        ended_at = utc_now_iso()

        try:
            update_pipeline_run_failed(
                client=bq_client,
                project_id=settings.gcp_project_id,
                dataset_id=settings.gcp_dataset_id,
                run_id=run_id,
                ended_at=ended_at,
                error_message=str(exc),
            )
        except Exception as ctrl_exc:
            logger.error("Error al actualizar ctrl_pipeline_runs: %s", ctrl_exc)

        # Intentar limpiar shadow
        try:
            if shadow_table_name:
                drop_shadow_table(
                    client=bq_client,
                    project_id=settings.gcp_project_id,
                    dataset_id=target_dataset_id,
                    shadow_table=shadow_table_name,
                )
        except Exception as clean_exc:
            logger.error("Error al limpiar shadow: %s", clean_exc)

        raise SystemExit(f"Pipeline FAILED: {exc}") from exc

    finally:
        # ------------------------------------------------------------------
        # 18. Limpiar shadow al final (si aún existe)
        # ------------------------------------------------------------------
        try:
            if shadow_table_name:
                drop_shadow_table(
                    client=bq_client,
                    project_id=settings.gcp_project_id,
                    dataset_id=target_dataset_id,
                    shadow_table=shadow_table_name,
                )
        except Exception:
            pass  # Ya se intentó limpiar en el bloque except


if __name__ == "__main__":
    main()
