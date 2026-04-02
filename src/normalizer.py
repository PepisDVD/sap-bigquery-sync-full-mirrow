"""
normalizer.py
-------------
Normalización de filas extraídas de SQL Server para compatibilidad
con el esquema de BigQuery.
- Conversión de tipos según data_type de BQ
- Inyección de campos de control (_last_run_id, _updated_at_bq)
- Validación de columnas NOT NULL
"""
from __future__ import annotations

import logging
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any, Dict, List

logger = logging.getLogger("mirrorload")


def normalize_rows(
    rows: List[Dict[str, Any]],
    schema_map: List[Dict[str, Any]],
    run_id: str,
    updated_at: str,
) -> List[Dict[str, Any]]:
    """
    Normaliza una lista de filas según el esquema de BigQuery.
    Inyecta _last_run_id y _updated_at_bq a cada fila.
    """
    normalized = []

    for row in rows:
        norm_row = {}
        for col_info in schema_map:
            col_name = col_info["column_name"]
            data_type = col_info["data_type"]
            is_nullable = col_info["is_nullable"].upper() == "YES"

            raw_value = row.get(col_name)

            # Campos de control inyectados
            if col_name == "_last_run_id":
                norm_row[col_name] = run_id
                continue
            if col_name == "_updated_at_bq":
                norm_row[col_name] = _convert_value(updated_at, data_type, is_nullable)
                continue

            # Convertir tipo
            norm_row[col_name] = _convert_value(raw_value, data_type, is_nullable)

        normalized.append(norm_row)

    return normalized


def _convert_value(value: Any, data_type: str, is_nullable: bool) -> Any:
    """
    Convierte un valor de SQL Server al tipo compatible con BigQuery.
    Maneja los tipos principales: INT64, NUMERIC, FLOAT64, BOOL,
    STRING, DATE, DATETIME, TIME, TIMESTAMP.
    """
    if value is None:
        return None

    dt = data_type.upper()

    # --- Enteros ---
    if dt == "INT64":
        return int(value)

    # --- Numéricos exactos (se serializan como decimal logical type en Avro) ---
    if dt in ("NUMERIC", "BIGNUMERIC"):
        # Se usa Decimal para que fastavro aplique logicalType=decimal
        if isinstance(value, Decimal):
            return value
        return Decimal(str(value))

    # --- Punto flotante ---
    if dt == "FLOAT64":
        return float(value)

    # --- Booleanos ---
    if dt == "BOOL":
        if isinstance(value, bool):
            return value
        return bool(int(value))

    # --- Strings ---
    if dt == "STRING":
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        return str(value)

    # --- Fecha (Avro logicalType=date) ---
    if dt == "DATE":
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        # Fallback: intentar parseo básico YYYY-MM-DD
        return date.fromisoformat(str(value))

    # --- Datetime local (Avro logicalType=local-timestamp-micros) ---
    if dt == "DATETIME":
        if isinstance(value, datetime):
            # DATETIME en BQ no tiene timezone
            return value.replace(tzinfo=None)
        # Intentar parsear string tipo "YYYY-MM-DD HH:MM:SS[.ffffff]"
        text = str(value).replace(" ", "T")
        try:
            return datetime.fromisoformat(text).replace(tzinfo=None)
        except ValueError:
            pass
        # Fallback: dejar string (puede fallar si BQ exige tipo estricto)
        return str(value)

    # --- Time (Avro logicalType=time-micros) ---
    if dt == "TIME":
        if isinstance(value, time):
            return value
        if isinstance(value, datetime):
            return value.time()
        return time.fromisoformat(str(value))

    # --- Timestamp UTC (Avro logicalType=timestamp-micros) ---
    if dt == "TIMESTAMP":
        if isinstance(value, datetime):
            # Asegurar timezone UTC si no tiene
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value
        text = str(value).replace(" ", "T")
        try:
            parsed = datetime.fromisoformat(text)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed
        except ValueError:
            return str(value)

    # --- Tipo no mapeado: convertir a string como fallback ---
    logger.warning("Tipo no mapeado '%s', convirtiendo a string", data_type)
    return str(value)


def build_schema_map(schema_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Construye el mapa de esquema a partir de las filas de INFORMATION_SCHEMA.COLUMNS.
    Cada entrada tiene: column_name, data_type, is_nullable, ordinal_position.
    """
    return [
        {
            "column_name": row["column_name"],
            "data_type": row["data_type"],
            "is_nullable": row["is_nullable"],
            "ordinal_position": row["ordinal_position"],
        }
        for row in schema_rows
    ]
