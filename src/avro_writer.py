"""
avro_writer.py
--------------
Construcción de esquema Avro a partir del esquema de BigQuery
y escritura de archivos .avro (uno por chunk/página).

El esquema Avro se genera dinámicamente desde los metadatos de
INFORMATION_SCHEMA.COLUMNS de BigQuery.
La nullabilidad se maneja con union types ["null", "tipo"].
"""
from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from typing import Any, Dict, List

import fastavro

logger = logging.getLogger("mirrorload")


# ---------------------------------------------------------------------------
# Mapeo de tipos BigQuery → Avro
# ---------------------------------------------------------------------------

# Referencia:
# BigQuery type  →  Avro type
# INT64          →  long
# FLOAT64        →  double
# NUMERIC        →  string  (para preservar precisión decimal)
# BIGNUMERIC     →  string
# BOOL           →  boolean
# STRING         →  string
# DATE           →  string  (ISO 8601)
# DATETIME       →  string  (ISO 8601)
# TIME           →  string  (ISO 8601)
# TIMESTAMP      →  string  (ISO 8601)

_BQ_TO_AVRO_TYPE = {
    "INT64": "long",
    "FLOAT64": "double",
    "BOOL": "boolean",
    "STRING": "string",
    "BYTES": "bytes",
}


def bq_type_to_avro(bq_type: str) -> Any:
    """Convierte un tipo BigQuery a su equivalente Avro."""
    upper = bq_type.upper()

    # NUMERIC/BIGNUMERIC deben viajar como decimal logical type en Avro
    if upper == "NUMERIC":
        return {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": 38,
            "scale": 9,
        }

    if upper == "BIGNUMERIC":
        return {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": 76,
            "scale": 38,
        }

    if upper == "DATE":
        return {
            "type": "int",
            "logicalType": "date",
        }

    if upper == "TIME":
        return {
            "type": "long",
            "logicalType": "time-micros",
        }

    if upper == "TIMESTAMP":
        return {
            "type": "long",
            "logicalType": "timestamp-micros",
        }

    if upper == "DATETIME":
        return {
            "type": "long",
            "logicalType": "local-timestamp-micros",
        }

    return _BQ_TO_AVRO_TYPE.get(upper, "string")


def build_avro_schema(
    schema_map: List[Dict[str, Any]],
    record_name: str = "Row",
) -> Dict[str, Any]:
    """
    Construye un esquema Avro a partir del schema_map de BigQuery.
    Maneja correctamente nullability con union types.
    """
    fields = []
    for col in schema_map:
        avro_type = bq_type_to_avro(col["data_type"])
        is_nullable = col["is_nullable"].upper() == "YES"

        if is_nullable:
            # Union type: permite null, con default null
            fields.append({
                "name": col["column_name"],
                "type": ["null", avro_type],
                "default": None,
            })
        else:
            # Campo requerido, sin default
            fields.append({
                "name": col["column_name"],
                "type": avro_type,
            })

    schema = {
        "type": "record",
        "name": record_name,
        "fields": fields,
    }

    logger.debug("Esquema Avro generado con %d campos", len(fields))
    return schema


def write_avro_file(
    rows: List[Dict[str, Any]],
    avro_schema: Dict[str, Any],
    page_num: int,
    temp_dir: str | None = None,
) -> Path:
    """
    Escribe un archivo Avro temporal con las filas dadas.
    Nombre del archivo: part_NNNNNN.avro
    Retorna la ruta al archivo temporal creado.
    """
    file_name = f"part_{page_num:06d}.avro"

    if temp_dir:
        file_path = Path(temp_dir) / file_name
    else:
        file_path = Path(tempfile.gettempdir()) / file_name

    # Parsear el esquema para fastavro
    parsed_schema = fastavro.parse_schema(avro_schema)

    with open(file_path, "wb") as f:
        fastavro.writer(f, parsed_schema, rows)

    logger.info(
        "Avro escrito: %s (%d filas, %.2f KB)",
        file_path.name, len(rows), file_path.stat().st_size / 1024,
    )
    return file_path
