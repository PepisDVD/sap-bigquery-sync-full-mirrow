"""
gcs_client.py
-------------
Subida de archivos a Google Cloud Storage.
Cada chunk Avro se sube con un nombre único dentro de un prefijo
que identifica la tabla y el run_id.
"""
from __future__ import annotations

import logging
from pathlib import Path

from google.cloud import storage

logger = logging.getLogger("mirrorload")


def upload_file(
    file_path: Path,
    bucket_name: str,
    blob_path: str,
) -> str:
    """
    Sube un archivo local a GCS.
    Retorna la URI completa gs://bucket/blob_path
    """
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_filename(str(file_path))
    uri = f"gs://{bucket_name}/{blob_path}"
    logger.info("Subido: %s (%.2f KB)", uri, file_path.stat().st_size / 1024)
    return uri


def build_object_prefix(
    prefix_base: str,
    table_name: str,
    run_id: str,
) -> str:
    """
    Construye el prefijo del objeto en GCS.
    Resultado: {prefix_base}/full_mirror/{table_name}/{run_id}
    """
    base = prefix_base.strip("/")
    return f"{base}/full_mirror/{table_name}/{run_id}"


def build_object_name(object_prefix: str, page_num: int) -> str:
    """
    Construye el nombre completo del objeto para un chunk.
    Resultado: {object_prefix}/part_000001.avro
    """
    return f"{object_prefix}/part_{page_num:06d}.avro"


def build_gcs_wildcard_uri(bucket_name: str, object_prefix: str) -> str:
    """
    Construye la URI con wildcard para cargar todos los archivos de un prefijo.
    Resultado: gs://bucket/prefix/*
    """
    return f"gs://{bucket_name}/{object_prefix}/*"
