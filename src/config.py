"""
config.py
---------
Carga de configuración desde variables de entorno (.env).
Contiene los settings de SQL Server (conexión existente) y los nuevos
settings de GCP (BigQuery, GCS) necesarios para el flujo FULL_MIRROR.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
    # --- SQL Server (existente, no modificar) ---
    server: str
    database: str
    username: str
    password: str
    driver: str
    encrypt: str
    trust_server_certificate: str
    # --- GCP / BigQuery / GCS ---
    gcp_project_id: str
    gcp_dataset_id: str
    gcs_bucket_name: str
    gcs_prefix_base: str
    google_application_credentials: str
    # --- Ejecución ---
    source_table: str
    batch_size: int
    max_test_rows: int  # 0 = sin límite
    full_load: bool


def _to_bool(value: str, default: bool = False) -> bool:
    """Convierte string de .env a bool de forma robusta."""
    text = (value or "").strip().lower()
    if not text:
        return default
    return text in {"1", "true", "yes", "y", "on"}


def load_settings() -> Settings:
    """Carga y valida todas las variables de entorno necesarias."""
    load_dotenv(PROJECT_ROOT / ".env")

    # --- SQL Server (sin cambios) ---
    server = os.getenv("SQL_SERVER", "").strip()
    database = os.getenv("SQL_DATABASE", "").strip()
    username = os.getenv("SQL_USERNAME", "").strip()
    password = os.getenv("SQL_PASSWORD", "").strip()
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server").strip()
    encrypt = os.getenv("SQL_ENCRYPT", "yes").strip()
    trust_server_certificate = os.getenv("SQL_TRUST_SERVER_CERTIFICATE", "no").strip()

    # --- GCP ---
    gcp_project_id = os.getenv("GCP_PROJECT_ID", "").strip()
    gcp_dataset_id = os.getenv("GCP_DATASET_ID", "").strip()
    gcs_bucket_name = os.getenv("GCS_BUCKET_NAME", "").strip()
    gcs_prefix_base = os.getenv("GCS_PREFIX_BASE", "staging").strip()
    google_application_credentials = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "").strip()

    # --- Ejecución ---
    source_table = os.getenv("SOURCE_TABLE", "").strip()
    batch_size = int(os.getenv("BATCH_SIZE_TEST", "5000"))
    max_test_rows = int(os.getenv("MAX_TEST_ROWS", "0"))
    full_load = _to_bool(os.getenv("FULL_LOAD", "false"), default=False)

    # Validación de variables obligatorias
    missing = [
        name
        for name, value in {
            "SQL_SERVER": server,
            "SQL_DATABASE": database,
            "SQL_USERNAME": username,
            "SQL_PASSWORD": password,
            "GCP_PROJECT_ID": gcp_project_id,
            "GCP_DATASET_ID": gcp_dataset_id,
            "GCS_BUCKET_NAME": gcs_bucket_name,
            "SOURCE_TABLE": source_table,
            "GOOGLE_APPLICATION_CREDENTIALS": google_application_credentials,
        }.items()
        if not value
    ]
    if missing:
        raise ValueError(
            "Variables de entorno requeridas faltantes: " + ", ".join(missing)
        )

    return Settings(
        server=server,
        database=database,
        username=username,
        password=password,
        driver=driver,
        encrypt=encrypt,
        trust_server_certificate=trust_server_certificate,
        gcp_project_id=gcp_project_id,
        gcp_dataset_id=gcp_dataset_id,
        gcs_bucket_name=gcs_bucket_name,
        gcs_prefix_base=gcs_prefix_base,
        google_application_credentials=google_application_credentials,
        source_table=source_table,
        batch_size=batch_size,
        max_test_rows=max_test_rows,
        full_load=full_load,
    )
