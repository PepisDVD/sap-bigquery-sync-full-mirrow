"""
utils.py
--------
Funciones auxiliares compartidas por todo el proyecto:
- Generación de run_id único
- Timestamps UTC en formato ISO
- Configuración de logging
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone


def generate_run_id() -> str:
    """Genera un identificador único para cada ejecución del pipeline."""
    return uuid.uuid4().hex[:12]


def utc_now() -> datetime:
    """Retorna el datetime actual en UTC (timezone-aware)."""
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    """Retorna el datetime actual en UTC como string ISO 8601."""
    return utc_now().isoformat()


def setup_logging(level: int = logging.INFO) -> logging.Logger:
    """
    Configura y retorna el logger raíz del proyecto.
    Formato simple con timestamp, nivel y mensaje.
    """
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger("mirrorload")
