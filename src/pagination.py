"""
pagination.py
-------------
Lógica de keyset pagination para extracción paginada desde SQL Server.
Soporta PK simples y compuestas.
Mantiene el estado de paginación (last_keys, page_num, fetched_rows).
Respeta batch_size y max_test_rows.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import pyodbc

from db import fetch_page

logger = logging.getLogger("mirrorload")


@dataclass
class PaginationState:
    """Estado mutable de la paginación keyset."""
    pk_columns: List[str]
    batch_size: int
    max_test_rows: int  # 0 = sin límite
    fetched_rows: int = 0
    page_num: int = 0
    last_keys: Optional[Dict[str, Any]] = None
    continue_paging: bool = True
    total_pages_expected: Optional[int] = None


def init_pagination(
    pk_columns: List[str],
    batch_size: int,
    max_test_rows: int = 0,
    total_pages_expected: Optional[int] = None,
) -> PaginationState:
    """Crea el estado inicial de paginación."""
    return PaginationState(
        pk_columns=pk_columns,
        batch_size=batch_size,
        max_test_rows=max_test_rows,
        total_pages_expected=total_pages_expected,
    )


def fetch_next_page(
    conn: pyodbc.Connection,
    table_name: str,
    state: PaginationState,
) -> List[Dict[str, Any]]:
    """
    Extrae la siguiente página de datos desde SQL Server.
    Actualiza el estado de paginación.
    Retorna las filas como lista de dicts (vacía si no hay más datos).
    """
    if not state.continue_paging:
        return []

    # Calcular el tamaño real del batch (respetar max_test_rows)
    effective_batch = state.batch_size
    if state.max_test_rows > 0:
        remaining = state.max_test_rows - state.fetched_rows
        if remaining <= 0:
            state.continue_paging = False
            return []
        effective_batch = min(state.batch_size, remaining)

    # Extraer página
    _columns, rows = fetch_page(
        conn=conn,
        table_name=table_name,
        pk_columns=state.pk_columns,
        batch_size=effective_batch,
        last_keys=state.last_keys,
    )

    if not rows:
        state.continue_paging = False
        return []

    # Actualizar estado
    state.page_num += 1
    state.fetched_rows += len(rows)

    # Guardar las claves de la última fila para la siguiente página
    last_row = rows[-1]
    state.last_keys = {col: last_row[col] for col in state.pk_columns}

    # Verificar si alcanzamos el límite de test
    if state.max_test_rows > 0 and state.fetched_rows >= state.max_test_rows:
        state.continue_paging = False

    # Si vino menos de lo pedido, no hay más datos
    if len(rows) < effective_batch:
        state.continue_paging = False

    if state.total_pages_expected and state.total_pages_expected > 0:
        logger.info(
            "Página %d de %d: %d filas (acumulado: %d)",
            state.page_num,
            state.total_pages_expected,
            len(rows),
            state.fetched_rows,
        )
    else:
        logger.info(
            "Página %d: %d filas (acumulado: %d)",
            state.page_num, len(rows), state.fetched_rows,
        )
    return rows
