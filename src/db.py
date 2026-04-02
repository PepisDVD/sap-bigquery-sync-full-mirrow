"""
db.py
-----
Módulo de conexión y extracción de datos desde SQL Server.
- Construcción del connection string
- Test de conexión
- Consultas simples (ya existentes)
- Extracción paginada por keyset (nuevo para FULL_MIRROR)
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Tuple, Optional, Dict, Any
import pyodbc


@dataclass(frozen=True)
class DbConfig:
    server: str
    database: str
    username: str
    password: str
    driver: str
    encrypt: str
    trust_server_certificate: str


def build_connection_string(config: DbConfig) -> str:
    return (
        f"DRIVER={{{config.driver}}};"
        f"SERVER={config.server};"
        f"DATABASE={config.database};"
        f"UID={config.username};"
        f"PWD={config.password};"
        f"Encrypt={config.encrypt};"
        f"TrustServerCertificate={config.trust_server_certificate};"
    )


def test_connection(conn: pyodbc.Connection) -> None:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1")
        cursor.fetchone()


def fetch_top_rows(conn: pyodbc.Connection, table_name: str, top: int = 5) -> Tuple[List[str], List[tuple]]:
    query = f"SELECT TOP {top} * FROM {table_name}"
    with conn.cursor() as cursor:
        cursor.execute(query)
        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description]
    return columns, rows


def count_rows(conn: pyodbc.Connection, table_name: str) -> int:
    """
    Retorna la cantidad total de filas de una tabla en SQL Server.
    Se usa para calcular páginas estimadas del proceso.
    """
    query = f"SELECT COUNT(1) FROM [{table_name}]"
    with conn.cursor() as cursor:
        cursor.execute(query)
        row = cursor.fetchone()
    return int(row[0]) if row else 0


# ---------------------------------------------------------------------------
# Extracción paginada por keyset (FULL_MIRROR)
# ---------------------------------------------------------------------------

def fetch_page(
    conn: pyodbc.Connection,
    table_name: str,
    pk_columns: List[str],
    batch_size: int,
    last_keys: Optional[Dict[str, Any]] = None,
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """
    Extrae una página de registros usando keyset pagination.
    Soporta PK simples y compuestas.
    Retorna (columns, rows_as_dicts).
    Si rows está vacío, ya no hay más páginas.
    """
    # Ordenamiento por PK
    order_clause = ", ".join(pk_columns)

    if last_keys is None:
        # Primera página: no hay filtro WHERE de paginación
        query = f"SELECT TOP {batch_size} * FROM [{table_name}] ORDER BY {order_clause}"
        params: list = []
    else:
        # Keyset: filtramos por (pk1, pk2, ...) > (val1, val2, ...)
        # Para PK compuesta usamos comparación de tupla estilo SQL Server
        where_parts = _build_keyset_where(pk_columns, last_keys)
        query = (
            f"SELECT TOP {batch_size} * FROM [{table_name}] "
            f"WHERE {where_parts} "
            f"ORDER BY {order_clause}"
        )
        params = build_keyset_params(pk_columns, last_keys)

    with conn.cursor() as cursor:
        cursor.execute(query, params)
        columns = [col[0] for col in cursor.description]
        raw_rows = cursor.fetchall()

    # Convertir a lista de dicts para facilitar el procesamiento posterior
    rows = [dict(zip(columns, row)) for row in raw_rows]
    return columns, rows


def _build_keyset_where(pk_columns: List[str], last_keys: Dict[str, Any]) -> str:
    """
    Construye la cláusula WHERE para keyset pagination.
    Para PK simple:   pk1 > ?
    Para PK compuesta: (pk1 > ?) OR (pk1 = ? AND pk2 > ?) ...
    Esto garantiza un avance determinista sin duplicados ni saltos.
    """
    if len(pk_columns) == 1:
        return f"[{pk_columns[0]}] > ?"

    # PK compuesta: generar condiciones OR encadenadas
    conditions: list[str] = []
    for i in range(len(pk_columns)):
        parts: list[str] = []
        # Los primeros i campos deben ser iguales
        for j in range(i):
            parts.append(f"[{pk_columns[j]}] = ?")
        # El campo i-ésimo debe ser estrictamente mayor
        parts.append(f"[{pk_columns[i]}] > ?")
        conditions.append("(" + " AND ".join(parts) + ")")

    return "(" + " OR ".join(conditions) + ")"


def build_keyset_params(pk_columns: List[str], last_keys: Dict[str, Any]) -> List[Any]:
    """
    Construye la lista de parámetros correspondiente a _build_keyset_where.
    Para PK simple: [val1]
    Para PK compuesta: [val1, val1, val2, val1, val2, val3, ...]
    """
    if len(pk_columns) == 1:
        return [last_keys[pk_columns[0]]]

    params: list = []
    for i in range(len(pk_columns)):
        for j in range(i):
            params.append(last_keys[pk_columns[j]])
        params.append(last_keys[pk_columns[i]])
    return params
