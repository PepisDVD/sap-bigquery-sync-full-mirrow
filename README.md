# MirrorLoad Database — Pipeline FULL_MIRROR

Pipeline en Python para replicar tablas desde SQL Server hacia BigQuery con estrategia **FULL_MIRROR**:

**SQL Server → Keyset Pagination → Avro (por página) → GCS (staging) → Shadow (BigQuery) → Replace Target**

---

## 1) Objetivo

Este proyecto ejecuta cargas completas por tabla, con enfoque seguro de reemplazo:

- Extrae por páginas usando keyset pagination (PK simple o compuesta).
- Serializa cada página a Avro.
- Sube archivos a GCS (staging obligatorio).
- Carga todo a una tabla `shadow_*` en BigQuery.
- Valida calidad mínima en shadow.
- Reemplaza la tabla target de forma atómica.
- Registra auditoría técnica en tablas de control.

---

## 2) Capacidades implementadas

- Estrategia soportada: `FULL_MIRROR`.
- Control de ejecución por tabla vía `ctrl_table_state`.
- Registro de runs en `ctrl_pipeline_runs` (`RUNNING`, `SUCCESS`, `FAILED`).
- Modo de ejecución configurable:
  - `FULL_LOAD=true`: procesa toda la tabla.
  - `FULL_LOAD=false`: respeta `MAX_TEST_ROWS` (si > 0).
- Validaciones en shadow antes del replace:
  - `COUNT(*) > 0`
  - `PK nulls = 0`
  - `PK duplicates = 0`
- Limpieza de tabla shadow al finalizar (éxito o error).

---

## 3) Estructura del proyecto

```text
mirrorloadDataBase/
├─ README.md
├─ requirements.txt
├─ TablasMigracion.txt
├─ .env / .env.example
└─ src/
   ├─ main.py              # Orquestador principal
   ├─ config.py            # Carga/validación de variables de entorno
   ├─ db.py                # Conexión SQL Server y extracción keyset
   ├─ pagination.py        # Estado y avance de paginación
   ├─ normalizer.py        # Conversión de tipos hacia esquema BQ
   ├─ avro_writer.py       # Esquema Avro + escritura por página
   ├─ gcs_client.py        # Subida de archivos a GCS
   ├─ bigquery_client.py   # Cliente y utilitarios de BigQuery
   ├─ shadow_loader.py     # create/load/validate/replace/drop shadow
   ├─ control_tables.py    # Lectura/escritura de tablas de control
   └─ utils.py             # run_id, fechas UTC, logging
```

---

## 4) Requisitos

- Python 3.10+
- ODBC Driver 17 o 18 para SQL Server
- Credencial JSON de Service Account con acceso a BigQuery y GCS
- Bucket GCS y dataset BigQuery en región compatible

Dependencias Python (ver `requirements.txt`):

- `pyodbc`
- `python-dotenv`
- `google-cloud-bigquery`
- `google-cloud-storage`
- `fastavro`

---

## 5) Variables de entorno (.env)

| Variable | Obligatoria | Descripción |
|---|---|---|
| SQL_SERVER | Sí | Host SQL Server |
| SQL_DATABASE | Sí | Base origen |
| SQL_USERNAME | Sí | Usuario SQL |
| SQL_PASSWORD | Sí | Password SQL |
| SQL_DRIVER | No | Driver ODBC (default: `ODBC Driver 17 for SQL Server`) |
| SQL_ENCRYPT | No | `yes/no` (default: `yes`) |
| SQL_TRUST_SERVER_CERTIFICATE | No | `yes/no` (default: `no`) |
| GCP_PROJECT_ID | Sí | Proyecto GCP |
| GCP_DATASET_ID | Sí | Dataset con tablas de control y/o target |
| GCS_BUCKET_NAME | Sí | Bucket de staging |
| GCS_PREFIX_BASE | No | Prefijo base en bucket (default: `staging`) |
| GOOGLE_APPLICATION_CREDENTIALS | Sí | Ruta al JSON de credenciales |
| SOURCE_TABLE | Sí | Tabla fuente en SQL Server |
| BATCH_SIZE_TEST | No | Tamaño de página (default: `5000`) |
| MAX_TEST_ROWS | No | Límite de prueba (`0` = sin límite) |
| FULL_LOAD | No | `true/false` (default: `false`) |

> Nota: el código interpreta booleanos como `1/true/yes/y/on`.

---

## 6) Precondiciones de datos/control

Antes de ejecutar para una tabla:

1. Debe existir registro en `ctrl_table_state` para `SOURCE_TABLE`.
2. `is_active = true`.
3. `load_strategy = 'FULL_MIRROR'`.
4. `pk_columns` informado (ej. `id` o `id_empresa,id_cliente`).
5. `target_table` válido (puede ser `tabla` o `dataset.tabla`).
6. La tabla target debe existir en BigQuery (base para crear shadow).
7. La PK definida debe existir en origen SQL Server y en target BigQuery.

---

## 7) Flujo funcional (paso a paso)

1. Carga `.env` y valida configuración.
2. Genera `run_id` y `started_at`.
3. Lee `ctrl_table_state` y valida estrategia.
4. Inserta run en `ctrl_pipeline_runs` con estado `RUNNING`.
5. Crea tabla shadow vacía copiando estructura de target.
6. Lee esquema de shadow desde `INFORMATION_SCHEMA.COLUMNS`.
7. Construye esquema Avro dinámico según columnas BigQuery.
8. Cuenta filas en SQL Server y calcula páginas estimadas.
9. Ejecuta loop de paginación keyset:
   - extrae página,
   - normaliza tipos,
   - escribe `part_XXXXXX.avro`,
   - sube chunk a GCS.
10. Carga Avro desde wildcard GCS a shadow.
11. Valida shadow (count, nulls PK, duplicados PK).
12. Reemplaza target con `CREATE OR REPLACE TABLE ... AS SELECT * FROM shadow`.
13. Actualiza `ctrl_pipeline_runs` a `SUCCESS`.
14. Actualiza `ctrl_table_state.updated_at`.
15. Elimina shadow.

Si ocurre error:

- Marca run como `FAILED` con `error_message`.
- Intenta limpiar shadow.
- Finaliza con código de error.

---

## 8) Ejecución

### 8.1 Crear entorno e instalar dependencias

```powershell
py -3.12 -m venv .venv312
.\.venv312\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 8.2 Configurar `.env`

Puedes copiar `.env.example` y ajustar valores reales.

### 8.3 Seleccionar modo de carga

- **Carga completa**
  - `FULL_LOAD=true`
  - `MAX_TEST_ROWS` se ignora

- **Carga controlada/prueba**
  - `FULL_LOAD=false`
  - `MAX_TEST_ROWS=N`

### 8.4 Ejecutar pipeline

```powershell
python src/main.py
```

---

## 9) Logs y métricas esperadas

Durante la ejecución verás:

- `run_id`
- tabla fuente/target
- páginas procesadas (`Página X de Y`)
- acumulado de filas extraídas
- filas cargadas en shadow

Al cierre exitoso:

- `status=SUCCESS`
- `filas_extraidas`
- `filas_cargadas`
- `páginas_cargadas=X/Y`
- `duración_total`

En error:

- `status=FAILED`
- resumen de avance al fallo
- mensaje técnico en `ctrl_pipeline_runs.error_message`

---

## 10) Tablas de control

### `ctrl_table_state`
Configuración operativa por tabla:

- `source_table`
- `target_table`
- `source_system`
- `load_strategy`
- `pk_columns`
- `is_active`
- `updated_at`

### `ctrl_pipeline_runs`
Auditoría por ejecución:

- `run_id`
- `pipeline_name`
- `source_system`
- `source_table`
- `target_table`
- `tmp_table_name`
- `status`
- `started_at`, `ended_at`, `updated_at`
- `extracted_rows`, `merged_rows`
- `error_message`

---

## 11) Recomendaciones para operación y GitHub

- No ejecutar dos `FULL_MIRROR` simultáneos para la misma tabla.
- No subir credenciales (`.env`, JSON de service account) al repositorio.
- Validar permisos mínimos de la service account:
  - BigQuery: jobs + lectura/escritura dataset
  - GCS: lectura/escritura bucket staging
