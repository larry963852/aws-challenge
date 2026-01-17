# Pipeline ETL: S3 → PySpark → RDS PostgreSQL

Pipeline para procesar eventos de ventas desde S3, transformarlos y cargarlos a PostgreSQL.

**Nota:** Se usa PySpark local en lugar de AWS Glue porque la cuenta no tiene este servicio habilitado. El código es compatible con Glue.

## Qué hace

1. Lee CSVs desde `s3://bucket/raw/sales/dt=YYYY-MM-DD/`
2. Aplica validaciones y deduplica por `event_id`
3. Escribe Parquet en `s3://bucket/curated/sales/`
4. Carga a PostgreSQL con upsert (idempotente)
5. Genera audit JSON en `s3://bucket/audit/runs/`

## Estructura

```
scripts/
├── 00_generate_data.py   # Genera datos de prueba
├── 01_etl_job.py         # ETL principal
├── 02_orchestrator.py    # Ejecuta por fecha
└── init_db.py            # Crea tablas en RDS

infrastructure/
├── rds_schema.sql        # DDL PostgreSQL
└── s3_lifecycle.json     # Expira tmp/ en 7 días
```

## Ejecución

```bash
# Instalar
uv sync

# Configurar .env (copiar de .env.example)

# Inicializar BD
uv run scripts/init_db.py

# Generar datos (opcional)
uv run scripts/00_generate_data.py

# Ejecutar pipeline
uv run scripts/02_orchestrator.py
```

## Configuración (.env)

```
AWS_REGION=us-east-2
S3_BUCKET_NAME=mi-bucket
RDS_HOST=mi-rds.us-east-2.rds.amazonaws.com
RDS_PORT=5432
RDS_DB_NAME=postgres
RDS_USER=postgres
RDS_PASSWORD=xxx
RDS_SECRET_ARN=arn:aws:secretsmanager:...  # alternativa a password
```

## Verificar idempotencia

```sql
SELECT event_id, COUNT(*) FROM sales_fact 
GROUP BY event_id HAVING COUNT(*) > 1;
-- Debe retornar 0 filas
```
