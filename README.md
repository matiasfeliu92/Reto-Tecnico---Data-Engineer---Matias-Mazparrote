# Reto Tecnico - Data Engineer (Fintech)

Implementacion end-to-end priorizando calidad de ETL, deteccion de fraude y base analitica para DW.

## Resumen de fases

### Fase 1 - Data Lake (local y AWS S3 opcional)
- Modo local por defecto: se usa `transactions/` como data lake para lotes CSV generados cada 60s desde `main.py`.
- Modo AWS S3 opcional: el pipeline sube cada batch a un bucket S3 y procesa desde el objeto en S3.

### Fase 2 - ETL y fraude en tiempo real por batch
- Implementado en `main.py`:
  - `clean_data(df)` con manejo de nulos, tipos, duplicados, estandarizacion de pais/moneda, clipping de outliers por IQR y recalculo de campos financieros.
  - `detect_suspicious_transactions(df)` con reglas multi-criterio y razon de sospecha acumulada.
- Salidas:
  - transacciones normales en `processed/`
  - transacciones sospechosas en `suspicious/`

### Fase 3 - Data Warehouse (modelo dimensional)
- Esquema SQL en `sql/dw_schema.sql`:
  - `fact_transactions`
  - `dim_users`
  - `dim_merchants`
  - `dim_time`
  - `dim_payment_methods`
- Script de carga `scripts/load_dw.py` desde `processed/` y `suspicious/` a PostgreSQL.

### Fase 4 - Procesamiento en tiempo real
- No implementada en codigo en esta version.
- El alcance actual cubre Fases 1, 2 y 3.

## Arquitectura

```mermaid
flowchart LR
  A[main.py - generator + ETL] --> B[transactions/ Data Lake CSV]
  B --> C[clean_data]
  C --> D[detect_suspicious_transactions]
  D --> E[processed/]
  D --> F[suspicious/]
  E --> G[scripts/load_dw.py]
  F --> G
  G --> H[(PostgreSQL DW)]
  H --> I[Analytics / BI]
```

## Requisitos
- Python 3.10+
- Docker (opcional para PostgreSQL)

## Instalacion
```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Ejecucion ETL
```bash
python main.py
```

## Variables de entorno opcionales
Para Data Lake en AWS S3:

```bash
set USE_S3_DATALAKE=true
set S3_BUCKET=reto-tecnico-data-engineer-matias-mazparrote 
set S3_PREFIX=transactions
set AWS_REGION=us-east-1
```

Opcional para S3-compatible storage:

```bash
set S3_ENDPOINT_URL=http://localhost:9000
```

Para carga al DW:

```bash
set DB_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/fintech_dw
```

## Levantar infraestructura con Docker
```bash
docker compose up -d
```

## Carga al Data Warehouse
1. Ejecutar ETL y generar archivos en `processed/` y `suspicious/`.
2. Cargar al DW:

```bash
python scripts/load_dw.py
```

## Reglas de fraude implementadas
1. Monto inusualmente alto (umbral robusto por mediana/MAD y piso minimo).
2. Multiples intentos fallidos por usuario en ventana de 10 minutos.
3. Declines con codigos de seguridad (`54`, `61`, `65`).
4. Alta frecuencia de transacciones por usuario+merchant en un minuto.
5. Internacionales de alto riesgo (pais de riesgo o monto alto).
6. Anomalias de tiempo de procesamiento para transacciones no aprobadas.

## Calidad y decisiones
- Limpieza defensiva para tolerar datos inconsistentes.
- Reglas explicables (campo `suspicious_reason`) para auditoria y tuning.
- Modelo dimensional pensado para consultas analiticas y trazabilidad de fraude.

## Tiempo invertido
- Implementacion ETL + fraude: ~2.5h
- DW (modelo + carga): ~1.5h
- Documentacion y validacion: ~1h
- Total estimado: ~5h

## Trabajo pendiente sugerido
1. Agregar tests unitarios para reglas de fraude y limpieza.
2. Integrar API de FX real para conversion de moneda (extra de Fase 2).
3. Agregar orquestacion con Airflow (extra de Fase 2).
4. Definir e implementar Fase 4 (streaming en tiempo real) segun prioridades.
5. Automatizar CI para lint/tests.

## Estructura relevante
- `main.py`
- `scripts/load_dw.py`
- `sql/dw_schema.sql`
- `docker-compose.yml`
