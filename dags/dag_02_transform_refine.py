# dags/dag_02_transform_refine_views.py
from datetime import datetime
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from google.cloud import bigquery

PROJECT_ID = os.environ["PROJECT_ID"]
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US")

client = bigquery.Client(project=PROJECT_ID, location=BQ_LOCATION)
def bq(sql: str): client.query(sql).result()

def build_views_only():
    # Apenas DDL (sem DML): schemas + views
    for ds in ("trusted", "refined"):
        bq(f"CREATE SCHEMA IF NOT EXISTS `{ds}`")

    # 1) DLQ como VIEW (linhas inválidas a partir de raw.telemetry_ingest)
    bq("""
CREATE OR REPLACE VIEW `raw.telemetry_dlq_view` AS
WITH unit_map AS (
  SELECT 'Celsius' AS unit_in,'C' AS unit_out,1.0 AS mult,0.0 AS add UNION ALL
  SELECT 'C','C',1.0,0.0 UNION ALL
  SELECT '°C','C',1.0,0.0 UNION ALL
  SELECT 'Bar','bar',1.0,0.0 UNION ALL
  SELECT 'g','g',1.0,0.0
),
base AS (
  SELECT
    timestamp, equipment_id, sensor_id, value, unit
  FROM `raw.telemetry_ingest`
)
SELECT
  b.timestamp, b.equipment_id, b.sensor_id, b.value, b.unit,
  CASE
    WHEN b.timestamp IS NULL THEN 'missing_timestamp'
    WHEN b.equipment_id IS NULL THEN 'missing_equipment_id'
    WHEN b.sensor_id IS NULL THEN 'missing_sensor_id'
    WHEN NOT REGEXP_CONTAINS(b.sensor_id, r'^(TBN|GNR)_[0-9]{3}_(TMP|VIB|PRS)$') THEN 'invalid_sensor_id'
    WHEN b.value IS NULL THEN 'null_value'
    WHEN u.unit_in IS NULL THEN 'unknown_unit'
    ELSE 'unknown'
  END AS reason
FROM base b
LEFT JOIN unit_map u ON LOWER(b.unit)=LOWER(u.unit_in)
WHERE b.timestamp IS NULL
   OR b.equipment_id IS NULL
   OR b.sensor_id IS NULL
   OR NOT REGEXP_CONTAINS(b.sensor_id, r'^(TBN|GNR)_[0-9]{3}_(TMP|VIB|PRS)$')
   OR b.value IS NULL
   OR u.unit_in IS NULL
""")

    # 2) trusted.telemetry como VIEW (filtra + normaliza unidades)
    bq("""
CREATE OR REPLACE VIEW `trusted.telemetry` AS
WITH allowed_sensors AS (
  SELECT 'TBN_001_TMP' AS sensor_id UNION ALL
  SELECT 'GNR_005_VIB' UNION ALL
  SELECT 'TBN_001_PRS'
),
unit_map AS (
  SELECT 'Celsius' AS unit_in,'C' AS unit_out,1.0 AS mult,0.0 AS add UNION ALL
  SELECT 'C','C',1.0,0.0 UNION ALL
  SELECT '°C','C',1.0,0.0 UNION ALL
  SELECT 'Bar','bar',1.0,0.0 UNION ALL
  SELECT 'g','g',1.0,0.0
),
base AS (
  SELECT
    timestamp AS event_ts, equipment_id, sensor_id, value, unit
  FROM `raw.telemetry_ingest`
)
SELECT
  event_ts,
  DATE(event_ts) AS event_date,
  equipment_id,
  sensor_id,
  (value * u.mult + u.add) AS value,
  u.unit_out AS unit
FROM base
JOIN allowed_sensors a USING (sensor_id)
JOIN unit_map u ON LOWER(base.unit)=LOWER(u.unit_in)
WHERE event_ts IS NOT NULL
  AND equipment_id IS NOT NULL
  AND sensor_id IS NOT NULL
  AND value IS NOT NULL
  AND REGEXP_CONTAINS(sensor_id, r'^(TBN|GNR)_[0-9]{3}_(TMP|VIB|PRS)$')
""")

    # 3) refined.* como VIEWs (agregações e enriquecimento)
    bq("""
CREATE OR REPLACE VIEW `refined.telemetry_daily` AS
SELECT
  event_date,
  equipment_id,
  sensor_id,
  COUNT(*) AS n_samples,
  MIN(value) AS min_value,
  APPROX_QUANTILES(value,100)[OFFSET(50)] AS p50_value,
  MAX(value) AS max_value,
  AVG(value) AS avg_value
FROM `trusted.telemetry`
GROUP BY event_date, equipment_id, sensor_id
""")

    bq("""
    CREATE OR REPLACE VIEW `refined.telemetry_latest_by_sensor` AS
    WITH ranked AS (
      SELECT
        equipment_id, sensor_id, value, unit, event_ts,
        ROW_NUMBER() OVER (PARTITION BY equipment_id, sensor_id ORDER BY event_ts DESC) AS rn
      FROM `trusted.telemetry`
    )
    SELECT
      equipment_id, sensor_id, value, unit, event_ts
    FROM ranked
    WHERE rn = 1
    """)


    bq("""
CREATE OR REPLACE VIEW `refined.telemetry_with_maintenance` AS
SELECT
  tt.event_ts,
  tt.event_date,
  tt.equipment_id,
  tt.sensor_id,
  tt.value,
  tt.unit,
  CASE WHEN m.equipment_id IS NOT NULL THEN TRUE ELSE FALSE END AS in_maintenance
FROM `trusted.telemetry` tt
LEFT JOIN `raw.maintenance_ingest` m
  ON m.equipment_id = tt.equipment_id
 AND tt.event_ts BETWEEN m.start_ts AND COALESCE(m.end_ts, TIMESTAMP '9999-12-31 00:00:00+00')
""")

with DAG(
    dag_id="transform_refine_views_only",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["trusted","refined","views","no-billing"],
) as dag:
    t = PythonOperator(task_id="build_views_only", python_callable=build_views_only)
