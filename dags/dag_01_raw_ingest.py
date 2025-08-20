# dags/dag_01_raw_ingest.py
from datetime import datetime
import os
import json
import re

from airflow import DAG
from airflow.operators.python import PythonOperator
from google.cloud import bigquery

# ==== Config via ENV ====
PROJECT_ID = os.environ.get("PROJECT_ID")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US")

DATASET_RAW = "raw"

# Caminhos dentro do container (volumes montados no compose)
RAW_TELEMETRY_FILE = os.environ.get("RAW_TELEMETRY_FILE", "/opt/airflow/data/telemetria.ndjson")
RAW_TELEMETRY_CLEAN = os.environ.get("RAW_TELEMETRY_CLEAN", "/opt/airflow/data/telemetria.clean.ndjson")
RAW_MAINTENANCE_FILE = os.environ.get("RAW_MAINTENANCE_FILE", "/opt/airflow/data/manutencao.csv")
RAW_MAINTENANCE_CLEAN_JSON = os.environ.get("RAW_MAINTENANCE_CLEAN_JSON", "/opt/airflow/data/manutencao.clean.ndjson")

if not PROJECT_ID:
    raise RuntimeError("Defina a variável de ambiente PROJECT_ID (no .env do docker compose).")

client = bigquery.Client(project=PROJECT_ID, location=BQ_LOCATION)

# ==== Helpers BigQuery ====
def bq_exec(sql: str):
    client.query(sql).result()

# ==== 1) Criação de dataset/tabelas RAW (schema estável) ====
def ensure_raw_tables():
    # Dataset
    bq_exec(f"CREATE SCHEMA IF NOT EXISTS `{DATASET_RAW}`")

    # Telemetry ingest (NOT NULL nas 3 colunas-chave)
    bq_exec(
        f"""
        CREATE TABLE IF NOT EXISTS `{DATASET_RAW}.telemetry_ingest` (
          timestamp    TIMESTAMP NOT NULL,
          equipment_id STRING    NOT NULL,
          sensor_id    STRING    NOT NULL,
          value        FLOAT64,
          unit         STRING,
          ingestion_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        PARTITION BY DATE(timestamp)
        CLUSTER BY equipment_id, sensor_id
        """
    )

    # DLQ para inválidos
    bq_exec(
        f"""
        CREATE TABLE IF NOT EXISTS `{DATASET_RAW}.telemetry_dlq` (
          timestamp    TIMESTAMP,
          equipment_id STRING,
          sensor_id    STRING,
          value        FLOAT64,
          unit         STRING,
          reason       STRING,
          rejected_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        PARTITION BY DATE(rejected_at)
        """
    )

    # Manutenção (schema fixo)
    bq_exec(
        f"""
        CREATE TABLE IF NOT EXISTS `{DATASET_RAW}.maintenance_ingest` (
          maintenance_id STRING,
          equipment_id   STRING,
          start_ts       TIMESTAMP,
          end_ts         TIMESTAMP,
          type           STRING,
          notes          STRING
        )
        PARTITION BY DATE(start_ts)
        CLUSTER BY equipment_id
        """
    )

# ==== 2) Limpeza do NDJSON (telemetria) ====
def clean_ndjson(input_path: str, output_path: str):
    """
    Limpa NDJSON:
      - remove comentários ('# ...')
      - remove vírgula final
      - extrai somente o trecho {...}
      - valida com json.loads
    """
    cleaned = 0
    with open(input_path, "r", encoding="utf-8", errors="ignore") as src, open(
        output_path, "w", encoding="utf-8"
    ) as dst:
        for raw in src:
            # remove comentários e espaços
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            # remove vírgula final
            if line.endswith(","):
                line = line[:-1].rstrip()
            # extrai apenas o objeto JSON
            m = re.search(r"\{.*\}", line)
            if m:
                line = m.group(0)
            # valida JSON
            try:
                obj = json.loads(line)
            except Exception:
                # ignora linha irrecuperável
                continue
            dst.write(json.dumps(obj, ensure_ascii=False) + "\n")
            cleaned += 1
    if cleaned == 0:
        raise RuntimeError(f"Nenhuma linha válida encontrada em {input_path}")

# ==== 3) Pré-processa manutenção: CSV "problemático" -> NDJSON limpo ====
def preprocess_maintenance_to_ndjson():
    """
    Transforma o CSV de manutenção (com aspas/delimitadores irregulares, comentários, etc.)
    em NDJSON com o schema alvo, evitando erros do parser de CSV do BigQuery.
    """
    import io, csv

    # lê todo o arquivo como texto e normaliza quebras de linha
    with open(RAW_MAINTENANCE_FILE, "r", encoding="utf-8", errors="ignore") as f:
        raw_text = f.read()
    raw_text = raw_text.replace("\r\n", "\n").replace("\r", "\n")

    # remove comentários pós-linha e linhas vazias
    lines = []
    for ln in raw_text.split("\n"):
        ln = ln.split("#", 1)[0].strip()
        if ln:
            lines.append(ln)
    if not lines:
        raise RuntimeError(f"Arquivo vazio após limpeza: {RAW_MAINTENANCE_FILE}")

    # detecta header (se existir)
    header = None
    if any(h in lines[0].lower() for h in ["maintenance_id", "equipment_id", "start_ts", "end_ts", "type", "notes"]):
        header = [h.strip().strip('"').lower() for h in re.split(r"[;,]", lines[0])]
        data_lines = lines[1:]
    else:
        header = ["maintenance_id", "equipment_id", "start_ts", "end_ts", "type", "notes"]
        data_lines = lines

    wanted = ["maintenance_id", "equipment_id", "start_ts", "end_ts", "type", "notes"]

    with open(RAW_MAINTENANCE_CLEAN_JSON, "w", encoding="utf-8") as out:
        for ln in data_lines:
            # remove aspas tortas e usa ; ou , como delimitadores
            ln2 = ln.replace('"', "")
            parts = re.split(r"[;,]", ln2)
            # pad/trunca para 6 colunas
            parts += [""] * (6 - len(parts))
            parts = parts[:6]

            # se veio com header repetido, pula
            if parts[0].lower() == "maintenance_id":
                continue

            rec = dict(zip(wanted, [p.strip() or None for p in parts]))
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")

    return RAW_MAINTENANCE_CLEAN_JSON

# ==== 4) Load Telemetry (NDJSON limpo) ====
def load_telemetry_ndjson():
    # tenta limpar; se falhar, usa o arquivo original
    try:
        clean_ndjson(RAW_TELEMETRY_FILE, RAW_TELEMETRY_CLEAN)
        src_path = RAW_TELEMETRY_CLEAN
    except Exception:
        src_path = RAW_TELEMETRY_FILE

    table = f"{PROJECT_ID}.{DATASET_RAW}.telemetry_ingest"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        # REQUIRED nas 3 colunas-chave para bater com a tabela
        schema=[
            bigquery.SchemaField("timestamp", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("equipment_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("sensor_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("value", "FLOAT"),
            bigquery.SchemaField("unit", "STRING"),
        ],
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ignore_unknown_values=True,
        max_bad_records=100,
    )
    with open(src_path, "rb") as f:
        client.load_table_from_file(f, table, job_config=job_config).result()

# ==== 5) Load Maintenance (agora como NDJSON) ====
def load_maintenance_csv():
    src_json = preprocess_maintenance_to_ndjson()
    table = f"{PROJECT_ID}.{DATASET_RAW}.maintenance_ingest"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=False,
        schema=[
            bigquery.SchemaField("maintenance_id", "STRING"),
            bigquery.SchemaField("equipment_id", "STRING"),
            bigquery.SchemaField("start_ts", "TIMESTAMP"),
            bigquery.SchemaField("end_ts", "TIMESTAMP"),
            bigquery.SchemaField("type", "STRING"),
            bigquery.SchemaField("notes", "STRING"),
        ],
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ignore_unknown_values=True,
        max_bad_records=1000,
    )
    with open(src_json, "rb") as f:
        client.load_table_from_file(f, table, job_config=job_config).result()

# ==== Definição da DAG ====
with DAG(
    dag_id="raw_ingest",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["raw", "ingest", "bigquery"],
) as dag:
    t0 = PythonOperator(task_id="ensure_raw_tables", python_callable=ensure_raw_tables)
    t1 = PythonOperator(task_id="load_telemetry", python_callable=load_telemetry_ndjson)
    t2 = PythonOperator(task_id="load_maintenance", python_callable=load_maintenance_csv)

    t0 >> [t1, t2]
