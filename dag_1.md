# Documentação: DAG `raw_ingest` (Apache Airflow → BigQuery)

## 1. Propósito e contexto

A DAG `raw_ingest` implementa a **ingestão batch** de dois conjuntos de dados para o BigQuery:

* **Telemetria** (formato NDJSON com possíveis irregularidades)
* **Manutenção** (CSV potencialmente problemático de aspas/delimitadores)

Como o ambiente atual utiliza **BigQuery Sandbox** (sem DML), a ingestão é feita via **LOAD jobs** diretamente para as tabelas `raw.*`. A validação/refino é tratada em uma DAG separada à base de **VIEWs** (sem DML).

---

## 2. Entradas e saídas

**Entradas (arquivos locais, montados no container):**

* Telemetria (NDJSON), padrão: `/opt/airflow/data/telemetria.ndjson`
* Manutenção (CSV), padrão: `/opt/airflow/data/manutencao.csv`

**Saídas (BigQuery / dataset `raw`):**

* `raw.telemetry_ingest` (tabela particionada por `DATE(timestamp)`, cluster: `equipment_id`, `sensor_id`)
* `raw.maintenance_ingest` (tabela particionada por `DATE(start_ts)`, cluster: `equipment_id`)
* `raw.telemetry_dlq` (tabela de rejeitos / criada aqui para uso posterior)

> Observação: a DAG **não** popula a `raw.telemetry_dlq` — ela apenas cria a tabela. O preenchimento/visualização de inválidos é feito via **VIEW** na DAG de transformação.

---

## 3. Variáveis de ambiente

| Variável                     | Descrição                                   | Padrão                                      |
| ---------------------------- | ------------------------------------------- | ------------------------------------------- |
| `PROJECT_ID`                 | Projeto GCP alvo (obrigatória)              | —                                           |
| `BQ_LOCATION`                | Região do BigQuery                          | `US`                                        |
| `RAW_TELEMETRY_FILE`         | Caminho do arquivo de telemetria de entrada | `/opt/airflow/data/telemetria.ndjson`       |
| `RAW_TELEMETRY_CLEAN`        | Caminho de saída do NDJSON limpo            | `/opt/airflow/data/telemetria.clean.ndjson` |
| `RAW_MAINTENANCE_FILE`       | Caminho do CSV de manutenção de entrada     | `/opt/airflow/data/manutencao.csv`          |
| `RAW_MAINTENANCE_CLEAN_JSON` | Saída do CSV pré-processado em NDJSON       | `/opt/airflow/data/manutencao.clean.ndjson` |

---

## 4. Tarefas da DAG

### 4.1 `ensure_raw_tables`

Cria o **dataset** `raw` (se não existir) e as tabelas:

* `raw.telemetry_ingest` com schema fixo (campos **REQUIRED**: `timestamp`, `equipment_id`, `sensor_id`) e particionamento/clusterização.
* `raw.telemetry_dlq` (armazenar inválidos; usada em steps posteriores de transformação)
* `raw.maintenance_ingest` com schema fixo e particionamento/clusterização.

### 4.2 `load_telemetry`

1. **Limpeza NDJSON** (`clean_ndjson`):

   * Remove comentários em linha (`# ...`).
   * Remove vírgula final (`...},`).
   * Extrai apenas o trecho `{ ... }` via regex (caso haja ruído).
   * Valida com `json.loads`; descarta linhas irrecuperáveis.
   * Gera um arquivo limpo (`telemetria.clean.ndjson`).
2. **LOAD para BigQuery** (formato `NEWLINE_DELIMITED_JSON`), com schema:

   * `timestamp TIMESTAMP REQUIRED`
   * `equipment_id STRING REQUIRED`
   * `sensor_id STRING REQUIRED`
   * `value FLOAT` (NULLABLE)
   * `unit STRING` (NULLABLE)
   * Opções: `WRITE_APPEND`, `ignore_unknown_values=True`, `max_bad_records=100`.

> **Por que REQUIRED?** Para manter compatibilidade de modo com a tabela criada (evita erro “field changed from REQUIRED to NULLABLE”).

### 4.3 `load_maintenance`

1. **Pré-processamento CSV → NDJSON** (`preprocess_maintenance_to_ndjson`):

   * Normaliza quebras de linha; remove comentários e linhas vazias.
   * Detecta header; se ausente, assume: `maintenance_id,equipment_id,start_ts,end_ts,type,notes`.
   * Remove aspas problemáticas; aceita `,` ou `;` como delimitadores.
   * Garante 6 colunas (pad/trunca); `notes` ausente vira `NULL`.
   * Emite NDJSON (`manutencao.clean.ndjson`).
2. **LOAD para BigQuery** (formato `NEWLINE_DELIMITED_JSON`), com schema:

   * `maintenance_id STRING`
   * `equipment_id STRING`
   * `start_ts TIMESTAMP`
   * `end_ts TIMESTAMP`
   * `type STRING`
   * `notes STRING`
   * Opções: `WRITE_APPEND`, `ignore_unknown_values=True`, `max_bad_records=1000`.

> **Motivação**: evitar bugs do parser CSV do BigQuery com aspas/delimitadores inconsistentes.

---

## 5. Fluxo de execução

```
┌──────────────────────┐     ┌───────────────────────────┐
│  telemetria.ndjson   │ ──▶ │ clean_ndjson              │
└──────────────────────┘     └──────────────┬────────────┘
                                            │ NDJSON limpo
                                            ▼
                                        BigQuery LOAD
                                            ▼
                                   raw.telemetry_ingest

┌──────────────────────┐     ┌───────────────────────────┐
│  manutencao.csv      │ ──▶ │ preprocess CSV → NDJSON   │
└──────────────────────┘     └──────────────┬────────────┘
                                            │ NDJSON limpo
                                            ▼
                                        BigQuery LOAD
                                            ▼
                                   raw.maintenance_ingest

(ensure_raw_tables roda antes para garantir dataset e tabelas)
```

---

## 6. Considerações de qualidade & idempotência

* **Qualidade**: linhas irrecuperáveis de telemetria são descartadas na limpeza (antes do LOAD). O diagnóstico de inválidos (padrão de `sensor_id`, unidades desconhecidas, etc.) é feito na DAG de transformação (VIEW `raw.telemetry_dlq_view`).
* **Idempotência**: esta DAG usa `WRITE_APPEND`; reexecutar com o mesmo arquivo **duplica** registros. Para ambientes com billing, recomenda-se evoluir para `MERGE` (trusted) ou deduplicação por chave (`timestamp,equipment_id,sensor_id`).
* **Particionamento/cluster**: melhora custo/latência de consultas.

---

## 7. Erros comuns tratados

* **Mismatch REQUIRED/NULLABLE**: schema do LOAD alinha com a criação da tabela (campos-chave `REQUIRED`).
* **CSV com aspas/delimitadores**: conversão para NDJSON no pré-processamento.
* **Linhas com comentários/“lixo”**: limpeza por regex e `json.loads` no NDJSON de telemetria.

---

## 8. Operação (Runbook)

* **Atualizar código**: salvar o `.py` em `dags/` (o Dag Processor recarrega).
* **Reexecutar task**: UI → DAG `raw_ingest` → `Graph` → clique na task → **Clear** → **Run**.
* **CLI (opcional)**:

  ```bash
  airflow tasks clear raw_ingest -t load_maintenance -s 2000-01-01 -e 2100-01-01 --yes
  airflow dags trigger raw_ingest
  ```
* **Logs**: `/opt/airflow/logs/dag_id=raw_ingest/...` (via UI ou volume `logs/`).

---

## 9. Segurança e credenciais

* `GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/keys/sa.json` (Service Account com papéis de BigQuery adequados).
* Nunca versionar a chave; montar via volume `keys/` no Docker.

---

## 10. Validação rápida (queries)

* Contar ingestões de telemetria por dia:

  ```sql
  SELECT DATE(timestamp) d, COUNT(*) n
  FROM `raw.telemetry_ingest`
  GROUP BY d
  ORDER BY d;
  ```
* Conferir manutenções sem `notes` (parser preencheu NULL):

  ```sql
  SELECT * FROM `raw.maintenance_ingest` WHERE notes IS NULL LIMIT 50;
  ```
* Conferir duplicidade potencial (mesma chave natural):

  ```sql
  SELECT timestamp,equipment_id,sensor_id, COUNT(*) c
  FROM `raw.telemetry_ingest`
  GROUP BY 1,2,3
  HAVING COUNT(*)>1
  ORDER BY c DESC
  ```

---

## 11. Extensões futuras

* Deduplicação/UPSERT com `MERGE` (quando billing estiver ativo).
* DLQ material (popular `raw.telemetry_dlq` com DML) + motivos detalhados.
* Sanitização avançada: thresholds por sensor, normalização de timezone, schema registry.
* Integração com **Cloud Storage** (gs\://) como origem e **Storage Write API** para streaming.
