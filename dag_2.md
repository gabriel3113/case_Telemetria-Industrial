# Documentação: DAG `transform_refine_views_only` (Views no BigQuery, sem DML)

## 1) Contexto e propósito

Esta DAG cria **apenas objetos lógicos (VIEWs)** no BigQuery para materializar a camada de **qualidade (trusted)** e **refino (refined)** **sem DML**, adequada ao uso no **BigQuery Sandbox**. A lógica de negócio (validações, normalização de unidades, agregações e enriquecimento com manutenção) é expressa em SQL e publicada como VIEWs.

> **Motivação:** o Sandbox não permite `INSERT/UPDATE/MERGE` (DML). Com VIEWs, todo o processamento acontece no momento da consulta, evitando a necessidade de faturamento.

---

## 2) Entradas e saídas

**Entradas (tabelas preenchidas pela DAG de ingestão `raw_ingest`):**

* `raw.telemetry_ingest` — leituras de sensores (NDJSON limpo).
* `raw.maintenance_ingest` — janelas de manutenção (CSV → NDJSON).

**Saídas (VIEWs criadas por esta DAG):**

* `raw.telemetry_dlq_view` — linhas inválidas da telemetria + motivo.
* `trusted.telemetry` — leituras válidas, com **unidades normalizadas** e campos derivados.
* `refined.telemetry_daily` — agregações diárias por equipamento/sensor (min/p50/max/avg/contagem).
* `refined.telemetry_latest_by_sensor` — último valor por par (equipamento, sensor).
* `refined.telemetry_with_maintenance` — telemetria enriquecida com flag de sobreposição de manutenção.

**Datasets garantidos:** `trusted`, `refined` (DDL `CREATE SCHEMA IF NOT EXISTS`).

---

## 3) Parâmetros e execução

* **Variáveis de ambiente**: `PROJECT_ID` (obrigatório), `BQ_LOCATION` (default `US`).
* **Tarefas da DAG**: uma única task `build_views_only` (PythonOperator) que executa os DDLs de criação/atualização de VIEWs.
* **Agendamento**: `schedule=None` (execução manual via UI/CLI).

---

## 4) Lógica detalhada por objeto

### 4.1 `raw.telemetry_dlq_view` — Diagnóstico de inválidos

Finalidade: listar **leituras rejeitadas** da telemetria e **por quê**.

**Base**: `raw.telemetry_ingest` (campos: `timestamp, equipment_id, sensor_id, value, unit`).

**Regras aplicadas (CASE/WHERE):**

* `missing_timestamp` — `timestamp IS NULL`.
* `missing_equipment_id` — `equipment_id IS NULL`.
* `missing_sensor_id` — `sensor_id IS NULL`.
* `invalid_sensor_id` — não bate regex `^(TBN|GNR)_[0-9]{3}_(TMP|VIB|PRS)$`.
* `null_value` — `value IS NULL`.
* `unknown_unit` — `unit` não mapeada no `unit_map` (Celsius/C/°C → C; Bar → bar; g → g).

> Saída: `timestamp, equipment_id, sensor_id, value, unit, reason`.

---

### 4.2 `trusted.telemetry` — Normalização e filtro de válidos

Finalidade: projetar as leituras **válidas** já com **unidades padronizadas** e campos derivados.

**Passos principais:**

1. **Whitelist de sensores** (CTE `allowed_sensors`): `TBN_001_TMP`, `GNR_005_VIB`, `TBN_001_PRS`.
2. **Mapeamento de unidades** (CTE `unit_map`): converte `unit` para `unit_out` e aplica fator/offset no `value` (`value * mult + add`).
3. **Renomeio/derivação**: `event_ts = timestamp`, `event_date = DATE(event_ts)`.
4. **Filtros de qualidade**: campos NOT NULL, regex de `sensor_id`, presença na whitelist e unidade conhecida.

> Saída: `event_ts, event_date, equipment_id, sensor_id, value, unit (normalizada)`.

---

### 4.3 `refined.telemetry_daily` — Agregações diárias

Finalidade: métricas de distribuição e tendência **por dia/equipamento/sensor**.

**Métricas calculadas:**

* `n_samples` — contagem de leituras.
* `min_value`, `max_value` — extremos.
* `p50_value` — mediana aproximada via `APPROX_QUANTILES(value, 100)[OFFSET(50)]`.
* `avg_value` — média aritmética.

> Saída: `event_date, equipment_id, sensor_id, n_samples, min_value, p50_value, max_value, avg_value`.

---

### 4.4 `refined.telemetry_latest_by_sensor` — Último valor por sensor

Finalidade: obter o **último ponto** por (equipamento, sensor).

**Técnica**: `ROW_NUMBER() OVER (PARTITION BY equipment_id, sensor_id ORDER BY event_ts DESC)` e filtra `rn=1`.

> Saída: `equipment_id, sensor_id, value, unit, event_ts` (última leitura conhecida).

---

### 4.5 `refined.telemetry_with_maintenance` — Enriquecimento com manutenção

Finalidade: marcar leituras que ocorreram **durante janelas de manutenção**.

**Join**: `trusted.telemetry` (tt) **LEFT JOIN** `raw.maintenance_ingest` (m) por `equipment_id` e janela temporal (`tt.event_ts BETWEEN m.start_ts AND COALESCE(m.end_ts, '9999-12-31')`).

> Saída: telemetria + `in_maintenance` (BOOLEAN), preservando todas as leituras.

---

## 5) Esquemas de saída (views)

* **`raw.telemetry_dlq_view`**:

  * `timestamp TIMESTAMP`, `equipment_id STRING`, `sensor_id STRING`, `value FLOAT64`, `unit STRING`, `reason STRING`
* **`trusted.telemetry`**:

  * `event_ts TIMESTAMP`, `event_date DATE`, `equipment_id STRING`, `sensor_id STRING`, `value FLOAT64`, `unit STRING`
* **`refined.telemetry_daily`**:

  * `event_date DATE`, `equipment_id STRING`, `sensor_id STRING`, `n_samples INT64`, `min_value FLOAT64`, `p50_value FLOAT64`, `max_value FLOAT64`, `avg_value FLOAT64`
* **`refined.telemetry_latest_by_sensor`**:

  * `equipment_id STRING`, `sensor_id STRING`, `value FLOAT64`, `unit STRING`, `event_ts TIMESTAMP`
* **`refined.telemetry_with_maintenance`**:

  * `event_ts TIMESTAMP`, `event_date DATE`, `equipment_id STRING`, `sensor_id STRING`, `value FLOAT64`, `unit STRING`, `in_maintenance BOOL`

---

## 6) Padrões de consulta (para dashboards)

* **Série temporal por sensor** (trusted):

```sql
SELECT event_ts, value, unit
FROM `trusted.telemetry`
WHERE equipment_id = 'TURBINE_A' AND sensor_id = 'TBN_001_TMP'
ORDER BY event_ts;
```

* **KPIs diários** (refined):

```sql
SELECT *
FROM `refined.telemetry_daily`
WHERE event_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
ORDER BY event_date, equipment_id, sensor_id;
```

* **Últimos valores para cards do dash**:

```sql
SELECT * FROM `refined.telemetry_latest_by_sensor`
WHERE equipment_id = 'TURBINE_A';
```

* **Leituras em manutenção**:

```sql
SELECT * FROM `refined.telemetry_with_maintenance`
WHERE in_maintenance = TRUE
ORDER BY event_ts DESC
LIMIT 100;
```

---

## 7) Performance, custo e governança

* **Views calculam on-demand**: o custo/tempo de consulta depende do tamanho de `raw.*`. Com billing, pode-se migrar para **Materialized Views** (refrescos automáticos) ou tabelas populadas por DML.
* **Partições/cluster** da camada `raw` favorecem *partition pruning* quando se filtra por data/sensor.
* **Qualidade**: a lista de sensores permitidos (`allowed_sensors`) e o `unit_map` atuam como **contratos leves**.
* **Auditabilidade**: `raw.telemetry_dlq_view` expõe os motivos de rejeição (transparência).

---

## 8) Operação (runbook)

* **Editar/atualizar a DAG**: salvar o arquivo em `dags/` (Airflow Dag Processor recarrega).
* **Executar**: UI → DAG `transform_refine_views_only` → task `build_views_only` → **Run**.
* **Reexecutar**: **Clear** a task e **Run** de novo.
* **Logs**: via UI ou volume `logs/`.

---

## 9) Migração quando houver billing

* Converter `trusted.telemetry` para **tabela** (LOAD → `MERGE` idempotente) e promover `refined.*` para **Materialized Views** ou tabelas agregadas.
* Popular `raw.telemetry_dlq` como tabela **material** com DML (auditoria persistente).
* Opcional: mover o refino contínuo para **Dataflow (streaming)** quando houver janelas/estado/event-time.

---

## 10) Decisões técnicas relevantes

* **Sem `SELECT AS VALUE` em `CREATE VIEW`**: o BigQuery não permite; a solução foi usar CTE + `ROW_NUMBER()` e `WHERE rn = 1` para a view `latest_by_sensor`.
* **Somente DDL** na DAG: garante compatibilidade com o Sandbox e simplifica a operação.



---

## 12) Checklist de validação rápida

* `SELECT COUNT(*) FROM raw.telemetry_ingest;`
* `SELECT * FROM raw.telemetry_dlq_view LIMIT 50;` (há motivos coerentes?)
* `SELECT DISTINCT unit FROM trusted.telemetry;` (apenas `C`, `bar`, `g`)
* `SELECT * FROM refined.telemetry_latest_by_sensor LIMIT 20;` (timestamps atuais?)
* `SELECT * FROM refined.telemetry_with_maintenance WHERE in_maintenance;` (há cruzamentos esperados?)
