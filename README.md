# Projeto: Pipeline de Telemetria Industrial (Local Airflow + BigQuery Sandbox)

## 1) Visão Geral

Este projeto implementa um pipeline de dados para **telemetria de equipamentos** e **registros de manutenção**. A solução foi construída para rodar **localmente** (Docker) com **Apache Airflow** e persistência no **BigQuery**. Devido a restrições de faturamento no GCP (cartões não aceitos), optou-se por utilizar o **BigQuery Sandbox**, que não permite operações **DML** (INSERT/MERGE). Para contornar, toda a camada de transformação/trusted/refined foi implementada com **VIEWs**.

> **Status atual:**
>
> * Ingestão **batch**: arquivos locais (NDJSON/CSV) → BigQuery `raw.*` via DAG `raw_ingest` ✅
> * Transformação/Refino: somente **VIEWs** (`trusted.*` e `refined.*`) via DAG `transform_refine_views_only` ✅
> * Ingestão **streaming** (prototipada): Webhook (FastAPI) → Pub/Sub ✅ (Cloud Run não implantado por falta de billing)

---

## 2) Objetivos do Projeto

* **Centralizar telemetria e manutenção** em uma arquitetura com camadas (raw → trusted → refined).
* **Tratar qualidade**: normalização de unidades, validação de IDs de sensor, rotas de DLQ para dados inválidos.
* **Permitir análises** rápidas (métricas diárias, último valor por sensor, cruzamento com manutenção).
* **Separar responsabilidades**: ingestão (LOAD jobs), transformação (VIEWs no Sandbox), orquestração (Airflow).

**KPIs de referência:**

* % de mensagens válidas vs. inválidas (DLQ)
* Latência do batch (arquivo → raw)
* Cobertura de sensores por equipamento (refined)

---

## 3) Arquitetura
   - caso o billing estivesse em funcionamento

![alt text](image.png)

   - como foi feito
![alt text](image-1.png)

**Observações:**

* **Sandbox**: sem DML; por isso `trusted`/`refined` são **VIEWs**.
* Streaming **Webhook → Pub/Sub** implementado, porém **Cloud Run** (subscriber) não foi implantado por ausência de billing.

---

## 4) Componentes

### 4.1 Airflow (Docker Compose, CeleryExecutor)

* Serviços: `airflow-apiserver`, `airflow-scheduler`, `airflow-worker`, `redis`, `postgres`.
* Pastas montadas: `dags/`, `data/`, `keys/`, `logs/`, `plugins/`.
* Credenciais: `keys/sa.json` (Service Account com permissão de BigQuery). `.env` define `PROJECT_ID`, `BQ_LOCATION`, `GOOGLE_APPLICATION_CREDENTIALS`.

### 4.2 BigQuery — Datasets e Objetos

* **raw**

  * `raw.telemetry_ingest` (tabela particionada por `DATE(timestamp)`) ✅
  * `raw.maintenance_ingest` (tabela particionada por `DATE(start_ts)`) ✅
  * `raw.telemetry_dlq_view` (VIEW com as linhas inválidas detectadas a partir de `raw.telemetry_ingest`) ✅
* **trusted**

  * `trusted.telemetry` (VIEW de dados válidos + normalização de unidades) ✅
* **refined**

  * `refined.telemetry_daily` (VIEW de agregações por dia/equipamento/sensor) ✅
  * `refined.telemetry_latest_by_sensor` (VIEW com último valor por sensor) ✅
  * `refined.telemetry_with_maintenance` (VIEW com flag de sobreposição de manutenção) ✅

### 4.3 Webhook (Streaming prototipado)

* **Tecnologia**: FastAPI + Uvicorn (Poetry) para endpoint `/ingest`.
* **Função**: receber JSON, validar, publicar no **Pub/Sub** (ordering opcional por `equipment_id`).
* **Problemas resolvidos**:

  * `422` por campo `timestamp` ausente → corrigido schema do payload.
  * `datetime is not JSON serializable` → serialização via `isoformat()`/string.
  * `ordering key` exigida → habilitou-se ordering no tópico **ou** não enviar ordering key.
  * Autenticação GCP → uso de **Service Account JSON** via env `GOOGLE_APPLICATION_CREDENTIALS`.
* **Limitação**: Sem billing, **Cloud Run** não foi implantado; o subscriber Pub/Sub→BQ ficou como backlog do roadmap.

---

## 5) Fluxo Detalhado

### 5.1 Ingestão Batch (DAG `raw_ingest`)

1. **ensure\_raw\_tables**: cria schemas/tabelas em `raw.*` (DDL apenas).
2. **load\_telemetry**:

   * *Pré-processa* NDJSON (remove comentários `#...`, vírgulas finais, valida JSON).
   * Carrega com `LoadJobConfig` (NEWLINE\_DELIMITED\_JSON) para `raw.telemetry_ingest` (schema fixo; chaves REQUIRED: `timestamp`, `equipment_id`, `sensor_id`).
3. **load\_maintenance**:

   * *Pré-processa* CSV problemático → **NDJSON** limpo (evita erros de aspas/delimitadores).
   * Carrega como NEWLINE\_DELIMITED\_JSON para `raw.maintenance_ingest` (schema fixo).

### 5.2 Transformação/Refino (DAG `transform_refine_views_only`)

* Cria/atualiza **VIEWs**:

  * `raw.telemetry_dlq_view`: regras de invalidação (timestamp/sensor\_id/unit/NULL etc.).
  * `trusted.telemetry`: filtra válidos, converte unidades (`Celsius`→`C`, `Bar`→`bar`, `g`→`g`).
  * `refined.telemetry_daily`: métricas (count/min/p50/max/avg) por dia/equipamento/sensor.
  * `refined.telemetry_latest_by_sensor`: `ROW_NUMBER()` para último valor.
  * `refined.telemetry_with_maintenance`: *left join* com janelas de manutenção.

---

## 6) Contratos de Dados

### Telemetria (NDJSON)

```json
{
  "timestamp": "2024-05-25T10:30:00Z",   // ISO8601
  "equipment_id": "TURBINE_A",
  "sensor_id": "TBN_001_TMP",           // regex: ^(TBN|GNR)_[0-9]{3}_(TMP|VIB|PRS)$
  "value": 150.5,                         // FLOAT64 (nullable)
  "unit": "Celsius"                      // mapeado p/ C|bar|g
}
```

**Regras de qualidade (VIEW `raw.telemetry_dlq_view`)**:

* `timestamp/equipment_id/sensor_id` ausentes → inválido
* `sensor_id` fora do padrão → inválido
* `unit` desconhecida → inválido
* `value` nulo → inválido (para trusted)

### Manutenção (CSV → NDJSON)

Header esperado (ou inferido): `maintenance_id,equipment_id,start_ts,end_ts,type,notes`.

* Linhas curtas (sem `notes`) recebem `notes = NULL`.
* Datas ISO8601.

---

## 7) Operação

### Subir stack (Windows/PowerShell)

```powershell
docker compose down -v
docker volume create postgres-db-volume
docker compose up airflow-init
docker compose up -d
```

Acesse UI: `http://localhost:8080` (login: `admin`/`admin`).

### Execução

* **Batch**:

  1. Dispare `raw_ingest` (carrega arquivos de `data/`).
  2. Dispare `transform_refine_views_only` (cria/atualiza VIEWs).
* **Reprocessar**: **Clear** na task (ou DAG inteira) e **Run/Trigger** novamente.

### Parâmetros de ambiente

* `PROJECT_ID`, `BQ_LOCATION`, `GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/keys/sa.json`
* (Opcional) `RAW_TELEMETRY_FILE`, `RAW_MAINTENANCE_FILE` para apontar nomes personalizados em `data/`.

---

## 8) Limitações do Sandbox & Implicações

* **Sem DML**: Não é possível `INSERT`, `UPDATE`, `MERGE`. → uso de **VIEWs** para trusted/refined.
* **Expiração**: Objetos criados no Sandbox expiram (\~60 dias). Recriar as VIEWs não perde dados porque elas leem de `raw.*`.
* **Custos**: Consultas a VIEWs custam leitura dos dados subjacentes (no Sandbox não há cobrança, mas há limites de uso).

**Quando habilitar billing:**

* Migrar VIEWs para **tabelas materializadas** ou ETLs com **DML** (e.g., `MERGE` idempotente em `trusted.telemetry`).
* Implantar **Cloud Run** como subscriber de Pub/Sub (streaming contínuo).

---

## 9) Histórico de Problemas & Soluções

* **GCP Billing não aceito** → Optou-se por **rodar local** com Airflow e usar BigQuery **Sandbox**.
* **422 no Webhook** (campo `timestamp` faltando) → Corrigido schema do payload.
* **`datetime is not JSON serializable`** → Serialização `isoformat()`/string.
* **Pub/Sub `ordering key`** → Habilitar ordering no tópico **ou** remover a ordering key.
* **ADC `DefaultCredentialsError`** → Usar **Service Account JSON** e setar `GOOGLE_APPLICATION_CREDENTIALS`.
* **Schema mismatch (REQUIRED vs NULLABLE)** → Alinhar schema do `LoadJobConfig` com a tabela (`REQUIRED` nas chaves).
* **CSV com aspas/delimitadores** → Converter CSV → **NDJSON** antes do LOAD (evita erros do parser CSV do BQ).
* **`SELECT AS VALUE` em VIEW** → Não suportado no `CREATE VIEW`; usar CTE + `ROW_NUMBER()`.

---

## 10) Roadmap Próximo

1. **Habilitar billing** e trocar VIEWs por tabelas/ETLs com DML (`MERGE` + partições/cluster por `equipment_id,sensor_id`).
2. Implantar **Cloud Run** (ou Cloud Functions gen2) como **subscriber** de Pub/Sub para ingestão contínua → BigQuery (Storage Write API).
3. **DLQ real**: Pub/Sub DLQ + tabela `raw.telemetry_dlq` populada por ETL (DML) com registro de `reason`.
4. **Observabilidade**: métricas/alertas (Falhas na DAG, % inválidos, lag de ingestão).
5. **Qualidade ampliada**: schema registry, contratos por sensor, thresholds por unidade.
6. **CICD**: testes unitários das DAGs; lint; deploy automatizado em ambiente gerenciado.

---

## 11) Exemplos de Consulta

* Últimos valores por sensor:

```sql
SELECT * FROM `refined.telemetry_latest_by_sensor`;
```

* Agregados diários de vibração por equipamento:

```sql
SELECT *
FROM `refined.telemetry_daily`
WHERE sensor_id LIKE '%_VIB';
```

* Leituras durante janelas de manutenção:

```sql
SELECT *
FROM `refined.telemetry_with_maintenance`
WHERE in_maintenance = TRUE;
```

---

## 12) Segurança & IAM

* Service Account usada no Airflow com **BigQuery Data Editor** (projeto/dataset).
* Chave guardada em volume `keys/sa.json` (não versionar em git).
* Variáveis de ambiente no `.env` do Docker Compose.

---

## 13) Como Demonstrar (Apresentação)

* Slide 1: **Problema & Objetivos**.
* Slide 2: **Arquitetura** (diagrama acima).
* Slide 3: **Camadas de dados** (`raw`/`trusted`/`refined`) e DLQ.
* Slide 4: **Desafios & Soluções** (billing/Sandbox, CSV→NDJSON, VIEWs).
* Slide 5: **Demo** (Airflow UI: execução das DAGs; BQ: consultas nas VIEWs).
* Slide 6: **Roadmap** (ativar billing, streaming completo, DML/MERGE, observabilidade).

---

### Anexos Úteis

* **DAGs principais**: `raw_ingest`, `transform_refine_views_only`.
* **Env vars**: `PROJECT_ID`, `BQ_LOCATION`, `GOOGLE_APPLICATION_CREDENTIALS`.
* **Pastas**: `data/` (telemetria/manutenção), `keys/` (SA), `dags/` (código), `logs/`.

> Qualquer ajuste (logo do cliente, KPIs específicos, métricas adicionais) posso incluir aqui rapidamente.
#   c a s e _ T e l e m e t r i a - I n d u s t r i a l  
 