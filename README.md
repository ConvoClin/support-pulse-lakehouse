# SupportPulse Lakehouse

An end-to-end, governed ingestion-to-AI pipeline built on **Databricks**, **PySpark**, **Delta Lake**, and **Unity Catalog**. It processes synthetic, non-PHI support ticket batches through a Bronze/Silver/Gold Medallion Architecture—with quarantine logging, regex PII redaction, SQL AI Functions, automated `pytest` data-quality checks, and a Streamlit **Databricks App** (`support-pulse-triage`) wired to full table-to-app lineage.

---

## Architecture

| Layer | Databricks Asset | Responsibility |
| :--- | :--- | :--- |
| **Raw Staging** | Unity Catalog Volume (`workspace.support_pulse.raw_tickets`) | Stores incoming JSONL ticket batches (`batch_001.jsonl`) containing intentional duplicates, empty bodies, malformed timestamps, and synthetic emails/phones. |
| **Bronze** | `workspace.support_pulse.bronze_tickets` | Ingests raw JSONL with audit metadata (`raw_payload`, `_source_file`, `_ingested_at`) for replayable batch ingestion. |
| **Silver** | `workspace.support_pulse.silver_tickets` & `silver_quarantine` | Parses timestamps with `try_cast`, routes invalid rows to `silver_quarantine` with an explicit `quarantine_reason`, deduplicates by `ticket_id` (latest event wins), and redacts emails/phones with regex. |
| **Gold** | `workspace.support_pulse.gold_ticket_ai` | Enriches cleaned tickets using Databricks SQL AI Functions (`ai_classify` and `ai_query`) to produce category labels and grounded draft replies citing `ticket_id`. |
| **Quality** | `tests/test_support_pulse_dq.py` (`05_dq_pytest`) | Verifies row counts, table conservation, `ticket_id` uniqueness, PII redaction across Silver/Gold, and draft-reply citation rates. |
| **App** | `support-pulse-triage` (Databricks App) | Streamlit UI querying `gold_ticket_ai` via a SQL Warehouse using scoped Unity Catalog permissions (`Can use` warehouse, `Can select` table). |

---

## Repository Structure

```text
support-pulse-lakehouse/
├── notebooks/
│   ├── 01_seed_tickets.py
│   ├── 02_bronze_ingest.py
│   ├── 03_silver_clean.py
│   ├── 04_gold_ai.py
│   └── 05_dq_pytest.py
├── support_pulse_app/
│   ├── app.py
│   ├── app.yaml
│   └── requirements.txt
├── tests/
│   └── test_support_pulse_dq.py
├── docs/
│   ├── lineage.png
│   └── job_run.png
└── README.md
```

---

## Key Engineering Highlights

* **No fake compliance claims:** Uses synthetic, non-PHI support tickets rather than claiming HIPAA compliance without validation.
* **Resilient parsing (ANSI-safe):** Uses `try_cast(updated_at AS TIMESTAMP)` so malformed timestamps become `NULL` and land in `silver_quarantine` instead of failing the Spark job.
* **Auditable quarantine & PII scrubbing:** Tracks `missing_ticket_id`, `empty_body`, and `invalid_timestamp` in `silver_quarantine`, and replaces email addresses and phone numbers with `[REDACTED_EMAIL]` and `[REDACTED_PHONE]` before AI enrichment.
* **Grounded AI outputs with checks:** Generates concise replies constrained to the input ticket and asserts non-empty replies and `ticket_id` citation rates in both the Gold notebook and `pytest`.
* **Least-privilege serving:** Exposes `gold_ticket_ai` to the Streamlit app through Databricks App resources (`Can use` SQL Warehouse, `Can select` UC table) with end-to-end Unity Catalog lineage.

---

## How to Run

### 1. Create Catalog, Schema & Volume
In the Databricks **SQL Editor**, run:

```sql
CREATE CATALOG IF NOT EXISTS workspace;
CREATE SCHEMA IF NOT EXISTS workspace.support_pulse;
CREATE VOLUME IF NOT EXISTS workspace.support_pulse.raw_tickets;
```

### 2. Run the Medallion Pipeline Notebooks
Upload the notebooks in `notebooks/` to your Databricks Workspace and run them in order:

1. `01_seed_tickets.py` — writes 200 synthetic ticket records to `/Volumes/workspace/support_pulse/raw_tickets/batch_001.jsonl`.
2. `02_bronze_ingest.py` — loads raw JSONL into `workspace.support_pulse.bronze_tickets`.
3. `03_silver_clean.py` — populates `silver_quarantine` and deduplicated, PII-redacted `silver_tickets`.
4. `04_gold_ai.py` — builds `gold_ticket_ai` via `ai_classify` and `ai_query`, then validates non-empty and cited replies.
   *(If your workspace uses a different hosted foundation-model endpoint, update the endpoint name passed to `ai_query`.)*

### 3. Run Data-Quality Tests (`pytest`)
* **Inside Databricks:** run `05_dq_pytest.py` (`%pip install -q pytest` followed by `%sh pytest -v <path>/tests/test_support_pulse_dq.py`).
* **Local / CI (Databricks Connect):**
  ```bash
  export SUPPORT_PULSE_CATALOG=workspace
  export SUPPORT_PULSE_SCHEMA=support_pulse
  pytest -v tests/test_support_pulse_dq.py
  ```

### 4. Deploy the Databricks App
1. Upload `support_pulse_app/` (`app.py`, `app.yaml`, `requirements.txt`) to your Workspace folder.
2. Go to **Compute -> Apps -> + Create app -> Create a custom app**.
3. Under **Settings -> Resources**, attach:
   * **SQL warehouse** with permission **Can use** (matching `valueFrom` in `app.yaml`, or update `DEFAULT_HTTP_PATH` in `app.py`).
   * **UC table** `workspace.support_pulse.gold_ticket_ai` with permission **Can select**.
4. Click **Deploy**, select your `support_pulse_app/` folder, and open the generated app URL once status is **Running**.

### 5. Schedule as a Job
In **Jobs & Pipelines**, chain the 5 tasks in order:

`01_seed_tickets` -> `02_bronze_ingest` -> `03_silver_clean` -> `04_gold_ai` -> `05_dq_pytest`

---

## Proof of Execution

### Unity Catalog Lineage (`gold_ticket_ai`)
Shows upstream `silver_tickets`, executing job and notebook (`04_gold_ai`), and downstream consumer (`support-pulse-triage` app):

![Unity Catalog Lineage](docs/lineage.png)

### Scheduled Job Run
Green end-to-end execution across ingestion, cleaning, AI enrichment, and `pytest` data-quality validation:

![Scheduled Job Run](docs/job_run.png)

---

## Tech Stack

* **Platform & Storage:** Databricks, Delta Lake, Unity Catalog Volumes
* **Processing & Quality:** PySpark, Spark SQL, `pytest`
* **AI & Serving:** Databricks SQL AI Functions (`ai_classify`, `ai_query`), Databricks Apps, Streamlit
