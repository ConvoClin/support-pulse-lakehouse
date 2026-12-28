# support-pulse-lakehouse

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
