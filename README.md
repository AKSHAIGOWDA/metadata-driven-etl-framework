# Metadata-Driven ETL Framework

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![SQL](https://img.shields.io/badge/SQL-4479A1?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=flat-square&logo=googlebigquery&logoColor=white)](https://cloud.google.com/bigquery)
[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)

A configuration-driven ETL framework that dynamically ingests, validates, and loads tables into a target warehouse using JSON metadata definitions, topological dependency resolution, retry policies, incremental watermarks, and structured audit logging.

---

## Problem Statement

Writing bespoke pipeline code for every new source table creates maintenance overhead, inconsistent error handling, and duplicated validation logic. This framework separates **pipeline orchestration** from **table metadata**, allowing engineers to onboard new tables by adding a declarative JSON configuration entry.

---

## Architecture

```text
configs/pipelines.json
        │
        ▼  [Topological Dependency Resolver]
Execution Order: dim_customers ──► fact_orders
        │
        ▼  [Per-Table Engine with Retry & Watermark]
Extract CSV ──► Validate Rules ──► Upsert Target Table ──► Write etl_audit_log
```

---

## Folder Structure

```text
metadata-driven-etl-framework/
├── configs/
│   └── pipelines.json           # Declarative table metadata & validation rules
├── dags/
│   └── dynamic_metadata_dag.py  # Airflow dynamic task generator
├── data/
│   ├── customers.csv            # Synthetic customer records
│   └── orders.csv               # Synthetic order records
├── src/
│   └── etl_framework/
│       ├── __init__.py
│       ├── config_loader.py     # Metadata schema & topological sort
│       ├── engine.py            # Dynamic ingestion, validation, retries & audit log
│       └── cli.py               # CLI runner
├── tests/
│   └── test_framework.py        # Dependency, incremental & validation tests
├── requirements.txt
└── README.md
```

---

## Quick Start & Testing

```bash
git clone https://github.com/AKSHAIGOWDA/metadata-driven-etl-framework.git
cd metadata-driven-etl-framework

python -m src.etl_framework.cli --config configs/pipelines.json --db metadata_etl.db
python -m unittest discover -s tests -v
```

---

## Limitations & Future Improvements

- Local execution targets SQLite; extend `engine.py` with a BigQuery `LoadJobConfig` writer for cloud execution.
- Add YAML schema validation via Pydantic and Slack/email alerting hooks on audit failure.
