# Open-Data Incremental ELT / CDC

Independent personal portfolio project using synthetic public-library branch data.

## Industry problem

Open-data feeds change without warning: new columns appear, records are corrected or deleted, and reruns must not duplicate data. This project shows how to keep a current-state table fresh and trustworthy under schema drift.

## Architecture

```mermaid
flowchart LR
    A[Initial open-data snapshot] --> B[Extract with retry]
    C[CDC update file] --> D[Schema-drift handling]
    B --> E[(Current-state table)]
    D --> E
    E --> F[Idempotency ledger + watermark]
    E --> G[Neighbourhood access mart]
    H[Airflow-style DAG example] -. optional .-> B
    I[PySpark example] -. optional scale-out .-> G
```

## Demonstrates

- Dependency-ordered tasks with cycle detection
- Retries for transient source failures
- Incremental CDC upserts and deletes
- Added-column schema evolution
- File-hash idempotency and watermark state
- Access/freshness mart publication

## Run

```bash
python3 src/orchestrator.py
python3 -m unittest discover -s tests -v
```

Outputs: `output/open_data.sqlite` and `output/run_report.json`. Airflow and PySpark files under `examples/` are optional integration examples, not required for local tests.

Modern portfolio layer: versioned data contract, GitHub Actions CI, Dockerfile, Airflow-style DAG example, and PySpark scale-out example.
