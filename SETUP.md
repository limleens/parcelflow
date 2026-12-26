# Run ParcelFlow

## Run on Windows
Use Python 3.12 and Docker Desktop in Linux container mode. In PowerShell run `./demo.ps1` in this folder. The script installs dependencies in a project virtual environment, starts an isolated local Postgres on port 55432, runs tests, generates events.jsonl, loads it twice, runs dbt and opens the report. It overwrites the generated file and report. Use `docker compose stop` when finished. Demo credentials are local only.

## Run with an existing empty development PostgreSQL database
Set PGHOST, PGPORT, PGUSER, PGPASSWORD and PGDATABASE for a dedicated database you control. The user needs schema creation privileges. Use the project root and Python 3.12 in an activated virtual environment.

    python -m pip install -r requirements.txt
    python -m pytest -q
    python pipeline.py generate
    python pipeline.py load
    python pipeline.py load
    dbt build --profiles-dir .
    python report.py

## Architecture

```mermaid
flowchart TD
  A[JSONL] --> B[Batch loader]
  A --> C[Kafka]
  C --> D[Consumer]
  B & D --> E[Validation and COPY]
  E --> F[(Events)]
  E --> G[(Quarantine)]
  F --> H[Live order view]
  H --> I[dbt order fact and city dimension]
  I --> J[Daily city mart]
  J --> K[HTML report]
  A --> L[Spark audit to Parquet]
```

Each order has at most one order, payment and delivery event. The event ID combines the order ID and event kind. Delivery before payment in arrival order is fine. Event timestamps determine lifecycle checks. Missing parents remain in raw storage until their order arrives. A correction needs a new event model. The first valid payload wins and conflicting replays are quarantined. Invalid records retain a digest, so preserve the input for investigation.

A transaction stages each chunk, writes rejects and inserts unseen event IDs. The advisory lock serialises writers to make conflict checks deterministic at this scale. The live view is current after commit. The dbt tables reflect the last successful build. Run dbt on a stable batch or introduce a common cutoff for concurrent refreshes.

## Stream demo
From the shell used to run demo.ps1, start the optional local single broker. Wait for it to finish starting.

    docker compose --profile stream up -d kafka
    .\.venv\Scripts\python.exe stream.py publish
    .\.venv\Scripts\python.exe stream.py consume --limit 28644 --group demo-1

Use a new group for replay, or omit the limit to follow incoming events. On a database already loaded by the demo, expect zero new events. The consumer commits offsets after transaction success. If interrupted between commits, a restarted worker can see duplicates, which the database handles. Run smoke_stream.py against a separate empty database for a librdkafka mock broker exercise.

## Optional processing
- For the independent Spark audit, install Java 17 or 21 and pyspark==4.0.1 in Linux or WSL. Run `spark-submit --master "local[2]" spark_check.py events.jsonl audit.parquet`. It replaces that output directory. This check assumes generated fixtures, with identical repeated payloads.
- For Airflow 3, place dags/parcel_daily.py in a configured DAG folder. Set PARCEL_HOME to the absolute project directory and export the PG variables on the task host. Provide the project commands on PATH and stage events.jsonl before execution. Each daily run ingests the file then triggers dbt and Spark. A repeated fixture is a replay.

## Measured run
Local Python 3.12, PostgreSQL 16.2, 10,000 synthetic orders. First load processed 28,644 rows in 0.802 s including validation and chunk commits, excluding data generation and schema setup. There were 27,643 unique events, 1,000 repeats and one invalid row. Second load added zero. Four pytest cases passed including rollback and late events. Three dbt models and two assertions passed. Spark independently counted 9,500 payments totalling IDR 4,363,900,000. Mock Kafka delivered 287 messages, inserted 276 events, then inserted zero on replay. No live Kafka or Airflow run was verified.

The city revenue query returned identical results on the live view and the mart. Median time over 40 alternating warm reads per query was 15.000 ms versus 0.412 ms. This excludes refresh cost, and local times vary. See report.py for the timing method.
