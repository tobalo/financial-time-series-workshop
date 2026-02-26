# Lesson 1 — Real Data Pipeline

**Script:** [main.py](main.py)

**Concepts:** API integration, environment variables, data cleaning, DuckDB

## Run

```bash
uv run python lessons/01_real_data_api/main.py
```

## What You'll Learn

- API keys go in `.env`, never in source code. Use `python-dotenv` to load them.
- Real APIs return messy data. EODHD appends a `warning` key to some records —
  always sanitize API responses before loading.
- DuckDB can ingest a Pandas DataFrame directly:
  `CREATE TABLE foo AS SELECT * FROM df` — the variable name `df` is resolved
  from the Python scope. This is DuckDB's "replacement scan" feature.
- `CREATE OR REPLACE TABLE` makes the script idempotent — safe to re-run.
