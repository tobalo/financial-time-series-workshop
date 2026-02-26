# Financial Time Series Workshop

Build financial data pipelines with Python, DuckDB, PyArrow, and Polars.

## Prerequisites

- Python 3.11+, [uv](https://docs.astral.sh/uv/)
- EODHD API key (free tier) for lesson 01 only

## Setup

```bash
uv sync
cp .env.example .env   # add your EODHD key
```

## Lessons

### [01 — Real Data API](lessons/01_real_data_api/)

Fetch real PLTR stock data from EODHD and store it in DuckDB.
**Teaches:** API integration, env vars, Pandas to DuckDB ingestion.

```bash
uv run python lessons/01_real_data_api/main.py
```

### [02 — Synthetic Sequential](lessons/02_synthetic_sequential/)

Generate 390 years of synthetic tulip mania data, sequentially.
Two variants: Pandas and Polars.
**Teaches:** Geometric Brownian Motion, OHLCV generation, batch latency (p50/p99), Polars vs Pandas.

```bash
uv run python lessons/02_synthetic_sequential/pandas_version.py
uv run python lessons/02_synthetic_sequential/polars_version.py
```

### [03 — Parallel Concurrency](lessons/03_synthetic_concurrent/)

Parallel data generation with `ProcessPoolExecutor`.
Two variants: PyArrow Tables and Polars DataFrames.
**Teaches:** Multiprocessing vs threading, true parallelism, zero-copy ingestion.

```bash
uv run python lessons/03_synthetic_concurrent/pyarrow_version.py
uv run python lessons/03_synthetic_concurrent/polars_version.py
```

## Key Concepts

### Threading vs Multiprocessing

Python's GIL means threads share one CPU core for Python bytecode.
`ProcessPoolExecutor` spawns separate processes — true parallelism for CPU-bound work.

```text
Threading:       [GIL] → threads take turns on 1 core
Multiprocessing: [Process 1] [Process 2] [Process 3] → separate cores
```

### Pandas vs Polars vs PyArrow for DuckDB

```text
Pandas DataFrame → DuckDB copies data (converts to Arrow internally)
Polars DataFrame → DuckDB reads zero-copy (Arrow-backed natively)
PyArrow Table    → DuckDB reads zero-copy (Arrow is its internal format)
```

### The Optimization Ladder

```text
Lesson | DataFrame | Concurrency      | DuckDB Ingestion
-------|-----------|------------------|------------------
02     | Pandas    | Sequential       | Copy (Pandas → Arrow)
02     | Polars    | Sequential       | Zero-copy (Arrow-native)
03     | PyArrow   | Multiprocessing  | Zero-copy (Arrow-native)
03     | Polars    | Multiprocessing  | Zero-copy (Arrow-native)
```

**Lesson: Measure before you optimize. Know where your bottleneck is.**

Each lesson has its own README with the full breakdown — see the [lessons/](lessons/) directory.
