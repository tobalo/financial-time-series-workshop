# Lesson 3 — Parallel Data Generation (Concurrency)

**Scripts:** [pyarrow_version.py](pyarrow_version.py) | [polars_version.py](polars_version.py)

**Concepts:** Multiprocessing, true parallelism, process pools, zero-copy ingestion

## Run

```bash
uv run python lessons/03_synthetic_concurrent/pyarrow_version.py
uv run python lessons/03_synthetic_concurrent/polars_version.py
```

## Threading vs Multiprocessing

This is the most important distinction in Python concurrency:

```text
Threading (ThreadPoolExecutor):
  - Threads share ONE Python process and ONE GIL
  - Only one thread executes Python bytecode at a time
  - Good for I/O-bound work (waiting on network, disk)
  - Bad for CPU-bound work (NumPy generation, data processing)

Multiprocessing (ProcessPoolExecutor):
  - Each worker is a separate Python PROCESS with its own GIL
  - True simultaneous execution across CPU cores
  - Good for CPU-bound work
  - Tradeoff: data must be serialized between processes (IPC overhead)
```

## Why We Switched from Threading

The original threading version used `ThreadPoolExecutor` + a writer thread +
`queue.Queue` + a poison pill shutdown pattern. That's a lot of machinery,
and because the work is CPU-bound (NumPy array generation), threads couldn't
actually run in parallel — the GIL forced them to take turns.

The multiprocessing version is both **simpler** and **faster**:

```python
# Threading version (complex):
#   ThreadPool → Queue → Writer Thread → DuckDB
#   Needs: queue, threading, poison pill, separate DB connection

# Multiprocessing version (simple):
#   ProcessPool → results → main process inserts into DuckDB
#   Just: ProcessPoolExecutor + as_completed
```

## Breaking the Sequential Dependency

Lesson 2 generates prices sequentially — each year's starting price depends on
the previous year's ending price. Lesson 3 pre-generates the entire price path
up front as one vectorized NumPy operation:

```python
vols = np.where(dates.year <= 1640, 0.05, 0.02)
returns = np.random.normal(0, vols, n_days)
price_path = 1000.0 * np.exp(np.cumsum(returns))
```

This makes all yearly chunks independent and parallelizable.

## PyArrow vs Polars: Same Zero-Copy, Different API

Both scripts are structurally identical. The only difference is the data container:

```python
# PyArrow (pyarrow_version.py): clean, minimal
arrow_table = pa.table({'date': dates_chunk.date, 'open': open_prices, ...})

# Polars (polars_version.py): same zero-copy path, richer DataFrame API
polars_df = pl.DataFrame({
    'date': dates_chunk.to_numpy().astype('datetime64[ms]'), ...
}).with_columns(pl.col('date').cast(pl.Date))
```

Both are Arrow-backed, both get zero-copy DuckDB ingestion. PyArrow is simpler
for this use case; Polars gives you a richer API if you need to transform data
before inserting.

## The Tradeoff: Scale Matters

At 100K rows (390 batches of ~260 rows), process startup and IPC overhead
are significant relative to the actual work. You may see the parallel version
run slower than sequential for small data.

**When does parallelism win?**

- Larger batches (10K+ rows per chunk) amortize process overhead
- More CPU-intensive generation (complex models, more columns)
- I/O-bound workloads (network calls, disk reads)

**The lesson:** Optimization is not about using more tools — it's about knowing
which tool matches your bottleneck. Zero-copy ingestion is always a win.
Multiprocessing is a win when work per process >> IPC overhead.

## The Full Optimization Ladder

```text
Script              | DataFrame | Concurrency      | DuckDB Ingestion
--------------------|-----------|------------------|------------------
02 pandas_version   | Pandas    | Sequential       | Copy (Pandas → Arrow)
02 polars_version   | Polars    | Sequential       | Zero-copy (Arrow-native)
03 pyarrow_version  | PyArrow   | Multiprocessing  | Zero-copy (Arrow-native)
03 polars_version   | Polars    | Multiprocessing  | Zero-copy (Arrow-native)
```

Each step isolates one variable: swapping Pandas for Polars shows the
data structure win; adding multiprocessing shows the parallelism win.
Run all four and compare the numbers.
