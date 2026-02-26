# Lesson 2 — Synthetic Data Generation (Sequential)

**Scripts:** [pandas_version.py](pandas_version.py) | [polars_version.py](polars_version.py)

**Concepts:** Geometric Brownian Motion, OHLCV structure, batch processing, latency, Polars vs Pandas

## Run

```bash
uv run python lessons/02_synthetic_sequential/pandas_version.py
uv run python lessons/02_synthetic_sequential/polars_version.py
```

## Geometric Brownian Motion (GBM)

The standard model for simulating asset prices:

```text
returns = normal(0, volatility, n_days)
prices  = start_price * exp(cumsum(returns))
```

Each day's return is drawn from a normal distribution. The cumulative sum
inside `exp()` gives us a multiplicative random walk — prices can't go negative.

## OHLCV Invariant

Every candle must satisfy: `low <= min(open, close)` and `high >= max(open, close)`.
The script generates noisy open/close around the base price, then clamps high/low.

## Batch Processing

Processing year-by-year simulates real ETL batch patterns. Each year is
~252 business days of data.

## Why p50/p99, Not Averages

Averages hide tail latency. A single slow batch at p99 can dominate total runtime.
p50 tells you the typical case; p99 tells you the worst realistic case.

## Pandas vs Polars

Polars is built on Apache Arrow from the ground up:

| | Pandas | Polars |
|---|---|---|
| Internal format | NumPy arrays (own memory layout) | Apache Arrow columns |
| DuckDB ingestion | Copy (Pandas → Arrow conversion) | Zero-copy (already Arrow) |
| High/low cleanup | `df[['open','high']].max(axis=1)` | `np.maximum.reduce()` before construction |
| Get last value | `df['close'].iloc[-1]` | `df['close'].item(-1)` |

The generate function is nearly identical — NumPy does all the math. The only
difference is the final step:

```python
# Pandas: copies NumPy arrays into Pandas-managed memory
df = pd.DataFrame({'date': dates.date, 'open': open_prices, ...})

# Polars: wraps NumPy arrays as Arrow columns — no copy
df = pl.DataFrame({'date': dates.date, 'open': open_prices, ...})
```

DuckDB's `SELECT * FROM df_chunk` works identically for both — but the Polars
path skips the internal Arrow conversion, making insertion faster.
