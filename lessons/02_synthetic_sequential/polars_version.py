import time
import duckdb
import pandas as pd
import numpy as np
import polars as pl

def generate_financial_data(start_date, end_date, start_price, volatility):
    """
    Generates a single chunk of synthetic financial data using Geometric Brownian Motion.
    Returns a Polars DataFrame (Arrow-backed) instead of Pandas.
    """
    # pd.bdate_range for business day calendar — Polars doesn't have an equivalent
    dates = pd.bdate_range(start=start_date, end=end_date)
    n_days = len(dates)
    if n_days == 0:
        return pl.DataFrame()

    returns = np.random.normal(0, volatility, n_days)
    price_path = start_price * np.exp(np.cumsum(returns))

    open_prices = price_path * np.random.normal(1, 0.005, n_days)
    close_prices = price_path * np.random.normal(1, 0.005, n_days)

    high_prices = np.maximum(open_prices, close_prices) * np.random.normal(1.01, 0.002, n_days)
    low_prices = np.minimum(open_prices, close_prices) * np.random.normal(0.99, 0.002, n_days)

    # Clamp with pure NumPy before construction (no post-hoc Pandas .max(axis=1))
    high_prices = np.maximum.reduce([open_prices, close_prices, high_prices, low_prices])
    low_prices = np.minimum.reduce([open_prices, close_prices, high_prices, low_prices])

    volumes = np.random.lognormal(mean=12, sigma=1, size=n_days).astype(np.int64)

    # Polars DataFrame — Arrow-backed internally, so DuckDB ingests it zero-copy
    # Use numpy datetime64 (not .date Python objects) so Polars stores as Date, not Object
    df = pl.DataFrame({
        'date': dates.to_numpy().astype('datetime64[ms]'),
        'open': open_prices,
        'high': high_prices,
        'low': low_prices,
        'close': close_prices,
        'adjusted_close': close_prices,
        'volume': volumes
    }).with_columns(pl.col('date').cast(pl.Date))

    return df

def main():
    db_path = 'market_data.db'
    table_name = 'tulip_synthetic_data_polars'

    start_year = 1637
    end_year = 2026

    print(f"Generating synthetic Tulip data from {start_year} to {end_year} (Polars)...")

    con = duckdb.connect(db_path)
    con.execute(f"DROP TABLE IF EXISTS {table_name}")

    creation_times = []
    insert_times = []

    current_price = 1000.0
    volatility = 0.05

    for year in range(start_year, end_year + 1):
        start_date = f"{year}-01-01"
        end_date = f"{year}-12-31"

        if year > 1640:
            volatility = 0.02

        # 1. Measure Creation Time
        t0 = time.perf_counter()
        df_chunk = generate_financial_data(start_date, end_date, current_price, volatility)
        t1 = time.perf_counter()

        if df_chunk.is_empty():
            continue

        creation_times.append(t1 - t0)

        # Polars: .item(-1) to get the last scalar value
        current_price = df_chunk['close'].item(-1)

        # 2. Measure Insert Time — DuckDB scans Polars DataFrames via Arrow (zero-copy)
        t2 = time.perf_counter()
        if year == start_year:
            con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM df_chunk")
        else:
            con.execute(f"INSERT INTO {table_name} SELECT * FROM df_chunk")
        t3 = time.perf_counter()

        insert_times.append(t3 - t2)

    creation_p50 = np.percentile(creation_times, 50)
    creation_p99 = np.percentile(creation_times, 99)

    insert_p50 = np.percentile(insert_times, 50)
    insert_p99 = np.percentile(insert_times, 99)

    total_rows_res = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
    total_rows = total_rows_res[0] if total_rows_res else 0

    print(f"\nDone! Successfully created and inserted {total_rows} rows into table '{table_name}'.")
    print(f"Processed {len(creation_times)} total batches (1 year of daily data per batch).")

    print("\n--- Performance Metrics (milliseconds per batch) ---")
    print(f"Data Creation - p50: {creation_p50*1000:.3f} ms, p99: {creation_p99*1000:.3f} ms")
    print(f"Data Insertion - p50: {insert_p50*1000:.3f} ms, p99: {insert_p99*1000:.3f} ms")

    print("\nSample Data (First 5 Days):")
    sample = con.execute(f"SELECT * FROM {table_name} LIMIT 5").fetchdf()
    print(sample)

    con.close()

if __name__ == "__main__":
    main()
