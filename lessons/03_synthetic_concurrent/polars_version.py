import time
import duckdb
import pandas as pd
import numpy as np
import polars as pl
from concurrent.futures import ProcessPoolExecutor, as_completed

def generate_chunk(dates_chunk, price_chunk):
    """
    Worker function to generate OHLCV data for a given slice of dates and base prices.
    Runs in a separate PROCESS — true parallelism, no GIL contention.
    Returns a Polars DataFrame (Arrow-backed) and the time it took to create it.
    """
    t0 = time.perf_counter()
    n_days = len(dates_chunk)

    if n_days == 0:
        return pl.DataFrame(), 0

    open_prices = price_chunk * np.random.normal(1, 0.005, n_days)
    close_prices = price_chunk * np.random.normal(1, 0.005, n_days)

    high_prices = np.maximum(open_prices, close_prices) * np.random.normal(1.01, 0.002, n_days)
    low_prices = np.minimum(open_prices, close_prices) * np.random.normal(0.99, 0.002, n_days)

    high_prices = np.maximum.reduce([open_prices, close_prices, high_prices, low_prices])
    low_prices = np.minimum.reduce([open_prices, close_prices, high_prices, low_prices])

    volumes = np.random.lognormal(mean=12, sigma=1, size=n_days).astype(np.int64)

    # Polars DataFrame — Arrow-backed, DuckDB reads zero-copy
    # Use numpy datetime64 (not .date Python objects) so Polars stores as Date, not Object.
    # Object dtype can't be serialized across processes.
    polars_df = pl.DataFrame({
        'date': dates_chunk.to_numpy().astype('datetime64[ms]'),
        'open': open_prices,
        'high': high_prices,
        'low': low_prices,
        'close': close_prices,
        'adjusted_close': close_prices,
        'volume': volumes
    }).with_columns(pl.col('date').cast(pl.Date))

    t1 = time.perf_counter()
    return polars_df, t1 - t0

def main():
    db_path = 'market_data.db'
    table_name = 'tulip_synthetic_data_polars_concurrent'

    start_year = 1637
    end_year = 2026

    print(f"Initializing parallel synthetic Tulip data from {start_year} to {end_year} (Polars)...")

    # 1. Initialize schema
    con = duckdb.connect(db_path)
    con.execute(f"DROP TABLE IF EXISTS {table_name}")
    create_table_sql = f"""
        CREATE TABLE {table_name} (
            date DATE,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            adjusted_close DOUBLE,
            volume BIGINT
        )
    """
    con.execute(create_table_sql)

    # 2. Pre-generate full price path (vectorized)
    dates = pd.bdate_range(start=f"{start_year}-01-01", end=f"{end_year}-12-31")
    n_days = len(dates)

    vols = np.where(dates.year <= 1640, 0.05, 0.02)
    returns = np.random.normal(0, vols, n_days)
    price_path = 1000.0 * np.exp(np.cumsum(returns))

    # 3. Create iterable chunks (1 batch per year)
    chunks = []
    for year in range(start_year, end_year + 1):
        mask = dates.year == year
        if len(dates[mask]) > 0:
            chunks.append((dates[mask], price_path[mask]))

    creation_times = []
    insert_times = []

    print(f"Generating and inserting {len(chunks)} batches with ProcessPool and Polars...")
    master_t0 = time.perf_counter()

    # 4. True parallelism — separate processes, no GIL
    #    Simpler than threading: no writer thread, no queue, no poison pill.
    #    Main process collects results and inserts sequentially.
    with ProcessPoolExecutor(max_workers=8) as executor:
        futures = {executor.submit(generate_chunk, d_chunk, p_chunk): d_chunk
                   for d_chunk, p_chunk in chunks}

        for future in as_completed(futures):
            try:
                polars_df, c_time = future.result()
                creation_times.append(c_time)

                if not polars_df.is_empty():
                    t0 = time.perf_counter()
                    con.execute(f"INSERT INTO {table_name} SELECT * FROM polars_df")
                    t1 = time.perf_counter()
                    insert_times.append(t1 - t0)
            except Exception as e:
                print(f"Batch generation failed: {e}")

    master_t1 = time.perf_counter()

    # 5. Verify and output latencies
    creation_p50 = np.percentile(creation_times, 50)
    creation_p99 = np.percentile(creation_times, 99)

    insert_p50 = np.percentile(insert_times, 50)
    insert_p99 = np.percentile(insert_times, 99)

    total_rows_res = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
    total_rows = total_rows_res[0] if total_rows_res else 0
    sample = con.execute(f"SELECT * FROM {table_name} ORDER BY date LIMIT 5").fetchdf()
    con.close()

    print(f"\nDone! Successfully created and inserted {total_rows} rows into table '{table_name}'.")
    print(f"Total end-to-end elapsed time: {master_t1 - master_t0:.3f} s")
    print(f"Processed {len(chunks)} total batches.")

    print("\n--- Performance Metrics (milliseconds per batch) ---")
    print(f"Data Creation - p50: {creation_p50*1000:.3f} ms, p99: {creation_p99*1000:.3f} ms")
    print(f"Data Insertion - p50: {insert_p50*1000:.3f} ms, p99: {insert_p99*1000:.3f} ms")

    print("\nSample Data (First 5 Days):")
    print(sample)

if __name__ == "__main__":
    main()
