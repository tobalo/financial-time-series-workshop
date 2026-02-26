import os
import duckdb
import pandas as pd
from dotenv import load_dotenv
from eodhd import APIClient

load_dotenv()

EODHD_API_KEY = os.getenv("EODHD_API_KEY")
if not EODHD_API_KEY:
    raise SystemExit("Missing EODHD_API_KEY. Copy .env.example to .env and add your key.")

fin_api = APIClient(EODHD_API_KEY)

def main():
    resp = fin_api.get_eod_historical_stock_market_data(symbol = 'PLTR', period='d', from_date = '2025-01-01', to_date = '2026-01-01', order='a')
    
    # Clean out the 'warning' key that EODHD sometimes appends to the last record
    clean_data = [{k: v for k, v in row.items() if k != 'warning'} for row in resp]
    
    df = pd.DataFrame(clean_data)
    
    # Connect to DuckDB (creates 'market_data.db' in the current directory)
    con = duckdb.connect('market_data.db')
    
    # Create or replace the table with the DataFrame's contents
    con.execute("CREATE OR REPLACE TABLE pltr_stock_data AS SELECT * FROM df")
    
    print(f"Successfully inserted {len(df)} records into DuckDB.")
    
    # Fetch a few rows to verify
    sample = con.execute("SELECT * FROM pltr_stock_data LIMIT 5").fetchdf()
    print("Sample data from DuckDB:")
    print(sample)
    
    con.close()
if __name__ == "__main__":
    main()
