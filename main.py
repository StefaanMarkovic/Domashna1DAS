# main.py
import asyncio
import time

from data_pipeline.filter1_fetch_symbols import fetch_all_symbols
from data_pipeline.filter2_check_data import validate_symbols
from data_pipeline.filter3_fetch_and_save import fetch_all, create_final_summary


GOAL_MIN = 1200
GOAL_MAX = 1500


def main():
    start = time.time()
    print("\n=== CRYPTO OHLCV PIPELINE STARTED ===\n")

    # ---------------- FILTER 1 ----------------
    print(" Fetching raw symbols...")
    symbols = asyncio.run(fetch_all_symbols())
    print(f" Raw symbols collected: {len(symbols)}")

    # ---------------- FILTER 2 ----------------
    print("\n Validating symbols...")
    valid = asyncio.run(validate_symbols(symbols, goal_min=GOAL_MIN, goal_max=GOAL_MAX))
    print(f"Valid tradable symbols: {len(valid)}")

    # ---------------- FILTER 3 ----------------
    print("\n Fetching OHLCV data (this may take 20–60s)...")
    downloaded = asyncio.run(fetch_all(valid))
    print(f" OHLCV downloaded for: {len(downloaded)} symbols")

    # ---------------- FINAL  ----------------
    print("\n Creating final summary...")
    create_final_summary("./csv_data", "./final_data")

    total = time.time() - start
    print("\n=== PIPELINE DONE ===")
    print(f"⏱ Total runtime: {total:.2f} sec\n")


if __name__ == "__main__":
    main()
