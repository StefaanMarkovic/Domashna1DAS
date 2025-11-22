import aiohttp
import asyncio
import pandas as pd
import os
from datetime import datetime

# All OHLC providers
BINANCE = "https://api.binance.com/api/v3/klines"
COINBASE = "https://api.exchange.coinbase.com/products/{}/candles"
KRAKEN = "https://api.kraken.com/0/public/OHLC"
COINGECKO_OHLC = "https://api.coingecko.com/api/v3/coins/{}/ohlc?vs_currency=usd&days=max"

HEADERS = {"User-Agent": "Mozilla/5.0"}
BINANCE_QUOTES = ["USDT", "USDC", "BUSD", "TUSD", "FDUSD", "BTC", "ETH"]


async def safe_get_json(session, url, params=None):
    for _ in range(2):
        try:
            async with session.get(url, params=params, timeout=6) as resp:
                return await resp.json()
        except:
            await asyncio.sleep(0.15)
    return None


# -------------------- BINANCE ---------------------
async def fetch_binance(session, symbol):
    for q in BINANCE_QUOTES:
        params = {"symbol": symbol + q, "interval": "1d", "limit": 700}
        data = await safe_get_json(session, BINANCE, params)
        if not isinstance(data, list):
            continue
        try:
            df = pd.DataFrame(data, columns=[
                "OpenTime","Open","High","Low","Close","Volume",
                "CloseTime","QAV","Trades","TBBV","TBQV","Ignore"
            ])
            return pd.DataFrame({
                "Date": pd.to_datetime(df["OpenTime"], unit="ms"),
                "Open": df["Open"].astype(float),
                "High": df["High"].astype(float),
                "Low": df["Low"].astype(float),
                "Close": df["Close"].astype(float),
                "Volume": df["Volume"].astype(float),
            })
        except:
            pass
    return None


# -------------------- COINBASE ---------------------
async def fetch_coinbase(session, symbol):
    data = await safe_get_json(session, COINBASE.format(symbol + "-USD"))
    if not isinstance(data, list):
        return None
    try:
        data.reverse()
        df = pd.DataFrame(data, columns=["Time","Low","High","Open","Close","Volume"])
        df["Date"] = pd.to_datetime(df["Time"], unit="s")
        return df[["Date","Open","High","Low","Close","Volume"]]
    except:
        return None


# -------------------- KRAKEN ---------------------
async def fetch_kraken(session, symbol):
    params = {"pair": symbol + "USD", "interval": 1440}
    data = await safe_get_json(session, KRAKEN, params)
    if not data or "result" not in data:
        return None
    try:
        key = next(k for k in data["result"].keys() if k != "last")
        rows = data["result"][key]
        df = pd.DataFrame(rows, columns=["Time","Open","High","Low","Close","VWAP","Volume","Count"])
        df["Date"] = pd.to_datetime(df["Time"], unit="s")
        return df[["Date","Open","High","Low","Close","Volume"]]
    except:
        return None


# -------------------- COINGECKO ---------------------
async def fetch_coingecko(session, symbol_lower):
    url = COINGECKO_OHLC.format(symbol_lower)
    data = await safe_get_json(session, url)
    if not isinstance(data, list):
        return None

    try:
        df = pd.DataFrame(data, columns=["Time","Open","High","Low","Close"])
        df["Date"] = pd.to_datetime(df["Time"], unit="ms")
        df["Volume"] = 0.0
        return df[["Date","Open","High","Low","Close","Volume"]]
    except:
        return None


# -------------------- FETCH → SAVE ---------------------
async def fetch_one_symbol(session, symbol, folder="./csv_data"):

    # 1) Binance (best)
    df = await fetch_binance(session, symbol)

    # 2) Coinbase
    if df is None:
        df = await fetch_coinbase(session, symbol)

    # 3) Kraken
    if df is None:
        df = await fetch_kraken(session, symbol)

    # 4) CoinGecko Fallback (symbol must be lowercase)
    if df is None:
        df = await fetch_coingecko(session, symbol.lower())

    if df is None:
        return None

    os.makedirs(folder, exist_ok=True)
    df.to_csv(os.path.join(folder, f"{symbol}.csv"), index=False)
    return symbol


async def fetch_all(symbols, folder="./csv_data"):
    results = []
    async with aiohttp.ClientSession(headers=HEADERS) as session:
        batch = 200
        for i in range(0, len(symbols), batch):
            group = symbols[i:i+batch]
            tasks = [fetch_one_symbol(session, s, folder) for s in group]
            partial = await asyncio.gather(*tasks)
            results.extend([s for s in partial if s is not None])
    return results


# -------------------- FINAL SUMMARY ---------------------
def create_final_summary(filtered_folder="./csv_data", output_folder="./final_data"):

    os.makedirs(output_folder, exist_ok=True)
    rows = []

    for fname in os.listdir(filtered_folder):
        if not fname.endswith(".csv"):
            continue

        sym = fname.replace(".csv", "")
        path = os.path.join(filtered_folder, fname)

        try:
            df = pd.read_csv(path)
            df["Date"] = pd.to_datetime(df["Date"])
            df = df.sort_values("Date")
            last = df.iloc[-1]

            rows.append({
                "Symbol": sym,
                "Date": last["Date"].strftime("%Y-%m-%d"),
                "Open": last["Open"],
                "High": last["High"],
                "Low": last["Low"],
                "Close": last["Close"],
                "Volume": last["Volume"],
            })
        except:
            pass

    # 🔥 SORT BY VOLUME — DESCENDING (biggest first)
    final = pd.DataFrame(rows).sort_values("Volume", ascending=False)

    out = os.path.join(output_folder, "final.csv")
    final.to_csv(out, index=False)
    print("✓ Final summary saved:", out)
    print("✓ Rows:", len(final))
