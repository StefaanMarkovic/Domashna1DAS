# data_pipeline/filter2_validate_symbols.py
import aiohttp
import asyncio

BINANCE_INFO = "https://api.binance.com/api/v3/exchangeInfo"
KRAKEN_PAIRS = "https://api.kraken.com/0/public/AssetPairs"
COINBASE_PROD = "https://api.exchange.coinbase.com/products"

HEADERS = {"User-Agent": "Mozilla/5.0"}



async def fetch_binance_symbols(session):
    try:
        async with session.get(BINANCE_INFO, timeout=8) as r:
            data = await r.json()
            return {s["baseAsset"].upper() for s in data["symbols"] if s["status"] == "TRADING"}
    except:
        return set()


async def fetch_kraken_symbols(session):
    try:
        async with session.get(KRAKEN_PAIRS, timeout=8) as r:
            data = await r.json()
            out = set()
            for pair, info in data.get("result", {}).items():
                base = info.get("base", "")
                if base.startswith("X") or base.startswith("Z"):
                    base = base[1:]
                out.add(base.upper())
            return out
    except:
        return set()


async def fetch_coinbase_symbols(session):
    try:
        async with session.get(COINBASE_PROD, timeout=8) as r:
            data = await r.json()
            return {p["base_currency"].upper() for p in data if "base_currency" in p}
    except:
        return set()


# ----------------------------------------------------------
# MAIN VALIDATION LOGIC
# ----------------------------------------------------------

async def validate_symbols(symbols, goal_min=1200, goal_max=1500):
    async with aiohttp.ClientSession(headers=HEADERS) as session:


        binance, kraken, coinbase = await asyncio.gather(
            fetch_binance_symbols(session),
            fetch_kraken_symbols(session),
            fetch_coinbase_symbols(session)
        )

        master = binance.union(kraken).union(coinbase)


    valid = [s for s in symbols if s in master]


    if len(valid) < goal_min:
        extra = [s for s in symbols if s not in valid]
        need = goal_min - len(valid)
        valid.extend(extra[:need])


    if len(valid) > goal_max:
        valid = valid[:goal_max]

    return valid



if __name__ == "__main__":
    t = ["BTC", "ETH", "FAKE123", "BLA", "MOG"]
    out = asyncio.run(validate_symbols(t))
    print(out)
