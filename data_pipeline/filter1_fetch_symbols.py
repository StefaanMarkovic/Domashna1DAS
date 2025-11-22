# data_pipeline/filter1_fetch_symbols.py
import aiohttp
import asyncio

BINANCE_URL = "https://api.binance.com/api/v3/exchangeInfo"
KRAKEN_URL = "https://api.kraken.com/0/public/AssetPairs"
COINBASE_URL = "https://api.exchange.coinbase.com/products"
COINGECKO_MKT = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=250&page={}"



async def fetch_json(session, url):
    """Safe JSON fetch with fallback."""
    try:
        async with session.get(url, timeout=10) as resp:
            return await resp.json()
    except:
        return None


# ------------------------ BINANCE -----------------------------
async def fetch_binance(session):
    data = await fetch_json(session, BINANCE_URL)
    if not data:
        return set()

    assets = set()
    for s in data.get("symbols", []):
        base = s.get("baseAsset", "")
        if base.isalpha() and 1 < len(base) <= 10:
            assets.add(base)

    return assets


# ------------------------ KRAKEN ------------------------------
async def fetch_kraken(session):
    data = await fetch_json(session, KRAKEN_URL)
    if not data or "result" not in data:
        return set()

    assets = set()
    for pair, info in data["result"].items():
        base = info.get("base", "")
        if base.isalpha() and 1 < len(base) <= 10:
            assets.add(base)

    return assets


# ------------------------ COINBASE ----------------------------
async def fetch_coinbase(session):
    data = await fetch_json(session, COINBASE_URL)
    if not data:
        return set()

    assets = set()
    for p in data:
        base = p.get("base_currency", "")
        if base.isalpha() and 1 < len(base) <= 10:
            assets.add(base)

    return assets


# ------------------------ COINGECKO (TOP 1000) -----------------
async def fetch_coingecko_top1000(session):
    assets = set()

    for page in range(1, 5):
        url = COINGECKO_MKT.format(page)


        for attempt in range(3):
            data = await fetch_json(session, url)


            if not isinstance(data, list):
                await asyncio.sleep(0.4)
                continue

            # valid response
            for coin in data:
                if not isinstance(coin, dict):
                    continue

                s = coin.get("symbol", "")
                if not s:
                    continue

                s = s.upper()
                if s.isalpha() and 1 < len(s) <= 10:
                    assets.add(s)

            break

    return assets



async def fetch_all_symbols():
    async with aiohttp.ClientSession() as session:
        b, k, cb, cg = await asyncio.gather(
            fetch_binance(session),
            fetch_kraken(session),
            fetch_coinbase(session),
            fetch_coingecko_top1000(session)
        )

        merged = sorted(b.union(k).union(cb).union(cg))
        return merged



if __name__ == "__main__":
    syms = asyncio.run(fetch_all_symbols())
    print("Fetched:", len(syms))
    print(syms[:200])
