"""
PokÃ©mon TCG Price API
âââââââââââââââââââââ
Fetches prices from eBay completed/sold listings and TCGPlayer (via TCGCSV.com).
Deploy to Railway.app â set EBAY_APP_ID as an environment variable.

Endpoints:
  GET /price?card=Charizard&set=Base+Set   â combined price result
  GET /health                               â server status
"""

import asyncio
import os
import time
from typing import Optional

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

# âââ App setup âââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

app = FastAPI(
    title="PokÃ©mon TCG Price API",
    description="Real-time PokÃ©mon card prices from eBay sold listings + TCGPlayer",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # Allow calls from the guide (any origin)
    allow_methods=["GET"],
    allow_headers=["*"],
)

# âââ Config ââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

EBAY_APP_ID = os.environ.get("EBAY_APP_ID", "")   # Set in Railway environment vars
CACHE_TTL   = int(os.environ.get("CACHE_TTL", "600"))  # 10 min default
MAX_CACHE   = 8000   # max entries before trimming

# âââ Simple in-memory TTL cache ââââââââââââââââââââââââââââââââââââââââââââââ

_cache: dict[str, tuple[float, dict]] = {}


def _get_cached(key: str) -> Optional[dict]:
    if key in _cache:
        ts, val = _cache[key]
        if time.time() - ts < CACHE_TTL:
            return val
        del _cache[key]
    return None


def _set_cache(key: str, val: dict) -> None:
    _cache[key] = (time.time(), val)
    if len(_cache) > MAX_CACHE:
        # Evict oldest 20%
        sorted_keys = sorted(_cache, key=lambda k: _cache[k][0])
        for k in sorted_keys[: MAX_CACHE // 5]:
            _cache.pop(k, None)


# âââ eBay Finding API âââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

EBAY_FINDING_URL = "https://svcs.ebay.com/services/search/FindingService/v1"


async def get_ebay_sold_avg(card: str, set_name: str) -> Optional[float]:
    """
    Returns the average sale price of the last 3â5 eBay sold listings
    for a given card + set combination.  Requires EBAY_APP_ID to be set.
    """
    if not EBAY_APP_ID:
        return None

    # Build a tight search query
    query = f"pokemon {card} {set_name} tcg holo"

    params = {
        "OPERATION-NAME":           "findCompletedItems",
        "SERVICE-VERSION":          "1.0.0",
        "SECURITY-APPNAME":         EBAY_APP_ID,
        "RESPONSE-DATA-FORMAT":     "JSON",
        "keywords":                 query,
        "categoryId":               "2536",   # PokÃ©mon TCG on eBay
        "itemFilter(0).name":       "SoldItemsOnly",
        "itemFilter(0).value":      "true",
        "sortOrder":                "EndTimeSoonest",
        "paginationInput.entriesPerPage": "5",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(EBAY_FINDING_URL, params=params)
            r.raise_for_status()
            data = r.json()

        items = (
            data
            .get("findCompletedItemsResponse", [{}])[0]
            .get("searchResult", [{}])[0]
            .get("item", [])
        )

        prices = []
        for item in items[:5]:
            try:
                price_str = (
                    item
                    .get("sellingStatus", [{}])[0]
                    .get("currentPrice", [{}])[0]
                    .get("__value__", "0")
                )
                p = float(price_str)
                if p > 0:
                    prices.append(p)
            except (ValueError, TypeError, IndexError):
                continue

        if prices:
            avg = round(sum(prices) / len(prices), 2)
            print(f"[eBay] {card} / {set_name} â ${avg} ({len(prices)} sales)")
            return avg

    except Exception as exc:
        print(f"[eBay error] {card} / {set_name}: {exc}")

    return None


# âââ TCGPlayer prices via TCGCSV.com ââââââââââââââââââââââââââââââââââââââââ

_tcg_prices:  dict[str, float] = {}   # lowercased product name â market price
_tcg_loaded:  bool              = False
_tcg_loading: bool              = False


async def _load_tcgcsv() -> None:
    """
    Downloads PokÃ©mon TCG price data from TCGCSV.com (free, no API key needed).
    Runs once at startup in the background; re-runs every 6 hours.
    """
    global _tcg_loaded, _tcg_loading, _tcg_prices

    if _tcg_loading:
        return
    _tcg_loading = True

    try:
        print("[TCGCSV] Starting price loadâ¦")
        async with httpx.AsyncClient(timeout=30.0) as client:
            # Category 3 = PokÃ©mon TCG on TCGPlayer
            g_resp = await client.get("https://www.tcgcsv.com/tcgplayer/3/groups")
            if g_resp.status_code != 200:
                print(f"[TCGCSV] groups fetch failed: {g_resp.status_code}")
                return

            groups = g_resp.json()
            print(f"[TCGCSV] {len(groups)} sets found")

            # Fetch prices for each set (run concurrently, limit to 20 at a time)
            sem = asyncio.Semaphore(20)

            async def fetch_group(gid: int) -> list:
                async with sem:
                    try:
                        resp = await client.get(
                            f"https://www.tcgcsv.com/tcgplayer/3/{gid}/prices",
                            timeout=15.0,
                        )
                        if resp.status_code == 200:
                            return resp.json()
                    except Exception:
                        pass
                    return []

            tasks = [fetch_group(g["groupId"]) for g in groups if g.get("groupId")]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            new_prices: dict[str, float] = {}
            for result in results:
                if isinstance(result, Exception):
                    continue
                for item in result:
                    name  = (item.get("productName") or "").lower().strip()
                    price = item.get("marketPrice")
                    if name and price is not None:
                        try:
                            new_prices[name] = float(price)
                        except (ValueError, TypeError):
                            pass

            _tcg_prices = new_prices
            _tcg_loaded = True
            print(f"[TCGCSV] Loaded {len(_tcg_prices):,} price records â")

    except Exception as exc:
        print(f"[TCGCSV load error] {exc}")
    finally:
        _tcg_loading = False


async def _tcgcsv_refresh_loop() -> None:
    """Background task: reload TCGPlayer data every 6 hours."""
    while True:
        await _load_tcgcsv()
        await asyncio.sleep(6 * 3600)


def lookup_tcgplayer(card: str, set_name: str) -> Optional[float]:
    """
    Fuzzy name match against loaded TCGPlayer prices.
    Tries: card + set, then card alone.
    """
    if not _tcg_prices:
        return None

    card_lower = card.lower().strip()
    set_lower  = set_name.lower().strip()

    best_price: Optional[float] = None

    for name, price in _tcg_prices.items():
        # Prefer matches that include both card name and set name
        if card_lower in name and set_lower in name:
            if best_price is None or price > best_price:
                best_price = price

    if best_price is None:
        # Fall back to card name only
        for name, price in _tcg_prices.items():
            if card_lower in name:
                if best_price is None or price > best_price:
                    best_price = price

    return best_price


# âââ Startup âââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

@app.on_event("startup")
async def startup() -> None:
    if not EBAY_APP_ID:
        print("[WARN] EBAY_APP_ID not set â eBay prices will be unavailable")
    asyncio.create_task(_tcgcsv_refresh_loop())


# âââ Routes ââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

@app.get("/price")
async def price(
    card: str = Query(..., description="Card name, e.g. 'Charizard ex'"),
    set:  str = Query(..., description="Set name, e.g. 'Obsidian Flames'"),
):
    """
    Returns the best available price for a card, checking:
      1. eBay recent sold average (requires EBAY_APP_ID)
      2. TCGPlayer market price via TCGCSV.com (always available)

    Results are cached for 10 minutes (CACHE_TTL env var to change).
    """
    cache_key = f"{card.strip().lower()}|{set.strip().lower()}"
    cached = _get_cached(cache_key)
    if cached:
        return {**cached, "cached": True}

    # Fetch both sources concurrently
    ebay_price, tcg_price = await asyncio.gather(
        get_ebay_sold_avg(card, set),
        asyncio.to_thread(lookup_tcgplayer, card, set),
    )

    # Build display price â eBay sold data preferred (actual sale price)
    display_price = ebay_price if ebay_price is not None else tcg_price
    source = (
        "eBay sold avg" if ebay_price is not None
        else "TCGPlayer market" if tcg_price is not None
        else "unavailable"
    )

    result = {
        "card":             card,
        "set":              set,
        "ebay_sold_avg":    ebay_price,
        "tcgplayer_market": tcg_price,
        "price":            f"~${display_price:.2f}" if display_price else None,
        "source":           source,
        "cached":           False,
    }

    _set_cache(cache_key, result)
    return result


@app.get("/health")
async def health():
    """Server health check â also shows data-load status."""
    return {
        "status":       "ok",
        "ebay_ready":   bool(EBAY_APP_ID),
        "tcg_loaded":   _tcg_loaded,
        "tcg_records":  len(_tcg_prices),
        "cache_size":   len(_cache),
    }


@app.get("/")
async def root():
    return {
        "name":    "PokÃ©mon TCG Price API",
        "docs":    "/docs",
        "health":  "/health",
        "example": "/price?card=Charizard+ex&set=Obsidian+Flames",
    }
