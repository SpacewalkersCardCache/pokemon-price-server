"""
Pokémon TCG Price API  v1.1
────────────────────────────
Fetches prices from eBay completed/sold listings and TCGPlayer (via TCGCSV.com).
Deploy to Railway.app — set EBAY_APP_ID as an environment variable.

Endpoints:
  GET /price?card=Charizard&set=Base+Set  → combined price result
  GET /health                              → server status
"""

import asyncio
import os
import socket
import time
from typing import Optional

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

# ─── DNS patch ────────────────────────────────────────────────────────────────
# Railway containers sometimes can't resolve external domains via their default
# DNS. We pre-resolve problem domains using Google's DNS (8.8.8.8) via
# dnspython, then monkey-patch socket.getaddrinfo to use the resolved IPs.
# This lets httpx/ssl still use the original hostname for SNI + cert validation.

_ORIG_GETADDRINFO = socket.getaddrinfo
_DNS_OVERRIDES: dict[str, str] = {}


def _resolve_via_8888(hostname: str) -> Optional[str]:
    """Query Google DNS (8.8.8.8) synchronously; return IPv4 string or None."""
    try:
        import dns.resolver  # type: ignore[import]

        r = dns.resolver.Resolver(configure=False)
        r.nameservers = ["8.8.8.8", "8.8.4.4"]
        r.timeout = 5
        r.lifetime = 10
        answers = r.resolve(hostname, "A")
        ip = str(answers[0])
        print(f"[DNS-patch] {hostname} → {ip}")
        return ip
    except Exception as exc:
        print(f"[DNS-patch] could not resolve {hostname} via 8.8.8.8: {exc}")
        return None


def _patched_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):  # noqa: A002
    if host in _DNS_OVERRIDES:
        return _ORIG_GETADDRINFO(_DNS_OVERRIDES[host], port, family, type, proto, flags)
    return _ORIG_GETADDRINFO(host, port, family, type, proto, flags)


socket.getaddrinfo = _patched_getaddrinfo

# Pre-resolve at import time (synchronous; runs before the async event loop)
for _h in ["tcgcsv.com"]:
    _ip = _resolve_via_8888(_h)
    if _ip:
        _DNS_OVERRIDES[_h] = _ip

# ─── App setup ────────────────────────────────────────────────────────────────
app = FastAPI(
    title="Pokémon TCG Price API",
    description="Real-time Pokémon card prices from eBay sold listings + TCGPlayer",
    version="1.1.0",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ─── Config ───────────────────────────────────────────────────────────────────
EBAY_APP_ID: Optional[str] = os.environ.get("EBAY_APP_ID")
CACHE_TTL: int = int(os.environ.get("CACHE_TTL", "600"))  # seconds; 10 min default
MAX_CACHE: int = 8_000

# ─── Simple in-memory TTL cache ───────────────────────────────────────────────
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
        oldest = sorted(_cache, key=lambda k: _cache[k][0])[: MAX_CACHE // 5]
        for k in oldest:
            _cache.pop(k, None)


# ─── eBay Finding API ─────────────────────────────────────────────────────────
# NOTE: The Finding API (svcs.ebay.com) returns HTTP 418 for new developer
# accounts. All errors are caught and return None so TCGPlayer is used instead.
EBAY_FINDING_URL = "https://svcs.ebay.com/services/search/FindingService/v1"


async def get_ebay_sold_avg(card: str, set_name: str) -> Optional[float]:
    """Average of last 3-5 eBay sold listings. Requires EBAY_APP_ID."""
    if not EBAY_APP_ID:
        return None
    params = {
        "OPERATION-NAME": "findCompletedItems",
        "SERVICE-VERSION": "1.0.0",
        "SECURITY-APPNAME": EBAY_APP_ID,
        "RESPONSE-DATA-FORMAT": "JSON",
        "keywords": f"pokemon tcg {card} {set_name}",
        "categoryId": "2536",
        "itemFilter(0).name": "SoldItemsOnly",
        "itemFilter(0).value": "true",
        "sortOrder": "EndTimeSoonest",
        "paginationInput.entriesPerPage": "5",
    }
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(EBAY_FINDING_URL, params=params)
            r.raise_for_status()
        items = (
            r.json()
            .get("findCompletedItemsResponse", [{}])[0]
            .get("searchResult", [{}])[0]
            .get("item", [])
        )
        prices = []
        for item in items:
            try:
                val = (
                    item.get("sellingStatus", [{}])[0]
                    .get("currentPrice", [{}])[0]
                    .get("__value__", "0")
                )
                prices.append(float(val))
            except (ValueError, TypeError, IndexError):
                continue
        if prices:
            avg = round(sum(prices) / len(prices), 2)
            print(f"[eBay] {card}/{set_name} → ${avg} ({len(prices)} sales)")
            return avg
    except Exception as exc:
        print(f"[eBay error] {card}/{set_name}: {exc}")
    return None


# ─── TCGPlayer prices via TCGCSV.com ──────────────────────────────────────────
TCGCSV = "https://tcgcsv.com/tcgplayer"
TCGCSV_HEADERS = {"User-Agent": "PokemonPriceServer/1.1.0"}

# set-name fragment (lower) → groupId
_groups: dict[str, int] = {}
_groups_ok: bool = False

# (groupId, product-name lower) → market price
_prices: dict[tuple[int, str], float] = {}
# groups whose products+prices have been fetched
_loaded_groups: set[int] = set()


async def _load_groups() -> None:
    global _groups_ok
    if _groups_ok:
        return
    try:
        async with httpx.AsyncClient(timeout=30.0, headers=TCGCSV_HEADERS) as client:
            r = await client.get(f"{TCGCSV}/3/groups")
            r.raise_for_status()
        for g in r.json().get("results", []):
            name: str = g.get("name", "")
            gid: int = g.get("groupId", 0)
            if not (name and gid):
                continue
            # Store full name: "ME06: Delta Reign"
            _groups[name.lower().strip()] = gid
            # Also store short name after last ":": "delta reign"
            if ":" in name:
                short = name.split(":")[-1].strip()
                if short:
                    _groups.setdefault(short.lower(), gid)
        _groups_ok = True
        print(f"[TCGCSV] groups loaded — {len(_groups)} entries")
    except Exception as exc:
        print(f"[TCGCSV groups error] {exc}")


async def _load_group_prices(group_id: int) -> None:
    """Fetch products + prices for a group, join by productId, cache results."""
    if group_id in _loaded_groups:
        return
    try:
        async with httpx.AsyncClient(timeout=30.0, headers=TCGCSV_HEADERS) as client:
            prod_r, price_r = await asyncio.gather(
                client.get(f"{TCGCSV}/3/{group_id}/products"),
                client.get(f"{TCGCSV}/3/{group_id}/prices"),
            )
            prod_r.raise_for_status()
            price_r.raise_for_status()

        # productId → clean name (lowercase)
        pid_name: dict[int, str] = {}
        for p in prod_r.json().get("results", []):
            pid = p.get("productId")
            name = (p.get("cleanName") or p.get("name", "")).strip()
            if pid and name:
                pid_name[pid] = name.lower()

        # Join prices
        count = 0
        for pr in price_r.json().get("results", []):
            pid = pr.get("productId")
            market = pr.get("marketPrice")
            if pid and market and market > 0:
                name = pid_name.get(pid)
                if name:
                    _prices[(group_id, name)] = float(market)
                    count += 1

        _loaded_groups.add(group_id)
        print(f"[TCGCSV] group {group_id} loaded — {count} prices")
    except Exception as exc:
        print(f"[TCGCSV price load error] group {group_id}: {exc}")


def _find_group(set_name: str) -> Optional[int]:
    key = set_name.lower().strip()
    # Exact match first
    if key in _groups:
        return _groups[key]
    # Partial match: our key appears inside a stored name, or vice versa
    for gname, gid in _groups.items():
        if key in gname or gname in key:
            return gid
    return None


def _find_price(group_id: int, card: str) -> Optional[float]:
    key = card.lower().strip()
    # Exact
    if (group_id, key) in _prices:
        return _prices[(group_id, key)]
    # Partial — longest matching product name wins
    best: Optional[float] = None
    best_score = 0
    for (gid, pname), price in _prices.items():
        if gid != group_id:
            continue
        if key in pname:
            score = len(key)
        elif pname in key:
            score = len(pname)
        else:
            continue
        if score > best_score:
            best_score = score
            best = price
    return best


async def lookup_tcgplayer(card: str, set_name: str) -> Optional[float]:
    """Return TCGPlayer market price for card/set, loading data on demand."""
    await _load_groups()
    gid = _find_group(set_name)
    if not gid:
        print(f"[TCGCSV] no group for set '{set_name}'")
        return None
    await _load_group_prices(gid)
    result = _find_price(gid, card)
    if result:
        print(f"[TCGCSV] {card}/{set_name} → ${result}")
    else:
        print(f"[TCGCSV] no price for '{card}' in '{set_name}' (group {gid})")
    return result


# ─── Startup ──────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup() -> None:
    if not EBAY_APP_ID:
        print("[WARN] EBAY_APP_ID not set — eBay prices will be unavailable")
    # Kick off group loading in background (don't block startup)
    asyncio.create_task(_load_groups())


# ─── Routes ───────────────────────────────────────────────────────────────────
@app.get("/price")
async def price(
    card: str = Query(..., description="Card name, e.g. 'Charizard ex'"),
    set: str = Query(..., description="Set name, e.g. 'Obsidian Flames'"),
) -> dict:
    """
    Returns the best available price for a card:
      1. eBay recent sold average (requires EBAY_APP_ID)
      2. TCGPlayer market price via TCGCSV.com
    Cached for 10 min (CACHE_TTL env var).
    """
    cache_key = f"{card.strip().lower()}|{set.strip().lower()}"
    cached = _get_cached(cache_key)
    if cached:
        return {**cached, "cached": True}

    ebay_price, tcg_price = await asyncio.gather(
        get_ebay_sold_avg(card, set),
        lookup_tcgplayer(card, set),
    )

    display_price = ebay_price if ebay_price is not None else tcg_price
    source = (
        "eBay sold avg"
        if ebay_price is not None
        else "TCGPlayer market"
        if tcg_price is not None
        else "unavailable"
    )

    result = {
        "card": card,
        "set": set,
        "ebay_sold_avg": ebay_price,
        "tcgplayer_market": tcg_price,
        "price": f"~${display_price:.2f}" if display_price is not None else None,
        "source": source,
        "cached": False,
    }
    _set_cache(cache_key, result)
    return result


@app.get("/health")
async def health() -> dict:
    """Server health + data-load status."""
    return {
        "status": "ok",
        "ebay_ready": bool(EBAY_APP_ID),
        "tcg_groups_loaded": _groups_ok,
        "tcg_groups_count": len(_groups),
        "tcg_price_records": len(_prices),
        "tcg_loaded_groups": len(_loaded_groups),
        "cache_size": len(_cache),
        "dns_overrides": _DNS_OVERRIDES,
    }


@app.get("/")
async def root() -> dict:
    return {
        "name": "Pokémon TCG Price API",
        "docs": "/docs",
        "health": "/health",
        "example": "/price?card=Charizard+ex&set=Obsidian+Flames",
    }
