"""
Smart Money — Backend
=====================
FastAPI-Service, der drei öffentliche Quellen abruft, normalisiert und cached:

  1. Polymarket   — Gamma-API (kein Key)
  2. Insider      — SEC EDGAR Form 4 (kein Key; Pflicht: User-Agent mit Kontakt-E-Mail)
  3. Kongress     — Quiver Quantitative (falls QUIVER_API_KEY gesetzt, tagesaktuell)
                    sonst House/Senate Stock Watcher (frei, aber nicht mehr gepflegt)

Caching: MongoDB falls MONGODB_URI gesetzt, sonst In-Memory (reicht für 1 Instanz).
Endpunkte liefern exakt die Feldnamen, die das Frontend erwartet.

ENV-Variablen:
  SEC_CONTACT_EMAIL  (Pflicht für EDGAR, z. B. "max@example.com")
  MONGODB_URI        (optional, MongoDB Atlas Connection String)
  QUIVER_API_KEY     (optional, für tagesaktuelle Kongress-Daten)
"""

import os
import time
import math
import asyncio
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

SEC_EMAIL = os.environ.get("SEC_CONTACT_EMAIL", "smartmoney-app@example.com")
MONGODB_URI = os.environ.get("MONGODB_URI", "")
QUIVER_KEY = os.environ.get("QUIVER_API_KEY", "")

SEC_HEADERS = {"User-Agent": f"SmartMoney/1.0 ({SEC_EMAIL})"}

# Cache-TTLs in Sekunden
TTL = {"markets": 15 * 60, "insiders": 60 * 60, "congress": 6 * 3600, "wallets": 30 * 60}

app = FastAPI(title="Smart Money API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Frontend läuft als Artifact/statische Seite
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------- Cache-Layer
_mem: dict = {}
_db = None
if MONGODB_URI:
    try:
        from pymongo import MongoClient

        _db = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000)["smartmoney"]["cache"]
        _db.create_index("key", unique=True)
    except Exception as e:  # Fallback auf In-Memory
        print("MongoDB nicht erreichbar, nutze In-Memory-Cache:", e)
        _db = None


def cache_get(key: str):
    if _db is not None:
        doc = _db.find_one({"key": key})
        if doc:
            return doc["data"], doc["ts"]
        return None, 0
    entry = _mem.get(key)
    return (entry["data"], entry["ts"]) if entry else (None, 0)


def cache_set(key: str, data):
    ts = time.time()
    if _db is not None:
        _db.update_one({"key": key}, {"$set": {"data": data, "ts": ts}}, upsert=True)
    else:
        _mem[key] = {"data": data, "ts": ts}
    return ts


# ------------------------------------------------------------------ Polymarket
async def fetch_markets(client: httpx.AsyncClient):
    r = await client.get(
        "https://gamma-api.polymarket.com/markets",
        params={
            "active": "true",
            "closed": "false",
            "limit": 30,
            "order": "volume24hr",
            "ascending": "false",
        },
        timeout=15,
    )
    r.raise_for_status()
    out = []
    for i, m in enumerate(r.json()):
        try:
            import json as _json

            prices = _json.loads(m.get("outcomePrices") or "[0.5]")
            yes = float(prices[0])
        except Exception:
            yes = 0.5
        if not m.get("question"):
            continue
        out.append(
            {
                "id": str(m.get("id") or f"pm{i}"),
                "ticker": None,  # Zuordnung zu Tickern macht das Frontend/Heuristik
                "question": m["question"],
                "yes": yes,
                "change24h": float(m.get("oneDayPriceChange") or 0),
                "volume24h": float(m.get("volume24hr") or 0),
                "bullishIfYes": True,
            }
        )
    if not out:
        raise ValueError("Polymarket lieferte keine Märkte")
    return out


# --------------------------------------------------------- SEC EDGAR — Form 4
def _xtext(node, path, default=""):
    el = node.find(path) if node is not None else None
    return el.text.strip() if el is not None and el.text else default


async def _parse_form4(client: httpx.AsyncClient, cik: str, accession: str):
    """Lädt den Filing-Index, findet das Ownership-XML und extrahiert Transaktionen."""
    acc = accession.replace("-", "")
    base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc}"
    idx = (await client.get(f"{base}/index.json", headers=SEC_HEADERS, timeout=15)).json()
    xml_name = next(
        (
            it["name"]
            for it in idx["directory"]["item"]
            if it["name"].endswith(".xml") and "index" not in it["name"].lower()
        ),
        None,
    )
    if not xml_name:
        return []
    xml = (await client.get(f"{base}/{xml_name}", headers=SEC_HEADERS, timeout=15)).text
    root = ET.fromstring(xml)

    ticker = _xtext(root, "./issuer/issuerTradingSymbol")
    company = _xtext(root, "./issuer/issuerName")
    owner = root.find("./reportingOwner")
    name = _xtext(owner, "./reportingOwnerId/rptOwnerName", "Unbekannt")
    rel = owner.find("./reportingOwnerRelationship") if owner is not None else None
    role = _xtext(rel, "./officerTitle") or (
        "Director" if _xtext(rel, "./isDirector") in ("1", "true") else "Insider"
    )

    results = []
    for tx in root.findall("./nonDerivativeTable/nonDerivativeTransaction"):
        code = _xtext(tx, "./transactionCoding/transactionCode")
        if code not in ("P", "S"):  # nur offene Käufe/Verkäufe, keine Optionsausübungen etc.
            continue
        shares = float(_xtext(tx, "./transactionAmounts/transactionShares/value", "0") or 0)
        price = float(_xtext(tx, "./transactionAmounts/transactionPricePerShare/value", "0") or 0)
        date = _xtext(tx, "./transactionDate/value")
        if not ticker or shares <= 0:
            continue
        results.append(
            {
                "ticker": ticker.upper(),
                "company": company,
                "name": name.title(),
                "role": role,
                "side": "buy" if code == "P" else "sell",
                "shares": int(shares),
                "value": round(shares * price),
                "date": date,
            }
        )
    return results


async def fetch_insiders(client: httpx.AsyncClient, max_filings: int = 40):
    """Neueste Form-4-Filings über den EDGAR-Tagesindex (Wochenenden werden übersprungen)."""
    lines = None
    for back in range(6):
        day = datetime.now(timezone.utc) - timedelta(days=back)
        q = (day.month - 1) // 3 + 1
        url = (
            f"https://www.sec.gov/Archives/edgar/daily-index/{day.year}"
            f"/QTR{q}/form.{day.strftime('%Y%m%d')}.idx"
        )
        r = await client.get(url, headers=SEC_HEADERS, timeout=15)
        if r.status_code == 200:
            lines = r.text.splitlines()
            break
    if not lines:
        raise ValueError("Kein EDGAR-Tagesindex erreichbar")

    filings = []
    for ln in lines:
        parts = ln.split()
        # Format: FormType  CompanyName...  CIK  Datum  edgar/data/CIK/ACCESSION.txt
        if parts and parts[0] == "4" and ln.rstrip().endswith(".txt"):
            path = parts[-1]  # edgar/data/1234567/0001234567-26-000123.txt
            segs = path.split("/")
            filings.append((segs[2], segs[3].replace(".txt", "")))
        if len(filings) >= max_filings:
            break

    out, seen = [], set()
    sem = asyncio.Semaphore(5)  # höflich zu EDGAR bleiben

    async def worker(cik, acc):
        async with sem:
            try:
                for row in await _parse_form4(client, cik, acc):
                    key = (row["ticker"], row["name"], row["date"], row["side"])
                    if key not in seen:
                        seen.add(key)
                        out.append(row)
            except Exception:
                pass
            await asyncio.sleep(0.15)

    await asyncio.gather(*(worker(c, a) for c, a in filings))
    out.sort(key=lambda x: x["date"], reverse=True)
    if not out:
        raise ValueError("Keine Form-4-Transaktionen geparst")
    return out[:60]


# ---------------------------------------------------------------- Kongress
FINNHUB_KEY = os.environ.get("FINNHUB_API_KEY", "")
FMP_KEY = os.environ.get("FMP_API_KEY", "")
# Finnhub liefert nur pro Ticker → beliebter Basket wird abgefragt und gemerged
FINNHUB_BASKET = ["NVDA", "MSFT", "AAPL", "TSLA", "META", "AMZN", "GOOGL",
                  "AMD", "PLTR", "XOM", "JPM", "LMT", "RTX", "COIN"]


async def fetch_congress(client: httpx.AsyncClient):
    # Variante A: Quiver Quantitative (tagesaktuell, alle Trades, API-Key nötig)
    if QUIVER_KEY:
        try:
            r = await client.get(
                "https://api.quiverquant.com/beta/live/congresstrading",
                headers={"Authorization": f"Bearer {QUIVER_KEY}"},
                timeout=20,
            )
            r.raise_for_status()
            out = []
            for t in r.json()[:80]:
                out.append(
                    {
                        "rep": t.get("Representative", "?"),
                        "chamber": "Senat" if t.get("House") == "Senate" else "Haus",
                        "ticker": t.get("Ticker", "?"),
                        "side": "buy" if "purchase" in str(t.get("Transaction", "")).lower() else "sell",
                        "range": t.get("Range") or t.get("Amount") or "–",
                        "txDate": t.get("TransactionDate", ""),
                        "discDate": t.get("ReportDate") or t.get("Date", ""),
                    }
                )
            if out:
                return out
        except Exception:
            pass

    # Variante B: Finnhub (Gratis-Tier; pro Ticker → Basket-Abfrage)
    if FINNHUB_KEY:
        out = []
        sem = asyncio.Semaphore(4)

        async def one(sym):
            async with sem:
                try:
                    r = await client.get(
                        "https://finnhub.io/api/v1/stock/congressional-trading",
                        params={"symbol": sym, "token": FINNHUB_KEY}, timeout=15,
                    )
                    for t in (r.json().get("data") or [])[:10]:
                        out.append(
                            {
                                "rep": t.get("name", "?"),
                                "chamber": "Senat" if "senat" in str(t.get("position", "")).lower() else "Haus",
                                "ticker": t.get("symbol", sym),
                                "side": "buy" if "purchase" in str(t.get("transactionType", "")).lower() else "sell",
                                "range": f"${int(t.get('amountFrom', 0)):,}–${int(t.get('amountTo', 0)):,}".replace(",", "."),
                                "txDate": t.get("transactionDate", ""),
                                "discDate": t.get("filingDate", ""),
                            }
                        )
                except Exception:
                    pass
                await asyncio.sleep(0.1)

        await asyncio.gather(*(one(s) for s in FINNHUB_BASKET))
        if out:
            out.sort(key=lambda x: x["discDate"], reverse=True)
            return out[:80]

    # Variante C: Financial Modeling Prep (globale Senate/House-Feeds)
    if FMP_KEY:
        out = []
        for url, chamber in [
            ("https://financialmodelingprep.com/api/v4/senate-trading-rss-feed", "Senat"),
            ("https://financialmodelingprep.com/api/v4/senate-disclosure-rss-feed", "Haus"),
        ]:
            try:
                rows = (await client.get(url, params={"page": 0, "apikey": FMP_KEY}, timeout=20)).json()
                for r in rows[:60]:
                    name = r.get("representative") or f"{r.get('firstName','')} {r.get('lastName','')}".strip() or "?"
                    out.append(
                        {
                            "rep": name,
                            "chamber": chamber,
                            "ticker": r.get("ticker") or r.get("symbol", "?"),
                            "side": "buy" if "purchase" in str(r.get("type", "")).lower() else "sell",
                            "range": r.get("amount", "–"),
                            "txDate": r.get("transactionDate", ""),
                            "discDate": r.get("disclosureDate") or r.get("dateRecieved", ""),
                        }
                    )
            except Exception:
                continue
        if out:
            out.sort(key=lambda x: str(x["discDate"]), reverse=True)
            return out[:80]

    # Variante D (Legacy): House/Senate Stock Watcher (frei; derzeit offline/403)
    out = []
    for url, chamber in [
        ("https://house-stock-watcher-data.s3-us-west-2.amazonaws.com/data/all_transactions.json", "Haus"),
        ("https://senate-stock-watcher-data.s3-us-west-2.amazonaws.com/aggregate/all_transactions.json", "Senat"),
    ]:
        try:
            rows = (await client.get(url, timeout=30)).json()
            for r in rows:
                tk = r.get("ticker")
                if not tk or tk == "--":
                    continue
                out.append(
                    {
                        "rep": r.get("representative") or r.get("senator", "?"),
                        "chamber": chamber,
                        "ticker": tk,
                        "side": "buy" if "purchase" in str(r.get("type", "")).lower() else "sell",
                        "range": r.get("amount", "–"),
                        "txDate": r.get("transaction_date", ""),
                        "discDate": r.get("disclosure_date", ""),
                    }
                )
        except Exception:
            continue
    if not out:
        raise ValueError("Keine Kongress-Quelle erreichbar")

    def sortkey(x):
        try:
            return datetime.fromisoformat(x["discDate"][:10])
        except Exception:
            try:
                return datetime.strptime(x["discDate"], "%m/%d/%Y")
            except Exception:
                return datetime.min

    out.sort(key=sortkey, reverse=True)
    return out[:80]


# ------------------------------------------------- Smart Wallets (Polymarket)
US_KEYWORDS = (
    "trump", "white house", "tariff", "iran", "fed ", "fed?", "ceasefire",
    "deal", "election", "senate", "congress", "president", "maduro",
    "nominee", "supreme court", "executive order", "strike", "war",
)


def _wallet_suspicion(age_days, total_usd, n_markets, pnl):
    """
    Verdachts-Score 0–100 nach den journalistisch etablierten Kriterien
    (Bloomberg/Polysights-Methodik). Statistisches Muster — KEIN Beleg:
      - Frische Wallet:   <7 Tage +35 | <30 +20 | <90 +10
      - Positionsgröße:   log-Skala bis +25 (ab $1.000 relevant)
      - Konzentration:    ≤2 Märkte +15 (Insider streuen selten)
      - Realisierter Gewinn: log-Skala bis +25
    """
    s = 0.0
    if age_days is not None:
        if age_days < 7:
            s += 35
        elif age_days < 30:
            s += 20
        elif age_days < 90:
            s += 10
    if total_usd > 1000:
        s += min(25, (math.log10(total_usd) - 3) * 10)
    if n_markets <= 2:
        s += 15
    if pnl and pnl > 1000:
        s += min(25, (math.log10(pnl) - 3) * 10)
    return round(max(0, min(100, s)))


async def fetch_wallets(client: httpx.AsyncClient):
    """
    Trackt die größten/lukrativsten Wallets in US-Politik-Märkten:
      1. Top-Politik-Märkte nach 24h-Volumen (Gamma, tag_id=2)
      2. Große Trades (≥$200) pro Markt aus dem öffentlichen Trade-Feed
      3. Aggregation pro Wallet + Positions-PnL + Wallet-Alter
    Alles öffentliche On-Chain-Daten; Wallets sind pseudonym.
    """
    r = await client.get(
        "https://gamma-api.polymarket.com/markets",
        params={"tag_id": 2, "active": "true", "closed": "false", "limit": 40,
                "order": "volume24hr", "ascending": "false"},
        timeout=15,
    )
    mkts = r.json()
    # US-/Trump-relevante Märkte priorisieren, dann nach Volumen auffüllen
    prio = [m for m in mkts if any(k in (m.get("question") or "").lower() for k in US_KEYWORDS)]
    rest = [m for m in mkts if m not in prio]
    targets = (prio + rest)[:12]

    wallets: dict = {}
    sem = asyncio.Semaphore(5)

    async def scan_market(m):
        cond = m.get("conditionId")
        if not cond:
            return
        async with sem:
            try:
                tr = (await client.get(
                    "https://data-api.polymarket.com/trades",
                    params={"market": cond, "limit": 100}, timeout=15,
                )).json()
            except Exception:
                return
        for t in tr:
            usd = float(t.get("size", 0)) * float(t.get("price", 0))
            if usd < 200:  # nur größere Trades
                continue
            w = wallets.setdefault(
                t["proxyWallet"],
                {"address": t["proxyWallet"], "totalUsd": 0, "trades": 0,
                 "markets": set(), "lastTs": 0},
            )
            w["totalUsd"] += usd
            w["trades"] += 1
            w["markets"].add(t.get("title", "?"))
            w["lastTs"] = max(w["lastTs"], int(t.get("timestamp", 0)))

    await asyncio.gather(*(scan_market(m) for m in targets))
    top = sorted(wallets.values(), key=lambda w: -w["totalUsd"])[:12]

    async def enrich(w):
        addr = w["address"]
        pnl, positions, age_days = 0.0, [], None
        async with sem:
            try:  # Top-Positionen + PnL
                pos = (await client.get(
                    "https://data-api.polymarket.com/positions",
                    params={"user": addr, "sortBy": "CASHPNL",
                            "sortDirection": "DESC", "limit": 5},
                    timeout=15,
                )).json()
                for p in pos:
                    pnl += float(p.get("cashPnl", 0))
                    positions.append({
                        "title": p.get("title", "?"),
                        "pnl": round(float(p.get("cashPnl", 0))),
                        "value": round(float(p.get("currentValue", 0))),
                    })
            except Exception:
                pass
            try:  # Wallet-Alter über die älteste Aktivität
                act = (await client.get(
                    "https://data-api.polymarket.com/activity",
                    params={"user": addr, "limit": 1, "sortBy": "TIMESTAMP",
                            "sortDirection": "ASC"},
                    timeout=15,
                )).json()
                if act:
                    age_days = round((time.time() - int(act[0]["timestamp"])) / 86400)
            except Exception:
                pass
        return {
            "address": addr,
            "short": addr[:6] + "…" + addr[-4:],
            "totalUsd": round(w["totalUsd"]),
            "trades": w["trades"],
            "marketsCount": len(w["markets"]),
            "topMarket": next(iter(w["markets"]), "?"),
            "lastTs": w["lastTs"],
            "ageDays": age_days,
            "pnl": round(pnl),
            "suspicion": _wallet_suspicion(age_days, w["totalUsd"], len(w["markets"]), pnl),
            "positions": positions,
        }

    out = await asyncio.gather(*(enrich(w) for w in top))
    out = sorted(out, key=lambda w: (-w["suspicion"], -w["pnl"]))
    if not out:
        raise ValueError("Keine Wallet-Aktivität in Politik-Märkten gefunden")
    return list(out)


# ---------------------------------------------------------------- Endpunkte
FETCHERS = {
    "markets": fetch_markets,
    "insiders": fetch_insiders,
    "congress": fetch_congress,
    "wallets": fetch_wallets,
}


async def get_feed(key: str, force: bool = False):
    data, ts = cache_get(key)
    if data and not force and time.time() - ts < TTL[key]:
        return {"data": data, "sample": False, "updatedAt": ts, "cached": True}
    try:
        async with httpx.AsyncClient(follow_redirects=True) as client:
            fresh = await FETCHERS[key](client)
        ts = cache_set(key, fresh)
        return {"data": fresh, "sample": False, "updatedAt": ts, "cached": False}
    except Exception as e:
        if data:  # Abgelaufener Cache ist besser als nichts
            return {"data": data, "sample": False, "updatedAt": ts, "cached": True, "stale": True}
        return {"data": [], "sample": True, "updatedAt": time.time(), "error": str(e)}


@app.get("/")
async def root():
    return {
        "app": "Smart Money API",
        "endpoints": ["/api/markets", "/api/insiders", "/api/congress", "/api/wallets", "/api/refresh"],
        "mongo": _db is not None,
        "congress_provider": "quiver" if QUIVER_KEY else "finnhub" if FINNHUB_KEY else "fmp" if FMP_KEY else "keiner (Beispieldaten)",
    }


@app.get("/api/markets")
async def markets(force: bool = False):
    return await get_feed("markets", force)


@app.get("/api/insiders")
async def insiders(force: bool = False):
    return await get_feed("insiders", force)


@app.get("/api/congress")
async def congress(force: bool = False):
    return await get_feed("congress", force)


@app.get("/api/wallets")
async def wallets(force: bool = False):
    """Smart Wallets: größte/lukrativste Wallets in US-Politik-Märkten (Polymarket, on-chain)."""
    return await get_feed("wallets", force)


@app.get("/api/refresh")
async def refresh():
    """Erzwingt das Neuladen aller Feeds (wird vom Refresh-Button genutzt)."""
    m, i, c, w = await asyncio.gather(
        get_feed("markets", True), get_feed("insiders", True),
        get_feed("congress", True), get_feed("wallets", True),
    )
    return {"markets": len(m["data"]), "insiders": len(i["data"]),
            "congress": len(c["data"]), "wallets": len(w["data"])}
