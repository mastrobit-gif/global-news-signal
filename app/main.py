
import asyncio
import hashlib
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import psycopg
from psycopg.types.json import Jsonb
from fastapi import FastAPI, HTTPException, Query, Header
from pydantic import BaseModel, Field


# ============================================================
# GLOBAL NEWS SIGNAL - CONFIGURATION
# ============================================================

APP_NAME = os.getenv("APP_NAME", "Global News signal")
DATABASE_URL = os.getenv("DATABASE_URL", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
SIGNAL_API_KEY = os.getenv("SIGNAL_API_KEY", "")
CRYPTO_EVENTS_URL = os.getenv("CRYPTO_EVENTS_URL", "")

BIQUOTE_URL = "https://biquote.io/api"

# All seven documented timeframes
TIMEFRAMES = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]

CALENDAR_POLL_SECONDS = int(
    os.getenv("CALENDAR_POLL_SECONDS", "900")
)
ALERT_CHECK_SECONDS = int(
    os.getenv("ALERT_CHECK_SECONDS", "10")
)
MARKET_POLL_SECONDS = int(
    os.getenv("MARKET_POLL_SECONDS", "300")
)
CATALOGUE_REFRESH_SECONDS = int(
    os.getenv("CATALOGUE_REFRESH_SECONDS", "3600")
)

ALERT_MINUTES_BEFORE = 5
SCHEDULER_ENABLED = (
    os.getenv("SCHEDULER_ENABLED", "true").lower() == "true"
)

# Limit concurrent requests to avoid overloading the data feed.
MAX_CONCURRENT_REQUESTS = int(
    os.getenv("MAX_CONCURRENT_REQUESTS", "20")
)

# Set to false if you only want Forex, Crypto, Metals, Commodities
# and Indices rather than every instrument in the provider catalogue.
INCLUDE_STOCKS = (
    os.getenv("INCLUDE_STOCKS", "true").lower() == "true"
)


# ============================================================
# DATABASE
# ============================================================

def db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured")
    return psycopg.connect(DATABASE_URL)


def init_db():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                country TEXT,
                currency TEXT,
                impact TEXT,
                category TEXT,
                starts_at TIMESTAMPTZ NOT NULL,
                source TEXT NOT NULL,
                raw JSONB NOT NULL DEFAULT '{}'::jsonb,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS sent_alerts (
                event_id TEXT NOT NULL
                    REFERENCES events(event_id) ON DELETE CASCADE,
                minutes_before INTEGER NOT NULL,
                sent_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (event_id, minutes_before)
            )
        """)

        # New table: each instrument has a separate state per timeframe.
        # The previous table is left untouched.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS market_signal_state_v2 (
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                signal TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (symbol, timeframe)
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_state (
                state_key TEXT PRIMARY KEY,
                state_value TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)

        conn.commit()


# ============================================================
# GENERAL HELPERS
# ============================================================

def parse_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def stable_id(source: str, external_id: str, title: str,
              starts_at: datetime, country: str) -> str:
    value = (
        f"{source}|{external_id}|{title}|"
        f"{starts_at.isoformat()}|{country}"
    ).encode()
    return hashlib.sha256(value).hexdigest()[:32]


def classify(title: str) -> str:
    t = title.lower()

    if any(x in t for x in (
        "cpi", "inflation", "pce", "ppi", "consumer price"
    )):
        return "Inflation"

    if any(x in t for x in (
        "payroll", "employment", "unemployment",
        "jobless", "claims", "wage"
    )):
        return "Employment"

    if any(x in t for x in (
        "interest rate", "rate decision", "central bank",
        "monetary policy", "fomc", "ecb", "boe", "boj"
    )):
        return "Central bank"

    if "gdp" in t or "gross domestic" in t:
        return "GDP"

    if any(x in t for x in (
        "pmi", "ism", "manufacturing", "services"
    )):
        return "Business activity"

    return "Economic release"


def normalise_rows(payload: Any) -> list[dict]:
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]

    if isinstance(payload, dict):
        for key in ("items", "symbols", "data", "results", "events"):
            value = payload.get(key)
            if isinstance(value, list):
                return [x for x in value if isinstance(x, dict)]

    return []


# ============================================================
# ECONOMIC CALENDAR - ALL AVAILABLE COUNTRIES / IMPACT LEVELS
# ============================================================

async def fetch_economic_calendar() -> list[dict]:
    now = datetime.now(timezone.utc)

    params = {
        "from": (now - timedelta(days=1)).isoformat(),
        "to": (now + timedelta(days=30)).isoformat(),
        "limit": 500,
    }

    async with httpx.AsyncClient(timeout=40) as client:
        response = await client.get(
            f"{BIQUOTE_URL}/calendar",
            params=params
        )
        response.raise_for_status()
        payload = response.json()

    rows = normalise_rows(payload)
    events = []

    for row in rows:
        # Only exact-time releases can receive a reliable five-minute alert.
        time_mode = str(row.get("timeMode") or "exact").lower()
        if time_mode != "exact":
            continue

        event_time = row.get("time")
        title = row.get("name")

        if not event_time or not title:
            continue

        try:
            starts = parse_utc(event_time)
        except (ValueError, TypeError):
            continue

        # Do not keep events that are already too old.
        if starts < now - timedelta(minutes=10):
            continue

        country = str(row.get("countryCode") or "")
        currency = str(row.get("currency") or "").upper()
        external_id = str(row.get("id") or row.get("eventId") or "")

        event_id = stable_id(
            "biquote-calendar",
            external_id,
            str(title),
            starts,
            country
        )

        events.append({
            "event_id": event_id,
            "title": str(title),
            "country": country,
            "currency": currency,
            "impact": str(row.get("importance") or "unknown").lower(),
            "category": str(row.get("sector") or classify(str(title))),
            "starts_at": starts,
            "source": "Biquote Economic Calendar",
            "raw": row,
        })

    print(
        f"[Calendar] Retrieved {len(events)} exact-time releases",
        flush=True
    )
    return events


async def fetch_crypto_events() -> list[dict]:
    if not CRYPTO_EVENTS_URL:
        return []

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(CRYPTO_EVENTS_URL)
        response.raise_for_status()
        payload = response.json()

    rows = normalise_rows(payload)
    events = []

    for row in rows:
        title = row.get("title")
        event_time = row.get("start_utc")

        if not title or not event_time:
            continue

        try:
            starts = parse_utc(event_time)
        except (ValueError, TypeError):
            continue

        if starts < datetime.now(timezone.utc) - timedelta(minutes=10):
            continue

        country = str(row.get("country") or "Global")
        currency = str(row.get("currency") or "CRYPTO").upper()

        events.append({
            "event_id": stable_id(
                "crypto-feed",
                str(row.get("id") or ""),
                str(title),
                starts,
                country
            ),
            "title": str(title),
            "country": country,
            "currency": currency,
            "impact": str(row.get("impact") or "unknown").lower(),
            "category": str(
                row.get("category") or "Crypto announcement"
            ),
            "starts_at": starts,
            "source": "Crypto events feed",
            "raw": row,
        })

    return events


def save_events(events: list[dict]) -> int:
    count = 0

    with db() as conn:
        for event in events:
            conn.execute("""
                INSERT INTO events (
                    event_id, title, country, currency,
                    impact, category, starts_at, source, raw
                )
                VALUES (
                    %(event_id)s, %(title)s, %(country)s,
                    %(currency)s, %(impact)s, %(category)s,
                    %(starts_at)s, %(source)s, %(raw)s
                )
                ON CONFLICT(event_id) DO UPDATE SET
                    title = EXCLUDED.title,
                    country = EXCLUDED.country,
                    currency = EXCLUDED.currency,
                    impact = EXCLUDED.impact,
                    category = EXCLUDED.category,
                    starts_at = EXCLUDED.starts_at,
                    source = EXCLUDED.source,
                    raw = EXCLUDED.raw,
                    updated_at = now()
            """, {
                **event,
                "raw": Jsonb(event["raw"]),
            })
            count += 1

        conn.commit()

    return count


async def poll_calendar_once() -> int:
    events = await fetch_economic_calendar()
    events.extend(await fetch_crypto_events())
    return save_events(events)


# ============================================================
# DYNAMIC MARKET CATALOGUE
# ============================================================

CATALOGUE: list[dict] = []
ACTIVE_SYMBOLS: list[str] = []
FOREX_SYMBOLS: list[str] = []
catalogue_lock = asyncio.Lock()


async def refresh_catalogue() -> int:
    global CATALOGUE, ACTIVE_SYMBOLS, FOREX_SYMBOLS

    async with httpx.AsyncClient(timeout=40) as client:
        catalogue_response = await client.get(
            f"{BIQUOTE_URL}/symbols"
        )
        catalogue_response.raise_for_status()
        catalogue_payload = catalogue_response.json()

        active_response = await client.get(
            f"{BIQUOTE_URL}/active"
        )
        active_response.raise_for_status()
        active_payload = active_response.json()

    all_symbols = normalise_rows(catalogue_payload)
    active_rows = normalise_rows(active_payload)

    # Some provider responses return strings rather than symbol objects.
    if isinstance(active_payload, list):
        active_names = {
            str(x.get("symbol") or x.get("name") or "").upper()
            if isinstance(x, dict) else str(x).upper()
            for x in active_payload
        }
    else:
        active_names = {
            str(x.get("symbol") or x.get("name") or "").upper()
            for x in active_rows
        }

    allowed_types = {
        "forex", "crypto", "commodity", "index"
    }
    if INCLUDE_STOCKS:
        allowed_types.add("stock")

    clean_catalogue = []
    for item in all_symbols:
        symbol = str(
            item.get("name") or item.get("symbol") or ""
        ).upper()

        asset_type = str(item.get("type") or "").lower()

        if not symbol or asset_type not in allowed_types:
            continue

        clean_catalogue.append({
            "symbol": symbol,
            "type": asset_type,
            "description": str(item.get("description") or ""),
        })

    # Scan symbols currently listed as active by the feed.
    # If the active endpoint is empty, retain the catalogue but do not
    # pretend every listed instrument has a live quote.
    if active_names:
        active = [
            item["symbol"] for item in clean_catalogue
            if item["symbol"] in active_names
        ]
    else:
        active = []

    forex = [
        item["symbol"] for item in clean_catalogue
        if item["type"] == "forex"
    ]

    async with catalogue_lock:
        CATALOGUE = clean_catalogue
        ACTIVE_SYMBOLS = sorted(set(active))
        FOREX_SYMBOLS = sorted(set(forex))

    print(
        f"[Catalogue] {len(CATALOGUE)} listed instruments; "
        f"{len(ACTIVE_SYMBOLS)} active; "
        f"{len(FOREX_SYMBOLS)} Forex pairs",
        flush=True
    )

    return len(ACTIVE_SYMBOLS)


# ============================================================
# ECONOMIC EVENT -> RELATED CURRENCY PAIRS
# ============================================================

def related_pairs(currency: str) -> list[str]:
    currency = (currency or "").upper()

    if not currency or currency in ("CRYPTO", "GLOBAL"):
        return ["BTCUSD", "ETHUSD", "XAUUSD"]

    matches = [
        symbol for symbol in FOREX_SYMBOLS
        if currency in symbol
    ]

    # Put major currency pairs near the top of the alert.
    preferred = [
        "EURUSD", "GBPUSD", "USDJPY", "USDCHF",
        "AUDUSD", "USDCAD", "NZDUSD",
        "EURJPY", "GBPJPY", "EURGBP",
    ]

    matches.sort(
        key=lambda s: (
            0 if s in preferred else 1,
            s
        )
    )

    if matches:
        return matches[:12]

    return ["XAUUSD", "BTCUSD", "ETHUSD"]


def claim_alert(event_id: str) -> bool:
    with db() as conn:
        result = conn.execute("""
            INSERT INTO sent_alerts(event_id, minutes_before)
            VALUES (%s, %s)
            ON CONFLICT DO NOTHING
            RETURNING event_id
        """, (event_id, ALERT_MINUTES_BEFORE)).fetchone()

        conn.commit()
        return result is not None


# ============================================================
# TELEGRAM
# ============================================================

async def telegram_send(message: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise RuntimeError("Telegram credentials are not configured")

    url = (
        f"https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message,
                "disable_web_page_preview": True,
            }
        )
        response.raise_for_status()

        result = response.json()
        if not result.get("ok"):
            raise RuntimeError("Telegram sendMessage failed")


# ============================================================
# FIVE-MINUTE ECONOMIC NEWS ALERTS
# ============================================================

def events_due_for_alert() -> list[tuple]:
    now = datetime.now(timezone.utc)
    target = now + timedelta(minutes=ALERT_MINUTES_BEFORE)

    with db() as conn:
        rows = conn.execute("""
            SELECT
                event_id, title, country, currency,
                impact, category, starts_at, source
            FROM events
            WHERE starts_at >= %s
              AND starts_at <= %s
            ORDER BY starts_at ASC
        """, (
            target - timedelta(seconds=20),
            target + timedelta(seconds=40),
        )).fetchall()

    return rows


async def check_economic_alerts():
    for row in events_due_for_alert():
        (
            event_id, title, country, currency,
            impact, category, starts_at, source
        ) = row

        # Claim only once. If Telegram fails, release the claim to retry.
        if not claim_alert(event_id):
            continue

        pairs = related_pairs(currency)
        pair_text = ", ".join(pairs)

        message = (
            f"🌍 {APP_NAME}\n"
            f"⏰ ECONOMIC NEWS - 5 MINUTES\n\n"
            f"Event: {title}\n"
            f"Country/Region: {country or 'Global'}\n"
            f"Currency: {currency or 'Not specified'}\n"
            f"Impact: {impact.upper()}\n"
            f"Category: {category}\n"
            f"Release time: {starts_at.strftime('%Y-%m-%d %H:%M UTC')}\n\n"
            f"📊 RELATED PAIRS / MARKETS TO WATCH:\n"
            f"{pair_text}\n\n"
            f"TRADE DIRECTION: WAIT BEFORE RELEASE\n"
            f"The pairs above are affected-market watchlists, "
            f"not guaranteed trade entries. The event impact "
            f"rating alone cannot tell us BUY or SELL. Check "
            f"the actual result and price reaction after release.\n\n"
            f"Source: {source}"
        )

        try:
            await telegram_send(message)
            print(
                f"[Alert] Sent 5-minute alert: {title}",
                flush=True
            )
        except Exception:
            with db() as conn:
                conn.execute("""
                    DELETE FROM sent_alerts
                    WHERE event_id = %s
                      AND minutes_before = %s
                """, (event_id, ALERT_MINUTES_BEFORE))
                conn.commit()
            raise


# ============================================================
# TECHNICAL INDICATORS
# ============================================================

def calculate_ema(values: list[float], period: int) -> float:
    if len(values) < period:
        raise ValueError("Not enough candles for EMA")

    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = value * alpha + result * (1 - alpha)

    return result


def calculate_rsi(values: list[float], period: int = 14) -> float:
    if len(values) <= period:
        raise ValueError("Not enough candles for RSI")

    changes = [
        after - before
        for before, after in zip(values[:-1], values[1:])
    ]

    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]

    average_gain = sum(gains[:period]) / period
    average_loss = sum(losses[:period]) / period

    for gain, loss in zip(gains[period:], losses[period:]):
        average_gain = (
            average_gain * (period - 1) + gain
        ) / period
        average_loss = (
            average_loss * (period - 1) + loss
        ) / period

    if average_loss == 0:
        return 100.0

    rs = average_gain / average_loss
    return 100 - (100 / (1 + rs))


# ============================================================
# MARKET EVENT FILTER
# ============================================================

def upcoming_related_event(symbol: str):
    now = datetime.now(timezone.utc)

    # Extract the currencies represented by a Forex pair.
    # For other instruments, use their quote/base ticker components.
    symbol = symbol.upper()

    with db() as conn:
        rows = conn.execute("""
            SELECT title, currency, starts_at
            FROM events
            WHERE starts_at >= %s
              AND starts_at <= %s
              AND lower(impact) = 'high'
            ORDER BY starts_at ASC
            LIMIT 50
        """, (
            now,
            now + timedelta(minutes=30)
        )).fetchall()

    for title, currency, starts_at in rows:
        currency = (currency or "").upper()
        if currency and currency in symbol:
            return title, currency, starts_at

    return None


# ============================================================
# DUPLICATE-PROTECTED SIGNAL STATE
# ============================================================

def claim_market_signal(
    symbol: str,
    timeframe: str,
    signal: str
) -> bool:
    with db() as conn:
        previous = conn.execute("""
            SELECT signal
            FROM market_signal_state_v2
            WHERE symbol = %s AND timeframe = %s
        """, (symbol, timeframe)).fetchone()

        if previous and previous[0] == signal:
            return False

        conn.execute("""
            INSERT INTO market_signal_state_v2(
                symbol, timeframe, signal, updated_at
            )
            VALUES (%s, %s, %s, now())
            ON CONFLICT(symbol, timeframe) DO UPDATE SET
                signal = EXCLUDED.signal,
                updated_at = now()
        """, (symbol, timeframe, signal))

        conn.commit()

    return True


# ============================================================
# LIVE MARKET DATA
# ============================================================

def timeframe_minutes(timeframe: str) -> int:
    return {
        "1m": 1,
        "5m": 5,
        "15m": 15,
        "30m": 30,
        "1h": 60,
        "4h": 240,
        "1d": 1440,
    }[timeframe]


async def fetch_market_data(
    client: httpx.AsyncClient,
    symbol: str,
    timeframe: str
) -> dict:
    candle_response = await client.get(
        f"{BIQUOTE_URL}/{symbol}/ohlc",
        params={"interval": timeframe, "limit": 120}
    )
    candle_response.raise_for_status()

    payload = candle_response.json()
    bars = payload.get("bars", [])

    closed_bars = [
        bar for bar in bars
        if not bar.get("isOpen", False)
    ]
    closed_bars.sort(key=lambda x: x["openTime"])

    closes = [
        float(bar["close"])
        for bar in closed_bars
        if bar.get("close") is not None
    ]

    if len(closes) < 60:
        raise ValueError("Not enough closed candles")

    last_bar_time = parse_utc(closed_bars[-1]["openTime"])
    age_minutes = (
        datetime.now(timezone.utc) - last_bar_time
    ).total_seconds() / 60

    # A bar may be older than one timeframe during quiet markets.
    # Skip clearly stale data rather than inventing a price.
    maximum_age = max(10, timeframe_minutes(timeframe) * 3)
    if age_minutes > maximum_age:
        raise ValueError(
            f"Stale {timeframe} candle ({age_minutes:.1f} minutes)"
        )

    quote_response = await client.get(
        f"{BIQUOTE_URL}/{symbol}",
        params={"allowStale": "false"}
    )
    quote_response.raise_for_status()

    quote = quote_response.json()
    price = float(quote.get("mid") or 0)

    if price <= 0:
        raise ValueError("No valid live price")

    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "price": price,
        "fast_ema": calculate_ema(closes, 20),
        "slow_ema": calculate_ema(closes, 50),
        "rsi": calculate_rsi(closes, 14),
        "bar_time": last_bar_time,
    }


# ============================================================
# BUY / SELL / WAIT ASSESSMENT
# ============================================================

def generate_market_signal(data: dict) -> tuple[str, str]:
    event = upcoming_related_event(data["symbol"])

    if event:
        title, currency, starts_at = event
        return (
            "WAIT / NO TRADE",
            f"High-impact {currency} event approaching: {title}. "
            f"Scheduled at {starts_at.strftime('%H:%M UTC')}."
        )

    if (
        data["fast_ema"] > data["slow_ema"]
        and data["rsi"] >= 55
    ):
        return (
            "BUY SETUP",
            "EMA20 is above EMA50 and RSI confirms bullish momentum."
        )

    if (
        data["fast_ema"] < data["slow_ema"]
        and data["rsi"] <= 45
    ):
        return (
            "SELL SETUP",
            "EMA20 is below EMA50 and RSI confirms bearish momentum."
        )

    return (
        "WAIT / NO TRADE",
        "Trend and momentum do not agree strongly enough."
    )


# ============================================================
# SCAN ALL ACTIVE INSTRUMENTS ON ALL TIMEFRAMES
# ============================================================

async def scan_one(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    symbol: str,
    timeframe: str
) -> dict:
    async with semaphore:
        try:
            data = await fetch_market_data(
                client, symbol, timeframe
            )

            signal, reason = generate_market_signal(data)

            changed = claim_market_signal(
                symbol, timeframe, signal
            )

            if changed:
                emoji = (
                    "🟢" if signal == "BUY SETUP"
                    else "🔴" if signal == "SELL SETUP"
                    else "🟡"
                )

                message = (
                    f"🌍 {APP_NAME}\n"
                    f"{emoji} {signal}\n\n"
                    f"Market: {symbol}\n"
                    f"Price: {data['price']}\n"
                    f"Timeframe: {timeframe}\n"
                    f"EMA20: {data['fast_ema']:.6f}\n"
                    f"EMA50: {data['slow_ema']:.6f}\n"
                    f"RSI(14): {data['rsi']:.1f}\n\n"
                    f"Reason: {reason}\n"
                    f"Last candle: "
                    f"{data['bar_time'].strftime('%Y-%m-%d %H:%M UTC')}\n"
                    f"Source: Biquote public market feed\n\n"
                    "⚠️ Technical rule-based setup, not a guaranteed "
                    "prediction. Confirm price action, spread and risk."
                )
                await telegram_send(message)

            return {
                "symbol": symbol,
                "timeframe": timeframe,
                "signal": signal,
                "price": data["price"],
            }

        except Exception as exc:
            return {
                "symbol": symbol,
                "timeframe": timeframe,
                "status": "skipped",
                "reason": str(exc),
            }


async def poll_market_once() -> list[dict]:
    if not ACTIVE_SYMBOLS:
        await refresh_catalogue()

    symbols = list(ACTIVE_SYMBOLS)

    if not symbols:
        print("[Market] No active instruments returned", flush=True)
        return []

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)

    async with httpx.AsyncClient(timeout=35) as client:
        tasks = [
            scan_one(client, semaphore, symbol, timeframe)
            for symbol in symbols
            for timeframe in TIMEFRAMES
        ]
        results = await asyncio.gather(*tasks)

    successful = sum(1 for x in results if "signal" in x)

    print(
        f"[Market] Scanned {len(symbols)} instruments across "
        f"{len(TIMEFRAMES)} timeframes; "
        f"{successful} successful checks",
        flush=True
    )

    return results


# ============================================================
# MANUAL SIGNAL ENDPOINT
# ============================================================

class MarketSignal(BaseModel):
    symbol: str = Field(min_length=2, max_length=30)
    market: str = Field(default="Unknown", max_length=30)
    price: float = Field(gt=0)
    fast_ema: float = Field(gt=0)
    slow_ema: float = Field(gt=0)
    rsi: float = Field(ge=0, le=100)
    timeframe: str = Field(default="Unknown", max_length=20)
    data_source: str = Field(
        default="External market feed",
        max_length=80
    )


async def send_manual_signal(
    data: MarketSignal,
    x_signal_key: str | None
):
    if not SIGNAL_API_KEY:
        raise HTTPException(
            status_code=503,
            detail="SIGNAL_API_KEY is not configured"
        )

    if (
        not x_signal_key
        or not secrets.compare_digest(
            x_signal_key, SIGNAL_API_KEY
        )
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid signal API key"
        )

    event = upcoming_related_event(data.symbol)

    if event:
        direction = "WAIT / NO TRADE"
        reason = f"Upcoming high-impact event: {event[0]}"
    elif data.fast_ema > data.slow_ema and data.rsi >= 55:
        direction = "BUY SETUP"
        reason = "Bullish EMA and RSI confirmation."
    elif data.fast_ema < data.slow_ema and data.rsi <= 45:
        direction = "SELL SETUP"
        reason = "Bearish EMA and RSI confirmation."
    else:
        direction = "WAIT / NO TRADE"
        reason = "Trend and momentum are not aligned."

    await telegram_send(
        f"🌍 {APP_NAME}\n"
        f"{direction}\n"
        f"Market: {data.market}\n"
        f"Symbol: {data.symbol.upper()}\n"
        f"Price: {data.price}\n"
        f"Timeframe: {data.timeframe}\n"
        f"Reason: {reason}\n"
        f"Source: {data.data_source}\n\n"
        "Rule-based setup, not a guaranteed prediction."
    )

    return {
        "sent": True,
        "symbol": data.symbol.upper(),
        "signal": direction,
        "reason": reason,
    }


# ============================================================
# SCHEDULER
# ============================================================

async def worker():
    last_calendar = 0.0
    last_market = 0.0
    last_catalogue = 0.0

    loop = asyncio.get_running_loop()

    while True:
        try:
            now = loop.time()

            if now - last_catalogue >= CATALOGUE_REFRESH_SECONDS:
                await refresh_catalogue()
                last_catalogue = loop.time()

            if now - last_calendar >= CALENDAR_POLL_SECONDS:
                count = await poll_calendar_once()
                print(
                    f"[Calendar] Saved or updated {count} events",
                    flush=True
                )
                last_calendar = loop.time()

            await check_economic_alerts()

            if now - last_market >= MARKET_POLL_SECONDS:
                await poll_market_once()
                last_market = loop.time()

        except Exception as exc:
            print(
                f"[Global News signal] Worker error: {exc}",
                flush=True
            )

        await asyncio.sleep(ALERT_CHECK_SECONDS)


# ============================================================
# FASTAPI APPLICATION
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    task = None

    if SCHEDULER_ENABLED:
        task = asyncio.create_task(worker())

    yield

    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title=APP_NAME,
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "name": APP_NAME,
        "scheduler_enabled": SCHEDULER_ENABLED,
        "timeframes": TIMEFRAMES,
        "active_instruments": len(ACTIVE_SYMBOLS),
        "catalogue_instruments": len(CATALOGUE),
        "alert_minutes_before": ALERT_MINUTES_BEFORE,
        "calendar_provider": "Biquote",
    }


@app.get("/events")
def events(
    hours: int = Query(default=720, ge=1, le=2160)
):
    try:
        with db() as conn:
            rows = conn.execute("""
                SELECT
                    event_id, title, country, currency,
                    impact, category, starts_at, source
                FROM events
                WHERE starts_at >= now()
                  AND starts_at <= now() + (%s * interval '1 hour')
                ORDER BY starts_at ASC
            """, (hours,)).fetchall()

        return [
            {
                "event_id": r[0],
                "title": r[1],
                "country": r[2],
                "currency": r[3],
                "impact": r[4],
                "category": r[5],
                "starts_at": r[6].isoformat(),
                "source": r[7],
            }
            for r in rows
        ]
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/markets")
def markets():
    return {
        "active_instruments": ACTIVE_SYMBOLS,
        "forex_pairs": FOREX_SYMBOLS,
        "timeframes": TIMEFRAMES,
    }


@app.post("/admin/poll")
async def admin_poll():
    try:
        count = await poll_calendar_once()
        return {"saved_or_updated": count}
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.post("/admin/catalogue-refresh")
async def admin_catalogue_refresh():
    try:
        count = await refresh_catalogue()
        return {
            "active_instruments": count,
            "forex_pairs": len(FOREX_SYMBOLS),
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.post("/admin/market-poll")
async def admin_market_poll():
    try:
        results = await poll_market_once()
        return {
            "checked": len(results),
            "successful": sum(
                1 for x in results if "signal" in x
            ),
            "results": results,
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.post("/admin/market-signal")
async def market_signal(
    data: MarketSignal,
    x_signal_key: str | None = Header(default=None),
):
    try:
        return await send_manual_signal(data, x_signal_key)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
