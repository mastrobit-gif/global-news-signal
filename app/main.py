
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
# CONFIGURATION
# ============================================================

APP_NAME = os.getenv("APP_NAME", "Global News signal")
DATABASE_URL = os.getenv("DATABASE_URL", "")

FC_API_KEY = os.getenv("FC_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
CRYPTO_EVENTS_URL = os.getenv("CRYPTO_EVENTS_URL", "")
SIGNAL_API_KEY = os.getenv("SIGNAL_API_KEY", "")

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "14400"))
CHECK_INTERVAL = int(os.getenv("ALERT_CHECK_INTERVAL_SECONDS", "15"))

MARKET_POLL_INTERVAL = int(
    os.getenv("MARKET_POLL_INTERVAL_SECONDS", "300")
)

MARKET_TIMEFRAME = os.getenv("MARKET_TIMEFRAME", "15m")

MARKET_SYMBOLS = [
    item.strip().upper()
    for item in os.getenv(
        "MARKET_SYMBOLS",
        "XAUUSD,EURUSD,GBPUSD,USDJPY,BTCUSD,ETHUSD"
    ).split(",")
    if item.strip()
]

OFFSETS = [
    int(item.strip())
    for item in os.getenv(
        "ALERT_OFFSETS_MINUTES", "30,15,5,1"
    ).split(",")
    if item.strip()
]

SCHEDULER_ENABLED = (
    os.getenv("SCHEDULER_ENABLED", "true").lower() == "true"
)

BIQUOTE_URL = "https://biquote.io/api"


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

        conn.execute("""
            CREATE TABLE IF NOT EXISTS market_signal_state (
                symbol TEXT PRIMARY KEY,
                signal TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)

        conn.commit()


# ============================================================
# GENERAL HELPERS
# ============================================================

def parse_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    return dt.astimezone(timezone.utc)


def classify(title: str) -> str:
    title_lower = title.lower()

    if any(k in title_lower for k in (
        "cpi", "inflation", "pce", "ppi", "consumer price"
    )):
        return "Inflation"

    if any(k in title_lower for k in (
        "payroll", "employment", "unemployment",
        "jobless", "claims", "wage"
    )):
        return "Employment"

    if any(k in title_lower for k in (
        "fomc", "interest rate", "rate decision",
        "central bank", "monetary policy", "ecb", "boe", "boj"
    )):
        return "Central bank"

    if any(k in title_lower for k in ("gdp", "gross domestic")):
        return "GDP"

    if any(k in title_lower for k in (
        "pmi", "ism", "manufacturing", "services"
    )):
        return "Business activity"

    if any(k in title_lower for k in (
        "gold", "bullion", "precious metal", "xau"
    )):
        return "Gold-related"

    return "Economic release"


def stable_id(
    source: str,
    title: str,
    starts_at: datetime,
    country: str = ""
) -> str:
    value = (
        f"{source}|{title}|{starts_at.isoformat()}|{country}"
    ).encode()

    return hashlib.sha256(value).hexdigest()[:32]


# ============================================================
# ECONOMIC CALENDAR
# ============================================================

async def fetch_finance_calendar() -> list[dict[str, Any]]:

    if not FC_API_KEY:
        print(
            "[Calendar] FC_API_KEY is not configured",
            flush=True
        )
        return []

    now = datetime.now(timezone.utc)

    params = {
        "from": now.date().isoformat(),
        "to": (now + timedelta(days=6)).date().isoformat(),
        "tz": "UTC",
        "limit": 20,
    }

    headers = {"X-API-Key": FC_API_KEY}

    url = (
        "https://www.financecalendar.com/"
        "wp-json/fc/v1/calendar"
    )

    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.get(
            url,
            params=params,
            headers=headers
        )
        response.raise_for_status()
        payload = response.json()

    if isinstance(payload, dict):
        rows = payload.get("events", [])
    elif isinstance(payload, list):
        rows = payload
    else:
        raise RuntimeError(
            "Unexpected Finance Calendar response"
        )

    events = []

    for row in rows:

        event_date = row.get("date")
        event_time = row.get("time_local")

        if not event_date or not event_time:
            continue

        if row.get("all_day"):
            continue

        starts = parse_utc(
            f"{event_date}T{event_time}"
        )

        title = str(
            row.get("name") or "Economic event"
        )

        country = str(row.get("country") or "")

        events.append({
            "event_id": stable_id(
                "finance-calendar",
                title,
                starts,
                country
            ),
            "title": title,
            "country": country,
            "currency": "",
            "impact": str(
                row.get("impact") or "unknown"
            ),
            "category": classify(title),
            "starts_at": starts,
            "source": "Finance Calendar",
            "raw": row,
        })

    print(
        f"[Calendar] Retrieved {len(events)} timed events",
        flush=True
    )

    return events


async def fetch_crypto() -> list[dict[str, Any]]:

    if not CRYPTO_EVENTS_URL:
        return []

    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.get(CRYPTO_EVENTS_URL)
        response.raise_for_status()
        payload = response.json()

    rows = (
        payload.get("events", [])
        if isinstance(payload, dict)
        else payload
    )

    events = []

    for row in rows:

        if not row.get("title") or not row.get("start_utc"):
            continue

        starts = parse_utc(row["start_utc"])
        title = str(row["title"])
        country = str(row.get("country") or "Global")

        events.append({
            "event_id": stable_id(
                "crypto",
                title,
                starts,
                country
            ),
            "title": title,
            "country": country,
            "currency": str(
                row.get("currency") or "CRYPTO"
            ),
            "impact": str(
                row.get("impact") or "unknown"
            ),
            "category": str(
                row.get("category") or "Crypto announcement"
            ),
            "starts_at": starts,
            "source": "Crypto feed",
            "raw": row,
        })

    return events


def save_events(events: list[dict[str, Any]]) -> int:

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
                    impact = EXCLUDED.impact,
                    category = EXCLUDED.category,
                    starts_at = EXCLUDED.starts_at,
                    raw = EXCLUDED.raw,
                    updated_at = now()
            """, {
                **event,
                "raw": Jsonb(event["raw"]),
            })

            count += 1

        conn.commit()

    return count


# ============================================================
# TELEGRAM
# ============================================================

async def telegram_send(message: str):

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise RuntimeError(
            "Telegram credentials are not configured"
        )

    url = (
        f"https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    async with httpx.AsyncClient(timeout=20) as client:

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
            raise RuntimeError(
                "Telegram sendMessage failed"
            )


# ============================================================
# ECONOMIC EVENT REMINDERS
# ============================================================

def pending_alerts():

    now = datetime.now(timezone.utc)

    with db() as conn:

        rows = conn.execute("""
            SELECT
                e.event_id, e.title, e.country, e.currency,
                e.impact, e.category, e.starts_at, e.source
            FROM events e
            WHERE e.starts_at > %s
              AND e.starts_at <= %s
            ORDER BY e.starts_at ASC
        """, (
            now,
            now + timedelta(
                minutes=max(OFFSETS) + 2
            ),
        )).fetchall()

    return rows


async def check_alerts():

    now = datetime.now(timezone.utc)

    for row in pending_alerts():

        (
            event_id, title, country, currency,
            impact, category, starts_at, source
        ) = row

        for offset in OFFSETS:

            target = starts_at - timedelta(
                minutes=offset
            )

            if not (
                target <= now <
                target + timedelta(seconds=75)
            ):
                continue

            with db() as conn:

                cursor = conn.execute("""
                    INSERT INTO sent_alerts(
                        event_id, minutes_before
                    )
                    VALUES (%s, %s)
                    ON CONFLICT DO NOTHING
                    RETURNING event_id
                """, (event_id, offset))

                claimed = cursor.fetchone() is not None
                conn.commit()

            if not claimed:
                continue

            release_time = starts_at.strftime(
                "%Y-%m-%d %H:%M UTC"
            )

            message = (
                f"🌍 {APP_NAME}\n"
                f"⏰ {offset}-minute reminder\n"
                f"Event: {title}\n"
                f"Country: {country or 'Global'} | "
                f"Currency: {currency or '—'}\n"
                f"Impact: {impact} | Category: {category}\n"
                f"Release: {release_time}\n"
                f"Source: {source}\n\n"
                "📊 TRADE DIRECTION: WAIT / NO TRADE\n"
                "An event's impact rating alone does not "
                "reveal price direction. Wait for the "
                "actual result and confirmed market reaction.\n"
                "This is a calendar reminder, not a trade recommendation."
            )

            try:
                await telegram_send(message)

            except Exception:

                with db() as conn:
                    conn.execute("""
                        DELETE FROM sent_alerts
                        WHERE event_id = %s
                          AND minutes_before = %s
                    """, (event_id, offset))
                    conn.commit()

                raise


async def poll_once():

    all_events = []

    all_events.extend(
        await fetch_finance_calendar()
    )

    all_events.extend(
        await fetch_crypto()
    )

    return save_events(all_events)


# ============================================================
# MARKET INDICATORS
# ============================================================

def calculate_ema(
    values: list[float],
    period: int
) -> float:

    if len(values) < period:
        raise ValueError(
            "Not enough candles for EMA"
        )

    alpha = 2 / (period + 1)

    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (
            value * alpha +
            result * (1 - alpha)
        )

    return result


def calculate_rsi(
    values: list[float],
    period: int = 14
) -> float:

    if len(values) <= period:
        raise ValueError(
            "Not enough candles for RSI"
        )

    changes = [
        after - before
        for before, after in zip(
            values[:-1],
            values[1:]
        )
    ]

    gains = [
        max(change, 0.0)
        for change in changes
    ]

    losses = [
        max(-change, 0.0)
        for change in changes
    ]

    average_gain = sum(
        gains[:period]
    ) / period

    average_loss = sum(
        losses[:period]
    ) / period

    for gain, loss in zip(
        gains[period:],
        losses[period:]
    ):

        average_gain = (
            average_gain * (period - 1) + gain
        ) / period

        average_loss = (
            average_loss * (period - 1) + loss
        ) / period

    if average_loss == 0:
        return 100.0

    relative_strength = (
        average_gain / average_loss
    )

    return 100 - (
        100 / (1 + relative_strength)
    )


# ============================================================
# UPCOMING HIGH-IMPACT EVENT CHECK
# ============================================================

def upcoming_high_impact_event():

    now = datetime.now(timezone.utc)

    with db() as conn:

        row = conn.execute("""
            SELECT title, country, starts_at
            FROM events
            WHERE lower(impact) = 'high'
              AND starts_at >= %s
              AND starts_at <= %s
            ORDER BY starts_at ASC
            LIMIT 1
        """, (
            now,
            now + timedelta(minutes=30)
        )).fetchone()

    return row


# ============================================================
# PREVENT REPEATED SIGNALS
# ============================================================

def claim_market_signal(
    symbol: str,
    signal: str
) -> bool:

    with db() as conn:

        previous = conn.execute("""
            SELECT signal
            FROM market_signal_state
            WHERE symbol = %s
        """, (symbol,)).fetchone()

        if previous and previous[0] == signal:
            return False

        conn.execute("""
            INSERT INTO market_signal_state(
                symbol, signal, updated_at
            )
            VALUES (%s, %s, now())
            ON CONFLICT(symbol) DO UPDATE SET
                signal = EXCLUDED.signal,
                updated_at = now()
        """, (symbol, signal))

        conn.commit()

    return True


# ============================================================
# FETCH LIVE BIQUOTE MARKET DATA
# ============================================================

async def fetch_market_data(
    client: httpx.AsyncClient,
    symbol: str
) -> dict[str, Any]:

    candle_response = await client.get(
        f"{BIQUOTE_URL}/{symbol}/ohlc",
        params={
            "interval": MARKET_TIMEFRAME,
            "limit": 120,
        }
    )

    candle_response.raise_for_status()

    payload = candle_response.json()

    bars = payload.get("bars", [])

    closed_bars = [
        bar for bar in bars
        if not bar.get("isOpen", False)
    ]

    closed_bars.sort(
        key=lambda bar: bar["openTime"]
    )

    closes = [
        float(bar["close"])
        for bar in closed_bars
        if bar.get("close") is not None
    ]

    if len(closes) < 60:
        raise ValueError(
            "Not enough closed candles"
        )

    last_bar_time = parse_utc(
        closed_bars[-1]["openTime"]
    )

    candle_age = (
        datetime.now(timezone.utc) -
        last_bar_time
    ).total_seconds() / 60

    if candle_age > 35:
        raise ValueError(
            f"Latest candle is stale ({candle_age:.0f} minutes)"
        )

    quote_response = await client.get(
        f"{BIQUOTE_URL}/{symbol}",
        params={"allowStale": "false"}
    )

    quote_response.raise_for_status()

    quote = quote_response.json()

    price = float(quote.get("mid") or 0)

    if price <= 0:
        raise ValueError(
            "No valid live market price received"
        )

    fast_ema = calculate_ema(closes, 20)
    slow_ema = calculate_ema(closes, 50)
    rsi = calculate_rsi(closes, 14)

    return {
        "symbol": symbol,
        "price": price,
        "fast_ema": fast_ema,
        "slow_ema": slow_ema,
        "rsi": rsi,
        "bar_time": last_bar_time,
        "quote": quote,
    }


# ============================================================
# GENERATE BUY / SELL / WAIT SIGNAL
# ============================================================

def generate_market_signal(data):

    event = upcoming_high_impact_event()

    if event:

        title, country, event_time = event

        return (
            "WAIT / NO TRADE",
            (
                f"High-impact event approaching: {title} "
                f"({country or 'Global'}) at "
                f"{event_time.strftime('%Y-%m-%d %H:%M UTC')}. "
                "Wait for the release and confirmed market reaction."
            )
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
# SEND AUTOMATIC MARKET SIGNALS TO TELEGRAM
# ============================================================

async def poll_market_once():

    results = []

    async with httpx.AsyncClient(timeout=25) as client:

        for symbol in MARKET_SYMBOLS:

            try:

                data = await fetch_market_data(
                    client,
                    symbol
                )

                signal, reason = generate_market_signal(
                    data
                )

                changed = claim_market_signal(
                    symbol,
                    signal
                )

                results.append({
                    "symbol": symbol,
                    "signal": signal,
                    "price": data["price"],
                })

                if not changed:
                    continue

                if signal == "BUY SETUP":
                    emoji = "🟢"
                elif signal == "SELL SETUP":
                    emoji = "🔴"
                else:
                    emoji = "🟡"

                message = (
                    f"🌍 {APP_NAME}\n"
                    f"{emoji} {signal}\n\n"
                    f"Market: {symbol}\n"
                    f"Price: {data['price']}\n"
                    f"Timeframe: {MARKET_TIMEFRAME}\n"
                    f"EMA20: {data['fast_ema']:.5f}\n"
                    f"EMA50: {data['slow_ema']:.5f}\n"
                    f"RSI(14): {data['rsi']:.1f}\n\n"
                    f"Reason: {reason}\n"
                    f"Last closed candle: "
                    f"{data['bar_time'].strftime('%Y-%m-%d %H:%M UTC')}\n"
                    "Source: Biquote public market feed\n\n"
                    "⚠️ Rule-based setup, not a guaranteed prediction. "
                    "Confirm the price reaction, spread and risk "
                    "before trading."
                )

                await telegram_send(message)

            except Exception as exc:

                print(
                    f"[Market] {symbol} skipped: {exc}",
                    flush=True
                )

                results.append({
                    "symbol": symbol,
                    "status": "unavailable",
                    "reason": str(exc),
                })

    return results


# ============================================================
# MANUAL MARKET SIGNAL ENDPOINT
# ============================================================

class MarketSignal(BaseModel):

    symbol: str = Field(
        min_length=2,
        max_length=30
    )

    market: str = Field(
        default="Unknown",
        max_length=30
    )

    price: float = Field(gt=0)
    fast_ema: float = Field(gt=0)
    slow_ema: float = Field(gt=0)

    rsi: float = Field(
        ge=0,
        le=100
    )

    timeframe: str = Field(
        default="Unknown",
        max_length=20
    )

    data_source: str = Field(
        default="External market feed",
        max_length=80
    )


async def send_market_signal(
    data: MarketSignal,
    x_signal_key: str | None = Header(default=None),
):

    if not SIGNAL_API_KEY:
        raise HTTPException(
            status_code=503,
            detail="SIGNAL_API_KEY is not configured"
        )

    if (
        not x_signal_key
        or not secrets.compare_digest(
            x_signal_key,
            SIGNAL_API_KEY
        )
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid signal API key"
        )

    event = upcoming_high_impact_event()

    if event:

        direction = "WAIT / NO TRADE"
        reason = (
            f"High-impact event approaching: {event[0]}. "
            "Wait for the release and market reaction."
        )
        emoji = "🟡"

    elif (
        data.fast_ema > data.slow_ema
        and data.rsi >= 55
    ):

        direction = "BUY SETUP"
        reason = (
            "Fast EMA is above slow EMA and RSI "
            "confirms bullish momentum."
        )
        emoji = "🟢"

    elif (
        data.fast_ema < data.slow_ema
        and data.rsi <= 45
    ):

        direction = "SELL SETUP"
        reason = (
            "Fast EMA is below slow EMA and RSI "
            "confirms bearish momentum."
        )
        emoji = "🔴"

    else:

        direction = "WAIT / NO TRADE"
        reason = (
            "Trend and momentum do not agree strongly enough."
        )
        emoji = "🟡"

    message = (
        f"🌍 {APP_NAME}\n"
        f"{emoji} {direction}\n\n"
        f"Market: {data.market}\n"
        f"Symbol: {data.symbol.upper()}\n"
        f"Price: {data.price}\n"
        f"Timeframe: {data.timeframe}\n"
        f"RSI: {data.rsi}\n"
        f"Fast EMA: {data.fast_ema}\n"
        f"Slow EMA: {data.slow_ema}\n\n"
        f"Reason: {reason}\n"
        f"Data source: {data.data_source}\n\n"
        "⚠️ Rule-based market setup, not a guaranteed prediction. "
        "Use stop-loss and manage risk."
    )

    try:
        await telegram_send(message)

    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=str(exc)
        )

    return {
        "sent": True,
        "symbol": data.symbol.upper(),
        "signal": direction,
        "reason": reason,
    }


# ============================================================
# FASTAPI APPLICATION AND ROUTES
# ============================================================

async def admin_market_poll():

    try:
        results = await poll_market_once()

        return {
            "checked": len(results),
            "results": results,
        }

    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=str(exc)
        )


async def admin_calendar_poll():

    try:
        count = await poll_once()

        return {
            "saved_or_updated": count
        }

    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=str(exc)
        )


async def worker():

    last_calendar_poll = 0.0
    last_market_poll = 0.0

    loop = asyncio.get_running_loop()

    while True:

        try:

            current = loop.time()

            if (
                current - last_calendar_poll
                >= POLL_INTERVAL
            ):

                count = await poll_once()

                print(
                    f"[Calendar] Saved or updated {count} events",
                    flush=True
                )

                last_calendar_poll = loop.time()

            await check_alerts()

            if (
                current - last_market_poll
                >= MARKET_POLL_INTERVAL
            ):

                results = await poll_market_once()

                print(
                    f"[Market] Checked {len(results)} symbols",
                    flush=True
                )

                last_market_poll = loop.time()

        except Exception as exc:

            print(
                f"[Global News signal] Worker error: {exc}",
                flush=True
            )

        await asyncio.sleep(CHECK_INTERVAL)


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
    version="0.4.0",
    lifespan=lifespan
)


@app.get("/health")
def health():

    return {
        "status": "ok",
        "name": APP_NAME,
        "scheduler_enabled": SCHEDULER_ENABLED,
        "market_symbols": MARKET_SYMBOLS,
        "market_timeframe": MARKET_TIMEFRAME,
    }


@app.get("/events")
def events(
    hours: int = Query(
        default=168,
        ge=1,
        le=720
    )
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
                "event_id": row[0],
                "title": row[1],
                "country": row[2],
                "currency": row[3],
                "impact": row[4],
                "category": row[5],
                "starts_at": row[6].isoformat(),
                "source": row[7],
            }
            for row in rows
        ]

    except Exception as exc:

        raise HTTPException(
            status_code=503,
            detail=str(exc)
        )


@app.post("/admin/poll")
async def admin_poll():
    return await admin_calendar_poll()


@app.post("/admin/market-poll")
async def market_poll():
    return await admin_market_poll()


@app.post("/admin/market-signal")
async def market_signal(
    data: MarketSignal,
    x_signal_key: str | None = Header(default=None),
):
    return await send_market_signal(
        data,
        x_signal_key
    )
